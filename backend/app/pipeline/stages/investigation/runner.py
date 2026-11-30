"""Этап «Исследовательская проверка» (investigation).

Агентный цикл пилота experiments/classic_investigator/investigate.py,
перенесённый без изменения запроса и инструментов: модель сама ищет по MD,
читает блоки, запрашивает увеличенные фрагменты чертежей и пересчитывает
величины; до 24 шагов, усилие medium. Результат — ``02b_investigation.json``:
кандидаты, выполненные операции, шаги и расход.

Этап выполняется только по галочке при запуске аудита (признак хранится в
каталоге прогона, см. :func:`write_request_marker`) и только при включённом
выключателе ``AUDIT_INVESTIGATION_ENABLED``. Любой сбой — fail-soft: аудит идёт
дальше, в своде используются кандидаты, собранные до сбоя.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import json
import logging
import os
from pathlib import Path
import re
import time
from typing import Any, Awaitable, Callable, Optional

from .corpus import Corpus, resolve_sources
from .prompt import PROMPT, PROMPT_SHA256

logger = logging.getLogger(__name__)

STAGE_KEY = "investigation"
INVESTIGATION_FILENAME = "02b_investigation.json"
REQUEST_FILENAME = "02b_investigation_request.json"
TRACE_FILENAME = "02b_investigation_trace.jsonl"
IMAGES_DIRNAME = "investigation_images"

MAX_STEPS = 24
REQUEST_TIMEOUT_S = 600
REASONING_EFFORT = "medium"
MAX_ATTEMPTS = 4
RETRY_DELAY_S = 10

# Итоговые состояния, при которых готовый файл повторно используется при
# возобновлении аудита (новых обращений к модели нет).
FINAL_STATUSES = {"completed", "steps_exhausted", "time_exhausted", "failed"}

_FATAL = re.compile(r"unauthorized|not authenticated|invalid api key|permission denied|unsupported model|"
                    r"model_not_found|insufficient_quota|quota exceeded|usage limit reached", re.I)
_TRANSIENT = re.compile(r"(?:claude|codex)_json_not_found|\b(429|500|502|503|504|529)\b|too many requests|"
                        r"rate[_ ]limit|overload|at capacity|temporarily unavailable|service unavailable|"
                        r"bad gateway|internal server error|connection (?:reset|refused|closed)|"
                        r"stream (?:error|disconnected)|(?:codex|claude)[_ ]timeout|\[timeout\]", re.I)


# ─── Выключатель и параметры ────────────────────────────────────────────────

def investigation_enabled() -> bool:
    """Общий выключатель функции. По умолчанию выключен."""
    raw = os.environ.get("AUDIT_INVESTIGATION_ENABLED", "0").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def wall_budget_seconds() -> int:
    try:
        return max(60, int(os.environ.get("AUDIT_INVESTIGATION_WALL_SECONDS", "1800")))
    except ValueError:
        return 1800


def investigation_model() -> str:
    """Модель проверки: отдельный ключ ``investigation`` либо модель свода.

    Модель свода совпадает с режимом сайта (Claude — Sonnet, Codex — Astra),
    поэтому без отдельной настройки проверка идёт в том же режиме.
    """
    from backend.app.core import config

    explicit = (config.STAGE_MODEL_CONFIG or {}).get(STAGE_KEY)
    if explicit:
        return explicit
    return config.get_stage_model("findings_merge")


# ─── Признак «с исследовательской проверкой» в каталоге прогона ─────────────

def _write_json(path: Path, value: Any) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def _read_json(path: Path) -> Any:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def write_request_marker(output_dir: Path, *, requested: bool, requested_by: str = "launch") -> dict:
    """Записать признак в каталог прогона.

    Его переживает возобновление, которое создаёт задание без ``extra_params``
    (каталог нового прогона засевается из latest). ``request_id`` связывает
    признак с результатом: чужой результат прошлого запуска не используется.
    """
    import uuid

    marker = {"requested": bool(requested), "requested_by": requested_by,
              "requested_at": time.time(), "request_id": uuid.uuid4().hex}
    _write_json(Path(output_dir) / REQUEST_FILENAME, marker)
    return marker


def read_request_marker(output_dir: Path) -> Optional[dict]:
    data = _read_json(Path(output_dir) / REQUEST_FILENAME)
    return data if isinstance(data, dict) else None


def is_requested(output_dir: Path) -> bool:
    marker = read_request_marker(output_dir)
    return bool(marker and marker.get("requested") is True)


def load_result(output_dir: Path) -> Optional[dict]:
    data = _read_json(Path(output_dir) / INVESTIGATION_FILENAME)
    return data if isinstance(data, dict) else None


def usable_candidates(result: Optional[dict]) -> list[dict]:
    """Кандидаты, которые идут в свод: при любом итоговом состоянии,
    включая исчерпание шагов/времени и сбой после части шагов."""
    if not result or result.get("status") not in FINAL_STATUSES:
        return []
    return [f for f in result.get("findings") or [] if isinstance(f, dict)]


# ─── Вызов модели ───────────────────────────────────────────────────────────

ModelCall = Callable[..., Awaitable[Any]]


async def _default_call(messages, *, model, timeout, stage, project_id, image_paths, reasoning_effort):
    from backend.app.core.config import is_codex_model

    if is_codex_model(model):
        from backend.app.services.llm import codex_runner
        return await codex_runner.run_codex_json_messages(
            messages, model=model, timeout=timeout, stage=stage, project_id=project_id,
            image_paths=image_paths, reasoning_effort=reasoning_effort, allowed_tools="")
    from backend.app.services.llm import claude_json_runner
    return await claude_json_runner.run_claude_json_messages(
        messages, model=model, timeout=timeout, stage=stage, project_id=project_id,
        image_paths=image_paths, reasoning_effort=reasoning_effort, allowed_tools="")


def transient_reason(result: Any) -> str:
    if not getattr(result, "is_error", False):
        return ""
    text = f"{getattr(result, 'error_message', '') or ''}\n{getattr(result, 'text', '') or ''}"
    if _FATAL.search(text):
        return ""
    match = _TRANSIENT.search(text)
    return match.group(0).lower() if match else ""


async def call_with_retry(call: ModelCall, messages, *, sleep=asyncio.sleep,
                          stop_requested: Callable[[], bool] = lambda: False, **kwargs):
    """Повтор того же запроса при временном сбое: не более MAX_ATTEMPTS попыток."""
    attempts = 0
    while True:
        attempts += 1
        result = await call(messages, **kwargs)
        reason = transient_reason(result)
        if not reason or attempts >= MAX_ATTEMPTS or stop_requested():
            return result, attempts
        logger.warning("investigation: %s, повтор %d/%d", reason, attempts + 1, MAX_ATTEMPTS)
        await sleep(RETRY_DELAY_S)


# ─── Цикл ───────────────────────────────────────────────────────────────────

@dataclass
class InvestigationRun:
    project_id: str
    source_dir: Path            # папка версии (источники — штатным резолвером)
    output_dir: Path            # каталог прогона
    project_label: str
    model: str
    request_id: Optional[str] = None
    document_code: Optional[str] = None
    log: Callable[..., Awaitable[None]] = None
    record_usage: Callable[..., None] = None
    check_pause: Callable[[], Awaitable[bool]] = None
    call: ModelCall = field(default=_default_call)
    clock: Callable[[], float] = field(default=time.monotonic)
    sleep: Callable[[float], Awaitable[None]] = field(default=asyncio.sleep)


async def _noop_log(*_a, **_k):
    return None


async def run_investigation_loop(run: InvestigationRun) -> dict:
    """Выполнить цикл и записать ``02b_investigation.json``. Не бросает исключений
    (кроме отмены задания): итог всегда записан, статус в поле ``status``."""
    log = run.log or _noop_log
    out = Path(run.output_dir)
    path = out / INVESTIGATION_FILENAME
    trace = out / TRACE_FILENAME
    started_wall = time.time()
    started = run.clock()
    budget = wall_budget_seconds()
    state: dict[str, Any] = {
        "stage": STAGE_KEY, "status": "running", "model": run.model, "request_id": run.request_id,
        "prompt_sha256": PROMPT_SHA256, "max_steps": MAX_STEPS, "wall_budget_s": budget,
        "started_at": started_wall, "steps": 0, "usage": [], "findings": [], "operations": [],
        "rejected_candidate_records": [], "error": None,
    }
    try:
        sources = resolve_sources(run.source_dir, run.document_code)
        corpus = await asyncio.to_thread(Corpus, sources, out / IMAGES_DIRNAME)
        state["source_sha256"] = await asyncio.to_thread(corpus.source_hashes)
        state["source_files"] = {k: str(v) for k, v in sources.items()}
    except Exception as exc:  # noqa: BLE001 — нет источника: проверка не состоялась
        state.update(status="failed", error=f"source: {type(exc).__name__}: {exc}",
                     elapsed_s=0.0, finished_at=time.time())
        _write_json(path, state)
        return state
    if trace.exists():
        trace.unlink()
    _write_json(path, state)

    messages: list[dict] = [
        {"role": "system", "content": PROMPT},
        {"role": "user", "content": json.dumps({"project": run.project_label,
                                                "catalogue": corpus.catalogue()}, ensure_ascii=False)},
    ]
    images: list[str] = []
    candidates: dict[str, dict] = {}

    def over_time() -> bool:
        return run.clock() - started >= budget

    try:
        for step in range(MAX_STEPS):
            if run.check_pause is not None and not await run.check_pause():
                state["status"] = "cancelled"
                break
            if over_time():
                state["status"] = "time_exhausted"
                break
            messages.append({"role": "user", "content": f"Ход {step+1}/24. Сохрани текущие кандидаты и "
                                                        "перечисли непроверенное, если бюджет заканчивается."})
            result, attempts = await call_with_retry(
                run.call, messages, sleep=run.sleep, stop_requested=over_time,
                model=run.model, timeout=REQUEST_TIMEOUT_S, stage=STAGE_KEY, project_id=run.project_id,
                image_paths=images, reasoning_effort=REASONING_EFFORT)
            if run.record_usage is not None:
                try:
                    run.record_usage(result, STAGE_KEY)
                except Exception:  # noqa: BLE001 — учёт расхода не должен рвать цикл
                    logger.exception("investigation: учёт расхода")
            state["usage"].append({"step": step + 1, "attempts": attempts,
                                   **{k: getattr(result, k, None) for k in
                                      ("model", "input_tokens", "output_tokens", "duration_ms", "cost_usd")}})
            if getattr(result, "is_error", False):
                raise RuntimeError((getattr(result, "error_message", None)
                                    or str(getattr(result, "text", ""))[:500]) or "model error")
            data = getattr(result, "json_data", None)
            if not isinstance(data, dict):
                raise ValueError("Expected JSON object")
            messages.append({"role": "assistant", "content": json.dumps(data, ensure_ascii=False)})
            feedback: list[dict] = []
            images = []
            for finding in data.get("findings", []) or []:
                try:
                    corpus.validate_findings([finding])
                    if finding["id"] in candidates and candidates[finding["id"]]["claim"] != finding["claim"]:
                        raise ValueError("ID reused for different claim")
                    candidates[finding["id"]] = finding
                except (ValueError, KeyError, TypeError, AttributeError) as e:
                    feedback.append({"finding": finding, "error": str(e)})
                    state["rejected_candidate_records"].append({"finding": finding, "reason": str(e)})
            for operation in data.get("operations", []) or []:
                if not isinstance(operation, dict):
                    continue
                refs = operation.get("source_ids") or []
                if operation.get("status") == "performed" and (
                        not refs or any(r not in corpus.seen | corpus.viewed for r in refs)):
                    operation = {**operation, "status": "not_checked", "validation_error": "unread evidence"}
                state["operations"].append(operation)
            actions = data.get("actions", [])
            if not isinstance(actions, list) or len(actions) > 6:
                raise ValueError("At most six actions")
            for action in actions:
                try:
                    # Рендер страницы PDF (до 36 Мпикс) — в поток: event loop бэкенда
                    # не должен блокироваться (вотчдог, инциденты 03.07).
                    if isinstance(action, dict) and action.get("tool") == "image":
                        evidence, attached = await asyncio.to_thread(corpus.execute, action)
                    else:
                        evidence, attached = corpus.execute(action)
                    images.extend(attached)
                except (ValueError, KeyError, TypeError, ArithmeticError, AttributeError) as e:
                    evidence = {"error": str(e)}
                feedback.append({"action": action, "result": evidence})
            messages.append({"role": "user", "content": json.dumps(feedback, ensure_ascii=False)})
            with trace.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"step": step + 1, "response": data, "feedback": feedback},
                                    ensure_ascii=False) + "\n")
            state.update(steps=step + 1, findings=list(candidates.values()),
                         elapsed_s=run.clock() - started)
            _write_json(path, state)
            await log(f"Исследовательская проверка: шаг {step+1}/{MAX_STEPS}, кандидатов {len(candidates)}")
            if data.get("done") is True and not actions:
                state["status"] = "completed"
                break
        else:
            state["status"] = "steps_exhausted"
    except asyncio.CancelledError:
        state.update(status="cancelled", findings=list(candidates.values()))
        _write_json(path, {**state, "elapsed_s": run.clock() - started, "finished_at": time.time()})
        raise
    except Exception as exc:  # noqa: BLE001 — fail-soft, кандидаты сохраняются
        state["status"] = "failed"
        state["error"] = f"{type(exc).__name__}: {exc}"
        logger.warning("investigation %s: %s", run.project_id, state["error"])
    state.update(findings=list(candidates.values()), elapsed_s=run.clock() - started,
                 finished_at=time.time())
    _write_json(path, state)
    return state


# ─── Вызов из конвейера ─────────────────────────────────────────────────────

def reusable_result(output_dir: Path) -> Optional[dict]:
    """Готовый результат этого же запуска (для возобновления без новых обращений)."""
    marker = read_request_marker(output_dir)
    result = load_result(output_dir)
    if not marker or not result:
        return None
    if result.get("status") not in FINAL_STATUSES:
        return None
    if not marker.get("request_id") or result.get("request_id") != marker.get("request_id"):
        return None
    return result


async def run_investigation_stage(ctx, *, call: Optional[ModelCall] = None) -> dict:
    """Этап конвейера. Ничего не делает при выключенном выключателе или без галочки.

    Возвращает итог (``status``: disabled / not_requested / reused / одно из
    итоговых состояний цикла). Исключение пробрасывается только при отмене.
    """
    output_dir = Path(ctx.output_dir)
    if not investigation_enabled():
        return {"status": "disabled"}
    if not is_requested(output_dir):
        ctx.update_pipeline_log(STAGE_KEY, "skipped", message="не запрашивалась")
        return {"status": "not_requested"}
    reused = reusable_result(output_dir)
    if reused is not None:
        await ctx.log(f"Исследовательская проверка: использован готовый результат "
                      f"({len(reused.get('findings') or [])} кандидатов), повторных обращений нет")
        ctx.update_pipeline_log(STAGE_KEY, "done" if reused.get("status") != "failed" or reused.get("findings")
                                else "error", message="результат прошлого запуска")
        return {**reused, "reused": True}
    model = investigation_model()
    marker = read_request_marker(output_dir) or {}
    ctx.update_pipeline_log(STAGE_KEY, "running")
    await ctx.log(f"═══ Исследовательская проверка ({model}) ═══")
    project_info = ctx.project_info or {}
    label = str(project_info.get("project_id") or project_info.get("name") or ctx.project_id)
    run = InvestigationRun(
        project_id=ctx.project_id, source_dir=Path(ctx.project_dir), output_dir=output_dir,
        project_label=label, model=model, request_id=marker.get("request_id"),
        document_code=project_info.get("document_code") or project_info.get("project_id"), log=ctx.log,
        record_usage=getattr(ctx, "record_cli_usage", None), check_pause=getattr(ctx, "check_pause", None),
        **({"call": call} if call is not None else {}))
    state = await run_investigation_loop(run)
    found = len(state.get("findings") or [])
    if state["status"] == "cancelled":
        ctx.update_pipeline_log(STAGE_KEY, "error", error="отменена")
    elif state["status"] == "failed" and not found:
        ctx.update_pipeline_log(STAGE_KEY, "error", error=f"не состоялась: {state.get('error')}")
        await ctx.log(f"Исследовательская проверка не состоялась ({state.get('error')}); "
                      "аудит продолжается без неё", "warn")
    else:
        ctx.update_pipeline_log(STAGE_KEY, "done", message=f"кандидатов {found}")
        await ctx.log(f"Исследовательская проверка: {state['status']}, шагов {state.get('steps')}, "
                      f"кандидатов {found}")
    return state
