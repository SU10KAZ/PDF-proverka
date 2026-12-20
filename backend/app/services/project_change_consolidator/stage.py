"""Этап «Сведение дублей» — последний этап прогона сравнения пары.

Идёт сразу за V3 в том же прогоне: под тем же замком пары и с тем же токеном
отмены («Остановить анализ» останавливает и его).  По умолчанию включён;
``PROJECTCHANGE_CONSOLIDATION_STAGE=0`` выключает. Модель берётся из исходного прогона,
без запасной модели; вызовы идут только через открытый шлюз V3.

Результат V3 этап не меняет: Консолидатор пишет свой замороженный прогон в
``production/projectchange_consolidator_shadow/``, а ход этапа — в
``production/projectchange_consolidation_stage.json`` (его видит портал через
``production/state`` → ``consolidation``).  Любой сбой этапа остаётся сбоем
этапа: прогон V3 при этом считается завершённым.  Старые сводки не храним:
после успешного прогона прежние прогоны Консолидатора пары и их разборы ИТ
удаляются; неудачный прогон ничего не удаляет.
"""
from __future__ import annotations

import json
from contextlib import ExitStack
import logging
import os
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

FLAG = "PROJECTCHANGE_CONSOLIDATION_STAGE"
MAX_CALLS_ENV = "PROJECTCHANGE_CONSOLIDATOR_MAX_CALLS"
DEFAULT_MAX_CALLS = 40
STATUS_FILE = "projectchange_consolidation_stage.json"
SCHEMA = "projectchange-consolidation-stage/1"

_LIVE: set[tuple[str, str]] = set()
_LIVE_LOCK = threading.Lock()


def enabled() -> bool:
    return os.environ.get(FLAG, "1").strip() != "0"


def max_calls() -> int:
    try:
        return max(0, int(os.environ.get(MAX_CALLS_ENV, str(DEFAULT_MAX_CALLS))))
    except ValueError:
        return DEFAULT_MAX_CALLS


def source_completed(state: Any) -> bool:
    return (isinstance(state, dict) and state.get("reason_code") == "v3_completed"
            and state.get("status") in ("COMPLETED", "REVIEW") and bool(state.get("run_id")))


def _owner() -> dict[str, Any]:
    """Процесс, который ведёт этап: по нему другой процесс отличает живой этап от прерванного."""
    from backend.app.services.stage_comparison import v3_runner

    pid = os.getpid()
    return {"pid": pid, "pid_start_time": v3_runner._proc_start_time(pid)}


def _owner_alive(status: Any) -> bool:
    """Жив ли процесс, записавший RUNNING (этап мог прийти из очереди или прогона исполнителя)."""
    if not isinstance(status, dict) or not isinstance(status.get("pid"), int):
        return False
    try:
        from backend.app.services.stage_comparison import v3_runner

        return v3_runner._process_alive({"pid": status["pid"], "pid_start_time": status.get("pid_start_time")})
    except Exception:  # noqa: BLE001 — нечитаемый /proc не роняет статус
        return False


def is_live(session_id: str, pair_id: str, *, include_runner: bool = True) -> bool:
    """Этап идёт в этом процессе или в другом (исполнитель V3, docs/v3_external_runner.md).

    Другой процесс узнаём по pid в файле статуса: сведение запускают не только
    заявки ``consolidation``, но и очередь подписки (``lane``) и прогон пары
    (``pair_run``) сразу после V3 — у них в заявке нет признака этапа.
    """
    with _LIVE_LOCK:
        if (session_id, pair_id) in _LIVE:
            return True
    if not include_runner:
        return False
    value = read_status(session_id, pair_id)
    if value and value.get("status") == "RUNNING" and _owner_alive(value):
        return True
    try:
        from backend.app.services.stage_comparison import v3_runner

        return v3_runner.find_live("consolidation", session_id=session_id, pair_id=pair_id) is not None
    except Exception:  # noqa: BLE001 — нечитаемая очередь исполнителя не роняет статус
        return False


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _path(session_id: str, pair_id: str) -> Path:
    from backend.app.services.stage_comparison import paths

    return paths.production_dir(session_id, pair_id) / STATUS_FILE


def read_status(session_id: str, pair_id: str) -> dict[str, Any] | None:
    try:
        value = json.loads(_path(session_id, pair_id).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) and value.get("schema") == SCHEMA else None


def public_status(session_id: str, pair_id: str, run_id: str | None) -> dict[str, Any] | None:
    """Ход этапа для ``production/state``; RUNNING без живого потока — прерван."""
    value = read_status(session_id, pair_id)
    if not value or not run_id or value.get("source_run_id") != run_id:
        return None
    # Очередь исполнителя читается только для RUNNING: каталог зовёт это для каждой пары.
    live = is_live(session_id, pair_id, include_runner=value.get("status") == "RUNNING")
    out = {**value, "live": live}
    if value.get("status") == "RUNNING" and not live:
        out.update(status="INTERRUPTED", message="Сведение дублей прервано перезапуском портала.")
    failures = ((value.get("stats") or {}).get("calls") or {}).get("PROVIDER_FAILED", 0)
    if value.get("status") == "COMPLETED" and failures:
        accepted = ((value.get("stats") or {}).get("calls") or {}).get("ACCEPTED", 0)
        out.update(status="PARTIAL" if accepted else "FAILED",
                   reason_code="provider_failed",
                   message=f"Ошибки модели в {failures} вызовах. Итоговое сведение дублей не завершено; исходные карточки сохранены.")
    return out


def _write(session_id: str, pair_id: str, value: dict[str, Any]) -> dict[str, Any]:
    from backend.app.services.common.atomic_json import atomic_write_json

    body = {"schema": SCHEMA, **value, "updated_at": _now()}
    try:
        atomic_write_json(_path(session_id, pair_id), body)
    except Exception:  # noqa: BLE001 — статус этапа не должен ронять прогон
        log.exception("consolidation stage status not saved for %s", pair_id)
    return body


def _drop_older(session_id: str, pair_id: str, store_root: Path, source_run_id: str,
                consolidator_run_id: str) -> None:
    """Удалить прежние сводки пары и их разборы ИТ; сбой удаления не портит новый прогон."""
    from . import it_analysis, it_analysis_llm
    from .storage import ShadowStore

    try:
        removed = ShadowStore(store_root).prune_except(source_run_id, consolidator_run_id)
        removed += it_analysis.prune_except(session_id, pair_id, source_run_id, consolidator_run_id,
                                            busy=it_analysis_llm.busy(session_id, pair_id))
        if removed:
            log.info("consolidation %s/%s: removed older runs %s", pair_id, consolidator_run_id, removed)
    except Exception:  # noqa: BLE001
        log.exception("older consolidations of %s not removed", pair_id)


def run(session_id: str, pair_id: str, v3_state: Any, *, cancel_token: Any = None,
        provider: Any = None) -> dict[str, Any] | None:
    """Свести дубли завершённого прогона V3; никогда не бросает и не меняет ``v3_state``.

    ``None`` — этап не запускался (выключен, V3 не завершён, тестовый провайдер V3).
    """
    if not enabled() or not source_completed(v3_state):
        return None
    if provider is None:
        from backend.app.services.project_change_v3 import provider as v3_provider

        if v3_provider._test_provider is not None:
            return None
    key = (session_id, pair_id)
    with _LIVE_LOCK:
        if key in _LIVE:
            return None
        _LIVE.add(key)
    run_id = str(v3_state["run_id"])
    base = {"source_run_id": run_id, "started_at": _now(), "finished_at": None, "consolidator_run_id": None,
            "model": None, "calls_total": None, "calls_done": 0, "stats": None, "reason_code": "", "message": ""}
    try:
        base.update(_owner())
    except Exception:  # noqa: BLE001 — без pid статус по-прежнему виден этому процессу
        log.exception("consolidation owner pid not recorded for %s", pair_id)

    def cancelled() -> bool:
        return bool(cancel_token is not None and getattr(cancel_token, "cancelled", False))

    def finish(status: str, reason_code: str = "", message: str = "", **extra: Any) -> dict[str, Any]:
        base.update(extra, reason_code=reason_code, message=message, finished_at=_now())
        return _write(session_id, pair_id, {**base, "status": status})

    profile_context = ExitStack()
    try:
        _write(session_id, pair_id, {**base, "status": "RUNNING", "message": "Подготовка сведения дублей"})
        if provider is None:
            try:
                from backend.app.services.project_change_v3 import source_model
                from backend.app.services.project_change_v3.contracts import use_profile
                profile = source_model.from_state(v3_state)
                from backend.app.services.project_change_v3 import mixed, contracts
                if profile.key == mixed.ECONOMY:
                    profile = contracts.MODEL_PROFILES["sol62"]
                profile_context.enter_context(use_profile(profile))
                provider = v3_provider.get_provider()
            except ValueError as exc:
                return finish("SKIPPED", "bad_provider_config", str(exc))
            from backend.app.services.project_change_v3 import provider_gate

            gate = provider_gate.check_provider_readiness()
            if not gate.get("available"):
                return finish("SKIPPED", "provider_unavailable",
                              f"Модель недоступна ({gate.get('reason')}), сведение дублей не выполнялось.")
        base["model"] = getattr(provider, "model", None)
        base["provider"] = getattr(provider, "provider", None)
        base["reasoning"] = getattr(provider, "reasoning", None)
        if cancel_token is not None and hasattr(provider, "cancel_token"):
            provider.cancel_token = cancel_token  # отмена прогона убивает CLI-сессию вызова
        from backend.app.services.project_change_v3 import run_storage
        from backend.app.services.stage_comparison import paths

        from .engine import prepare
        from .shadow import run_shadow
        from .source_view import load_completed_run
        from .storage import SHADOW_DIR_NAME, ShadowStore

        bundle = load_completed_run(session_id, pair_id, run_id)
        prepared = prepare(bundle)
        total, allowed = len(prepared.ready_calls), max_calls()
        if total > allowed:
            return finish("SKIPPED", "call_plan_exceeded",
                          f"Нужно {total} вызовов модели, разрешено {allowed} ({MAX_CALLS_ENV}).", calls_total=total)
        from backend.app.services.project_change_v3.parallel_calls import concurrency
        workers = concurrency("PROJECTCHANGE_CONSOLIDATOR_CONCURRENCY")
        base["parallelism"] = workers
        base["calls_total"] = total
        _write(session_id, pair_id, {**base, "status": "RUNNING", "message": "Модель сводит дубли изменений"})
        production = paths.production_dir(session_id, pair_id)
        store_root = production / SHADOW_DIR_NAME
        # Замок источника остаётся от прерванного этапа: живого здесь нет (проверено через _LIVE).
        ShadowStore(store_root).release(run_id)

        def on_event(kind: str, data: dict[str, Any]) -> None:
            if kind == "call":
                base["calls_done"] += 1
                _write(session_id, pair_id, {**base, "status": "RUNNING", "message": "Модель сводит дубли изменений"})

        manifest = run_shadow(bundle, provider, store_root, max_calls=allowed,
                              watch_roots=[run_storage.run_dir(session_id, pair_id, run_id),
                                           production / "current_run.json"],
                              prepared=prepared, workers=workers, reuse_previous=True,
                              should_stop=cancelled, on_event=on_event)
        done = {"consolidator_run_id": manifest.get("consolidator_run_id"), "stats": manifest.get("stats"),
                "calls_done": manifest.get("calls_made", base["calls_done"])}
        if (v3_state.get("provenance") or {}).get("stage_models") and manifest.get("usage_total"):
            from backend.app.services.project_change_v3 import mixed
            usage = mixed.usage_by_stage([dict(stage="CONSOLIDATE", model=base["model"],
                                                usage=manifest["usage_total"])])
            usage["CONSOLIDATE"]["calls"] = manifest.get("calls_sent", 0)
            done["usage_by_stage"] = usage
        if cancelled():
            return finish("CANCELLED", "cancelled", "Сведение дублей остановлено.", **done)
        if manifest.get("state") != "COMPLETED":
            return finish("FAILED", str(manifest.get("reason_code") or "validation_failed"),
                          "Результат сведения дублей не прошёл проверку.", **done)
        failures = (manifest.get("stats") or {}).get("calls", {}).get("PROVIDER_FAILED", 0)
        if failures:
            return finish("FAILED", "provider_failed",
                          f"Ошибка модели в {failures} вызовах; сведение дублей не завершено.", **done)
        _drop_older(session_id, pair_id, store_root, run_id, str(done["consolidator_run_id"]))
        return finish("COMPLETED", **done)
    except Exception as exc:  # noqa: BLE001 — сбой этапа не роняет прогон V3
        from .shadow import ShadowCancelled
        if isinstance(exc, ShadowCancelled):
            return finish("CANCELLED", "cancelled", "Сведение дублей остановлено.")
        log.exception("consolidation stage failed for %s/%s", pair_id, run_id)
        return finish("FAILED", type(exc).__name__, f"{type(exc).__name__}: {exc}"[:500])
    finally:
        profile_context.close()
        with _LIVE_LOCK:
            _LIVE.discard(key)
