"""Оформление кандидатов исследовательской проверки и вливание в свод.

Выполняется внутри этапа свода, после штатных объединения и перенумерации:
основные замечания F-001…F-N к этому моменту окончательны и не меняются.

Один запрос к модели получает кандидатов и готовый основной список и для
каждого кандидата решает:

* ``duplicate``   — то же самое по существу: в список не идёт, в
  ``02b_investigation.json`` записывается, какое замечание его покрывает;
* ``supplements`` — то же замечание, но с новыми фактами: отдельной строкой с
  пометкой «дополняет замечание F-…» (решение Андрея Ивановича 30.11.2026);
* ``new``         — нового нет в списке: оформляется как обычное замечание.

При сомнении кандидат сохраняется. Лист, страница и блоки ставятся
детерминированно из метаданных блоков, номера норм модель не придумывает.
Вливание — штатным ``combine_findings_with_targeted`` с
``source_stage = "investigation"``.
"""
from __future__ import annotations

import json
import logging
from pathlib import Path
import time
from typing import Any, Awaitable, Callable, Optional

from .runner import (
    INVESTIGATION_FILENAME, REQUEST_TIMEOUT_S, STAGE_KEY, _read_json, _write_json,
    call_with_retry, reusable_result, usable_candidates,
)

logger = logging.getLogger(__name__)

FORMALIZE_STAGE = "investigation_formalize"
SEVERITIES = ("КРИТИЧЕСКОЕ", "ЭКОНОМИЧЕСКОЕ", "ЭКСПЛУАТАЦИОННОЕ", "РЕКОМЕНДАТЕЛЬНОЕ", "ПРОВЕРИТЬ ПО СМЕЖНЫМ")
RELATIONS = ("duplicate", "supplements", "new")

FORMALIZE_PROMPT = """Ты эксперт по проверке рабочей документации. Тебе даны:
1) MAIN — готовый основной список замечаний аудита (id, суть, описание, лист);
2) CANDIDATES — кандидаты независимой исследовательской проверки того же документа
   (claim — тезис, evidence — найденные значения и листы, status — candidate или question).

Для КАЖДОГО кандидата реши его отношение к основному списку:
- "duplicate": в MAIN уже есть замечание о ТОМ ЖЕ объекте и ТОМ ЖЕ расхождении, и кандидат
  не добавляет существенных фактов. Укажи target_id — id этого замечания.
- "supplements": в MAIN есть замечание о том же расхождении, но кандидат добавляет СУЩЕСТВЕННЫЙ
  новый факт, которого в этом замечании MAIN нет: другой объект, позицию, систему или лист
  либо другие числовые значения. Перечисли эти факты в new_facts, укажи target_id и оформи
  замечание только о них. Пересказ, вопрос-уточнение, пояснение или толкование тех же
  значений — это "duplicate", а не "supplements".
- "new": в MAIN такого замечания нет. Оформи замечание.
Если сомневаешься между "duplicate" и "new" — выбирай "new".
Похожая тема или тот же раздел ещё не означают тот же объект и то же расхождение.

Оформление (для "supplements" и "new"):
- severity — одна из: КРИТИЧЕСКОЕ (нельзя строить, нарушение обязательных требований),
  ЭКОНОМИЧЕСКОЕ (деньги, объёмы, пересортица), ЭКСПЛУАТАЦИОННОЕ (проблемы при эксплуатации),
  РЕКОМЕНДАТЕЛЬНОЕ (опечатки, мелкие несоответствия), ПРОВЕРИТЬ ПО СМЕЖНЫМ (нужны данные
  других разделов);
- category — короткий код темы латиницей (например documentation, materials, quantities);
- problem — суть в одном предложении; description — подробности с конкретными значениями
  и листами из evidence; solution — что исправить; risk — последствия;
- для status=question сформулируй замечание как запрос уточнения у проектировщика;
- norm — только если норма прямо названа в evidence; иначе пустая строка. Номера пунктов
  норм не придумывай.
Пиши по-русски, без внутренних идентификаторов блоков в тексте. Не добавляй фактов,
которых нет в кандидате. Ответ — JSON по схеме, по одному решению на каждого кандидата."""

FORMALIZE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["decisions"],
    "properties": {"decisions": {"type": "array", "items": {
        "type": "object", "additionalProperties": False,
        "required": ["candidate_id", "relation", "target_id", "new_facts", "severity", "category",
                     "problem", "description", "solution", "risk", "norm"],
        "properties": {
            "candidate_id": {"type": "string"},
            "relation": {"type": "string", "enum": list(RELATIONS)},
            "target_id": {"type": ["string", "null"]},
            "new_facts": {"type": "string"},
            "severity": {"type": "string", "enum": list(SEVERITIES)},
            "category": {"type": "string"},
            "problem": {"type": "string"},
            "description": {"type": "string"},
            "solution": {"type": "string"},
            "risk": {"type": "string"},
            "norm": {"type": "string"},
        },
    }}},
}


def _main_digest(findings: list[dict]) -> list[dict]:
    rows = []
    for f in findings:
        if not isinstance(f, dict):
            continue
        rows.append({"id": f.get("id"), "severity": f.get("severity"),
                     "problem": str(f.get("problem") or "")[:400],
                     "description": str(f.get("description") or "")[:700],
                     "sheet": f.get("sheet"), "page": f.get("page")})
    return rows


def _sheet_by_page(output_dir: Path) -> dict[int, str]:
    graph = _read_json(Path(output_dir) / "document_graph.json")
    mapping: dict[int, str] = {}
    for page in (graph or {}).get("pages", []) if isinstance(graph, dict) else []:
        try:
            number = int(page.get("page"))
        except (TypeError, ValueError):
            continue
        sheet = page.get("sheet_no_normalized") or page.get("sheet_no")
        if sheet not in (None, ""):
            mapping[number] = f"Лист {sheet}"
    return mapping


def _block_meta(version_dir: Path, document_code: Optional[str] = None) -> dict[str, dict]:
    from .corpus import resolve_sources

    try:
        data = _read_json(resolve_sources(Path(version_dir), document_code)["blocks.json"])
    except FileNotFoundError:
        data = None
    blocks = (data or {}).get("blocks", []) if isinstance(data, dict) else []
    return {b["block_id"]: b for b in blocks if isinstance(b, dict) and b.get("block_id")}


def _ground(candidate: dict, meta: dict[str, dict], sheets: dict[int, str]) -> Optional[dict]:
    """Лист, страница и ссылки на блоки — только из метаданных документа."""
    block_ids = [b for b in candidate.get("source_ids") or [] if b in meta]
    if not block_ids:
        return None
    evidence, pages = [], []
    for bid in block_ids:
        m = meta[bid]
        try:
            page = int(m.get("page_index")) + 1
        except (TypeError, ValueError):
            try:
                page = int(str(m.get("page_label")).strip())
            except (TypeError, ValueError):
                continue
        pages.append(page)
        evidence.append({"type": "image" if m.get("block_type") == "image" else "text",
                         "block_id": bid, "page": page})
    if not evidence:
        return None
    unique_pages = sorted(set(pages))
    sheet_values = []
    for p in unique_pages:
        if p in sheets and sheets[p] not in sheet_values:
            sheet_values.append(sheets[p])
    return {"related_block_ids": block_ids, "source_block_ids": list(block_ids), "evidence": evidence,
            "page": unique_pages[0] if len(unique_pages) == 1 else unique_pages,
            "sheet": ", ".join(sheet_values) if sheet_values else None}


def build_findings(decisions: list[dict], candidates: list[dict], main_ids: set[str],
                   meta: dict[str, dict], sheets: dict[int, str]) -> tuple[list[dict], list[dict]]:
    """Решения модели → замечания для вливания и протокол по каждому кандидату."""
    by_id = {c.get("id"): c for c in candidates}
    decided: dict[str, dict] = {}
    for d in decisions:
        if isinstance(d, dict) and d.get("candidate_id") in by_id and d["candidate_id"] not in decided:
            decided[d["candidate_id"]] = d
    findings, ledger = [], []
    for cid, cand in by_id.items():
        d = decided.get(cid)
        if d is None:
            # Модель пропустила кандидата (обрезанный ответ, другой вид id) —
            # при сомнении сохраняем: оформление из тезиса и доказательства.
            d = {"relation": "new", "severity": "ПРОВЕРИТЬ ПО СМЕЖНЫМ", "category": "documentation",
                 "problem": cand.get("claim"), "description": cand.get("evidence"), "solution": "",
                 "risk": "", "norm": "", "_unformalized": True}
        relation = d.get("relation")
        target = d.get("target_id") if d.get("target_id") in main_ids else None
        if relation == "supplements" and target and not str(d.get("new_facts") or "").strip():
            # «Дополняет» без названных новых фактов — повтор существующего замечания.
            relation = "duplicate"
        if relation == "duplicate" and target:
            ledger.append({"candidate_id": cid, "outcome": "covered_by", "target_id": target})
            continue
        if relation == "duplicate":
            # Повтор без существующей цели — сомнение: сохраняем как новое.
            relation = "new"
        grounding = _ground(cand, meta, sheets)
        if grounding is None:
            ledger.append({"candidate_id": cid, "outcome": "dropped_no_block_refs"})
            continue
        if relation == "supplements" and not target:
            relation = "new"
        severity = d.get("severity") if d.get("severity") in SEVERITIES else "ПРОВЕРИТЬ ПО СМЕЖНЫМ"
        description = str(d.get("description") or "").strip() or str(cand.get("evidence") or "")
        if relation == "supplements":
            description = f"Дополняет замечание {target}. {description}"
        finding = {
            "id": cid,
            "severity": severity,
            "category": str(d.get("category") or "documentation"),
            "problem": str(d.get("problem") or cand.get("claim") or "").strip(),
            "description": description,
            "solution": str(d.get("solution") or "").strip(),
            "risk": str(d.get("risk") or "").strip(),
            "norm": str(d.get("norm") or "").strip(),
            **grounding,
            "source_stage": STAGE_KEY,
            "investigation": {"candidate_id": cid, "relation": relation,
                              "candidate_status": cand.get("status"),
                              "claim": cand.get("claim"), "evidence": cand.get("evidence")},
        }
        if relation == "supplements":
            finding["supplements_finding_id"] = target
            finding["investigation"]["new_facts"] = str(d.get("new_facts") or "").strip()
        if d.get("_unformalized"):
            finding["investigation"]["formalized"] = False
        findings.append(finding)
        ledger.append({"candidate_id": cid, "outcome": relation if not d.get("_unformalized") else "new_unformalized",
                       **({"target_id": target} if target else {})})
    return findings, ledger


async def formalize_and_merge(
    output_dir: Path,
    version_dir: Path,
    *,
    project_id: str,
    document_code: Optional[str] = None,
    model: str,
    log: Optional[Callable[..., Awaitable[None]]] = None,
    record_usage: Optional[Callable[..., None]] = None,
    call=None,
) -> dict:
    """Влить кандидатов в 03_findings.json. Fail-soft: при сбое основной список
    остаётся как есть. Возвращает отчёт (он же пишется в 02b_investigation.json)."""
    output_dir = Path(output_dir)
    result = reusable_result(output_dir)
    candidates = usable_candidates(result)
    report: dict[str, Any] = {"status": "skipped", "candidates": len(candidates), "added": 0}
    if result is None:
        return report
    if not candidates:
        report["status"] = "investigation_failed" if result.get("status") == "failed" else "no_candidates"
        return _store_report(output_dir, result, report)

    findings_path = output_dir / "03_findings.json"
    base = _read_json(findings_path)
    if not isinstance(base, dict) or not isinstance(base.get("findings"), list):
        report.update(status="failed", error="03_findings.json unreadable")
        return _store_report(output_dir, result, report)
    main = [f for f in base["findings"] if isinstance(f, dict)]
    main_ids = {str(f.get("id")) for f in main}

    payload = json.dumps({"MAIN": _main_digest(main),
                          "CANDIDATES": [{k: c.get(k) for k in ("id", "claim", "evidence", "status")}
                                         for c in candidates]}, ensure_ascii=False)
    messages = [{"role": "system", "content": FORMALIZE_PROMPT}, {"role": "user", "content": payload}]
    started = time.monotonic()

    try:
        llm, attempts = await call_with_retry(
            call or _formalize_default, messages, model=model, timeout=REQUEST_TIMEOUT_S, stage=FORMALIZE_STAGE,
            project_id=project_id, image_paths=[], reasoning_effort="medium", output_schema=FORMALIZE_SCHEMA)
        if record_usage is not None:
            try:
                record_usage(llm, FORMALIZE_STAGE)
            except Exception:  # noqa: BLE001
                logger.exception("investigation formalize usage")
        report["usage"] = {k: getattr(llm, k, None) for k in ("model", "input_tokens", "output_tokens", "duration_ms")}
        report["attempts"] = attempts
        if getattr(llm, "is_error", False):
            raise RuntimeError(getattr(llm, "error_message", None) or "formalize error")
        data = getattr(llm, "json_data", None)
        if not isinstance(data, dict) or not isinstance(data.get("decisions"), list):
            raise ValueError("formalize: expected {decisions: [...]}")
        new_findings, ledger = build_findings(
            data["decisions"], candidates, main_ids, _block_meta(version_dir, document_code),
            _sheet_by_page(output_dir))

        from backend.app.pipeline.stages.prepare.codex_targeted_findings import combine_findings_with_targeted
        # Новые id нельзя оставлять «F001»: combine выдаст F-номера по порядку,
        # а ссылки дополнений указывают на основные F-номера, которые не меняются.
        combined = combine_findings_with_targeted(base, [(STAGE_KEY, {"findings": new_findings})],
                                                  output_dir=output_dir)
        combined_ids = [f.get("id") for f in combined.get("findings", [])[:len(main)]]
        if combined_ids != [f.get("id") for f in main]:
            raise RuntimeError("main findings changed during merge")
        added = len(combined.get("findings", [])) - len(main)
        meta = combined.setdefault("meta", {})
        meta["investigation_added"] = added
        _write_json(findings_path, combined)
        report.update(status="done", added=added, ledger=ledger,
                      duration_s=round(time.monotonic() - started, 1))
        if log:
            await log(f"Исследовательская проверка: кандидатов {len(candidates)}, "
                      f"добавлено замечаний {added} "
                      f"(повторов основного списка {sum(1 for x in ledger if x['outcome'] == 'covered_by')})")
    except Exception as exc:  # noqa: BLE001 — основной свод уже записан
        report.update(status="failed", error=f"{type(exc).__name__}: {exc}",
                      duration_s=round(time.monotonic() - started, 1))
        if log:
            await log(f"Исследовательская проверка: оформление не состоялось ({report['error']}); "
                      "аудит продолжается без неё", "warn")
    return _store_report(output_dir, result, report)


async def _formalize_default(messages, *, model, timeout, stage, project_id, image_paths=None,
                             reasoning_effort="medium", output_schema=FORMALIZE_SCHEMA):
    from backend.app.core.config import is_codex_model

    if is_codex_model(model):
        from backend.app.services.llm import codex_runner
        return await codex_runner.run_codex_json_messages(
            messages, model=model, timeout=timeout, stage=stage, project_id=project_id,
            reasoning_effort=reasoning_effort, output_schema=output_schema, allowed_tools="")
    from backend.app.services.llm import claude_json_runner
    return await claude_json_runner.run_claude_json_messages(
        messages, model=model, timeout=timeout, stage=stage, project_id=project_id,
        reasoning_effort=reasoning_effort, output_schema=output_schema)


def _store_report(output_dir: Path, result: dict, report: dict) -> dict:
    result = dict(result)
    result["merge"] = report
    _write_json(Path(output_dir) / INVESTIGATION_FILENAME, result)
    return report


async def integrate_in_findings_merge(ctx) -> Optional[dict]:
    """Шаг этапа свода. None — функция выключена или проверка не запрашивалась."""
    from .runner import investigation_enabled, investigation_model, is_requested

    if not investigation_enabled() or not is_requested(Path(ctx.output_dir)):
        return None
    try:
        info = ctx.project_info or {}
        report = await formalize_and_merge(
            Path(ctx.output_dir), Path(ctx.project_dir), project_id=ctx.project_id,
            document_code=info.get("document_code") or info.get("project_id"),
            model=investigation_model(), log=ctx.log, record_usage=getattr(ctx, "record_cli_usage", None))
    except Exception as exc:  # noqa: BLE001 — свод уже записан, проверка не должна его сорвать
        report = {"status": "failed", "error": f"{type(exc).__name__}: {exc}"}
    status = report.get("status")
    if status == "done":
        ctx.update_pipeline_log(STAGE_KEY, "done", message=f"выполнена, добавлено {report.get('added', 0)}")
    elif status == "no_candidates":
        ctx.update_pipeline_log(STAGE_KEY, "done", message="выполнена, добавлено 0")
    elif status == "failed":
        ctx.update_pipeline_log(STAGE_KEY, "error", error=f"не состоялась: {report.get('error')}")
    return report
