"""
block_analysis/runner.py
------------------------
Stage runner и pure helper functions для этапа block_analysis.

Содержит:
  - Pure helper functions (expand_block_batches_for_single_block_mode,
    build_single_block_runtime_plan, write_single_block_runtime_plan,
    load_or_create_single_block_runtime_plan, runtime_batch_failure_entry,
    write_block_analysis_runtime_summary, attach_stage02_coverage_to_findings,
    validate_and_repair_json) — перенесены из manager.py в предыдущих pass-ах.
  - run_block_analysis_findings_only(ctx) — полный block_analysis stage runner.

Публичный API (runner):
  run_block_analysis_findings_only(ctx) -> StageResult
"""
from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from backend.app.core.config import (
    BLOCK_BATCH_MODE_FINDINGS_ONLY,
    CLAUDE_BLOCK_BATCH_CLEAN_CWD,
    CODEX_STAGE_MODEL_ID,
    STAGE01_ANTIGRAVITY_ONLY_MODEL_ID,
    STAGE01_ANTIGRAVITY_PARALLELISM,
    STAGE01_ANTIGRAVITY_TIMEOUT_S,
    STAGE01_CLAUDE_ONLY_MODEL_ID,
    STAGE01_CODEX_ONLY_MODEL_ID,
    STAGE01_CODEX_PARALLELISM,
    STAGE01_REQUIRE_COMPLETE_BLOCKS,
    STAGE02_DUAL_MODEL_ID,
    get_stage_model,
)
from backend.app.services.storage.stage_artifacts import (
    BLOCKS_ANALYSIS_FILENAME,
    BLOCKS_META_KEY,
    BLOCKS_META_KEY_LEGACY,
    resolve_existing,
)
from backend.app.pipeline.stage_result import StageResult
from backend.app.pipeline.stages.block_analysis.provider_transport import (
    PROVIDER_BLOCK_MODEL_ID,
)
from backend.app.services.common.project_service import resolve_project_dir
from backend.app.services.common import audit_scope

if TYPE_CHECKING:
    from backend.app.pipeline.context import PipelineStageContext

RUNTIME_BATCHES_FILE = "block_batches.runtime.json"


# ─── Таблица прогресса этапа 01 (моноширинный лог) ───────────────────────────
# Заголовок печатается один раз перед первой строкой блока; строки блоков
# выровнены по этим же ширинам. Колонки названы по-русски.
# (name, width, align) — align: ">" правое, "<" левое.
# «Модели» — последний столбец: у него переменная длина (2/3/4 ноги ансамбля
# + возможный детектор защит), поэтому вынесен в конец, чтобы не сдвигать
# выравнивание числовых колонок.
_STAGE01_TABLE_COLS = [
    ("№", 3, ">"),
    ("Блок", 8, "<"),
    ("Стр", 3, ">"),
    ("Время", 6, ">"),
    ("Замечания", 9, ">"),
    ("Совпадения", 10, ">"),
    ("Расширения", 10, ">"),
    ("Новые", 5, ">"),
    ("Спорные", 7, ">"),
    ("Пробелы", 7, ">"),
    ("Вход", 7, ">"),
    ("Выход", 6, ">"),
    ("Рассуждения", 11, ">"),
    ("Модели", 8, "<"),
]


def _stage01_model_name(model: str) -> str:
    """Полное читаемое имя модели-ноги для колонки «Модели»."""
    s = str(model or "").strip()
    low = s.lower()
    if "protection" in low or "determin" in low:
        return "Детектор защит"
    if "sol" in low:
        return "Codex-sol"
    if "luna" in low:
        return "Luna"
    if "terra" in low or "tera" in low:
        return "Terra"
    if low.startswith("agy/"):
        bare = s.removeprefix("agy/")
        return bare.replace("-", " ").title()
    if low.startswith("claude-"):
        return "Opus" if "opus" in low else "Sonnet" if "sonnet" in low else "Claude"
    if low.startswith("codex/") or low.startswith("codex-"):
        ver = low.split("gpt-")[-1] if "gpt-" in low else ""
        return f"Codex-{ver}" if ver else "Codex"
    if "openai" in low or "gpt" in low:
        ver = low.split("gpt-")[-1] if "gpt-" in low else ""
        return f"GPT-{ver}" if ver else "GPT"
    return s.split("/")[-1] or "?"


def _stage01_table_row(cells: list) -> str:
    """Собрать выровненную строку таблицы из значений по ширинам колонок."""
    parts = []
    for (_name, width, align), val in zip(_STAGE01_TABLE_COLS, cells):
        parts.append(f"{str(val):{align}{width}}")
    return "  " + "  ".join(parts)


def _stage01_table_header() -> str:
    """Строка заголовка + разделительная линия под ширины колонок."""
    header = _stage01_table_row([c[0] for c in _STAGE01_TABLE_COLS])
    total = sum(w for _n, w, _a in _STAGE01_TABLE_COLS) + 2 * (len(_STAGE01_TABLE_COLS) - 1)
    return header + "\n  " + "─" * total


def _stage01_models_cell(detectors_ok: list, detectors_failed: list, optional_failed: list | None = None) -> str:
    """Колонка «Модели»: кто отработал (через запятую) + упавшие через ✗
    (необязательная нога — с пометкой «необяз.»: её сбой этап не роняет)."""
    ok = ", ".join(_stage01_model_name(m) for m in (detectors_ok or [])) or "—"
    failed = detectors_failed or []
    if failed:
        ok += "  ✗" + ", ✗".join(_stage01_model_name(m) for m in failed)
    for m in optional_failed or []:
        ok += f"  ✗{_stage01_model_name(m)} (необяз.)"
    return ok


def _read_stage02_smoke_env() -> dict:
    """Прочитать legacy-named smoke-limits для Stage 01 из env.

    Если env-переменные не заданы — возвращается пустой dict, и Stage 01
    работает с production defaults (DEFAULT_PARALLELISM, без blocks_filter).

    Поддерживаемые env:
      AUDIT_STAGE02_MAX_BLOCKS        — int>0; ограничение количества блоков
                                         (используется как `blocks_filter` —
                                         берутся первые N блоков из stage02 index)
      AUDIT_STAGE02_MAX_PARALLEL_BATCHES — int>0; жёсткое ограничение
                                         параллельности (override DEFAULT_PARALLELISM)

    Невалидные значения (не-int, ≤0) игнорируются с warn.
    """
    out: dict = {}
    raw_blocks = os.environ.get("AUDIT_STAGE02_MAX_BLOCKS")
    if raw_blocks is not None and raw_blocks != "":
        try:
            n = int(raw_blocks)
            if n > 0:
                out["max_blocks"] = n
        except (TypeError, ValueError):
            pass
    raw_par = os.environ.get("AUDIT_STAGE02_MAX_PARALLEL_BATCHES")
    if raw_par is not None and raw_par != "":
        try:
            p = int(raw_par)
            if p > 0:
                out["max_parallel"] = p
        except (TypeError, ValueError):
            pass
    return out


def expand_block_batches_for_single_block_mode(batches: list[dict]) -> tuple[list[dict], bool]:
    """Перевести stage 02 в single-block режим (для всех моделей и пресетов).

    После архитектурного решения (Идея 7 в ideas.md): один image-блок = один
    LLM-запрос для ВСЕХ моделей. Раньше единственно для локальных Gemma, теперь
    унифицировано — Gemma-enrichment перенесён в stage 1 prep, stage 02 работает
    только с одиночными блоками. Это даёт:
      - меньше blast radius при битом PNG;
      - стабильнее качество (нет деградации обдумывания при батчах графики);
      - симметрию между провайдерами (Sonnet/Opus/GPT/Gemini получают один блок).

    Генератор `blocks.py batches` остаётся общим для аллокации блоков, здесь мы
    адаптируем runtime-план перед запуском CLI.
    """
    single_block_batches: list[dict] = []
    next_batch_id = 1

    for batch in batches:
        source_batch_id = batch.get("batch_id")
        for block in batch.get("blocks", []):
            block_copy = dict(block)
            page = block_copy.get("page")
            single_block_batches.append({
                "batch_id": next_batch_id,
                "blocks": [block_copy],
                "pages_included": [page] if page is not None else [],
                "block_count": 1,
                "total_size_kb": block_copy.get("size_kb", 0),
                "single_block_mode": True,
                "source_batch_id": source_batch_id,
            })
            next_batch_id += 1

    return single_block_batches, True


def build_single_block_runtime_plan(
    source_batches: list[dict],
    *,
    source: str = "expanded_from_blocks_py_batches",
) -> dict:
    """Build the persisted Stage 01 runtime plan used by progress/resume/retry."""
    batches, _ = expand_block_batches_for_single_block_mode(source_batches)
    return {
        "schema_version": 1,
        "mode": "single_block",
        "source": source,
        "total_batches": len(batches),
        "total_blocks": sum(int(b.get("block_count") or len(b.get("blocks", []))) for b in batches),
        "batches": batches,
    }


def write_single_block_runtime_plan(
    output_dir: Path,
    source_batches: list[dict],
    *,
    source: str = "expanded_from_blocks_py_batches",
) -> dict:
    """Build and persist Stage 01 runtime plan to disk."""
    plan = build_single_block_runtime_plan(source_batches, source=source)
    (output_dir / RUNTIME_BATCHES_FILE).write_text(
        json.dumps(plan, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return plan


def load_or_create_single_block_runtime_plan(
    output_dir: Path,
    source_batches: list[dict],
    *,
    force_rebuild: bool = False,
) -> dict:
    """Load existing Stage 01 runtime plan or build a fresh one."""
    runtime_path = output_dir / RUNTIME_BATCHES_FILE
    if runtime_path.exists() and not force_rebuild:
        try:
            plan = json.loads(runtime_path.read_text(encoding="utf-8"))
            if (
                plan.get("schema_version") == 1
                and plan.get("mode") == "single_block"
                and isinstance(plan.get("batches"), list)
            ):
                return plan
        except (json.JSONDecodeError, OSError):
            pass
    return write_single_block_runtime_plan(output_dir, source_batches)


def runtime_batch_failure_entry(batch: dict, error: str, *, reason: str) -> dict:
    """Build a failure entry dict for a single-block batch."""
    block = (batch.get("blocks") or [{}])[0]
    return {
        "batch_id": batch.get("batch_id"),
        "block_id": block.get("block_id"),
        "page": block.get("page"),
        "reason": reason,
        "error": error,
    }


def write_block_analysis_runtime_summary(
    output_dir: Path,
    runtime_plan: dict,
    *,
    failed_batches: list[dict],
    completed_batches: int,
) -> dict:
    """Write block_analysis_summary.json to output_dir and return the summary dict."""
    total = int(runtime_plan.get("total_batches") or len(runtime_plan.get("batches", [])))
    summary = {
        "schema_version": 1,
        "stage": "block_analysis",
        "mode": runtime_plan.get("mode", "single_block"),
        "runtime_plan_path": str(output_dir / RUNTIME_BATCHES_FILE),
        "total_batches": total,
        "completed_batches": int(completed_batches),
        "failed_batches_count": len(failed_batches),
        "failed_batches": failed_batches,
        "created_at": datetime.now().isoformat(),
    }
    (output_dir / "block_analysis_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return summary


def attach_stage02_coverage_to_findings(
    project_id: str, output_dir: Path | None = None
) -> dict:
    """Attach deterministic Stage 01 coverage warnings to final findings.

    output_dir: явная папка артефактов (run dir стадии) — обязательна при
    вызове из живого прогона v2-primary, иначе резолв уйдёт в latest (не ту
    копию, которую пишет стадия) и правки затрутся promote'ом run→latest.
    Без параметра — прежний резолв (AUDIT_OUTPUT_DIR / bind_version()) для
    внешних вызовов.
    """
    if output_dir is None:
        env_output_dir = audit_scope.get_output_dir()
        if env_output_dir:
            output_dir = Path(env_output_dir)
        else:
            from backend.app.services.common import version_service
            try:
                output_dir = version_service.resolve_version_output_dir(project_id)
            except (version_service.VersionNotFoundError, FileNotFoundError):
                output_dir = resolve_project_dir(project_id) / "_output"
    findings_path = output_dir / "03_findings.json"
    blocks_path = resolve_existing(output_dir, BLOCKS_ANALYSIS_FILENAME)
    gemma_summary_path = output_dir / "gemma_enrichment_summary.json"
    block_summary_path = output_dir / "block_analysis_summary.json"

    if not findings_path.exists():
        return {}

    def _load(path: Path) -> dict:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except (json.JSONDecodeError, OSError):
            return {}

    def _dedupe(items: list[dict], *, by_block_only: bool = False) -> list[dict]:
        seen: set[tuple[str, str]] = set()
        out: list[dict] = []
        for item in items:
            bid = str(item.get("block_id") or "")
            reason = str(item.get("reason") or item.get("coverage_status") or "")
            key = (bid, "" if by_block_only else reason)
            if not bid or key in seen:
                continue
            seen.add(key)
            out.append(item)
        return out

    findings_data = _load(findings_path)
    if not findings_data:
        return {}

    data02 = _load(blocks_path)
    meta02 = data02.get(BLOCKS_META_KEY) or data02.get(BLOCKS_META_KEY_LEGACY) or data02.get("meta") or {}
    block_analyses = data02.get("block_analyses") or []

    gemma_summary = _load(gemma_summary_path)
    gemma_uncovered = list(gemma_summary.get("uncovered_blocks") or [])
    if not gemma_uncovered:
        gemma_uncovered = [
            {"block_id": bid, "page": None, "reason": "gemma_enrichment_failed"}
            for bid in gemma_summary.get("uncovered_block_ids") or []
        ]
    gemma_uncovered.extend(meta02.get("uncovered_blocks") or [])
    stage02_crop_missing = list(meta02.get("stage02_crop_missing_blocks") or [])
    base_gemma_coverage = meta02.get("base_gemma_coverage") or {}
    high_detail_candidates = int(meta02.get("high_detail_candidates") or 0)
    high_detail_successful = int(meta02.get("high_detail_successful") or 0)
    high_detail_skipped_large = int(meta02.get("high_detail_skipped_large") or 0)
    base_only_blocks = [
        item if isinstance(item, dict) else {"block_id": str(item)}
        for item in (meta02.get("blocks_analyzed_only_with_100_dpi_base") or [])
    ]
    upgraded_blocks = [
        item if isinstance(item, dict) else {"block_id": str(item)}
        for item in (meta02.get("blocks_upgraded_to_300") or [])
    ]

    single_block_failed = list(meta02.get("failed_blocks") or [])
    block_summary = _load(block_summary_path)
    single_block_failed.extend(block_summary.get("failed_batches") or [])

    excluded = []
    for ba in block_analyses:
        status = ba.get("coverage_status")
        if status in {"missing_gemma_enrichment", "single_block_analysis_failed", "cancelled"}:
            excluded.append({
                "block_id": ba.get("block_id"),
                "page": ba.get("page"),
                "sheet": ba.get("sheet"),
                "reason": status,
                "details": ba.get("unreadable_details") or ba.get("_error"),
            })
    excluded.extend([
        {
            "block_id": b.get("block_id"),
            "page": b.get("page"),
            "reason": b.get("reason") or "missing_stage02_crop",
            "details": b.get("error") or "Context index contains this block, but Stage 01 100 DPI crop is missing",
        }
        for b in stage02_crop_missing
    ])
    excluded.extend([
        {
            "block_id": b.get("block_id"),
            "page": b.get("page"),
            "reason": b.get("reason") or "gemma_enrichment_failed",
            "details": b.get("error"),
        }
        for b in gemma_uncovered
    ])
    excluded.extend([
        {
            "block_id": b.get("block_id"),
            "page": b.get("page"),
            "reason": b.get("reason") or "single_block_analysis_failed",
            "details": b.get("error"),
        }
        for b in single_block_failed
    ])

    gemma_uncovered = _dedupe(gemma_uncovered)
    single_block_failed = _dedupe(single_block_failed)
    excluded = _dedupe(excluded, by_block_only=True)

    coverage = {
        "schema_version": 1,
        "summary": {
            "gemma_uncovered_count": len(gemma_uncovered),
            "single_block_failed_count": len(single_block_failed),
            "stage02_crop_missing_count": len(stage02_crop_missing),
            "excluded_from_full_analysis_count": len(excluded),
            "base_gemma_covered_count": int(base_gemma_coverage.get("blocks_ok") or 0),
            "base_gemma_total_count": int(base_gemma_coverage.get("blocks_total") or 0),
            "high_detail_candidates": high_detail_candidates,
            "high_detail_successful": high_detail_successful,
            "high_detail_skipped_large": high_detail_skipped_large,
            "base_only_blocks_count": len(base_only_blocks),
            "upgraded_to_300_count": len(upgraded_blocks),
        },
        "gemma_uncovered_blocks": gemma_uncovered,
        "single_block_failed_blocks": single_block_failed,
        "stage02_crop_missing_blocks": stage02_crop_missing,
        "blocks_analyzed_only_with_100_dpi_base": base_only_blocks,
        "blocks_upgraded_to_300": upgraded_blocks,
        "excluded_blocks_from_full_analysis": excluded,
        "sections": [
            {
                "title": "Блоки без подготовленного контекста",
                "blocks": gemma_uncovered,
            },
            {
                "title": "Ошибки single-block анализа",
                "blocks": single_block_failed,
            },
            {
                "title": "Блоки, исключённые из полноценного анализа",
                "blocks": excluded,
            },
            {
                "title": "Блоки, оставшиеся на base 100 DPI",
                "blocks": base_only_blocks,
            },
            {
                "title": "Блоки, upgraded до 300 DPI",
                "blocks": upgraded_blocks,
            },
        ],
    }

    meta = findings_data.setdefault("meta", {})
    meta["analysis_coverage"] = coverage
    findings_data["analysis_coverage"] = coverage
    findings_path.write_text(
        json.dumps(findings_data, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return coverage


def validate_and_repair_json(file_path: Path) -> tuple[bool, str]:
    """
    Проверить JSON-файл и попытаться починить, если невалиден.

    Типичная проблема: LLM пишет неэкранированные кавычки внутри строк,
    например: "раздел ТХ.А "Технологические решения"" вместо
              "раздел ТХ.А \"Технологические решения\""

    Returns:
        (is_valid, message) — True если файл валиден (или починен).
    """
    import re

    if not file_path.exists():
        return False, "Файл не существует"

    raw = file_path.read_text(encoding="utf-8")

    # 1. Пробуем валидный JSON
    try:
        json.loads(raw)
        return True, "OK"
    except json.JSONDecodeError:
        pass

    # 2. Бэкап перед ремонтом
    backup_path = file_path.with_suffix(".json.broken")
    backup_path.write_text(raw, encoding="utf-8")

    # 3. Ремонт: заменяем неэкранированные " внутри строковых значений
    # Стратегия: ищем паттерны ": "...внутренние "кавычки"..." и экранируем
    def _fix_inner_quotes(text: str) -> str:
        """Экранировать неэкранированные кавычки внутри JSON-строк."""
        result = []
        i = 0
        in_string = False
        escape_next = False

        while i < len(text):
            ch = text[i]

            if escape_next:
                result.append(ch)
                escape_next = False
                i += 1
                continue

            if ch == '\\' and in_string:
                result.append(ch)
                escape_next = True
                i += 1
                continue

            if ch == '"':
                if not in_string:
                    in_string = True
                    result.append(ch)
                else:
                    # Это " внутри строки — конец строки или внутренняя кавычка?
                    # Смотрим что после: если , ] } : или пробел+один из них — конец строки
                    rest = text[i + 1:].lstrip()
                    if not rest or rest[0] in (',', ']', '}', ':'):
                        in_string = False
                        result.append(ch)
                    else:
                        # Внутренняя кавычка — экранируем
                        result.append('\\"')
                i += 1
                continue

            result.append(ch)
            i += 1

        return ''.join(result)

    fixed = _fix_inner_quotes(raw)

    try:
        json.loads(fixed)
        file_path.write_text(fixed, encoding="utf-8")
        return True, f"Repaired (бэкап: {backup_path.name})"
    except json.JSONDecodeError:
        pass

    # 4. Fallback: замена типографских кавычек на экранированные
    fixed2 = raw.replace('“', '\\”').replace('”', '\\”')
    fixed2 = re.sub(
        r'(?<=”: “)(.+?)(?=”[,\s\n\r]*[}\]])',
        lambda m: m.group(0).replace('”', '\\”') if '”' in m.group(0) else m.group(0),
        fixed2,
    )

    try:
        json.loads(fixed2)
        file_path.write_text(fixed2, encoding="utf-8")
        return True, f"Repaired via fallback (бэкап: {backup_path.name})"
    except json.JSONDecodeError as e:
        # Не удалось починить — возвращаем оригинал
        file_path.write_text(raw, encoding="utf-8")
        return False, f"Ремонт не удался: {e}"


# ─── run_block_analysis_findings_only ────────────────────────────────────────

async def run_block_analysis_findings_only(
    ctx: "PipelineStageContext",
    *,
    force: bool = False,
    mode: str | None = None,
) -> StageResult:
    """ЭТАП 01 в режиме findings_only_block_context.

    Single-block: GPT-5.4, Codex или их независимый двойной проход +
    PDF/Vectograph context + extended categories на каждый блок.
    Пишет финальный _output/01_blocks_analysis.json напрямую.
    Поддерживает cancel через cancel_event и progress через ctx.progress_sync.

    Не управляет:
    - job.stage / job.status / job.progress_total (выставляет оркестратор);
    - heartbeat / cleanup (оркестратор);
    - _assert_gemma_ready / _ensure_stage02_crops (оркестратор).
    """
    pid = ctx.project_id
    project_dir = ctx.project_dir
    output_dir = ctx.output_dir

    try:
        from backend.app.pipeline.stages.block_analysis.gemma_findings_only import (
            run_findings_only_for_project,
            check_prerequisites,
            FindingsOnlyError,
            DEFAULT_MODEL,
            DEFAULT_EFFORT,
            DEFAULT_PARALLELISM,
        )
    except ImportError as exc:
        ctx.update_pipeline_log(
            "block_analysis", "error",
            error=f"gemma_findings_only import error: {exc}",
        )
        return StageResult.fail(f"gemma_findings_only модуль не найден: {exc}")

    check = check_prerequisites(project_dir, output_dir_override=output_dir)
    for r in check.get("reasons", []):
        await ctx.log(f"  · {r}", "warn" if not check["ok"] else "info")
    if not check["ok"]:
        details = "; ".join(check.get("reasons") or ["причина не указана"])
        error = f"{BLOCK_BATCH_MODE_FINDINGS_ONLY}: prerequisites failed: {details}"
        ctx.update_pipeline_log("block_analysis", "error", error=error)
        return StageResult.fail(error)

    ui_model = get_stage_model("block_batch")
    findings_only_compatible = {
        "openai/gpt-5.4",
        CODEX_STAGE_MODEL_ID,
        STAGE02_DUAL_MODEL_ID,
        STAGE01_CLAUDE_ONLY_MODEL_ID,
        STAGE01_CODEX_ONLY_MODEL_ID,
        STAGE01_ANTIGRAVITY_ONLY_MODEL_ID,
    }
    # Мост воркера (этап 11F). Когда он активен, модель выбирает ЛОКАЛЬНАЯ
    # политика воркера по способности, а не `stage_models.json`: строка отсюда
    # в argv не попадает вовсе. Поэтому и сверять её со списком совместимости
    # нечего — а главное, нельзя молча подменять на `openai/gpt-5.4`, как ниже:
    # на воркере это означало бы уход в платный OpenRouter мимо провайдерского
    # слоя, то есть ровно тот тихий обход, ради запрета которого мост и писался.
    from backend.app.pipeline.stages.block_analysis.gemma_findings_only import (
        provider_bridge_active as _provider_bridge_active,
    )

    provider_mode = _provider_bridge_active()
    if provider_mode:
        model = PROVIDER_BLOCK_MODEL_ID
        await ctx.log(
            "  · мост провайдеров активен: модель задаёт локальная политика "
            f"воркера, конфигурация block_batch={ui_model} не применяется",
        )
    elif ui_model in findings_only_compatible:
        model = ui_model
    else:
        model = DEFAULT_MODEL
        await ctx.log(
            f"  · UI модель block_batch={ui_model} несовместима с findings_only режимом — "
            f"используем {DEFAULT_MODEL}",
            "warn",
        )
    effort = DEFAULT_EFFORT

    # ── Smoke-limits via env (опционально, не активны в production) ──
    smoke = _read_stage02_smoke_env()
    # Параллельность блоков. Считается по ЧИСЛУ ОДНОВРЕМЕННЫХ ПОДПРОЦЕССОВ, а
    # не по числу блоков: каждая нога ансамбля — отдельный запуск CLI.
    #
    # До 11I мост схлопывал ансамбль в одну ногу, и провайдерский режим брал
    # общий потолок 3. Ансамбль по плану даёт три ноги на блок, то есть при том
    # же потолке на машине оказалось бы девять одновременных CLI провайдера —
    # втрое больше, чем центр позволяет себе при таком же составе ног.
    # Провайдерский режим приравнивается к codex-режиму: там потолок и задан
    # под ансамбль (`AUDIT_STAGE02_CODEX_PARALLELISM`).
    _plan_ensemble = False
    if provider_mode:
        try:
            from backend.app.services.audit_routing import active_plan as _ap

            _plan_ensemble = len(_ap.block_detector_legs()) > 1
        except Exception:                            # noqa: BLE001 — fail-soft
            _plan_ensemble = False
    detector_default_parallelism = (
        STAGE01_ANTIGRAVITY_PARALLELISM
        if model == STAGE01_ANTIGRAVITY_ONLY_MODEL_ID
        else STAGE01_CODEX_PARALLELISM
        if (model in {CODEX_STAGE_MODEL_ID, STAGE02_DUAL_MODEL_ID, STAGE01_CLAUDE_ONLY_MODEL_ID,
                      STAGE01_CODEX_ONLY_MODEL_ID}
            or _plan_ensemble)
        else DEFAULT_PARALLELISM
    )
    parallelism = smoke.get("max_parallel", detector_default_parallelism)
    stage01_timeout_s = (
        STAGE01_ANTIGRAVITY_TIMEOUT_S
        if model == STAGE01_ANTIGRAVITY_ONLY_MODEL_ID
        else 200
    )
    blocks_filter: list[str] | None = None
    if smoke.get("max_blocks"):
        # blocks_filter = первые N block_id из stage02 index. План остаётся
        # детерминированным: Stage 01 обработает ровно N первых блоков, потом
        # завершится `done` (без cancel-флага).
        try:
            from backend.app.pipeline.stages.gemma_enrichment.gemma_enrichment_contract import (
                stage02_blocks_index_path,
            )
            idx_path = stage02_blocks_index_path(project_dir)
            if idx_path.exists():
                idx = json.loads(idx_path.read_text(encoding="utf-8"))
                all_ids = [b["block_id"] for b in idx.get("blocks", [])]
                blocks_filter = all_ids[: smoke["max_blocks"]]
                await ctx.log(
                    f"  · SMOKE-LIMIT: AUDIT_STAGE02_MAX_BLOCKS={smoke['max_blocks']} "
                    f"→ ограничено до {len(blocks_filter)} из {len(all_ids)} блоков",
                    "warn",
                )
        except Exception as exc:
            await ctx.log(
                f"  · SMOKE-LIMIT: AUDIT_STAGE02_MAX_BLOCKS не применён: {exc}",
                "warn",
            )

    if parallelism != detector_default_parallelism:
        await ctx.log(
            f"  · SMOKE-LIMIT: AUDIT_STAGE02_MAX_PARALLEL_BATCHES={parallelism} "
            f"(default={detector_default_parallelism})",
            "warn",
        )

    ctx.update_pipeline_log("block_analysis", "running")
    await ctx.log(
        f"═══ ЭТАП 01 ({BLOCK_BATCH_MODE_FINDINGS_ONLY}): "
        f"{check['with_context']}/{check['blocks_total']} "
        f"блоков, model={model}, effort={effort}, parallelism={parallelism} ═══"
    )

    cancel_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    # Печать заголовка таблицы прогресса ровно один раз (перед первой строкой).
    _stage01_tbl_state = {"header_shown": False}

    def _on_progress(event: dict) -> None:
        # Связать cancel_event с реальной отменой пайплайна: оркестратор не
        # выставляет cancel_event напрямую (раньше он был мёртвым → Stage 01 не
        # отменялся). Проверяем ctx.is_cancelled на каждом событии прогресса и
        # ставим event → _one прервётся перед следующим блоком (reserc.md #24).
        if getattr(ctx, "is_cancelled", None) and ctx.is_cancelled():
            cancel_event.set()
        t = event.get("type")
        if t == "started":
            asyncio.run_coroutine_threadsafe(
                ctx.log(
                    f"  Источники контекста: {event.get('enrichment_sources')}, "
                    f"extended={event.get('extended_prompt')}, section={event.get('section')}"
                ),
                loop,
            )
        elif t == "block_done":
            completed = event.get("completed", 0)
            total = event.get("total", 0)
            bid = event.get("block_id", "?")
            pg = event.get("page", "?")
            ms = event.get("elapsed_ms") or 0
            ok = event.get("ok")
            n = event.get("findings", 0)
            # Заголовок таблицы — один раз, перед первой строкой блока.
            if not _stage01_tbl_state["header_shown"]:
                _stage01_tbl_state["header_shown"] = True
                asyncio.run_coroutine_threadsafe(
                    ctx.log(_stage01_table_header(), "info"), loop
                )
            if ok:
                counts = event.get("dual_review_counts") or {}
                bid_short = str(bid).replace("blk_", "")[:8]
                models_cell = _stage01_models_cell(
                    event.get("detectors_ok") or [],
                    event.get("detectors_failed") or [],
                    event.get("optional_legs_failed") or [],
                )
                row = _stage01_table_row([
                    completed,
                    bid_short,
                    pg,
                    f"{ms / 1000:.1f}с",
                    n,
                    counts.get("matches", 0),
                    counts.get("extensions", 0),
                    counts.get("new", 0),
                    counts.get("disputed", 0),
                    event.get("gap_findings", 0),
                    event.get("input_tokens") if event.get("input_tokens") is not None else "—",
                    event.get("output_tokens") if event.get("output_tokens") is not None else "—",
                    event.get("reasoning_tokens") if event.get("reasoning_tokens") is not None else "—",
                    models_cell,
                ])
                level = "warn" if event.get("partial") or event.get("optional_legs_failed") else "info"
                asyncio.run_coroutine_threadsafe(ctx.log(row, level), loop)
            else:
                err = (event.get("error") or "")[:80]
                asyncio.run_coroutine_threadsafe(
                    ctx.log(
                        f"  [{completed:>3}/{total}] ОШИБКА "
                        f"{str(bid).replace('blk_', '')[:8]} стр={pg}: {err}",
                        "warn",
                    ),
                    loop,
                )
            if ctx.progress_sync:
                ctx.progress_sync(completed, total)
        elif t == "leg_retry":
            # Нога упала, но аудит не останавливается: пауза и перезапрос
            # (STAGE01_LEG_RETRY_*). Инженер видит, что идёт ожидание, а не зависание.
            asyncio.run_coroutine_threadsafe(
                ctx.log(
                    f"  ⟳ Нога {event.get('leg')} упала на блоке "
                    f"{str(event.get('block_id') or '').replace('blk_', '')[:8]} "
                    f"стр={event.get('page')}: {(event.get('error') or '')[:80]} — "
                    f"пауза {float(event.get('delay_s') or 0):.0f} с, повтор "
                    f"{event.get('retry')}/{event.get('max_retries')}",
                    "warn",
                ),
                loop,
            )
        elif t == "block_skip":
            completed = event.get("completed")
            total = event.get("total")
            if completed and total and ctx.progress_sync:
                ctx.progress_sync(completed, total)
            asyncio.run_coroutine_threadsafe(
                ctx.log(
                    f"  SKIP {event.get('block_id')} p={event.get('page')}: "
                    f"{event.get('reason')} — блок не анализировался полноценно",
                    "warn",
                ),
                loop,
            )

    if (
        model == STAGE01_ANTIGRAVITY_ONLY_MODEL_ID
        and not provider_mode
        and os.environ.get("AUDIT_SKIP_AGY_AUTH_PREFLIGHT", "") != "1"
    ):
        from backend.app.services.llm.agy_runner import check_agy_auth_status

        agy_status = await asyncio.to_thread(check_agy_auth_status)
        if not agy_status.get("authenticated"):
            error = (
                "Antigravity CLI не авторизован или недоступен: "
                f"{agy_status.get('error') or 'требуется вход'}. "
                f"Выполните в терминале: {agy_status.get('login_command')}"
            )
            ctx.update_pipeline_log("block_analysis", "error", error=error)
            await ctx.log(f"  ✖ {error}", "error")
            return StageResult.fail(f"Stage 01: {error}")

    try:
        result = await run_findings_only_for_project(
            project_dir,
            output_dir_override=output_dir,
            model=model,
            reasoning_effort=effort,
            parallelism=parallelism,
            timeout_s=stage01_timeout_s,
            blocks_filter=blocks_filter,
            claude_clean_cwd=CLAUDE_BLOCK_BATCH_CLEAN_CWD,
            on_progress=_on_progress,
            cancel_event=cancel_event,
            project_id=ctx.project_id or "",
            version_id=getattr(ctx, "version_id", None) or "",
            job_id=getattr(ctx, "job_id", None) or "",
        )
    except FindingsOnlyError as e:
        ctx.update_pipeline_log(
            "block_analysis", "error",
            error=f"{BLOCK_BATCH_MODE_FINDINGS_ONLY}: {e}",
        )
        return StageResult.fail(f"Stage 01 ({BLOCK_BATCH_MODE_FINDINGS_ONLY}): {e}")

    summary = result["summary"]
    totals = summary["totals"]

    if summary.get("cancelled"):
        # Учесть partial usage/cost даже при cancel — иначе job.cost_usd
        # останется $0.0, а пользователь уже потратил deньги на N блоков
        # GPT-5.4. cost_usd видим в /api/audit/{id}/status и в usage_tracker.
        partial_ok = int(summary.get("blocks_ok", 0) or 0)
        partial_cost = float(totals.get("estimated_cost_usd_total", 0.0) or 0.0)
        await ctx.log(
            f"  Stage 01 cancelled: обработано {partial_ok} блоков, "
            f"~${partial_cost:.4f} списано до отмены",
            "warn",
        )
        if ctx.record_block_analysis_usage and (partial_ok > 0 or partial_cost > 0):
            try:
                ctx.record_block_analysis_usage(summary)
            except Exception as exc:
                await ctx.log(
                    f"  Stage 01 cancel: failed to record partial usage: {exc}",
                    "warn",
                )
        ctx.update_pipeline_log(
            "block_analysis", "error",
            error=f"{BLOCK_BATCH_MODE_FINDINGS_ONLY}: отменено пользователем",
        )
        return StageResult.cancel()

    # ── Нога ансамбля выпала → стадия провалена, аудит дальше не идёт ──────
    # Требование Андрея Ивановича от 06.08.2026. Разбирается ДО проверки
    # «все блоки упали»: там условие blocks_ok == 0, а при выпавшей ноге блоки
    # как раз успешны (ok = хоть одна нога ответила) — и остановка бы не
    # сработала. Ставится именно fail, а не cancel: cancel означает «отменил
    # пользователь» и не считается сбоем.
    if summary.get("aborted_on_leg_failure"):
        leg_failures = summary.get("leg_failures") or []
        # Какие модели выпали и сколько раз — это первое, что нужно знать:
        # «упала нога codex/gpt-5.4» отвечает на вопрос сразу, номер блока — нет.
        counts: dict[str, int] = {}
        for entry in leg_failures:
            for leg in entry.get("failed_legs") or []:
                counts[str(leg)] = counts.get(str(leg), 0) + 1
        legs_text = ", ".join(
            f"{leg} ({n} бл.)" if n > 1 else str(leg)
            for leg, n in sorted(counts.items(), key=lambda kv: -kv[1])
        ) or "неизвестная модель"
        first = leg_failures[0] if leg_failures else {}
        reason = str(first.get("error") or "").strip()
        # sheet (номер из штампа) ≠ page (страница PDF) — CLAUDE.md. Пишем лист,
        # а страницу PDF в скобках: инженер ищет по листу.
        if first:
            _sheet = str(first.get("sheet") or "").strip()
            _page = first.get("page")
            where = (
                f"лист {_sheet}, стр. PDF {_page}" if _sheet else f"стр. PDF {_page}"
            ) + f", блок {first.get('block_id')}"
        else:
            where = "—"
        # Имя ноги обязано попасть в первые 60 символов: панель очереди режет
        # item.error по 60, значок «!» на плитке — по 77.
        error = (
            f"Упала нога {legs_text} — аудит остановлен. Первое падение: {where}."
            + (f" Причина: {reason}" if reason else "")
        )
        # Пишем в ДВА места: pipeline_log даёт статус этапа в интерфейсе,
        # ctx.log — строку в журнале аудита, который смотрят чаще.
        ctx.update_pipeline_log("block_analysis", "error", error=error)
        await ctx.log(f"  ✖ Аудит остановлен. {error}", "error")
        await ctx.log(
            f"  Обработано до остановки: {summary['blocks_ok']} из "
            f"{summary['blocks_total']} блоков. Итог этапа НЕ перезаписан — "
            f"результат прошлого полного прогона цел. Устраните причину и "
            f"запустите этап 01 заново (поблочные записи оборванного прогона "
            f"лежат в _stage01_findings_only_runs).",
            "warn",
        )
        if ctx.record_block_analysis_usage:
            # Потраченное до остановки всё равно списано — иначе стоимость
            # прогона покажет $0 при реально сожжённых токенах.
            try:
                ctx.record_block_analysis_usage(summary)
            except Exception as exc:  # noqa: BLE001
                await ctx.log(f"  usage не записан: {exc}", "warn")
        return StageResult.fail(f"Stage 01: {error}")

    if summary["blocks_failed"] > 0 and summary["blocks_ok"] == 0:
        error = f"Все {summary['blocks_failed']} блоков упали"
        ctx.update_pipeline_log("block_analysis", "error", error=error)
        return StageResult.fail(f"Stage 01 ({BLOCK_BATCH_MODE_FINDINGS_ONLY}): все блоки упали")

    # В провайдерском режиме потеря ЛЮБОГО блока — отказ этапа, а не «частичный
    # успех». Строже, чем на центре, и намеренно.
    #
    # На центре ансамбль из нескольких ног и повторов делает частичную потерю
    # статистическим шумом. Здесь нога одна, и типичная причина отказа —
    # исчерпанный потолок вызовов попытки: тогда первые блоки проходят, а все
    # остальные возвращают `ok=False`. Этап отчитался бы успехом, аудит доехал
    # бы до конца, и разница «40 блоков» против «6 блоков» не была бы видна ни
    # по одному артефакту, кроме числа в сообщении.
    if provider_mode and summary["blocks_failed"] > 0:
        error = (
            f"провайдерский режим: {summary['blocks_failed']} из "
            f"{summary['blocks_failed'] + summary['blocks_ok']} блоков не "
            "проанализированы. Частичный визуальный аудит не выдаётся за полный"
        )
        ctx.update_pipeline_log("block_analysis", "error", error=error)
        return StageResult.fail(f"Stage 01: {error}")

    # Stage 01 completeness health-gate: после инцидента GP (молчаливый переход
    # к этапу 02 с пустым 01_blocks_analysis.json) для Antigravity-режима и при
    # STAGE01_REQUIRE_COMPLETE_BLOCKS=true неполный анализ блокирует переход далее.
    output_block_analyses = (result.get("output_doc") or {}).get("block_analyses") or []
    not_analyzed_count = sum(
        1 for b in output_block_analyses
        if isinstance(b, dict) and b.get("analysis_status") != "analyzed"
    )
    require_complete = (
        model == STAGE01_ANTIGRAVITY_ONLY_MODEL_ID or STAGE01_REQUIRE_COMPLETE_BLOCKS
    )
    if require_complete and (
        summary["blocks_failed"] > 0
        or not_analyzed_count > 0
        or (summary["blocks_total"] > 0 and summary["blocks_ok"] < summary["blocks_total"])
    ):
        error = (
            f"неполный анализ этапа 01: ok={summary['blocks_ok']}/{summary['blocks_total']}, "
            f"failed={summary['blocks_failed']}, not_analyzed={not_analyzed_count}. "
            "Переход к этапу 02 заблокирован."
        )
        ctx.update_pipeline_log("block_analysis", "error", error=error)
        await ctx.log(f"  ✖ {error}", "error")
        if ctx.record_block_analysis_usage:
            try:
                ctx.record_block_analysis_usage(summary)
            except Exception as exc:  # noqa: BLE001
                await ctx.log(f"  usage не записан: {exc}", "warn")
        return StageResult.fail(f"Stage 01: {error}")

    msg = (
        f"OK ({summary['blocks_ok']}/{summary['blocks_total']} блоков, "
        f"{summary['wall_clock_s']:.0f}s, "
        f"{totals['findings']} findings, "
        f"~${totals['estimated_cost_usd_total']:.3f})"
    )
    detail = {
        "uncovered_blocks": summary.get("uncovered_blocks", []),
        "failed_blocks": summary.get("failed_blocks", []),
        "task_exceptions": summary.get("task_exceptions", []),
    }

    claude_leg = summary.get("claude_leg") or {}
    if claude_leg:
        # Необязательная нога Claude: инженер должен видеть, отработала ли она на этом документе.
        leg_name = _stage01_model_name(str(claude_leg.get("model") or "claude-"))
        leg_msg = f"{leg_name}: {int(claude_leg.get('ok') or 0)}/{int(claude_leg.get('calls') or 0)} блоков"
        if claude_leg.get("failures"):
            leg_msg += f", сбоев {int(claude_leg['failures'])}"
        if claude_leg.get("disabled_reason") == "subscription_limit":
            leg_msg += ", выключен до конца прогона: лимит подписки Claude"
        msg += f" — {leg_msg}"
        detail["claude_leg"] = {k: claude_leg.get(k) for k in ("model", "calls", "ok", "failures", "disabled_reason")}

    if summary.get("blocks_skipped_no_context", 0) > 0:
        msg += f" — {summary['blocks_skipped_no_context']} блоков без контекста"
        await ctx.log(
            "  ⚠ Блоки без подготовленного контекста: "
            + ", ".join(
                b.get("block_id", "?") for b in summary.get("uncovered_blocks", [])[:20]
            ),
            "warn",
        )

    # Страж отсутствия вынесен в отдельный этап «Верификатор» (findings_verify),
    # работающий на слитом 03_findings.json. Хвост Stage 01 снят (дублирование).

    if summary["blocks_failed"] > 0:
        msg += f" — {summary['blocks_failed']} блоков упали"
        ctx.update_pipeline_log("block_analysis", "done", message=msg, detail=detail)
        await ctx.log(f"  ⚠ {msg}", "warn")
    else:
        ctx.update_pipeline_log("block_analysis", "done", message=msg, detail=detail)
        await ctx.log(f"  ✓ {msg}")

    if ctx.record_block_analysis_usage:
        ctx.record_block_analysis_usage(summary)

    return StageResult.ok(
        blocks_ok=summary["blocks_ok"],
        blocks_total=summary["blocks_total"],
        blocks_failed=summary["blocks_failed"],
        findings_count=totals["findings"],
    )
