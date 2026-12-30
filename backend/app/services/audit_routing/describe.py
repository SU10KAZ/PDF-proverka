"""Человекочитаемое описание маршрута: что фактически работает на каждом этапе.

Окно «Конфигурация моделей» показывает выбор оператора — строку таблицы
`stage_models.json`. Но строка не равна тому, что исполняется: «Верификатор»
вообще не зовёт модель, страж отсутствия идёт на Claude даже в «Full Codex»,
оптимизация — ансамбль Claude + Codex, а у блоков две ноги и судья. Источник
истины — тот же план, который компилятор строит при запуске аудита; этот
модуль только переводит его действия в строки для интерфейса.

Модель и усилие действия определяются так же, как в рантайме:
* модель — по паре «провайдер + способность» (`center_models.model_for`),
  кроме ног, чью модель конвейер берёт из своих констант (ноги блоков, судья,
  ветки оптимизации);
* усилие — явное значение действия; иначе для Claude `CLAUDE_STAGE_EFFORT`
  (флаг `--effort` ставит конвейер), для Codex-ветки оптимизации — её
  константа, а для остальных Codex-вызовов конвейер флаг не передаёт, и
  действует `model_reasoning_effort` из `~/.codex/config.toml`.
"""
from __future__ import annotations

import os
import tomllib
from pathlib import Path
from typing import Any, Mapping, Optional

from backend.app.services.audit_routing import center_models, registry
from backend.app.services.audit_routing.plan import RoutingAction

EFFORT_SOURCE_PIPELINE = "pipeline"
EFFORT_SOURCE_CLI = "cli_default"

_ACTION_LABELS: dict[str, str] = {
    "detector_codex_standard": "Детектор 1",
    "detector_codex_strong": "Детектор 2",
    "detector_primary_sol": "Детектор 1",
    "detector_secondary": "Детектор 2",
    "detector_openrouter": "Детектор GPT",
    "detector_single": "Детектор",
    "combine_detectors": "Объединение находок ног",
    "judge_gap_search": "Судья: сверка ног и поиск пропусков",
    "detector_claude_only": "Детектор",
    "judge_claude_only": "Судья: поиск пропусков",
    "detector_codex_only_astra": "Детектор 1",
    "detector_codex_only_sol": "Детектор 2",
    "judge_codex_only": "Судья: сверка ног и поиск пропусков",
    "optimization_primary_codex": "Основная ветка",
    "detector_antigravity_only": "Детектор",
    "judge_antigravity_only": "Судья: поиск пропусков",
    "optimization_primary_agy": "Текстовая ветка",
    "optimization_visual_agy": "Ветка с чертежами",
    "text_audit": "Анализ текста",
    "merge_base": "Базовый свод",
    "structural_checks": "Структурные проверки",
    "apply_verdicts": "Применение вердиктов",
    "absence_guard": "Страж отсутствия",
    "paragraph_verification": "Сверка пунктов с базой норм",
    "clause_binding": "Привязка пунктов норм",
    "review_findings": "Пересмотр замечаний",
    "review_optimization": "Пересмотр оптимизаций",
    "requote_native": "Перецитирование норм",
    "optimization_primary": "Основная ветка",
    "optimization_visual": "Ветка с чертежами",
    "optimization_merge": "Слияние веток без дублей",
    "critic": "Критик",
    "critic_augment": "Детерминированное дополнение",
    "deterministic_fix": "Правка по вердиктам",
}

_ROLE_LABELS: dict[str, str] = {
    registry.ROLE_TARGETED_DOCNORM: "Целевой проход: нормы документа",
    registry.ROLE_TARGETED_DISCIPLINE: "Целевой проход по дисциплине",
    registry.ROLE_TARGETED_MARK_SYSTEM: "Целевой проход: марки систем",
}

_CONDITION_LABELS: dict[str, str] = {
    registry.COND_HAS_ABSENCE_CANDIDATES: "если есть замечания об отсутствии",
    registry.COND_HAS_CLAUSE_BINDING_TARGETS: "если есть замечания без пункта нормы",
    registry.COND_HAS_FINDINGS_NEEDING_REVISION: "если есть замечания на пересмотр",
    registry.COND_HAS_OPTIMIZATION_ARTIFACT: "если есть оптимизации",
    registry.COND_HAS_MD_FILE: "если есть MD-файл",
    registry.COND_HAS_CRITIC_ISSUES: "если критик нашёл проблемы",
    registry.COND_DETECTORS_COMPLETE: "если ответили все ноги",
    registry.COND_DISCIPLINE_IN: "только для части дисциплин",
}

_MULTIPLICITY_LABELS: dict[str, str] = {
    registry.MULT_PER_GRAPHIC_BLOCK: "на каждый блок",
    registry.MULT_PER_CHUNK: "по частям документа",
    registry.MULT_PER_BATCH: "пакетами",
}


def model_label(model_id: str) -> str:
    """Короткое имя модели для интерфейса."""
    value = str(model_id or "")
    known = {
        "claude-opus-5-5": "Claude Opus 5.5",
        "claude-sonnet-5-5": "Claude Sonnet 5.5",
        "claude-opus-5": "Claude Opus 5",
        "claude-sonnet-5": "Claude Sonnet 5",
        "codex/gpt-6-astra": "Codex Astra",
        "codex/gpt-5.6-sol": "Codex Sol",
        "codex/gpt-6-sol": "Codex gpt-6-sol",
        "codex/gpt-6.1-sol": "Codex gpt-6.1-sol",
        "openai/gpt-5.4": "GPT-5.4",
        "agy/gemini-helium-high": "Gemini Helium High",
        "agy/gemini-helium-medium": "Gemini Helium Medium",
        "agy/gemini-helium-low": "Gemini Helium Low",
        "agy/gemini-4-neon-medium": "Gemini 4 Neon Medium",
        "agy/gemini-4-neon-low": "Gemini 4 Neon Low",
        "agy/gemini-4-neon-high": "Gemini 4 Neon High",
    }
    if value in known:
        return known[value]
    if value.startswith("codex/"):
        return "Codex " + value.removeprefix("codex/")
    if value.startswith("agy/"):
        return "Antigravity " + value.removeprefix("agy/")
    return value


def codex_cli_default_effort() -> str:
    """`model_reasoning_effort` из конфига Codex CLI, которым пользуется конвейер."""
    home = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex")
    try:
        with open(home / "config.toml", "rb") as fh:
            value = tomllib.load(fh).get("model_reasoning_effort")
    except (OSError, tomllib.TOMLDecodeError):
        return ""
    return str(value or "").strip().lower()


def _action_model(action: RoutingAction, cfg: Any, row_model: str = "") -> str:
    aid = action.action_id
    if aid == "detector_codex_only_astra":
        return str(cfg.STAGE01_CODEX_ONLY_LEG_MODELS[0])
    if aid == "detector_codex_only_sol":
        return str(cfg.STAGE01_CODEX_ONLY_LEG_MODELS[-1])
    if aid == "judge_codex_only":
        return str(cfg.STAGE01_CODEX_ONLY_JUDGE_MODEL)
    if aid == "optimization_primary_codex":
        return str(cfg.OPTIMIZATION_CODEX_ONLY_PRIMARY_MODEL)
    if aid == "detector_antigravity_only":
        return str(cfg.STAGE01_ANTIGRAVITY_ONLY_LEG_MODEL)
    if aid == "judge_antigravity_only":
        return str(cfg.STAGE01_ANTIGRAVITY_ONLY_JUDGE_MODEL)
    if aid == "optimization_primary_agy":
        return str(cfg.OPTIMIZATION_ANTIGRAVITY_PRIMARY_MODEL)
    if aid == "optimization_visual_agy":
        return str(cfg.OPTIMIZATION_ANTIGRAVITY_VISUAL_MODEL)
    if aid in ("detector_codex_standard",):
        return str(cfg.CODEX_STAGE_MODEL_ID)
    if aid == "detector_codex_strong":
        from backend.app.pipeline.stages.block_analysis import gemma_findings_only as gfo

        return str(gfo.STAGE01_THIRD_LEG_MODEL)
    if aid == "detector_primary_sol":
        return "codex/gpt-5.6-sol"
    if aid == "judge_gap_search":
        return str(cfg.STAGE01_DUAL_REVIEW_MODEL)
    if aid == "detector_claude_only":
        return str(cfg.STAGE01_CLAUDE_ONLY_LEG_MODEL)
    if aid == "judge_claude_only":
        return str(cfg.STAGE01_CLAUDE_ONLY_JUDGE_MODEL)
    if aid == "detector_openrouter":
        return center_models.OPENROUTER_BLOCK_DETECTOR_MODEL
    if aid == "optimization_primary":
        return str(cfg.OPTIMIZATION_ENSEMBLE_CLAUDE_MODEL)
    if aid == "optimization_visual":
        return str(cfg.OPTIMIZATION_ENSEMBLE_CODEX_MODEL)
    if action.role == registry.ROLE_ABSENCE_GUARD and action.provider == registry.PROVIDER_CLAUDE:
        # Страж берёт глобальную модель Claude, а не строку таблицы.
        return str(cfg.get_claude_model())
    if action.provider == registry.PROVIDER_CODEX and str(row_model).startswith("codex/"):
        # Центр исполняет строку таблицы как есть; `model_for` знает одну
        # Codex-модель на все способности и показал бы Astra вместо gpt-6-sol.
        return str(row_model)
    if action.provider == registry.PROVIDER_ANTIGRAVITY and str(row_model).startswith("agy/"):
        return str(row_model)
    return center_models.model_for(action.provider, action.capability)


def codex_model_default_effort(model: str, fallback: str = "") -> str:
    """Усилие Codex-вызова без явного флага: конвейер идёт с `--ignore-user-config`,
    поэтому действует умолчание МОДЕЛИ (после подмены), а не `config.toml`.

    Источник — `CODEX_MODEL_DEFAULT_EFFORT` конвейера, затем
    `default_reasoning_level` из `~/.codex/models_cache.json`; иначе `fallback`.
    """
    import json

    from backend.app.services.llm.codex_model_substitution import get_substitutions
    from backend.app.services.llm.codex_runner import CODEX_MODEL_DEFAULT_EFFORT

    name = str(model or "").removeprefix("codex/")
    name = get_substitutions().get(name, name)
    if name in CODEX_MODEL_DEFAULT_EFFORT:
        return CODEX_MODEL_DEFAULT_EFFORT[name]
    home = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex")
    try:
        models = json.loads((home / "models_cache.json").read_text(encoding="utf-8")).get("models") or []
    except (OSError, ValueError):
        return fallback
    for item in models:
        if isinstance(item, dict) and item.get("slug") == name:
            return str(item.get("default_reasoning_level") or fallback)
    return fallback


def _action_effort(
    action: RoutingAction, cfg: Any, codex_default: str, model: str = "",
) -> tuple[str, str]:
    if action.reasoning_effort:
        return action.reasoning_effort, EFFORT_SOURCE_PIPELINE
    if action.action_id == "optimization_visual":
        return str(cfg.OPTIMIZATION_ENSEMBLE_CODEX_REASONING_EFFORT), EFFORT_SOURCE_PIPELINE
    if action.action_id == "detector_claude_only":
        return str(cfg.STAGE01_CLAUDE_ONLY_LEG_EFFORT), EFFORT_SOURCE_PIPELINE
    if action.action_id == "judge_claude_only":
        return str(cfg.STAGE01_CLAUDE_ONLY_JUDGE_EFFORT), EFFORT_SOURCE_PIPELINE
    if action.provider == registry.PROVIDER_CLAUDE:
        if cfg.CLAUDE_STAGE_EFFORT:
            return str(cfg.CLAUDE_STAGE_EFFORT), EFFORT_SOURCE_PIPELINE
        return "", EFFORT_SOURCE_CLI
    if action.provider == registry.PROVIDER_CODEX:
        return codex_model_default_effort(model, codex_default), EFFORT_SOURCE_CLI
    if action.provider == registry.PROVIDER_ANTIGRAVITY:
        low = str(model or "").lower()
        for eff in ("xhigh", "high", "medium", "low"):
            if low.endswith(f"-{eff}"):
                return eff, EFFORT_SOURCE_PIPELINE
        return "medium", EFFORT_SOURCE_PIPELINE
    return "", ""


def _condition(action: RoutingAction, flags: Mapping[str, Any]) -> tuple[str, bool]:
    """(подпись условия, действие активно). Флаги вычисляются сразу: оператору
    важно не «при каком флаге», а работает ли нога сейчас."""
    from backend.app.services.audit_routing.compiler import _flag

    cond = action.condition
    if cond.type == registry.COND_FEATURE_ENABLED:
        flag = str(dict(cond.params).get("flag", ""))
        if flag and not _flag(flags, flag, False):
            return f"выключено флагом {flag}", False
        return "", True
    return _CONDITION_LABELS.get(cond.type, ""), True


def describe_action(
    action: RoutingAction, cfg: Any, codex_default: str, flags: Mapping[str, Any],
    row_model: str = "",
) -> dict[str, Any]:
    label = _ACTION_LABELS.get(action.action_id) or _ROLE_LABELS.get(action.role) or action.role
    condition, active = _condition(action, flags)
    row: dict[str, Any] = {
        "action_id": action.action_id,
        "label": label,
        "kind": action.kind,
        "active": active,
        "condition": condition,
        "multiplicity": _MULTIPLICITY_LABELS.get(action.multiplicity.type, ""),
        "parallel_group": action.parallel_group or "",
    }
    if not action.is_model:
        return row
    model = _action_model(action, cfg, row_model)
    effort, source = _action_effort(action, cfg, codex_default, model)
    row.update({
        "provider": action.provider,
        "model": model,
        "model_label": model_label(model),
        "effort": effort,
        "effort_source": source,
    })
    return row


def _add_claude_leg(block: dict[str, Any]) -> None:
    """Необязательная нога Claude этапа 01 (TWO_MODEL_NO_OPENROUTER) — в таблицу «Фактически работает».

    В план маршрутизации она не входит: исполняет её только центр (на воркерах её нет),
    и замороженные планы воркеров не меняются; строка — описание для оператора."""
    from backend.app.pipeline.stages.block_analysis.gemma_findings_only import claude_leg_description

    leg = claude_leg_description()
    if not leg["enabled"]:
        return
    detectors = [i for i, a in enumerate(block["actions"])
                 if a["kind"] == registry.KIND_MODEL and str(a["action_id"]).startswith("detector")]
    group = block["actions"][detectors[0]]["parallel_group"] if detectors else ""
    row = {
        "action_id": "detector_claude", "label": f"Детектор {len(detectors) + 1} (необязательный)",
        "kind": registry.KIND_MODEL, "active": True,
        "condition": f"только {leg['disciplines_label']}; на воркерах не выполняется",
        "multiplicity": "", "parallel_group": group, "provider": registry.PROVIDER_CLAUDE,
        "model": leg["model"], "model_label": model_label(leg["model"]),
        "effort": leg["effort"], "effort_source": EFFORT_SOURCE_PIPELINE,
    }
    block["actions"].insert(detectors[-1] + 1 if detectors else len(block["actions"]), row)
    block["model_calls"] += 1
    if group:
        block["parallel_legs"] = sum(1 for a in block["actions"]
                                     if a["kind"] == registry.KIND_MODEL and a["active"]
                                     and a["parallel_group"] == group)


def describe_routing(
    stage_models: Mapping[str, str],
    env: Optional[Mapping[str, str]] = None,
) -> dict[str, Any]:
    """Описание маршрута для таблицы моделей: этап → список действий."""
    from backend.app.core import config as cfg
    from backend.app.services.audit_routing import compiler
    from backend.app.services.audit_routing.plan import RoutingPlanError

    try:
        plan = compiler.compile_from_center(
            stage_models=dict(stage_models),
            env=env if env is not None else os.environ,
        )
    except RoutingPlanError as exc:
        return {"stages": {}, "error": str(exc)}

    codex_default = codex_cli_default_effort()
    flags = compiler.collect_feature_flags(env if env is not None else os.environ)
    stages: dict[str, Any] = {}
    for stage in plan.stages:
        row_model = str(stage_models.get(stage.stage_id) or "")
        actions = [describe_action(a, cfg, codex_default, flags, row_model) for a in stage.actions]
        models = [a for a in actions if a["kind"] == registry.KIND_MODEL and a["active"]]
        groups: dict[str, int] = {}
        for a in models:
            if a["parallel_group"]:
                groups[a["parallel_group"]] = groups.get(a["parallel_group"], 0) + 1
        stages[stage.stage_id] = {
            "actions": actions,
            "model_calls": len(models),
            "parallel_legs": max(groups.values(), default=0) if max(groups.values(), default=0) > 1 else 0,
            "deterministic_only": bool(actions) and not models,
            "disabled": not actions,
            "note": stage.note,
        }
    block = stages.get("block_batch")
    if block and str(stage_models.get("block_batch")) == "ensemble/gpt-codex":
        from backend.app.services.llm.openrouter_gate import openrouter_is_enabled

        has_gpt = any(a["action_id"] == "detector_openrouter" for a in block["actions"])
        if not has_gpt and not openrouter_is_enabled(env):
            # Ансамбль задуман с GPT-ногой; при выключенном OpenRouter она
            # пропускается (TWO_MODEL_NO_OPENROUTER) — оператор должен это видеть.
            block["skipped"] = [{
                "label": "Детектор GPT",
                "model": center_models.OPENROUTER_BLOCK_DETECTOR_MODEL,
                "model_label": model_label(center_models.OPENROUTER_BLOCK_DETECTOR_MODEL),
                "reason": "OpenRouter выключен",
            }]
            _add_claude_leg(block)
    return {
        "stages": stages,
        "codex_cli_default_effort": codex_default,
        "claude_effort": cfg.CLAUDE_STAGE_EFFORT,
        "error": "",
    }
