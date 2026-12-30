"""
REST API для запуска и управления аудитом.
"""
import asyncio
import json
import os
import re
import subprocess
import traceback
from pathlib import Path
from typing import Optional
from fastapi import APIRouter, Body, Depends, HTTPException, Query

from backend.app.core.access import require_admin_dep
from backend.app.pipeline.manager import pipeline_manager, BatchResumeBlockedError
import backend.app.services.common.project_service as project_service
from backend.app.services.common.project_service import resolve_project_dir
from backend.app.core.config import (
    CLAUDE_CLI,
    get_claude_cli,
    get_claude_model, set_claude_model, CLAUDE_MODEL_OPTIONS,
    get_stage_models, set_stage_model, get_model_for_stage,
    STAGE_MODELS_OPENROUTER, GPT_MODEL,
    STAGE_MODEL_CONFIG, AVAILABLE_MODELS, get_stage_model, is_claude_stage,
    _save_stage_model_config,
    validate_current_stage_model_config, validate_stage_model_choice,
)

router = APIRouter(prefix="/api/audit", tags=["audit"])


# ─── prepare-data queue control ──────────────────────────────────
# Регистрируются ПЕРВЫМИ, потому что ниже есть `/{project_id:path}/resume`
# (для audit job pause/resume), который перехватывает любой `/audit/.../resume`.
# Префикс /prepare-data/queue/ — фиксированный, не path-параметр.

@router.post("/prepare-data/queue/pause")
async def prepare_data_pause():
    """Поставить очередь prepare-data на паузу. Текущий блок дойдёт, потом ожидание."""
    from backend.app.pipeline.stages.prepare.prepare_service import pause_queue
    return await pause_queue()


@router.post("/prepare-data/queue/resume")
async def prepare_data_resume():
    """Снять паузу с очереди prepare-data."""
    from backend.app.pipeline.stages.prepare.prepare_service import resume_queue
    return await resume_queue()


@router.post("/prepare-data/queue/cancel")
async def prepare_data_cancel():
    """Отменить очередь prepare-data: pending → skipped, текущий блок дойдёт до конца."""
    from backend.app.pipeline.stages.prepare.prepare_service import cancel_queue
    return await cancel_queue()


@router.post("/prepare-data/{project_id:path}/retry-failed")
async def prepare_data_retry_failed(project_id: str, version_id: Optional[str] = None):
    """Локально пересобрать контекст блоков проекта."""
    from backend.app.pipeline.stages.prepare.prepare_service import start_retry_failed
    _reject_non_auditable(project_id)
    return await start_retry_failed(project_id, version_id=version_id)


async def _safe_task(coro, name: str = "task"):
    """Обёртка для asyncio.create_task — логирует ошибки в stdout."""
    try:
        return await coro
    except asyncio.CancelledError:
        print(f"[AUDIT] {name}: отменено")
        raise
    except Exception as e:
        print(f"[AUDIT] {name}: ИСКЛЮЧЕНИЕ: {e}")
        traceback.print_exc()
        raise


# ─── Статичные роуты (ПЕРЕД динамическими /{project_id}/...) ───

@router.get("/model")
async def get_model():
    """Текущая модель (default) и доступные опции.

    Возвращает как legacy Claude модели, так и OpenRouter модели.
    """
    from backend.app.services.llm.openrouter_gate import openrouter_state
    openrouter_options = sorted(set(STAGE_MODELS_OPENROUTER.values()))
    return {
        "model": get_claude_model(),
        "options": CLAUDE_MODEL_OPTIONS,
        "openrouter_models": openrouter_options,
        "openrouter_default": GPT_MODEL,
        "openrouter": openrouter_state(),
    }


@router.post("/model")
async def switch_model(model: str = Query(..., description="ID модели")):
    """Переключить модель (legacy Claude CLI)."""
    if model not in CLAUDE_MODEL_OPTIONS:
        raise HTTPException(400, f"Неизвестная модель. Доступны: {CLAUDE_MODEL_OPTIONS}")
    set_claude_model(model)
    return {"model": get_claude_model()}


@router.get("/model/stages")
async def get_stage_model_config():
    """Настройки per-stage моделей (унифицированный конфиг).

    Возвращает текущий маппинг этап → модель (Claude CLI + OpenRouter).
    """
    from backend.app.core.config import (
        CODEX_STAGE_MODEL_ID,
        OPTIMIZATION_ENSEMBLE_CLAUDE_MODEL,
        OPTIMIZATION_ENSEMBLE_CODEX_MODEL,
        OPTIMIZATION_ENSEMBLE_CODEX_REASONING_EFFORT,
        STAGE01_DUAL_REVIEW_MODEL,
        STAGE_MODEL_HINTS,
        STAGE_MODEL_RESTRICTIONS,
    )
    # Ноги этапа 01: GPT (OpenRouter) + Astra (Codex), плюс опциональная 3-я нога
    # за флагом STAGE01_THIRD_LEG_ENABLED (gemma_findings_only читает её из env).
    # Зеркалим ту же логику, чтобы панель UI показывала реальный состав ансамбля.
    _block_parallel_models = [GPT_MODEL, CODEX_STAGE_MODEL_ID]
    _third_leg_on = os.environ.get("STAGE01_THIRD_LEG_ENABLED", "").strip().lower() in (
        "1", "true", "yes", "on",
    )
    _third_leg_model = (
        os.environ.get("STAGE01_THIRD_LEG_MODEL", "codex/gpt-5.6-sol").strip()
        or "codex/gpt-5.6-sol"
    )
    if _third_leg_on and _third_leg_model and _third_leg_model != CODEX_STAGE_MODEL_ID:
        _block_parallel_models.append(_third_leg_model)
    from backend.app.pipeline.stages.block_analysis.ensemble_mode import (
        two_model_no_openrouter, TWO_MODEL_MODE, SKIPPED_OPENROUTER,
    )
    _two_model_mode = two_model_no_openrouter(
        STAGE_MODEL_CONFIG.get("block_batch"), third_leg_enabled=_third_leg_on,
        third_leg_model=_third_leg_model, codex_model=CODEX_STAGE_MODEL_ID,
        explicit_secondary="AUDIT_SECOND_LEG" in os.environ,
    )
    _skipped_models = [GPT_MODEL] if _two_model_mode else []
    # Необязательная нога Claude (Opus) — только в TWO_MODEL_NO_OPENROUTER и только для своих дисциплин.
    from backend.app.pipeline.stages.block_analysis.gemma_findings_only import claude_leg_description
    _claude_leg = claude_leg_description()
    _optional_models = [_claude_leg] if _two_model_mode and _claude_leg["enabled"] else []
    if _two_model_mode:
        _block_parallel_models = [m for m in _block_parallel_models if m != GPT_MODEL]
    return {
        "stages": dict(STAGE_MODEL_CONFIG),
        "available_models": AVAILABLE_MODELS,
        "restrictions": STAGE_MODEL_RESTRICTIONS,
        "hints": STAGE_MODEL_HINTS,
        "ensemble_details": {
            "block_batch": {
                "parallel_models": _block_parallel_models,
                "stage_01_mode": TWO_MODEL_MODE if _two_model_mode else "CONFIGURED_ENSEMBLE",
                "skipped_models": _skipped_models,
                "optional_models": _optional_models,
                "branch_statuses": {
                    **{m: "ACTIVE" for m in _block_parallel_models},
                    **{m: SKIPPED_OPENROUTER for m in _skipped_models},
                },
                "judge_model": STAGE01_DUAL_REVIEW_MODEL,
                "final_verifier_model": STAGE_MODEL_CONFIG.get("findings_critic"),
            },
            "optimization": {
                "parallel_models": [
                    OPTIMIZATION_ENSEMBLE_CLAUDE_MODEL,
                    OPTIMIZATION_ENSEMBLE_CODEX_MODEL,
                ],
                "codex_reasoning_effort": OPTIMIZATION_ENSEMBLE_CODEX_REASONING_EFFORT,
                "merge_method": "deterministic_deduplication",
                "judge_model": STAGE_MODEL_CONFIG.get("optimization_critic"),
                "fix_model": STAGE_MODEL_CONFIG.get("optimization_corrector"),
            },
        },
        "config_errors": validate_current_stage_model_config(),
        "routing": _describe_routing_safe(dict(STAGE_MODEL_CONFIG)),
        "features": {"investigation": _investigation_feature_enabled()},
    }


def _investigation_feature_enabled() -> bool:
    from backend.app.pipeline.stages.investigation.runner import investigation_enabled
    return investigation_enabled()


def _describe_routing_safe(stage_models: dict) -> dict:
    """Описание фактического маршрута; сбой описания не ломает окно моделей."""
    from backend.app.services.audit_routing.describe import describe_routing

    try:
        return describe_routing(stage_models)
    except Exception as exc:  # noqa: BLE001 — справочная панель, не путь аудита
        return {"stages": {}, "error": f"{type(exc).__name__}: {exc}"}


@router.post("/model/routing-preview")
async def preview_stage_routing(body: dict):
    """Что фактически будет работать при данной (ещё не сохранённой) раскладке."""
    stages = body.get("stages") if isinstance(body.get("stages"), dict) else body
    merged = {**dict(STAGE_MODEL_CONFIG), **{str(k): str(v) for k, v in (stages or {}).items()}}
    return _describe_routing_safe(merged)


@router.get("/antigravity/status")
async def get_antigravity_status():
    """Статус авторизации и остаток квот standalone Antigravity CLI (`agy`)."""
    from backend.app.services.llm.agy_runner import check_agy_auth_status

    return await asyncio.to_thread(check_agy_auth_status)


@router.post("/model/stages")
async def set_stage_model_config(request: dict):
    """Установить модели для всех этапов (bulk update).

    Body: {"text_analysis": "claude-opus-5-5", "block_batch": "openai/gpt-5.4", ...}
    """
    updated = {}
    rejected = {}
    for stage, model in request.items():
        reason = validate_stage_model_choice(stage, model)
        if reason:
            rejected[stage] = reason
            continue
        STAGE_MODEL_CONFIG[stage] = model
        # Синхронизация с legacy конфигами
        STAGE_MODELS_OPENROUTER[stage] = model
        if model.startswith("claude-"):
            set_stage_model(stage, model)
        else:
            set_stage_model(stage, None)
        updated[stage] = model
    # Персистим на диск — переживёт рестарт сервера
    if updated:
        _save_stage_model_config()
    return {
        "status": "partial" if rejected else "ok",
        "updated": updated,
        "rejected": rejected,
        "stages": dict(STAGE_MODEL_CONFIG),
        "config_errors": validate_current_stage_model_config(),
    }


@router.get("/model/batch-modes")
async def get_stage_batch_modes_config():
    """Текущие batch-режимы этапов (расширенные режимы поверх per-stage модели).

    Сейчас используется только block_batch:
      - "findings_only_block_context" — production single-block с контекстом PDF/Vectograph
    """
    from backend.app.core.config import STAGE_BATCH_MODES, STAGE_BATCH_MODE_CHOICES
    return {
        "modes": dict(STAGE_BATCH_MODES),
        "choices": STAGE_BATCH_MODE_CHOICES,
    }


@router.post("/model/batch-modes")
async def set_stage_batch_modes_config(request: dict):
    """Установить batch-режимы этапов.

    Body: {"block_batch": "findings_only_block_context"}.
    """
    from backend.app.core.config import set_stage_batch_mode, STAGE_BATCH_MODES, STAGE_BATCH_MODE_CHOICES
    updated = {}
    rejected = {}
    for stage, mode in request.items():
        if stage not in STAGE_BATCH_MODE_CHOICES:
            rejected[stage] = f"unknown stage (choices: {list(STAGE_BATCH_MODE_CHOICES)})"
            continue
        if set_stage_batch_mode(stage, mode):
            updated[stage] = STAGE_BATCH_MODES[stage]
        else:
            rejected[stage] = f"invalid mode (choices: {STAGE_BATCH_MODE_CHOICES[stage]})"
    if rejected:
        return {"status": "partial", "updated": updated, "rejected": rejected,
                "modes": dict(STAGE_BATCH_MODES)}
    return {"status": "ok", "updated": updated, "modes": dict(STAGE_BATCH_MODES)}


def _claude_auth_status_sync() -> dict:
    """Sync-опрос `claude auth status` (subprocess до 10с) — звать из to_thread."""
    try:
        cli = get_claude_cli()
        result = subprocess.run(
            [cli, "auth", "status", "--json"],
            capture_output=True, text=True, timeout=10,
            encoding="utf-8", errors="replace",
            shell=cli.endswith(".cmd"),
        )
        if result.returncode == 0 and result.stdout.strip():
            data = json.loads(result.stdout.strip())
            return {
                "email": data.get("email", "—"),
                "org": data.get("orgName", "—"),
                "plan": data.get("subscriptionType", "—"),
                "loggedIn": data.get("loggedIn", False),
            }
        return {"email": "—", "org": "—", "plan": "—", "loggedIn": False, "error": "CLI не авторизован"}
    except Exception as e:
        return {"email": "—", "org": "—", "plan": "—", "loggedIn": False, "error": str(e)}


@router.get("/account", dependencies=[Depends(require_admin_dep)])
async def get_claude_account():
    """Получить информацию о текущем аккаунте Claude CLI."""
    # subprocess.run (до 10с) в event loop → /api/info замирал → вотчдог
    # убивал бэкенд. Только через to_thread.
    return await asyncio.to_thread(_claude_auth_status_sync)


# ─── Смена аккаунта ───
# Хранит текущий процесс login и auth URL
_login_state: dict = {"proc": None, "url": None, "done": False}


def _switch_claude_account_sync() -> dict:
    """Sync-часть смены аккаунта (logout до 10с + ожидание URL до 5с)."""
    global _login_state
    cli = get_claude_cli()
    shell = cli.endswith(".cmd")

    # 1. Logout
    subprocess.run(
        [cli, "auth", "logout"],
        capture_output=True, text=True, timeout=10,
        encoding="utf-8", errors="replace", shell=shell,
    )

    # 2. Запустить login в фоне
    import platform
    kwargs = {}
    if platform.system() == "Windows":
        kwargs["creationflags"] = 0x08000000  # CREATE_NO_WINDOW

    proc = subprocess.Popen(
        [cli, "auth", "login"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, encoding="utf-8", errors="replace",
        shell=shell, **kwargs,
    )
    _login_state = {"proc": proc, "url": None, "done": False}

    # 3. Прочитать вывод до появления URL (макс 5 сек)
    import threading

    def _read_output():
        for line in proc.stdout:
            url_match = re.search(r'(https://claude\.ai/oauth/authorize\S+)', line)
            if url_match:
                _login_state["url"] = url_match.group(1)
            if "Login successful" in line:
                _login_state["done"] = True
                break

    t = threading.Thread(target=_read_output, daemon=True)
    t.start()
    t.join(timeout=5)

    if _login_state["url"]:
        return {"status": "waiting", "auth_url": _login_state["url"]}
    return {"status": "started", "message": "Ожидание URL авторизации..."}


@router.post("/account/switch", dependencies=[Depends(require_admin_dep)])
async def switch_claude_account():
    """Выйти из текущего аккаунта и начать логин в новый. Возвращает auth URL."""
    # logout (до 10с) + join(5с) блокировали event loop — только to_thread.
    return await asyncio.to_thread(_switch_claude_account_sync)


@router.get("/account/switch/status", dependencies=[Depends(require_admin_dep)])
async def switch_account_status():
    """Проверить статус login — завершён ли."""
    if _login_state.get("done"):
        # Получить данные нового аккаунта (subprocess до 10с — в to_thread).
        info = await asyncio.to_thread(_claude_auth_status_sync)
        if info.get("loggedIn"):
            return {
                "status": "done",
                "email": info.get("email", "—"),
                "plan": info.get("plan", "—"),
            }
        return {"status": "done"}

    if _login_state.get("url"):
        return {"status": "waiting", "auth_url": _login_state["url"]}
    return {"status": "pending"}


@router.post("/all/full")
async def start_all_projects():
    """Запустить полный конвейер для ВСЕХ проектов последовательно."""
    if pipeline_manager.is_running("__ALL__"):
        raise HTTPException(409, "Массовый аудит уже запущен")

    asyncio.create_task(
        _safe_task(pipeline_manager.start_all_projects(), "start_all_projects")
    )
    return {"status": "started", "message": "Полный конвейер запущен для всех проектов"}


@router.post("/batch")
async def start_batch_action(request: dict):
    """Запустить групповое действие для выбранных проектов.

    Платные этапы (Stage 02 GPT-5.4 и т.п.) выполняются автоматически, если
    включён глобальный kill-switch PAID_API_ENABLED.
    """
    from backend.app.models.audit import BatchRequest
    req = BatchRequest(**request)

    if pipeline_manager.is_running("__BATCH__"):
        raise HTTPException(409, "Групповое действие уже выполняется")
    if pipeline_manager.is_running("__ALL__"):
        raise HTTPException(409, "Массовый аудит уже запущен")

    valid_ids = []
    for pid in req.project_ids:
        status = project_service.get_project_status(pid)
        if status and status.has_pdf and project_service.is_project_auditable(pid):
            valid_ids.append(pid)

    if not valid_ids:
        raise HTTPException(400, "Нет валидных проектов для обработки")

    queue = await pipeline_manager.start_batch(
        valid_ids, req.action.value, execution_mode=req.execution_mode,
        investigation=req.investigation,
    )
    return {
        "status": "started",
        "queue": queue.model_dump(),
    }


@router.get("/batch/status")
async def get_batch_status():
    """Статус текущей batch-очереди.

    active=True  — очередь работает прямо сейчас.
    active=False — очередь есть, но не запущена (история/прервана/завершена).
    queue=None   — очереди нет вовсе.

    diagnostics — разделяет состояние очереди / текущего проекта / worker'а,
    чтобы UI не показывал ложный «полный сбой», пока текущий проект ещё идёт:
      current_project_running, batch_worker_lost, resume_available, display_status.
    """
    queue = pipeline_manager.get_batch_queue()
    active = bool(queue and queue.status == "running")
    diagnostics = pipeline_manager.get_batch_diagnostics()
    return {
        "active": active,
        "queue": queue.model_dump() if queue else None,
        "diagnostics": diagnostics,
    }


@router.delete("/batch/history")
async def clear_batch_history():
    """Удалить историю очереди (прерванные/завершённые).

    Нельзя очистить работающую очередь — вернёт 409.
    """
    try:
        pipeline_manager.clear_queue_history()
        return {"status": "cleared"}
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/batch/resume")
async def resume_batch():
    """Продолжить прерванную batch-очередь.

    Если текущий проект ещё выполняется — возвращаем 409 с
    reason=current_project_running (resume будет доступен после его завершения).
    Идемпотентно: если worker уже жив, вернётся текущая очередь без дублей.
    """
    try:
        queue = await pipeline_manager.resume_interrupted_batch()
        return {"status": "resumed", "queue": queue.model_dump()}
    except BatchResumeBlockedError as e:
        raise HTTPException(
            409,
            detail={"reason": "current_project_running", "message": str(e)},
        )
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/batch/add")
async def add_to_batch(request: dict):
    """Добавить проекты в работающую batch-очередь."""
    project_ids = request.get("project_ids", [])
    action = request.get("action")  # None = использовать action очереди

    if not project_ids:
        raise HTTPException(400, "Список проектов пуст")

    valid_ids = []
    for pid in project_ids:
        status = project_service.get_project_status(pid)
        if status and status.has_pdf and project_service.is_project_auditable(pid):
            valid_ids.append(pid)

    if not valid_ids:
        raise HTTPException(400, "Нет валидных проектов для добавления")

    try:
        queue = await pipeline_manager.add_to_batch(
            valid_ids, action, investigation=bool(request.get("investigation")),
        )
        return {"status": "added", "added": len(valid_ids), "queue": queue.model_dump()}
    except RuntimeError as e:
        raise HTTPException(409, str(e))
    except Exception as e:
        import traceback
        traceback.print_exc()
        raise HTTPException(500, f"Ошибка добавления в очередь: {e}")


@router.post("/batch/add-retry")
async def add_retry_to_batch(request: dict):
    """Добавить retry конкретного этапа в очередь (создаёт новую если нет)."""
    project_id = request.get("project_id")
    stage = request.get("stage")
    version_id = request.get("version_id")
    if not project_id or not stage:
        raise HTTPException(400, "project_id и stage обязательны")

    _check_project(project_id, version_id)

    try:
        queue = await pipeline_manager.add_retry_to_batch(
            project_id, stage, version_id=version_id,
        )
        return {"status": "added", "queue": queue.model_dump()}
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/batch/add-resume")
async def add_resume_to_batch(request: dict):
    """Добавить resume (продолжение) проекта в очередь (создаёт новую если нет)."""
    project_id = request.get("project_id")
    version_id = request.get("version_id")
    if not project_id:
        raise HTTPException(400, "project_id обязателен")

    _check_project(project_id, version_id)

    try:
        queue = await pipeline_manager.add_resume_to_batch(
            project_id, version_id=version_id,
        )
        return {"status": "added", "queue": queue.model_dump()}
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.delete("/batch/cancel")
async def cancel_batch():
    """Отменить текущую batch-очередь."""
    success = await pipeline_manager.cancel_batch()
    if not success:
        raise HTTPException(404, "Нет активной групповой очереди")
    return {"status": "cancelled"}


# ─── Пауза / Возобновление ───

@router.post("/pause")
async def pause_pipeline(request: dict = {}):
    """Поставить на паузу все активные процессы.

    Body: {"mode": "finish_current" | "interrupt"}
    - finish_current: дождаться завершения текущего Claude CLI, не запускать следующий
    - interrupt: прервать текущий процесс немедленно
    """
    mode = request.get("mode", "finish_current")
    if mode not in ("finish_current", "interrupt"):
        raise HTTPException(400, f"Неизвестный режим: {mode}")
    result = await pipeline_manager.pause(mode)
    return result


@router.post("/resume")
async def resume_pipeline():
    """Снять паузу — продолжить работу."""
    result = await pipeline_manager.unpause()
    return result


@router.get("/pause/status")
async def pause_status():
    """Текущий статус паузы."""
    return pipeline_manager.get_pause_status()


@router.post("/batch/reorder")
async def reorder_batch(request: dict):
    """Переупорядочить pending-элементы очереди."""
    new_order = request.get("order", [])
    if not new_order:
        raise HTTPException(400, "Пустой список порядка")
    try:
        queue = await pipeline_manager.reorder_batch(new_order)
        return {"status": "reordered", "queue": queue.model_dump()}
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/batch/remove")
async def remove_batch_item(request: dict):
    """Удалить pending-элемент из очереди."""
    project_id = request.get("project_id")
    if not project_id:
        raise HTTPException(400, "project_id не указан")
    try:
        queue = await pipeline_manager.remove_from_batch(project_id)
        return {"status": "removed", "queue": queue.model_dump()}
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/batch/hide-finished")
async def hide_finished_batch_items(request: dict = {}):
    """Убрать из панели очереди завершённые записи (по умолчанию — все
    терминальные: completed/failed/skipped/cancelled).

    Body: {"statuses": ["failed"]} — сузить набор.
    Элементы не удаляются физически: worker батча идёт по позиционному
    индексу, и удаление сдвинуло бы pending-хвост.
    """
    statuses = request.get("statuses") if isinstance(request, dict) else None
    try:
        queue = await pipeline_manager.hide_finished_batch_items(statuses)
        return {"status": "hidden", "queue": queue.model_dump()}
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/batch/update-action")
async def update_batch_item(request: dict):
    """Изменить действие для pending-элемента очереди."""
    project_id = request.get("project_id")
    action = request.get("action")
    if not project_id or not action:
        raise HTTPException(400, "project_id и action обязательны")
    try:
        queue = await pipeline_manager.update_batch_item_action(project_id, action)
        return {"status": "updated", "queue": queue.model_dump()}
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.get("/disciplines")
async def get_disciplines():
    """Получить список поддерживаемых дисциплин для UI."""
    from backend.app.services.common.discipline_service import get_supported_disciplines
    return {"disciplines": get_supported_disciplines()}


@router.get("/templates")
async def get_templates(
    discipline: str = Query(None, description="Код дисциплины (EOM, OV)"),
):
    """Получить сырые шаблоны промптов (с плейсхолдерами)."""
    from backend.app.pipeline.stages.prepare.task_builder import get_template_prompts
    templates = get_template_prompts(discipline_code=discipline)
    return {"templates": templates}


@router.put("/templates/{stage}")
async def save_template_endpoint(stage: str, body: dict):
    """Сохранить русский шаблон промпта в .claude/*.md (глобально для всех проектов)."""
    valid_stages = {"text_analysis", "block_analysis", "findings_merge", "optimization"}
    if stage not in valid_stages:
        raise HTTPException(400, f"Неизвестный этап: {stage}")
    content = body.get("content")
    if not content:
        raise HTTPException(400, "Пустой контент")
    from backend.app.pipeline.stages.prepare.task_builder import save_template
    save_template(stage, content)
    return {"status": "saved", "stage": stage}


@router.put("/templates/{stage}/en")
async def save_en_template_endpoint(stage: str, body: dict):
    """Сохранить английскую версию шаблона в .claude/en/*.md."""
    content = body.get("content")
    if not content:
        raise HTTPException(400, "Empty content")
    from backend.app.pipeline.stages.prepare.task_builder import save_en_template
    try:
        save_en_template(stage, content)
    except ValueError as e:
        raise HTTPException(400, str(e))
    return {"status": "saved", "stage": stage, "lang": "en"}


@router.get("/templates/sync")
async def get_templates_sync():
    """Статус синхронизации русских и английских шаблонов."""
    from backend.app.pipeline.stages.prepare.task_builder import check_template_sync
    sync = check_template_sync()
    out_of_sync = [s for s in sync if s["en_exists"] and not s["synced"]]
    missing_en = [s for s in sync if not s["en_exists"]]
    return {
        "templates": sync,
        "out_of_sync_count": len(out_of_sync),
        "missing_en_count": len(missing_en),
    }


@router.get("/live-status")
async def get_all_live_status():
    """Быстрый polling: live-статус всех запущенных задач + обновлённые batches."""
    # Ленивая очистка зомби-задач при каждом polling
    pipeline_manager.cleanup_zombies()

    running = {}
    for pid, job in pipeline_manager.active_jobs.items():
        running[pid] = {
            "stage": job.stage.value,
            "status": job.status.value,
            "progress_current": job.progress_current,
            "progress_total": job.progress_total,
            "started_at": job.started_at,
            # Heartbeat & ETA
            "last_heartbeat": job.last_heartbeat,
            "batch_started_at": job.batch_started_at,
            "eta_sec": pipeline_manager._calculate_eta(job),
        }

    # Очередённые проекты (pending в _batch_queue) — фронту тоже надо их видеть,
    # иначе после клика "Запустить аудит" дашборд молчит до того, как worker
    # дойдёт до проекта. stage="queued" — отдельный sentinel, фронт рендерит
    # как "В очереди" и не показывает спиннер активного этапа.
    queue = pipeline_manager.get_batch_queue()
    if queue and queue.status == "running":
        for it in queue.items:
            if it.status == "pending" and it.project_id not in running:
                running[it.project_id] = {
                    "stage": "queued",
                    "status": "queued",
                    "progress_current": 0,
                    "progress_total": 0,
                    "started_at": None,
                    "last_heartbeat": None,
                    "batch_started_at": None,
                    "eta_sec": None,
                    "action": it.action,
                    "retry_stage": it.retry_stage,
                }

    # Также отдаём актуальные completed_batches для всех проектов
    batches_info = {}
    for pid, entry in project_service.iter_project_dirs():
        output_dir = entry / "_output"
        batches_file = output_dir / "block_batches.json"
        batch_prefix = "block_batch"
        if not batches_file.exists():
            batches_file = output_dir / "tile_batches.json"
            batch_prefix = "tile_batch"
        if not batches_file.exists():
            continue
        try:
            with open(batches_file, "r", encoding="utf-8") as f:
                bd = json.load(f)
            total = bd.get("total_batches", len(bd.get("batches", [])))
            completed = 0
            for i in range(1, total + 1):
                bf = output_dir / f"{batch_prefix}_{i:03d}.json"
                if bf.exists() and bf.stat().st_size > 100:
                    completed += 1
            batches_info[pid] = {"total": total, "completed": completed}
        except Exception:
            pass

    # Данные о потреблении токенов
    from backend.app.services.common.usage_service import usage_tracker
    try:
        usage = usage_tracker.get_counters().model_dump()
    except Exception:
        usage = None

    pause = pipeline_manager.get_pause_status()

    return {"running": running, "batches": batches_info, "usage": usage, "paused": pause["paused"], "pause_mode": pause.get("mode")}


# ─── Логи проектов ───


def _resolve_log_path_for_version(
    project_id: str,
    version_id: Optional[str],
) -> Path:
    """Версия-aware путь к `audit_log.jsonl`.

    - `version_id=None` → latest version (для нового V2-проекта это V2);
    - `version_id="v1"` → root `_output/audit_log.jsonl`;
    - `version_id="v2"` → `_versions/v2/_output/audit_log.jsonl`;
    - неизвестная версия → 404.

    Без fallback на V1: если V2 audit ещё не писал лог, GET вернёт пустой
    результат, но НЕ покажет V1-лог пользователю (это сбивает с толку и
    создаёт впечатление, что V2 audit что-то делал, хотя нет).
    """
    from backend.app.services.common import version_service
    try:
        output_dir = version_service.resolve_version_output_dir(
            project_id, version_id=version_id,
        )
    except version_service.VersionNotFoundError as e:
        raise HTTPException(404, str(e))
    except FileNotFoundError as e:
        raise HTTPException(404, str(e))
    return output_dir / "audit_log.jsonl"


@router.get("/{project_id:path}/log")
async def get_project_log(
    project_id: str,
    limit: int = 500,
    offset: int = 0,
    version_id: Optional[str] = Query(
        None,
        description="Версия лога (v1/v2/...); по умолчанию latest. "
                    "Без fallback на V1: V2 без лога вернёт пустой результат.",
    ),
):
    """Получить персистентный лог аудита из audit_log.jsonl (version-aware)."""
    log_path = _resolve_log_path_for_version(project_id, version_id)
    if not log_path.exists():
        return {"entries": [], "total": 0, "has_more": False}

    entries = []
    try:
        with open(log_path, "r", encoding="utf-8") as f:
            all_lines = f.readlines()
        total = len(all_lines)
        # Берём последние `limit` записей (или с offset)
        if offset == 0:
            # По умолчанию — последние N записей
            start = max(0, total - limit)
            selected = all_lines[start:]
        else:
            selected = all_lines[offset:offset + limit]

        for line in selected:
            line = line.strip()
            if not line:
                continue
            try:
                entries.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    except OSError:
        return {"entries": [], "total": 0, "has_more": False}

    return {"entries": entries, "total": total, "has_more": total > limit}


@router.delete("/{project_id:path}/log")
async def clear_project_log(
    project_id: str,
    version_id: Optional[str] = Query(
        None,
        description="Версия лога (v1/v2/...); по умолчанию latest. "
                    "DELETE V2 НЕ удаляет V1-лог.",
    ),
):
    """Очистить лог аудита проекта (version-aware)."""
    log_path = _resolve_log_path_for_version(project_id, version_id)
    if log_path.exists():
        log_path.unlink()
    return {"status": "ok"}


# ─── Динамические роуты /{project_id}/... ───

@router.get("/{project_id:path}/prompts")
async def get_prompts(
    project_id: str,
    discipline: str = Query(None, description="Код дисциплины (EOM, OV и т.д.)"),
):
    """Получить все промпты (resolved) для проекта."""
    _check_project(project_id)
    from backend.app.pipeline.stages.prepare.task_builder import get_resolved_prompts
    prompts = get_resolved_prompts(project_id, discipline_override=discipline)
    return {"prompts": prompts}


@router.put("/{project_id:path}/prompts/{stage}")
async def save_prompt(project_id: str, stage: str, body: dict):
    """Сохранить кастомный промпт для этапа."""
    _check_project(project_id)
    valid_stages = {"text_analysis", "block_analysis", "findings_merge", "optimization"}
    if stage not in valid_stages:
        raise HTTPException(400, f"Неизвестный этап: {stage}")
    from backend.app.pipeline.stages.prepare.task_builder import save_prompt_override
    content = body.get("content")
    save_prompt_override(project_id, stage, content)
    return {"status": "saved", "stage": stage}


@router.delete("/{project_id:path}/prompts/{stage}")
async def reset_prompt(project_id: str, stage: str):
    """Сбросить кастомный промпт к стандартному."""
    _check_project(project_id)
    from backend.app.pipeline.stages.prepare.task_builder import save_prompt_override
    save_prompt_override(project_id, stage, None)
    return {"status": "reset", "stage": stage}


@router.post("/{project_id:path}/prepare")
async def prepare_project(
    project_id: str,
    version_id: Optional[str] = Query(None, description="Версия (v1/v2/...), по умолчанию latest"),
):
    """Запустить подготовку проекта (текст + тайлы)."""
    _check_project(project_id, version_id)
    try:
        job = await pipeline_manager.start_prepare(project_id, version_id=version_id)
        return {"status": "started", "job": job.model_dump()}
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/{project_id:path}/tile-audit")
async def start_tile_audit(
    project_id: str,
    start_from: int = Query(1, description="Начать с пакета N"),
    version_id: Optional[str] = Query(None),
):
    """Запустить пакетный анализ тайлов."""
    _check_project(project_id, version_id)
    try:
        job = await pipeline_manager.start_tile_audit(
            project_id, start_from=start_from, version_id=version_id,
        )
        return {"status": "started", "job": job.model_dump()}
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/{project_id:path}/main-audit")
async def start_main_audit(project_id: str, version_id: Optional[str] = Query(None)):
    """Запустить основной аудит (Claude CLI)."""
    _check_project(project_id, version_id)
    try:
        job = await pipeline_manager.start_main_audit(project_id, version_id=version_id)
        return {"status": "started", "job": job.model_dump()}
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/{project_id:path}/full-audit")
async def start_audit(
    project_id: str,
    version_id: Optional[str] = Query(None),
    investigation: bool = Query(False),
):
    """Аудит (OCR): кроп блоков → текст → все блоки → свод → нормы."""
    _check_project(project_id, version_id)
    try:
        job = await pipeline_manager.start_audit(
            project_id, version_id=version_id, investigation=investigation,
        )
        return {
            "status": "started",
            "job": job.model_dump(),
        }
    except RuntimeError as e:
        raise HTTPException(409, str(e))


# Legacy aliases
@router.post("/{project_id:path}/standard-audit")
async def start_standard_audit(project_id: str, version_id: Optional[str] = Query(None)):
    return await start_audit(project_id, version_id)

@router.post("/{project_id:path}/pro-audit")
async def start_pro_audit(project_id: str, version_id: Optional[str] = Query(None)):
    return await start_audit(project_id, version_id)


@router.get("/{project_id:path}/resume-info")
async def get_resume_info(project_id: str, version_id: Optional[str] = Query(None)):
    """Определить, с какого этапа можно продолжить пайплайн."""
    _check_project(project_id, version_id)
    info = pipeline_manager.detect_resume_stage(project_id, version_id=version_id)
    return info


@router.post("/{project_id:path}/resume")
async def resume_pipeline(
    project_id: str,
    version_id: Optional[str] = Query(None),
):
    """Продолжить пайплайн с места ошибки/остановки."""
    _check_project(project_id, version_id)
    try:
        job = await pipeline_manager.resume_pipeline(project_id, version_id=version_id)
        return {
            "status": "started",
            "job": job.model_dump(),
        }
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/{project_id:path}/start-from")
async def start_from_stage(
    project_id: str,
    stage: str = Query(..., description="Этап: prepare, gemma_enrichment, text_analysis, block_analysis, findings_merge, norm_verify, excel"),
    version_id: Optional[str] = Query(None),
):
    """Запустить конвейер с указанного этапа (все последующие пересчитываются)."""
    _check_project(project_id, version_id)
    try:
        job = await pipeline_manager.start_from_stage(
            project_id, stage, version_id=version_id,
        )
        return {
            "status": "started",
            "job": job.model_dump(),
        }
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/{project_id:path}/verify-norms")
async def start_norm_verification(project_id: str, version_id: Optional[str] = Query(None)):
    """Запустить верификацию нормативных ссылок через WebSearch."""
    _check_project(project_id, version_id)
    try:
        job = await pipeline_manager.start_norm_verify(project_id, version_id=version_id)
        return {"status": "started", "job": job.model_dump()}
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/{project_id:path}/prepare-data")
async def prepare_data_endpoint(
    project_id: str,
    force: bool = False,
    parallelism: int | None = None,
    model: str | None = None,
    timeout: int | None = None,
    version_id: Optional[str] = None,
):
    """Запустить «Подготовить данные» = crop PNG + локальный контекст блоков.

    Прогресс публикуется в WebSocket (ws/audit/{project_id}) с stage="prepare_data".
    Возвращает immediately с status=started — клиент следит по WS.
    """
    _check_project(project_id, version_id)
    from backend.app.pipeline.stages.prepare.prepare_service import start_prepare_data
    result = await start_prepare_data(
        project_id,
        force=force,
        parallelism=parallelism,
        model=model,
        timeout=timeout,
        version_id=version_id,
    )
    if result.get("status") == "already_running":
        raise HTTPException(409, "prepare_data уже запущен для этого проекта")
    return result


@router.get("/{project_id:path}/prepare-data/status")
async def prepare_data_status(project_id: str):
    """Текущий статус prepare_data (running + позиция в очереди + последний результат)."""
    from backend.app.pipeline.stages.prepare.prepare_service import get_prepare_status
    return get_prepare_status(project_id)


@router.get("/prepare-data/queue")
async def prepare_data_queue():
    """Глобальная очередь prepare-задач (с per-project прогрессом)."""
    from backend.app.pipeline.stages.prepare.prepare_service import get_global_queue
    return get_global_queue()


@router.post("/prepare-data/queue/clear")
async def prepare_data_queue_clear():
    """Очистить из очереди завершённые/упавшие/пропущенные задачи."""
    from backend.app.pipeline.stages.prepare.prepare_service import clear_completed_from_queue
    removed = clear_completed_from_queue()
    return {"removed": removed}


# prepare-data/queue/{pause,resume,cancel} зарегистрированы вверху файла,
# чтобы /{project_id:path}/resume не перехватывал их


@router.post("/{project_id:path}/crop-blocks-only")
async def crop_blocks_only(project_id: str, force: bool = False):
    """Запустить только кроп графических блоков (без полного аудита).

    Используется для предпросмотра качества блоков перед запуском аудита.
    Не пишет в pipeline_log — это утилитарная операция.
    """
    _check_project(project_id)
    project_dir = resolve_project_dir(project_id)
    from backend.app.core.config import BLOCKS_SCRIPT, BASE_DIR
    args = ["python", str(BLOCKS_SCRIPT), "crop", str(project_dir)]
    if force:
        args.append("--force")

    proc = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        cwd=str(BASE_DIR),
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=300)
    except asyncio.TimeoutError:
        proc.kill()
        raise HTTPException(504, "Таймаут кропа блоков (>5 мин)")

    out = stdout.decode("utf-8", errors="replace") if stdout else ""
    err = stderr.decode("utf-8", errors="replace") if stderr else ""

    if proc.returncode != 0:
        raise HTTPException(500, f"blocks.py crop вернул код {proc.returncode}: {err[-500:] or out[-500:]}")

    # Парсим итоговую строку JSON-вывода
    summary = {"total_blocks": 0, "cropped": 0, "skipped": 0, "errors": 0}
    for line in reversed(out.splitlines()):
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                summary = json.loads(line)
                break
            except json.JSONDecodeError:
                pass

    return {"status": "ok", "project_id": project_id, "summary": summary}


@router.get("/{project_id:path}/status")
async def get_audit_status(project_id: str):
    """Получить текущий статус аудита."""
    job = pipeline_manager.get_job(project_id)
    status = project_service.get_project_status(project_id)
    return {
        "project_id": project_id,
        "is_running": pipeline_manager.is_running(project_id),
        "current_job": job.model_dump() if job else None,
        "pipeline": status.pipeline.model_dump() if status else None,
    }


@router.post("/{project_id:path}/retry/{stage}")
async def retry_stage(
    project_id: str,
    stage: str,
    version_id: Optional[str] = Query(None),
):
    """Повторить конкретный этап конвейера."""
    _check_project(project_id, version_id)

    stage_to_pipeline_stage = {
        "crop_blocks": "prepare",
        "block_context": "gemma_enrichment",
        "gemma_enrichment": "gemma_enrichment",
        "text_analysis": "text_analysis",
        "block_analysis": "block_analysis",
        "findings_merge": "findings_merge",
        "findings_critic": "findings_review",
        "findings_review": "findings_review",
        "findings_corrector": "findings_review",
        "debt_control": "debt_control",
        "decision_carryover": "decision_carryover",
        "prepare": "prepare",
        "tile_audit": "block_analysis",
        "main_audit": "findings_merge",
    }

    if stage in stage_to_pipeline_stage:
        async def _starter():
            return await pipeline_manager.start_from_stage(
                project_id, stage_to_pipeline_stage[stage], version_id=version_id,
            )
    elif stage == "norm_verify" or stage == "norm_requote":
        async def _starter():
            return await pipeline_manager.start_norm_verify(project_id, version_id=version_id)
    elif stage == "optimization":
        async def _starter():
            return await pipeline_manager.start_optimization(project_id, version_id=version_id)
    elif stage == "optimization_critic" or stage == "optimization_corrector":
        async def _starter():
            return await pipeline_manager.start_optimization_review(project_id, version_id=version_id)
    else:
        raise HTTPException(400, f"Этап '{stage}' не поддерживает повтор")

    try:
        job = await _starter()
        return {
            "status": "started",
            "stage": stage,
            "job": job.model_dump(),
        }
    except RuntimeError as e:
        raise HTTPException(409, str(e))


@router.post("/{project_id:path}/skip/{stage}")
async def skip_stage(project_id: str, stage: str):
    """Пропустить ошибочный этап (пометить как skipped)."""
    _check_project(project_id)

    valid_stages = {"crop_blocks", "text_analysis", "block_analysis", "findings_merge", "norm_verify", "excel",
                     "tile_audit", "main_audit", "prepare"}  # + legacy aliases
    if stage not in valid_stages:
        raise HTTPException(400, f"Этап '{stage}' нельзя пропустить")

    pipeline_manager._update_pipeline_log(
        project_id, stage, "skipped", message="Пропущен пользователем"
    )
    return {"status": "skipped", "stage": stage}


@router.delete("/{project_id:path}/cancel")
async def cancel_audit(project_id: str):
    """Отменить запущенный аудит."""
    success = await pipeline_manager.cancel(project_id)
    if not success:
        raise HTTPException(404, f"Нет запущенного аудита для '{project_id}'")
    return {"status": "cancelled"}


def _reject_non_auditable(project_id: str) -> None:
    """409 для документа ИРД: аудит и подготовка данных по нему не запускаются."""
    if not project_service.is_project_auditable(project_id):
        raise HTTPException(
            409,
            f"Документ '{project_id}' относится к исходно-разрешительной "
            f"документации (ИРД): аудит по нему не запускается",
        )


def _check_project(project_id: str, version_id: Optional[str] = None):
    """Проверка существования проекта (и опционально — валидной версии).

    Запуск аудита требует наличия PDF в папке выбранной версии:
    - V1 / legacy: PDF в корне проекта (как и раньше);
    - V2+: PDF/MD в `_versions/v{N}/`; если их нет — `409`, чтобы UI мог
      подсказать пользователю сначала загрузить файлы через
      `POST /api/projects/{id}/versions/{vid}/files`.

    fallback на PDF из V1 запрещён.
    """
    from backend.app.services.common import version_service
    status = project_service.get_project_status(project_id, version_id=version_id)
    if not status:
        raise HTTPException(404, f"Проект '{project_id}' не найден")
    _reject_non_auditable(project_id)
    # Валидируем version_id явно
    if version_id:
        proj_dir = project_service.resolve_project_dir(project_id)
        try:
            version_service.get_version_entry(proj_dir, project_id, version_id)
        except version_service.VersionNotFoundError as e:
            raise HTTPException(404, str(e))

    # Проверяем именно ту версию, которую планируется запускать.
    effective_vid = version_id or status.version_id
    readiness = version_service.version_audit_readiness(project_id, effective_vid)
    if not readiness["can_run_audit"]:
        # Для V1 формулировка такая же, как была (совместимость UI).
        if effective_vid in (None, "v1"):
            raise HTTPException(
                400, f"В проекте '{project_id}' отсутствует PDF файл"
            )
        raise HTTPException(
            409,
            f"В версии '{effective_vid}' проекта '{project_id}' нет исходных "
            f"PDF/MD файлов. Загрузите их через POST /api/projects/{{id}}/"
            f"versions/{effective_vid}/files перед запуском аудита."
        )


@router.get("/model/astra-parallelism")
async def get_astra_parallelism():
    from backend.app.services.llm.astra_parallelism import get_mode
    return {"mode": get_mode()}


@router.post("/model/astra-parallelism")
async def set_astra_parallelism(request: dict):
    from backend.app.services.llm.astra_parallelism import set_mode
    mode = request.get("mode")
    if mode not in ("limited_2", "classic"):
        raise HTTPException(status_code=422, detail="Unknown Astra parallelism mode")
    set_mode(mode)
    return {"mode": mode}
