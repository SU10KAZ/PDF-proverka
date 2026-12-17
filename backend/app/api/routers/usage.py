"""REST API для трекинга потребления токенов."""

from fastapi import APIRouter, Body, Depends, HTTPException

from backend.app.core.access import require_admin_dep
from backend.app.services.common.usage_service import (
    usage_tracker, global_scanner, paid_cost_tracker,
    WINDOW_5H_TOKEN_LIMIT, WEEKLY_TOKEN_LIMIT,
    WEEKLY_RESET_WEEKDAY, WEEKLY_RESET_HOUR_UTC,
)

# Расход подписки, деньги, разбивка по сотрудникам — служебные сведения
# администратора (план, этап 0).
router = APIRouter(prefix="/api/usage", tags=["usage"], dependencies=[Depends(require_admin_dep)])


@router.get("/weekly-limits")
def get_weekly_limits(refresh: bool = False):
    from backend.app.services.common.weekly_limits import weekly_limits
    return weekly_limits(refresh=refresh)


@router.get("/antigravity/auth")
def get_antigravity_auth_status():
    from backend.app.services.common import antigravity_auth
    return antigravity_auth.auth_status()


@router.post("/antigravity/auth/start")
def start_antigravity_auth():
    from backend.app.services.common import antigravity_auth
    try:
        return antigravity_auth.start_login()
    except (OSError, RuntimeError) as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@router.post("/antigravity/auth/complete")
def complete_antigravity_auth(payload: dict = Body(...)):
    from backend.app.services.common import antigravity_auth
    session_id = str((payload or {}).get("session_id") or "")
    code = str((payload or {}).get("code") or "")
    try:
        return antigravity_auth.complete_login(session_id, code)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except (OSError, RuntimeError) as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@router.post("/antigravity/auth/cancel")
def cancel_antigravity_auth():
    from backend.app.services.common import antigravity_auth
    return antigravity_auth.cancel_login()


@router.get("/counters")
async def get_counters():
    """Получить текущие значения трёх счётчиков (сессия, 5ч окно, неделя).
    Только вызовы через webapp."""
    return usage_tracker.get_counters().model_dump()


@router.get("/global")
def get_global_counters():
    """Глобальная статистика из ВСЕХ сессий Claude Code (парсинг JSONL).
    Формат как на дашборде Anthropic."""
    # A cache miss scans local JSONL files. Keep it in FastAPI's thread pool
    # so dashboard polling cannot block navigation or the health watchdog.
    return global_scanner.get_counters().model_dump()


@router.post("/global/refresh")
async def refresh_global():
    """Принудительно пересканировать JSONL."""
    global_scanner.invalidate_cache()
    return global_scanner.get_counters().model_dump()


@router.post("/global/limits")
async def update_limits(session_5h: int = 0, weekly_all: int = 0):
    """Обновить лимиты (для калибровки под реальные данные дашборда)."""
    global_scanner.set_limits(session_5h=session_5h, weekly_all=weekly_all)
    return {"status": "ok", "session_5h_limit": global_scanner.session_5h_limit,
            "weekly_all_limit": global_scanner.weekly_all_limit}


@router.post("/global/weekly-reset")
async def update_weekly_reset(
    weekday: int = WEEKLY_RESET_WEEKDAY,
    hour_utc: int = WEEKLY_RESET_HOUR_UTC,
):
    """Изменить день/время еженедельного сброса.
    weekday: 0=пн..6=вс, hour_utc: час UTC.
    По умолчанию — штатный сброс подписки: вс 21:00 UTC = пн 00:00 MSK."""
    global_scanner.set_weekly_reset(weekday=weekday, hour_utc=hour_utc)
    return {"status": "ok", "weekday": weekday, "hour_utc": hour_utc}


@router.post("/reset-session")
async def reset_session():
    """Сброс сессионного счётчика (только webapp)."""
    usage_tracker.reset_session()
    return {"status": "ok", "message": "Сессионный счётчик сброшен"}


@router.post("/clear-all")
async def clear_all_usage():
    """Полная очистка всех записей usage (счётчик на карточках проектов)
    и сброс отображаемых счётчиков (5ч / Все / Sonnet) в 0%."""
    usage_tracker.clear_all()
    global_scanner.clear_displayed_counters()
    return {"status": "ok", "message": "Все записи usage очищены"}


@router.post("/global/clear-display")
async def clear_displayed_counters():
    """Обнулить только отображаемые счётчики на дашборде (offsets),
    не трогая записи проектов."""
    global_scanner.clear_displayed_counters()
    return {"status": "ok", "counters": global_scanner.get_counters().model_dump()}


@router.post("/global/reset-offsets")
async def reset_offsets():
    """Сбросить пользовательские смещения (показывать «как есть»)."""
    global_scanner.clear_offsets()
    return {"status": "ok", "counters": global_scanner.get_counters().model_dump()}


@router.post("/global/set-percent")
async def set_percent(payload: dict = Body(...)):
    """Подкрутить смещение, чтобы отображаемый процент совпал с указанным.

    payload: {"scope": "session_5h"|"weekly_all"|"weekly_sonnet", "percent": 0..100}
    """
    scope = (payload or {}).get("scope")
    percent = (payload or {}).get("percent")
    if scope not in ("session_5h", "weekly_all", "weekly_sonnet"):
        raise HTTPException(status_code=400, detail="invalid scope")
    try:
        result = global_scanner.set_displayed_percent(scope, percent)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"status": "ok", "result": result,
            "counters": global_scanner.get_counters().model_dump()}


@router.get("/project/{project_id:path}")
async def get_project_usage(project_id: str):
    """Агрегация токенов по проекту: total + по этапам."""
    return usage_tracker.get_project_usage(project_id)


@router.get("/projects-summary")
def get_all_projects_usage():
    """Краткая сводка токенов по всем проектам (для дашборда)."""
    # FastAPI runs sync routes in its worker pool: filesystem aggregation must
    # not stall the event loop serving navigation and comparison requests.
    return usage_tracker.get_all_projects_usage()


@router.get("/history")
async def get_history(limit: int = 50):
    """Последние N записей потребления."""
    records = usage_tracker.get_recent(limit)
    return {"records": records}


@router.get("/paid-cost")
def get_paid_cost():
    """Текущие расходы на платные API (Gemini, GPT и др.)."""
    return paid_cost_tracker.get()


@router.post("/paid-cost/monthly/calibrate")
async def calibrate_paid_cost_month(payload: dict = Body(...)):
    """Сверить календарный месяц с фактической суммой биллинга.

    Body: ``{"amount_usd": 61.43, "month": "2026-08"}``.
    ``month`` необязателен и по умолчанию равен текущему календарному месяцу;
    будущие месяцы и невалидные/отрицательные суммы отклоняются.
    """
    if not isinstance(payload, dict) or "amount_usd" not in payload:
        raise HTTPException(status_code=400, detail="amount_usd is required")
    try:
        return paid_cost_tracker.calibrate_month(
            payload.get("amount_usd"),
            month=payload.get("month"),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/paid-cost/daily")
def get_paid_cost_daily(days: int = 30):
    """Дневной break-down платных расходов для dashboard.

    Объединяет два источника:
      - paid_cost.json daily_breakdown — агрегаты (total, by_model, by_stage,
        by_project, n_calls);
      - paid_cost_events.jsonl — детальные события за каждый день.

    Старые дни, для которых есть только агрегат без событий, помечаются
    `aggregated_only=true` и приходят с `events: []`.

    Контракт ответа:
      {
        "days": [
          {
            "date": "2026-05-16",
            "total_usd": 4.1951, "n_calls": 13,
            "by_model": {...}, "by_project": {...}, "by_stage": {...},
            "aggregated_only": false,
            "events": [ {ts, time, cost_usd, model, project_id, stage, ...} ],
            "events_truncated": false
          }, ...
        ],
        "window_days": 30,
        "totals": { "period_total_usd": ..., "period_calls": ... }
      }

    Args:
        days: окно в днях (по умолчанию 30, максимум 365).
    """
    from backend.app.services.llm.paid_cost_dashboard import (
        build_paid_cost_daily_dashboard,
    )
    days = max(1, min(int(days), 365))
    return build_paid_cost_daily_dashboard(days=days)


@router.post("/paid-cost/reset")
async def reset_paid_cost():
    """Обнулить отображаемый счётчик (total_lifetime сохраняется).

    Журналы paid_cost_events.jsonl / paid_api_blocked_events.jsonl
    НЕ очищаются reset'ом — это append-only forensic-источник.
    """
    paid_cost_tracker.reset_display()
    return paid_cost_tracker.get()


# ─── Paid API guard endpoints ────────────────────────────────────────


@router.get("/paid-cost/events")
def get_paid_cost_events(limit: int = 100):
    """Последние N успешных платных вызовов (append-only журнал).

    Источник истины для forensic: какой именно job/manual_run потратил деньги.
    Не truncate'ется при reset_display/clear_project_usage.
    """
    from backend.app.services.llm import paid_api_events
    limit = max(1, min(int(limit), 1000))
    return {"events": paid_api_events.read_paid_events_tail(limit=limit)}


@router.get("/paid-cost/blocked-events")
def get_paid_api_blocked_events(limit: int = 100):
    """Последние N заблокированных guard'ом попыток платных вызовов.

    Если этот список растёт — значит kill-switch выключен (PAID_API_ENABLED=false)
    или превышен daily limit. См. /paid-api/status.
    """
    from backend.app.services.llm import paid_api_events
    limit = max(1, min(int(limit), 1000))
    return {"events": paid_api_events.read_blocked_events_tail(limit=limit)}


@router.get("/paid-api/status")
def get_paid_api_status():
    """Снапшот kill-switch + сводка за сегодня.

    Возвращает:
      paid_api_enabled, daily_limit_usd, today_spent_usd, today_remaining_usd,
      blocked_events_count_today, last_paid_event, last_blocked_event.
    """
    from backend.app.services.llm.paid_api_guard import status_snapshot
    return status_snapshot()


@router.get("/subscription-by-person")
async def get_subscription_by_person(days: int = 7):
    """Расход подписки Claude по инженерам за последние N дней.

    Группирует JSONL Claude Code по папкам проектов → инженер
    (включая сотрудника Макшеев П.Ю.). Людмила и Кулик А.С. (выведен 02.12.2026) исключены.
    Токены — точные, стоимость — оценка по прайсу Claude.
    """
    import asyncio
    from backend.app.services.common.usage_service import scan_subscription_by_person
    days = max(1, min(int(days), 60))
    # Сканирование JSONL — блокирующее I/O; уводим в поток, чтобы не
    # подвешивать event loop (иначе вотчдог может убить бэкенд).
    return await asyncio.to_thread(scan_subscription_by_person, days)


@router.get("/config")
async def get_limits():
    """Текущие лимиты и настройки."""
    return {
        "window_5h_limit": global_scanner.session_5h_limit,
        "weekly_limit": global_scanner.weekly_all_limit,
        "weekly_reset_weekday": global_scanner.weekly_reset_weekday,
        "weekly_reset_hour_utc": global_scanner.weekly_reset_hour_utc,
        "plan": "Max 20x ($200/month)",
    }


@router.get("/comparison-storage")
def comparison_storage_catalog():
    from backend.app.services.stage_comparison.storage_admin import catalog
    return catalog()


@router.get("/comparison-storage/{object_id}")
def comparison_storage_preview(object_id: str):
    from backend.app.services.stage_comparison.storage_admin import inspect_project
    try:
        return inspect_project(object_id)
    except LookupError as exc:
        raise HTTPException(404, "Проект не найден") from exc


@router.post("/comparison-storage/{object_id}/cleanup")
def comparison_storage_cleanup(object_id: str, tokens: list[str] = Body(..., embed=True)):
    from backend.app.services.stage_comparison.storage_admin import inspect_project
    if not tokens or any(len(token) != 64 for token in tokens):
        raise HTTPException(400, "Сначала выполните расчёт")
    try:
        return inspect_project(object_id, approved=tokens)
    except LookupError as exc:
        raise HTTPException(404, "Проект не найден") from exc
