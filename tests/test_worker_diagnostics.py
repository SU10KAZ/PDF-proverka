"""Worker diagnostics and portal route boundaries."""
from pathlib import Path
import time


def test_dispatcher_is_not_registered_in_portal_or_worker_api():
    from backend.app.api.routers import audit_workers_admin
    root = Path(__file__).resolve().parents[1] / "frontend"
    portal = (root / "index.html").read_text() + (root / "static/js/app.js").read_text()
    assert "DistributedFeature" not in portal and "/distributed" not in portal
    assert "Диспетчер" not in portal
    assert "navigate('/queue')" in portal
    routes = [r.path for r in audit_workers_admin.router.routes]
    assert routes and not any("/distributed/" in path for path in routes)


def test_disabled_intake_is_not_a_slot_count_mismatch():
    """Выключенный приём — это политика центра, а не расхождение в счёте.

    Раньше число воркера сравнивалось с `center_free`, куда уже вложены
    политические запреты. Оператор, выключивший приём, немедленно получал
    предупреждение «одна из сторон считает не то» — при полном согласии сторон
    о том, СКОЛЬКО слотов существует. Ровно это состояние (физически свободен
    1, к назначению 0) этап 12I.1 делает штатным.
    """
    from backend.app.services.distributed_workers import slots

    worker = {
        "worker_id": "wrk_test", "registration_status": "approved",
        "intake_enabled": 0, "connection_status": "online",
        "configured_max_slots": 1, "worker_reported_max_slots": 1,
        "calculated_free_slots": 1,
    }
    limit = slots.effective_limit(worker)
    usage = slots.SlotUsage(occupied=0, awaiting=0, unproven=0)
    view = slots.build_slot_view(worker, usage, limit)

    assert view["physical_free_slots"] == 1      # слот физически есть
    assert view["effective_free_slots"] == 0     # но назначать нельзя
    assert view["slot_count_mismatch"] is False  # и это НЕ расхождение
    assert view["limit_binding"] == "operator_intake"


def test_real_slot_count_mismatch_is_still_reported():
    """Настоящее расхождение обязано остаться видимым.

    Проверка нужна, чтобы исправление предыдущего теста не превратилось в
    «молчать всегда»: воркер, обещающий больше слотов, чем есть физически, —
    по-прежнему повод для предупреждения.
    """
    from backend.app.services.distributed_workers import slots

    worker = {
        "worker_id": "wrk_test", "registration_status": "approved",
        "intake_enabled": 1, "connection_status": "online",
        "configured_max_slots": 1, "worker_reported_max_slots": 1,
        "calculated_free_slots": 2,
    }
    limit = slots.effective_limit(worker)
    usage = slots.SlotUsage(occupied=0, awaiting=0, unproven=0)
    view = slots.build_slot_view(worker, usage, limit)

    assert view["slot_count_mismatch"] is True
    assert view["slot_count_mismatch_direction"] == "worker_claims_more"
    assert view["slot_count_mismatch_hint"]


def test_idle_worker_provider_is_available_not_unknown():
    """Простой воркер не делает исправного провайдера «неизвестным».

    Это вторая половина противоречия 12H: инференс в реальном аудите работал, а
    экран показывал провайдера недоступным. Причина — доступность выводилась из
    `inference_allowed`, то есть из наличия ВЫДАННОГО ГРАНТА на вызов модели.
    Гранты выпускаются под конкретную попытку и по её завершении истекают, так
    что у простаивающего воркера их нет никогда.
    """
    from backend.app.services.distributed_workers import worker_diagnostics
    from backend.app.services.distributed_workers.settings import get_settings

    state = {
        "installation_status": "installed",
        "auth_state": "logged_in",
        "policy_state": "allowed",
        "inference_allowed": False,          # грантов нет: воркер простаивает
        "observed_at": time.time(),
        "quota": {"quota_state": "unknown", "source": "unavailable",
                  "confidence": "none", "observed_at": time.time()},
    }
    view = worker_diagnostics._provider_quota(
        state, settings=get_settings(), now=time.time()
    )
    assert view["availability"] == "available"
    # Отсутствие разрешения на вызов при этом остаётся видимым отдельно.
    assert view["inferenceCapable"] is False


def test_blocked_provider_is_still_unavailable():
    """Обратная сторона: настоящая блокировка обязана остаться видимой."""
    from backend.app.services.distributed_workers import worker_diagnostics
    from backend.app.services.distributed_workers.settings import get_settings

    for broken in (
        {"auth_state": "logged_out"},
        {"policy_state": "denied"},
        {"installation_status": "broken"},
    ):
        state = {
            "installation_status": "installed", "auth_state": "logged_in",
            "policy_state": "allowed", "inference_allowed": True,
            "observed_at": time.time(),
            "quota": {"quota_state": "ready", "source": "unavailable",
                      "confidence": "none", "observed_at": time.time()},
            **broken,
        }
        view = worker_diagnostics._provider_quota(
            state, settings=get_settings(), now=time.time()
        )
        assert view["availability"] == "unavailable", broken


def test_reported_quota_is_not_marked_as_estimate():
    """Число от провайдера — не оценка.

    Контракт квот запрещает процент без `raw_remaining_supported`, поэтому
    любой дошедший до экрана процент сообщён самим провайдером. Пометка
    «оценка» занижала доверие к самому надёжному источнику из имеющихся.
    """
    from backend.app.services.distributed_workers import worker_diagnostics
    from backend.app.services.distributed_workers.settings import get_settings

    now = time.time()
    view = worker_diagnostics._provider_quota(
        {
            "installation_status": "installed", "auth_state": "logged_in",
            "policy_state": "allowed", "inference_allowed": False,
            "observed_at": now,
            "quota": {
                "quota_state": "ready", "source": "official_app_server_rpc",
                "confidence": "high", "estimated_remaining_pct": 11.0,
                "raw_remaining_supported": True, "next_reset_at": now + 3600,
                "observed_at": now,
            },
        },
        settings=get_settings(), now=now,
    )
    assert view["percentageRemaining"] == 11.0
    assert view["isEstimated"] is False
    assert view["resetAt"] is not None
