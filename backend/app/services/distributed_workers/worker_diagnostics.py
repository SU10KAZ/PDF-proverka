"""Provider quota, event delivery and release compatibility diagnostics for audit workers."""
from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from backend.app.services.distributed_workers import provider_accounts, redaction
from backend.app.services.distributed_workers.settings import DistributedWorkersSettings


def _finite_number(value: Any) -> Optional[float]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _percent(value: Any) -> Optional[float]:
    number = _finite_number(value)
    if number is None or number < 0 or number > 100:
        return None
    return round(number, 1)


def _iso(value: Any) -> Optional[str]:
    number = _finite_number(value)
    if number is None or number <= 0:
        return None
    try:
        return datetime.fromtimestamp(number, tz=timezone.utc).isoformat()
    except (OverflowError, OSError, ValueError):
        return None


def _duration_label(seconds: Any) -> str:
    number = _finite_number(seconds)
    if number is None:
        return "—"
    total = max(0, int(number))
    if total < 60:
        return f"{total} сек"
    minutes = total // 60
    if minutes < 60:
        return f"{minutes} мин"
    hours, remainder = divmod(minutes, 60)
    if hours < 24:
        return f"{hours} ч {remainder} мин" if remainder else f"{hours} ч"
    days, hours = divmod(hours, 24)
    return f"{days} д {hours} ч" if hours else f"{days} д"


def _safe_text(value: Any, *, limit: int = 500) -> Optional[str]:
    if value is None:
        return None
    text = redaction.redact(str(value))[:limit].strip()
    return text or None


#: Подписи окон лимита. Имя окна приходит от воркера, но ПОКАЗЫВАЕМ мы только
#: то, что знаем: незнакомое окно подписывается собственным идентификатором, а
#: не догадкой о его длительности.
_QUOTA_WINDOW_LABELS: dict[str, str] = {
    "five_hour": "5 часов",
    "seven_day": "7 дней",
}


def _quota_windows(quota: dict[str, Any], *, now: float) -> list[dict[str, Any]]:
    """Окна лимита в порядке «самое ограничивающее первым».

    Порядок не косметика: первый элемент — то, что показывает компактная
    карточка, и он обязан совпадать с числом в `percentageRemaining`.
    """
    raw: list[Any] = []
    primary = quota.get("primary_window")
    if isinstance(primary, dict):
        raw.append(primary)
    for item in (quota.get("secondary_windows") or [])[:12]:
        if isinstance(item, dict):
            raw.append(item)

    out: list[dict[str, Any]] = []
    for item in raw:
        window_id = _safe_text(item.get("window_id"), limit=64)
        if not window_id:
            continue
        remaining = _percent(item.get("remaining_pct"))
        used = _percent(item.get("used_pct"))
        reset = _finite_number(item.get("reset_at"))
        out.append({
            "windowId": window_id,
            "label": _QUOTA_WINDOW_LABELS.get(window_id, window_id),
            "remainingPercent": remaining,
            # «Использовано» показывается рядом с остатком намеренно: именно
            # это число приходит от источника, и по нему сверяются с UI CLI.
            "usedPercent": used,
            "resetAt": _iso(reset),
            "resetIn": (
                _duration_label(reset - now) if reset is not None and reset >= now else None
            ),
        })
    out.sort(key=lambda row: (
        row["remainingPercent"] if row["remainingPercent"] is not None else 101.0
    ))
    return out


def _quota_reason(
    *,
    provider: str,
    quota: dict[str, Any],
    remaining: Optional[float],
    stale: bool,
    blocked: bool,
    entitlement_blocked: bool = False,
) -> Optional[str]:
    """Код причины для интерфейса.

    Сначала — код, присланный воркером: он знает, чего именно не хватило
    (файла, поля, знакомой формы). Если кода нет — а по нынешнему проводному
    контракту он и не доезжает, — причина выводится из состояния снимка. Вывод
    сознательно консервативен: там, где центр не может отличить «кеша нет» от
    «форма незнакома», он говорит общее «нет безопасного источника», а не
    выбирает наугад более конкретную из двух версий.
    """
    reported = _safe_text(quota.get("reason_code"), limit=64)
    if reported in provider_accounts.QUOTA_REASON_CODES:
        return reported
    if entitlement_blocked:
        return "organization_subscription_access_disabled"
    source = str(quota.get("source") or "")
    if remaining is not None and source == "local_usage_statistics":
        return "local_cache_stale" if stale else "local_cache_available"
    if remaining is None and provider == "claude" and not blocked:
        return "no_safe_supported_source"
    return None


def _provider_quota(
    state: Optional[dict[str, Any]], *, settings: DistributedWorkersSettings, now: float
) -> dict[str, Any]:
    if state is None:
        return {
            "availability": "unknown", "percentageRemaining": None,
            "resetAt": None, "resetIn": None, "status": "unknown",
            "source": None, "confidence": None, "isEstimated": False,
            "usedToday": None, "stale": True,
        }
    quota = state.get("quota") if isinstance(state.get("quota"), dict) else {}
    observed = _finite_number(quota.get("observed_at") or state.get("observed_at"))
    stale = observed is None or (now - observed) > max(60, int(settings.quota_stale_sec))
    quota_state = str(quota.get("quota_state") or state.get("quota_state") or "unknown")
    install = str(state.get("installation_status") or "unknown")
    auth = str(state.get("auth_state") or "unknown")
    policy = str(state.get("policy_state") or "unknown")
    inference_allowed = bool(state.get("inference_allowed"))
    auth_blocked = auth in {"logged_out", "expired", "auth_required", "error", "missing"}
    install_blocked = install in {"broken", "error"}
    policy_blocked = policy not in {"allowed"}
    quota_blocked = quota_state in {"limited", "cooldown", "auth_required", "policy_blocked", "error"}
    inference_capable = bool(inference_allowed) and not policy_blocked and not auth_blocked
    if install == "missing" and inference_capable:
        install_blocked = False
    blocked = install_blocked or auth_blocked or policy_blocked or quota_blocked
    if install == "not_observed":
        # СПЯЩАЯ ВЕТКА. Работающий шлюз ui-real-16c533a7 приводит состояние к
        # `installed/missing/broken`, поэтому `not_observed` сюда сегодня не
        # доходит; код лежит готовым к будущей выкатке шлюза (12I.3, принятый
        # остаточный дефект). Смысл: отсутствия наблюдения мало, чтобы
        # объявить провайдера заблокированным по установке или входу, — но
        # ДОКАЗАННЫЙ запрет политики или исчерпанный лимит остаются в силе.
        blocked = policy_blocked or quota_blocked

    # ГОТОВНОСТЬ ПРОВАЙДЕРА и НАЛИЧИЕ РАЗРЕШЕНИЯ НА ВЫЗОВ — разные вопросы.
    # `inference_allowed` означает «прямо сейчас есть выданный грант на вызов
    # модели», а гранты выпускаются под КОНКРЕТНУЮ попытку и по её завершении
    # истекают. У простаивающего воркера их нет никогда. Пока доступность
    # выводилась из этого поля, исправно установленный и авторизованный
    # провайдер показывался как «неизвестно» ровно в том состоянии, в котором
    # воркер и должен находиться между заданиями. Это и была вторая половина
    # противоречия 12H: инференс в аудите работал, а экран уверял, что
    # провайдер недоступен. Доступность определяется тем, что проверяемо без
    # задания: CLI установлен, вход выполнен, политика разрешает, лимит не
    # исчерпан. Разрешение на вызов остаётся отдельным полем.
    # «Ещё не опрашивали» — отдельный исход, а не «недоступен». Воркер шлёт
    # его в окне между стартом агента и первым завершённым опросом. Смешивать
    # его с `unavailable` значит показывать оператору аварию там, где просто
    # нет наблюдения.
    not_observed = install == "not_observed"
    if blocked:
        # Доказанный блокер ПЕРВЫМ: запрет политики и исчерпанный лимит
        # известны и без опроса CLI, и прятать их за «ещё не опрашивали»
        # значит скрывать от оператора настоящую причину простоя.
        availability = "unavailable"
    elif not_observed:
        availability = "unknown"
    elif install == "installed" and auth in {"logged_in", "ready"}:
        availability = "available"
    else:
        availability = "unknown"

    remaining = _percent(quota.get("estimated_remaining_pct"))
    reset = _finite_number(quota.get("next_reset_at"))
    # ДОКАЗАННЫЙ отказ провайдера отличается от запрета нашей политики ровно
    # одним полем: `policy_state` остаётся `allowed`, а квота приходит
    # заблокированной. Различать обязательно — оператору нужны разные действия:
    # снять собственный запрет либо идти к администратору организации.
    entitlement_blocked = (
        quota_state == "policy_blocked" and policy == "allowed"
        and auth in {"logged_in", "ready"}
    )
    status = "unknown"
    if entitlement_blocked:
        status = "entitlement_blocked"
    elif blocked:
        status = "unavailable"
    elif not_observed:
        status = "not_observed"
    elif stale:
        status = "stale"
    elif remaining is not None:
        status = "critical" if remaining < 15 else "warning" if remaining < 25 else "ok"
    elif quota_state == "ready":
        status = "ok"
    windows = _quota_windows(quota, now=now)
    return {
        "availability": availability,
        "percentageRemaining": remaining,
        "resetAt": _iso(reset),
        "resetIn": _duration_label(reset - now) if reset is not None and reset >= now else None,
        "status": status,
        "quotaState": quota_state,
        "source": _safe_text(quota.get("source"), limit=80),
        "confidence": _safe_text(quota.get("confidence"), limit=32),
        # Стабильность КОНТРАКТА источника, а не достоверность числа. Для
        # недокументированного источника интерфейс обязан сказать об этом
        # прямо, иначе локальный кеш читается как официальный API.
        "sourceStability": _safe_text(quota.get("source_stability"), limit=32),
        # Все известные окна лимита. Компактная карточка показывает самое
        # ограничивающее, но экран «Лимиты» обязан показывать ВСЕ: недельное
        # окно, спрятанное за пятичасовым, — это скрытая причина простоя.
        "windows": windows,
        # Возраст ИМЕННО НАБЛЮДЕНИЯ. Момент, когда мы прочитали данные, здесь
        # не участвует: иначе восьмичасовой кеш выглядел бы свежим.
        "ageSec": None if observed is None else max(0, int(now - observed)),
        # Код причины: приехавший от воркера либо выведенный из состояния.
        # Текст собирается в интерфейсе по коду — свободные строки от воркера
        # в браузер не попадают.
        "reason": _quota_reason(
            provider=str(state.get("provider") or ""),
            quota=quota,
            remaining=remaining,
            stale=stale,
            blocked=blocked,
            entitlement_blocked=entitlement_blocked,
        ),
        # Вход выполнен, а работать нельзя — это ДВА разных факта, и интерфейс
        # обязан показать оба. Свернув их в «недоступен», мы отправили бы
        # оператора чинить авторизацию, которая исправна.
        "loggedIn": auth in {"logged_in", "ready"},
        "routeReady": not blocked and not entitlement_blocked,
        # «Оценка» — это когда число выведено нами, а не сообщено провайдером.
        # Контракт квот (quota.py) запрещает процент без
        # `raw_remaining_supported`, поэтому любое дошедшее сюда число —
        # ОТВЕТ ПРОВАЙДЕРА. Прежнее `remaining is not None` помечало оценкой
        # даже 11 % от codex app-server с confidence=high, то есть занижало
        # доверие к самому надёжному источнику из имеющихся.
        "isEstimated": remaining is not None and not bool(quota.get("raw_remaining_supported")),
        # No existing heartbeat field means "usage today"; never derive it
        # from a rolling-window remainder.
        "usedToday": None,
        "stale": stale,
        "observedAt": _iso(observed),
        "inferenceCapable": inference_capable,
    }


#: Насколько долго эксплуатационная сводка воркера считается свежей. Воркер
#: шлёт её раз в минуту, поэтому пять минут — это уже «данные устарели», а не
#: «ещё не успел».
RUNTIME_TELEMETRY_STALE_SEC = 300


def _event_outbox(runtime: dict[str, Any], *, now: float) -> dict[str, Any]:
    """Показания журнала событий воркера — фактические либо честное «нет данных».

    `null` в качестве значения на экране запрещён: он читается как «ноль» или
    как «сломалось». Состояние называется словом, а числа появляются только
    тогда, когда они действительно пришли.
    """
    unavailable = {
        "status": "unavailable",
        "lastWrittenSeq": None,
        "lastAckedSeq": None,
        "pending": None,
        "lastAckAt": None,
        "observedAt": None,
        "ageSec": None,
        "attempts": None,
    }
    outbox = runtime.get("event_outbox")
    if not isinstance(outbox, dict) or not outbox:
        return unavailable
    attempts = _finite_number(outbox.get("attempts"))
    written = _finite_number(outbox.get("last_written_seq"))
    acked = _finite_number(outbox.get("last_acked_seq"))
    pending = _finite_number(outbox.get("pending"))
    if written is None or acked is None or pending is None:
        return unavailable
    observed = _finite_number(runtime.get("at"))
    age = None if observed is None else max(0, int(now - observed))
    if age is not None and age > RUNTIME_TELEMETRY_STALE_SEC:
        status = "stale"
    elif int(pending) > 0:
        status = "pending"
    else:
        status = "synced"
    return {
        "status": status,
        "lastWrittenSeq": int(written),
        "lastAckedSeq": int(acked),
        "pending": int(pending),
        "lastAckAt": _iso(outbox.get("last_ack_at")),
        "observedAt": _iso(observed),
        "ageSec": age,
        # Сколько журналов посчитано. Без этого числа пара «записано/
        # подтверждено» (последняя попытка) и «ожидает» (все попытки) выглядят
        # арифметически противоречиво: 7/7 при ожидании 2.
        "attempts": int(attempts) if attempts is not None else None,
    }


def _release_manifest(path: Any) -> dict[str, Any]:
    """Манифест релиза с диска. Нечитаемый манифест — это «нет данных»."""
    if not path:
        return {}
    try:
        parsed = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


#: Что именно сравнивается при проверке совместимости. `agent_stream_v1.desc` —
#: ПОЛНЫЙ скомпилированный дескриптор протокола: номера и типы всех полей всех
#: сообщений. `descriptor_snapshot.json` для этого не годится — он перечисляет
#: только «критические» поля, и смена номера в ResultReady прошла бы мимо него,
#: показав оператору ложное «совместимо».
_WIRE_CONTRACT_FILES = (
    ("app", "contracts", "agent_stream", "v1", "agent_stream_v1.desc"),
    ("app", "contracts", "agent_stream", "v1", "agent_stream.proto"),
    ("app", "contracts", "agent_stream", "v1", "common.proto"),
)

#: Потолок чтения контрактных файлов. Дескриптор — десятки килобайт; всё, что
#: сильно больше, читать в память операторского запроса незачем.
_WIRE_FILE_MAX_BYTES = 4 * 1024 * 1024


def _wire_descriptor_sha(manifest_path: Any) -> Optional[str]:
    """Отпечаток КОНТРАКТА потока в дереве релиза.

    Совместимость центра и шлюза определяется проводом, а не совпадением строки
    версии: релизы законно расходятся, пока `agent_stream` в них побайтово
    одинаков. Читаются только данные — чужой код не импортируется и не
    исполняется. Отсутствие любого из файлов делает вердикт «неизвестно», а не
    «совместимо».
    """
    if not manifest_path:
        return None
    root = Path(manifest_path).parent
    digest = hashlib.sha256()
    for parts in _WIRE_CONTRACT_FILES:
        path = root.joinpath(*parts)
        try:
            if path.stat().st_size > _WIRE_FILE_MAX_BYTES:
                return None
            digest.update(path.read_bytes())
        except OSError:
            return None
    return digest.hexdigest()


def _schema_target(manifest: dict[str, Any]) -> Optional[int]:
    """Целевая версия схемы из манифеста — только если она правда число."""
    section = manifest.get("database_schema")
    if not isinstance(section, dict):
        return None
    target = section.get("target")
    return target if isinstance(target, int) and not isinstance(target, bool) else None


def _release_compatibility(*, settings: DistributedWorkersSettings) -> dict[str, Any]:
    """Разъезд релизов центра и шлюза: показать раздельно и назвать вердикт.

    Одинаковая строка релиза НЕ является целью. Цель — общий провод и общая
    схема базы. Пока они совпадают, разница релизов допустима, и гнать выкатку
    шлюза ради косметики значит трогать работающий сервис без причины.
    """
    center = _release_manifest(settings.center_release_manifest)
    gateway = _release_manifest(settings.gateway_release_manifest)
    center_wire = _wire_descriptor_sha(settings.center_release_manifest)
    gateway_wire = _wire_descriptor_sha(settings.gateway_release_manifest)
    center_schema = _schema_target(center)
    gateway_schema = _schema_target(gateway)

    if not center or not gateway or center_wire is None or gateway_wire is None:
        status, reason = "unknown", "манифест релиза центра или шлюза недоступен"
    elif center_wire != gateway_wire:
        status, reason = "mismatch", "контракт Agent Stream в релизах различается"
    elif center_schema != gateway_schema:
        status, reason = "mismatch", "целевая версия схемы базы различается"
    elif center.get("release_id") == gateway.get("release_id"):
        status, reason = "ok", "релизы совпадают"
    else:
        status, reason = "ok", (
            "релизы различаются, но провод Agent Stream и схема базы совпадают"
        )
    return {
        "centerRelease": _safe_text(center.get("release_id"), limit=64),
        "centerCommit": _safe_text(center.get("commit"), limit=40),
        "gatewayRelease": _safe_text(gateway.get("release_id"), limit=64),
        "gatewayCommit": _safe_text(gateway.get("commit"), limit=40),
        "wireContractMatches": (
            None if center_wire is None or gateway_wire is None else center_wire == gateway_wire
        ),
        "schemaTarget": center_schema,
        "status": status,
        "reason": reason,
    }
