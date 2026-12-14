"""Очереди анализа нескольких пар: выбранные пары сравниваются по одной.

Инженер отмечает пары на шаге «Загрузка документации» (или запускает одну пару
из меню строки), выбирает режим и модель, и сервер по очереди выполняет для
каждой пары прогон ``run_production_comparison`` (``DOCUMENT``).

У сессии независимые очереди — «дорожки» по подписке модели: Codex (Astra,
Sol), Claude (Opus, Sonnet) и Gemini (Neon через Antigravity). Подписки не
делят мощности, поэтому дорожки идут параллельно; внутри дорожки пары — строго
по одной. Дорожку определяет модель запуска (``ModelProfile.lane``).

Пока дорожка занята, новые пары той же подписки дописываются в конец её
очереди; режим, модель и параллельность у каждой пары свои. Анализ пары,
запущенный отдельно (вкладка «Изменения проекта», досборка) на той же
подписке, тоже занимает дорожку: очередь ждёт его окончания.

Очередь живёт в фоновом потоке процесса backend, поэтому вкладку можно
закрыть. Состояние пишется в ``<session>/production_batch_<дорожка>.json``
(прежний единый ``production_batch.json`` читается как история своей
дорожки); после перезапуска backend незавершённые пункты помечаются
«прервано», сами прогоны повторно не запускаются.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

try:  # pragma: no cover - Linux production path
    import fcntl as _fcntl
except Exception:  # pragma: no cover
    _fcntl = None

from backend.app.services.project_change_v3.parallel_calls import queue_calls

from . import paths as paths_mod
from . import production_store
from . import store

logger = logging.getLogger(__name__)

KIND = "stage_comparison_production_batch"
ACTIVE = "RUNNING"
FINAL_ITEM = {"PAUSED", "COMPLETED", "REVIEW", "FAILED", "CANCELLED", "STOPPED", "INTERRUPTED", "SKIPPED"}
MAX_ITEMS = 100
#: Настройки запуска пары: у каждой пары свои (пары дописываются в идущую очередь).
SETTINGS = ("ai_mode", "model_profile", "comparison_mode", "parallelism")
#: Как часто очередь проверяет, освободилась ли подписка от отдельного анализа.
WAIT_SECONDS = 15.0
#: Дорожки очереди = подписки моделей ProjectChange V3 (``ModelProfile.lane``).
LANES = ("codex", "claude", "gemini")
LANE_LABELS = {"codex": "Codex", "claude": "Claude", "gemini": "Gemini"}

_lock = threading.RLock()
_threads: dict[tuple[str, str], threading.Thread] = {}
_stop: dict[tuple[str, str], threading.Event] = {}


class BatchConflictError(RuntimeError):
    pass


_editing = threading.local()


@contextmanager
def _edit(session_id: str) -> Iterator[None]:
    """Serialize short file transactions with the external runner, including nested status reads."""
    with _lock:
        if _fcntl is None or getattr(_editing, "session", None) == session_id:
            yield
            return
        directory = paths_mod.session_dir(session_id)
        if not directory.exists():
            yield
            return
        with (directory / ".production_batch.edit.lock").open("a+") as stream:
            _fcntl.flock(stream.fileno(), _fcntl.LOCK_EX)
            _editing.session = session_id
            try:
                yield
            finally:
                _editing.session = None


def _now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def lane_for(model_profile: str | None) -> str:
    """Дорожка модели: разрешённый профиль установки или её модель по умолчанию."""
    from backend.app.services.project_change_v3.contracts import resolve_profile
    return resolve_profile(model_profile).lane


def _recorded_lane(batch: dict[str, Any]) -> str:
    """Дорожка уже записанной очереди (в т.ч. прежнего единого файла)."""
    lane = batch.get("lane")
    if lane in LANES:
        return lane
    from backend.app.services.project_change_v3.contracts import DEFAULT_PROFILE_KEY, MODEL_PROFILES
    profile = MODEL_PROFILES.get(str(batch.get("model_profile") or "")) or MODEL_PROFILES[DEFAULT_PROFILE_KEY]
    return profile.lane


def _check_lane(lane: str) -> str:
    if lane not in LANES:
        raise ValueError(f"unknown queue lane {lane!r}")
    return lane


def _legacy_path(session_id: str) -> Path:
    return paths_mod.session_dir(session_id) / "production_batch.json"


def _path(session_id: str, lane: str) -> Path:
    return paths_mod.session_dir(session_id) / f"production_batch_{_check_lane(lane)}.json"


def _write(session_id: str, batch: dict[str, Any]) -> None:
    lane = _recorded_lane(batch)
    batch["lane"] = lane
    path = _path(session_id, lane)
    if batch.get("delete_after_current") and batch.get("status") != ACTIVE:
        legacy = _load(_legacy_path(session_id))
        if legacy and _recorded_lane(legacy) == lane:
            _legacy_path(session_id).unlink(missing_ok=True)
        path.unlink(missing_ok=True)
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(batch, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(temporary, path)


def _load(path: Path) -> dict[str, Any] | None:
    try:
        batch = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return batch if isinstance(batch, dict) and batch.get("kind") == KIND else None


def _read(session_id: str, lane: str) -> dict[str, Any] | None:
    batch = _load(_path(session_id, lane))
    if batch is None:
        legacy = _load(_legacy_path(session_id))
        if legacy is not None and _recorded_lane(legacy) == lane:
            batch = legacy
    if batch is not None:
        batch["lane"] = lane
    return batch


def _lane_lock_path(session_id: str, lane: str) -> Path:
    return paths_mod.session_dir(session_id) / f".production_batch_{_check_lane(lane)}.lock"


@contextmanager
def _hold_lane_lock(session_id: str, lane: str) -> Iterator[None]:
    """Замок дорожки на всё время работы её очереди.

    По нему любой процесс видит, что очередь жива, даже если её ведёт другой
    процесс (исполнитель V3 вне backend). Упавший процесс снимает замок сам.
    """
    stream = None
    try:
        path = _lane_lock_path(session_id, lane)
        path.parent.mkdir(parents=True, exist_ok=True)
        stream = path.open("a+", encoding="utf-8")
        if _fcntl is not None:
            _fcntl.flock(stream.fileno(), _fcntl.LOCK_EX | _fcntl.LOCK_NB)
    except (OSError, BlockingIOError):
        logger.warning("production batch: lane lock unavailable session=%s lane=%s", session_id, lane)
        if stream is not None:
            stream.close()
            stream = None
    try:
        yield
    finally:
        if stream is not None:
            stream.close()  # закрытие снимает flock


def _lane_lock_held(session_id: str, lane: str) -> bool:
    path = _lane_lock_path(session_id, lane)
    if _fcntl is None or not path.exists():
        return False
    try:
        with path.open("a+", encoding="utf-8") as stream:
            try:
                _fcntl.flock(stream.fileno(), _fcntl.LOCK_EX | _fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            _fcntl.flock(stream.fileno(), _fcntl.LOCK_UN)
            return False
    except OSError:
        return False


def _alive(session_id: str, lane: str) -> bool:
    """Очередь дорожки ведёт поток этого процесса, живой процесс-владелец замка
    или её заявка ждёт исполнителя V3 (замок он возьмёт при запуске)."""
    thread = _threads.get((session_id, lane))
    if thread and thread.is_alive():
        return True
    if _lane_lock_held(session_id, lane):
        return True
    from . import v3_runner
    return v3_runner.find_live("lane", session_id=session_id, lane=lane) is not None


def _refresh_pair_statuses(session_id: str, batch: dict[str, Any]) -> None:
    """Present newer individual runs without rewriting the queue's history."""
    for item in batch.get("items") or []:
        if item.get("status") not in FINAL_ITEM or not item.get("pair_id"):
            continue
        state = production_store.load_artifact(session_id, item["pair_id"], "state") or {}
        try:
            newer = datetime.fromisoformat(state["started_at"]) > datetime.fromisoformat(
                item.get("finished_at") or item["started_at"])
        except (KeyError, TypeError, ValueError):
            newer = False
        same_run = bool(state.get("run_id") and state["run_id"] == item.get("run_id"))
        if not newer and not same_run:
            continue
        result = str(state.get("status") or "").upper()
        if state.get("reason_code") == "v3_cancelled":
            result = "CANCELLED"
        if result not in FINAL_ITEM | {"RUNNING"}:
            continue
        item.update(status=result, run_id=state.get("run_id"),
                    message=str(state.get("message") or "")[:500])
        item["completed_at"] = state.get("completed_at") or state.get("finished_at")
        if newer:
            item["started_at"] = state.get("started_at")
            item["finished_at"] = item["completed_at"]


def status(session_id: str, lane: str | None = None, *, repair: bool = True) -> dict[str, Any] | None:
    """Состояние очереди дорожки; очередь, потерянная при перезапуске, — «прервано».

    Без ``lane`` — сводная «главная» очередь для прежних клиентов: идущая, а если
    идущих нет — последняя по времени создания. ``repair=False`` — только чтение.
    """
    if lane is None:
        batches = statuses(session_id, repair=repair)
        running = [b for b in batches if b.get("status") == ACTIVE]
        pool = running or batches
        return max(pool, key=lambda b: str(b.get("created_at") or "")) if pool else None
    _check_lane(lane)
    with _edit(session_id):
        batch = _read(session_id, lane)
        # A runner started before deployment writes STOPPED instead of removing the queue.
        if batch and batch.get("delete_after_current") and batch.get("status") in {"STOPPED", "DONE"}:
            if repair:
                _write(session_id, batch)
            return None
        if repair and batch and batch.get("status") == ACTIVE and not _alive(session_id, lane):
            for item in batch.get("items") or []:
                if item.get("status") not in FINAL_ITEM:
                    item.update(status="INTERRUPTED", finished_at=_now(),
                                message="Очередь прервана перезапуском сервера; пара не анализировалась.")
            batch.update(status="INTERRUPTED", finished_at=_now())
            _write(session_id, batch)
            if batch.get("delete_after_current"):
                return None
        if batch:
            _refresh_pair_statuses(session_id, batch)
            batch["lane_label"] = LANE_LABELS[lane]
        return batch


def statuses(session_id: str, *, repair: bool = True) -> list[dict[str, Any]]:
    """Очереди всех дорожек сессии (только существующие), в порядке ``LANES``."""
    return [batch for lane in LANES if (batch := status(session_id, lane, repair=repair))]


def _active_keys(session_id: str, *, except_lane: str) -> dict[tuple[str, str], str]:
    """Пары, стоящие или идущие в других активных дорожках: ключ → дорожка."""
    taken: dict[tuple[str, str], str] = {}
    for lane in LANES:
        if lane == except_lane:
            continue
        batch = status(session_id, lane)
        if not batch or batch.get("status") != ACTIVE:
            continue
        for item in batch.get("items") or []:
            if item.get("status") in ("QUEUED", "RUNNING"):
                taken[(str(item.get("left_pdf") or ""), str(item.get("right_pdf") or ""))] = lane
    return taken


def start(session_id: str, pairs: list[dict[str, str]], *, ai_mode: str | None,
          model_profile: str | None, requested_by: str | None = None,
          comparison_mode: str = "standard",
          parallelism: int = 5, runner: Callable[..., dict[str, Any]] | None = None) -> dict[str, Any]:
    """Поставить пары в очередь дорожки модели.

    Дорожка свободна — заводится новая очередь, первая пара начинается сразу.
    Дорожка занята — пары дописываются в конец идущей очереди со своими
    режимом, моделью и параллельностью (ответ — эта очередь, ``added`` — сколько
    пар дописано).
    """
    from backend.app.services.project_change_v3.parallel_calls import ALLOWED_PARALLELISM
    if type(parallelism) is not int or parallelism not in ALLOWED_PARALLELISM:
        raise ValueError("parallelism must be 5, 10 or 20")
    if comparison_mode not in ("standard", "subjects", "hybrid"):
        raise ValueError("unknown comparison mode")
    if comparison_mode == "hybrid":
        from backend.app.services.project_change_v3 import hybrid_search
        from backend.app.services.project_change_v3.contracts import resolve_profile
        if not hybrid_search.allows(resolve_profile(model_profile)):
            raise ValueError("Режим «V2 — гибридный» недоступен для выбранной модели.")
    if store.get_session(session_id) is None:
        raise KeyError("session_not_found")
    items, seen = [], set()
    for pair in pairs:
        left, right = str(pair.get("left_pdf") or ""), str(pair.get("right_pdf") or "")
        if not left or not right or (left, right) in seen:
            continue
        seen.add((left, right))
        items.append({"left_pdf": left, "right_pdf": right, "label": str(pair.get("label") or "")[:200],
                      "pair_id": None, "status": "QUEUED", "message": "", "run_id": None,
                      "started_at": None, "finished_at": None, "queued_at": _now(),
                      "ai_mode": ai_mode, "model_profile": model_profile,
                      "comparison_mode": comparison_mode, "parallelism": parallelism})
    if not items:
        raise ValueError("Не выбрано ни одной пары документов.")
    if len(items) > MAX_ITEMS:
        raise ValueError(f"За один раз можно поставить не больше {MAX_ITEMS} пар.")
    lane = lane_for(model_profile)
    with _edit(session_id):
        taken = _active_keys(session_id, except_lane=lane)
        busy = [item["label"] or item["left_pdf"] for item in items
                if (item["left_pdf"], item["right_pdf"]) in taken]
        if busy:
            raise BatchConflictError("Пары уже стоят в другой очереди анализа: " + "; ".join(busy[:5])
                                     + (f" и ещё {len(busy) - 5}" if len(busy) > 5 else ""))
        current = status(session_id, lane)  # потерянная перезапуском очередь здесь становится «прервано»
        if current and current.get("status") == ACTIVE:
            return _append(session_id, lane, items)
        if any(b.get("pause_requested") and b["status"] == ACTIVE for b in statuses(session_id)):
            raise BatchConflictError("Сначала продолжите приостановленную очередь.")
        batch = {"kind": KIND, "schema_version": 2, "batch_id": uuid.uuid4().hex, "status": ACTIVE, "lane": lane,
                 "ai_mode": ai_mode, "model_profile": model_profile, "parallelism": parallelism, "requested_by": requested_by,
                 "comparison_mode": comparison_mode,
                 "created_at": _now(), "finished_at": None, "stop_requested": False, "items": items,
                 "pause_requested": False, "in_flight": 0}
        _write(session_id, batch)
        from . import v3_runner
        if runner is None and v3_runner.use_runner():
            # Очередь ведёт отдельный процесс исполнителя V3, не поток backend.
            v3_runner.submit("lane", {"session_id": session_id, "lane": lane, "batch_id": batch["batch_id"]},
                             requested_by=requested_by)
            return {**batch, "lane_label": LANE_LABELS[lane], "added": len(items), "executor": "v3_runner"}
        stop_event = threading.Event()
        _stop[(session_id, lane)] = stop_event
        thread = threading.Thread(target=_work, args=(session_id, lane, batch["batch_id"], stop_event, runner),
                                  name=f"production-batch-{session_id}-{lane}", daemon=True)
        _threads[(session_id, lane)] = thread
        thread.start()
        return {**batch, "lane_label": LANE_LABELS[lane], "added": len(items)}


def _append(session_id: str, lane: str, items: list[dict[str, Any]]) -> dict[str, Any]:
    """Дописать пары в конец идущей очереди дорожки (вызывается под ``_lock``)."""
    batch = _read(session_id, lane) or {}
    label = LANE_LABELS[lane]
    if batch.get("stop_requested"):
        raise BatchConflictError(f"Очередь {label} останавливается — поставьте пары после её остановки.")
    present = {(str(item.get("left_pdf") or ""), str(item.get("right_pdf") or ""))
               for item in batch.get("items") or [] if item.get("status") in ("QUEUED", "RUNNING")}
    fresh = [item for item in items if (item["left_pdf"], item["right_pdf"]) not in present]
    if not fresh:
        raise BatchConflictError(f"Выбранные пары уже стоят в очереди {label}.")
    waiting = sum(1 for item in batch.get("items") or [] if item.get("status") == "QUEUED")
    if waiting + len(fresh) > MAX_ITEMS:
        raise ValueError(f"В очереди {label} может ждать не больше {MAX_ITEMS} пар.")
    batch.setdefault("items", []).extend(fresh)
    batch["revision"] = batch.get("revision", 0) + 1
    _write(session_id, batch)
    return {**batch, "lane_label": label, "added": len(fresh)}


def set_paused(session_id: str, *, paused: bool, batch_ids: list[str]) -> None:
    """Change all active queues together, never a replacement queue from a stale tab."""
    with _edit(session_id):
        active = [batch for lane in LANES if (batch := _read(session_id, lane))
                  and batch.get("status") == ACTIVE and not batch.get("stop_requested")]
        if not active or {b["batch_id"] for b in active} != set(batch_ids):
            raise BatchConflictError("Очередь изменилась. Проверьте обновлённый список.")
        if any("in_flight" not in batch for batch in active):
            raise BatchConflictError("Пауза доступна для очередей, запущенных после обновления.")
        for batch in active:
            batch["pause_requested"] = paused
            _write(session_id, batch)


@contextmanager
def _model_call(session_id, lane, batch_id, cancelled):
    # Admission and pause use the same short transaction. Never hold it over I/O
    # with a provider, or while waiting for resume.
    while True:
        if cancelled():
            raise RuntimeError("Анализ остановлен")
        with _edit(session_id):
            batch = _read(session_id, lane)
            if not batch or batch["batch_id"] != batch_id or batch["status"] != ACTIVE:
                raise RuntimeError("Очередь завершена")
            if batch.get("cancel_pending"):
                raise RuntimeError("Анализ остановлен")
            if not batch.get("pause_requested"):
                batch["in_flight"] = batch.get("in_flight", 0) + 1
                _write(session_id, batch)
                break
        time.sleep(0.5)
    try:
        yield
    finally:
        with _edit(session_id):
            batch = _read(session_id, lane)
            if batch and batch["batch_id"] == batch_id:
                batch["in_flight"] -= 1
                _write(session_id, batch)


def remove(session_id: str, lane: str, *, batch_id: str, revision: int, index: int | None) -> None:
    """Remove one waiting pair or the queue record. Never touch project artifacts."""
    with _edit(session_id):
        batch = _read(session_id, lane)
        if not batch or batch.get("batch_id") != batch_id or batch.get("revision", 0) != revision:
            raise BatchConflictError("Состав очереди изменился. Проверьте обновлённый список.")
        items = batch["items"]
        if index is not None:
            if not 0 <= index < len(items) or items[index]["status"] != "QUEUED":
                raise BatchConflictError("Проект уже не ожидает запуска.")
            del items[index]
        if index is None or not items:
            batch.update(delete_after_current=True, stop_requested=True, pause_requested=False,
                         cancel_pending=batch.get("pause_requested") or batch.get("cancel_pending", False))
            batch["items"] = [item for item in items if item["status"] != "QUEUED"]
            if not any(item["status"] == "RUNNING" for item in batch["items"]):
                batch["status"] = "STOPPED"
        batch["revision"] = revision + 1
        _write(session_id, batch)


def stop(session_id: str, lane: str | None = None, *, cancel_current: bool = False,
         requested_by: str | None = None) -> dict[str, Any] | None:
    """Не начинать следующие пары; ``cancel_current`` — остановить и идущую.

    Без ``lane`` останавливаются все идущие очереди сессии.
    """
    for one in ([_check_lane(lane)] if lane else list(LANES)):
        _stop_lane(session_id, one, cancel_current=cancel_current, requested_by=requested_by)
    return status(session_id, lane)


def _stop_lane(session_id: str, lane: str, *, cancel_current: bool, requested_by: str | None) -> None:
    with _edit(session_id):
        batch = _read(session_id, lane)
        if not batch or batch.get("status") != ACTIVE:
            return
        event = _stop.get((session_id, lane))
        if event:
            event.set()
        batch.update(stop_requested=True, pause_requested=False,
                     cancel_pending=cancel_current or batch.get("cancel_pending", False))
        _write(session_id, batch)
        running = next((i for i in batch["items"] if i.get("status") == "RUNNING"), None)
    if cancel_current and running and running.get("pair_id"):
        from . import production_orchestrator
        try:
            production_orchestrator.cancel_production_comparison(
                session_id, running["pair_id"], requested_by=requested_by)
        except Exception:  # noqa: BLE001 — остановка очереди важнее отмены одной пары
            logger.exception("production batch: cancel of the current pair failed")


def _update(session_id: str, lane: str, batch_id: str, index: int | None = None,
            **fields: Any) -> dict[str, Any] | None:
    with _edit(session_id):
        batch = _read(session_id, lane)
        if not batch or batch.get("batch_id") != batch_id:
            return None
        if index is None:
            batch.update(fields)
        else:
            batch["items"][index].update(fields)
        _write(session_id, batch)
        return batch


def _state_profile(state: dict[str, Any]) -> str | None:
    return (state.get("provenance") or {}).get("model_profile") or state.get("model_profile")


def _file_model_runs(session_id: str) -> list[tuple[str, str | None]]:
    """Идущие прогоны V3 пар сессии в ЛЮБОМ процессе: state RUNNING + живой замок пары."""
    from .production_orchestrator import ACTIVE_RUN_STATUSES
    runs: list[tuple[str, str | None]] = []
    try:
        pair_dirs = sorted(p for p in paths_mod.pairs_root(session_id).iterdir() if p.is_dir())
    except OSError:
        return runs
    for pair_dir in pair_dirs:
        pair_id = pair_dir.name
        try:
            state = production_store.load_artifact(session_id, pair_id, "state") or {}
        except Exception:  # noqa: BLE001 — битое состояние одной пары не роняет очередь
            continue
        if state.get("engine") != "projectchange_v3" or state.get("status") not in ACTIVE_RUN_STATUSES:
            continue
        if production_store.production_pair_runner_active(session_id, pair_id):
            runs.append((pair_id, _state_profile(state)))
    return runs


def _foreign_run(session_id: str, lane: str) -> str | None:
    """Пара сессии, которую на подписке дорожки анализирует отдельный запуск."""
    from . import production_orchestrator
    candidates: dict[str, str | None] = {}
    for control in production_orchestrator.active_model_runs(session_id):
        profile = control.model_profile
        if not profile:  # модель установки или модель дособираемого прогона
            state = production_store.load_artifact(session_id, control.pair_id, "state") or {}
            profile = _state_profile(state)
        candidates[control.pair_id] = profile
    # Прогоны, которые ведёт другой процесс (в памяти этого их нет).
    for pair_id, profile in _file_model_runs(session_id):
        candidates.setdefault(pair_id, profile)
    for pair_id, profile in candidates.items():
        try:
            if lane_for(profile) == lane:
                return pair_id
        except ValueError:
            continue
    return None


def _pair_id(session_id: str, item: dict[str, Any]) -> str:
    view = store.find_pair(session_id, item["left_pdf"], item["right_pdf"]) or {}
    return str((view.get("pair") or view).get("id") or "")


def _next(session_id: str, lane: str, batch_id: str,
          stop_event: threading.Event) -> tuple[int, dict[str, Any] | None, int] | None:
    """Следующая пара очереди; пар нет — очередь закрывается (всё под ``_lock``,
    чтобы дописывание из ``start`` не попало в уже закрытую очередь)."""
    with _edit(session_id):
        batch = _read(session_id, lane)
        if not batch or batch.get("batch_id") != batch_id:
            return None
        items = batch.get("items") or []
        # Остановку мог записать другой процесс: в памяти его события нет.
        if batch.get("stop_requested"):
            stop_event.set()
        if stop_event.is_set():
            for item in items:
                if item.get("status") == "QUEUED":
                    item.update(status="STOPPED", finished_at=_now(),
                                message="Очередь остановлена до начала анализа этой пары.")
        index = next((i for i, item in enumerate(items) if item.get("status") == "QUEUED"), None)
        if index is None:
            batch.update(status="STOPPED" if stop_event.is_set() else "DONE", finished_at=_now(), waiting=None)
            _write(session_id, batch)
            if _threads.get((session_id, lane)) is threading.current_thread():
                _threads.pop((session_id, lane), None)
                _stop.pop((session_id, lane), None)
            return None
        if batch.get("pause_requested"):
            return index, None, batch.get("revision", 0)
        item = dict(items[index])
        for key in SETTINGS:  # пункты прежних очередей своих настроек не хранят
            if key not in item:
                item[key] = batch.get(key)
        return index, item, batch.get("revision", 0)


def run_lane(session_id: str, lane: str, batch_id: str) -> None:
    """Вести очередь дорожки в этом процессе (процесс заявки исполнителя V3)."""
    _check_lane(lane)
    if _lane_lock_held(session_id, lane):
        logger.warning("production batch: очередь %s/%s уже ведёт другой процесс", session_id, lane)
        return
    _work(session_id, lane, batch_id, threading.Event(), None)


def _work(session_id: str, lane: str, batch_id: str, stop_event: threading.Event,
          runner: Callable[..., dict[str, Any]] | None) -> None:
    with _hold_lane_lock(session_id, lane):
        _work_locked(session_id, lane, batch_id, stop_event, runner)


def _work_locked(session_id: str, lane: str, batch_id: str, stop_event: threading.Event,
                 runner: Callable[..., dict[str, Any]] | None) -> None:
    if runner is None:
        from .production_orchestrator import run_production_comparison as runner

    def update(index: int | None = None, **fields: Any) -> None:
        _update(session_id, lane, batch_id, index, **fields)

    try:
        while (picked := _next(session_id, lane, batch_id, stop_event)) is not None:
            index, item, revision = picked
            if item is None:  # очередь на паузе
                stop_event.wait(0.5)
                continue
            foreign = _foreign_run(session_id, lane)
            if foreign and foreign != _pair_id(session_id, item):
                update(waiting=f"ждёт: подписка {LANE_LABELS[lane]} занята анализом, запущенным отдельно")
                stop_event.wait(WAIT_SECONDS)
                continue
            # A removal or append during the subscription check invalidates the index.
            with _edit(session_id):
                current = _read(session_id, lane)
                if not current or current["batch_id"] != batch_id:
                    return
                if (current.get("revision", 0) != revision or current.get("stop_requested")
                        or current.get("pause_requested")):
                    continue
                if foreign:
                    update(index, status="SKIPPED", finished_at=_now(),
                           message="По этой паре уже идёт анализ, запущенный отдельно.")
                    continue
                current["waiting"] = None
                current["items"][index].update(status="RUNNING", started_at=_now(), message="Идёт анализ…")
                _write(session_id, current)
            try:
                view = store.create_pair(session_id, item["left_pdf"], item["right_pdf"])
                pair_id = str((view.get("pair") or view).get("id") or "")
                if not pair_id:
                    raise ValueError("пара не создана")
                update(index, pair_id=pair_id)
                with queue_calls(lambda cancelled: _model_call(session_id, lane, batch_id, cancelled)):
                    state = runner(session_id, pair_id, input_mode="DOCUMENT",
                                   ai_mode=item.get("ai_mode"), model_profile=item.get("model_profile"),
                                   comparison_mode=item.get("comparison_mode") or "standard",
                                   parallelism=item.get("parallelism") or 5) or {}
                result = str(state.get("status") or "FAILED").upper()
                if state.get("reason_code") == "v3_cancelled":
                    result = "CANCELLED"
                update(index, status=result if result in FINAL_ITEM else "COMPLETED",
                       run_id=state.get("run_id") or state.get("generation_run_id"), finished_at=_now(),
                       message=str(state.get("message") or "")[:500])
            except production_store.ProductionConflictError:
                update(index, status="SKIPPED", finished_at=_now(),
                       message="По этой паре уже идёт анализ, запущенный отдельно.")
            except Exception as exc:  # noqa: BLE001 — одна пара не должна ронять очередь
                logger.exception("production batch: pair %s failed", item.get("label"))
                update(index, status="FAILED", finished_at=_now(),
                       message=f"Анализ не выполнен ({type(exc).__name__}).")
    finally:
        with _lock:
            key = (session_id, lane)
            if _threads.get(key) is threading.current_thread():
                _threads.pop(key, None)
                _stop.pop(key, None)
