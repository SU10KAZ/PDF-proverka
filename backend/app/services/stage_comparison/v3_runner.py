"""Исполнитель прогонов ProjectChange V3 вне процесса backend.

10.12.2026: прогоны V3 шли в потоках backend. Пока они считались (подготовка
источников, разбор ответов), портал отвечал минутами, а любая выкатка
перезапускала backend и обрывала анализ. Теперь при включённом
``V3_EXTERNAL_RUNNER_ENABLED`` backend лишь кладёт заявку в файловую очередь,
а служба ``auditmanager-v3-runner`` запускает по каждой заявке отдельный
процесс из текущего релиза.

Каталог ``<COMPARISON_ROOT>/v3_runner``::

    requests/<id>.json   заявка ждёт исполнителя (пишет backend)
    active/<id>.json     заявку взял супервизор: pid процесса, релиз
    done/<id>.json       итог: код выхода, тип ошибки
    logs/<id>.log        вывод процесса заявки
    supervisor.lock      flock держит живой супервизор

Жив ли прогон, по-прежнему говорят замки пары и дорожки (этап 1), а не эти
файлы. Процесс заявки запускается в своей сессии; служба останавливается с
KillMode=process, поэтому рестарт супервизора идущие прогоны не трогает.
Новые заявки берут код из релиза, на который указывает ``current`` в момент
запуска, так что выкатка не требует рестарта службы.

Флаг выключен или супервизор не отвечает — backend выполняет V3 у себя, как
раньше.
"""
from __future__ import annotations

import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

try:  # pragma: no cover - Linux production path
    import fcntl as _fcntl
except Exception:  # pragma: no cover
    _fcntl = None

logger = logging.getLogger(__name__)

FLAG = "V3_EXTERNAL_RUNNER_ENABLED"
KINDS = ("lane", "pair_run", "consolidation", "selftest")
#: Заявка, взятая супервизором, считается живой до появления pid не дольше этого.
CLAIM_GRACE_SECONDS = 60.0
POLL_SECONDS = 1.0
KEEP_DONE_DAYS = 14
DEFAULT_RELEASE_LINK = "/home/coder/auditmanager/current"


# ─── Пути и флаг ───

def root() -> Path:
    from . import paths
    return paths.comparison_root_path() / "v3_runner"


def _dir(name: str) -> Path:
    path = root() / name
    path.mkdir(parents=True, exist_ok=True)
    return path


def enabled() -> bool:
    return os.environ.get(FLAG, "").strip().lower() in ("1", "true", "yes", "on")


def _now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _write_json(path: Path, payload: Mapping[str, Any]) -> None:
    tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex[:8]}.tmp")
    tmp.write_text(json.dumps(dict(payload), ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return value if isinstance(value, dict) else None


# ─── Живость супервизора и процессов ───

def _lock_held(path: Path) -> bool:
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


def supervisor_alive() -> bool:
    return _lock_held(root() / "supervisor.lock")


def use_runner() -> bool:
    """Отдавать V3 исполнителю: флаг включён и супервизор жив.

    Флаг включён, а супервизор не отвечает, — V3 идёт в backend, как раньше
    (анализ важнее, чем место его исполнения); в журнал — предупреждение.
    """
    if not enabled():
        return False
    if supervisor_alive():
        return True
    logger.warning("%s=1, но супервизор исполнителя V3 не отвечает: прогон идёт в backend", FLAG)
    return False


def _proc_start_time(pid: int) -> str | None:
    """Время старта процесса (поле 22 /proc/<pid>/stat): защита от повторного pid."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    try:
        return raw.rsplit(")", 1)[1].split()[19]
    except IndexError:
        return None


def _process_alive(record: Mapping[str, Any]) -> bool:
    pid = record.get("pid")
    if not isinstance(pid, int) or pid <= 0:
        # Заявку только что взяли: pid ещё не записан. Сразу после переименования
        # requests/ → active/ нет и claimed_at — тогда отсчёт от подачи заявки.
        try:
            since = (datetime.fromisoformat(str(record["claimed_at"])).timestamp()
                     if record.get("claimed_at") else float(record["submitted_epoch"]))
        except (KeyError, TypeError, ValueError):
            return False
        return time.time() - since < CLAIM_GRACE_SECONDS
    started = _proc_start_time(pid)
    if started is None:
        return False
    if record.get("pid_start_time") and record["pid_start_time"] != started:
        return False
    try:
        status = Path(f"/proc/{pid}/status").read_text(encoding="utf-8", errors="replace")
    except OSError:
        return False
    return "State:\tZ" not in status


# ─── Заявки (сторона backend) ───

def submit(kind: str, payload: Mapping[str, Any], *, requested_by: str | None = None) -> dict[str, Any]:
    if kind not in KINDS:
        raise ValueError(f"unknown runner request kind {kind!r}")
    request_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}_{kind}_{uuid.uuid4().hex[:10]}"
    record = {"request_id": request_id, "kind": kind, "payload": dict(payload),
              "requested_by": requested_by, "submitted_at": _now(), "submitted_epoch": time.time()}
    _write_json(_dir("requests") / f"{request_id}.json", record)
    logger.info("v3 runner: заявка %s %s", request_id, dict(payload))
    return record


def handles_engine() -> bool:
    """Исполнитель ведёт только V3; ручной откат на legacy остаётся в backend."""
    engine = os.environ.get("PROJECT_COMPARISON_ENGINE", "v3").strip().lower()
    return engine in {"v3", "projectchange_v3", "project_change_v3"}


def submit_pair_run(session_id: str, pair_id: str, options: Mapping[str, Any], *,
                    requested_by: str | None = None) -> dict[str, Any]:
    """Поставить прогон пары; конфликт — как у прогона в backend (замок занят)."""
    from . import production_orchestrator, production_store
    if (production_store.production_pair_runner_active(session_id, pair_id)
            or find_live("pair_run", session_id=session_id, pair_id=pair_id)
            or find_live("consolidation", session_id=session_id, pair_id=pair_id)):
        raise production_store.ProductionConflictError("production pair is being updated")
    record = submit("pair_run", {"session_id": session_id, "pair_id": pair_id, "options": dict(options)},
                    requested_by=requested_by)
    return {"status": "RUNNING", "progress": 0, "runner_pending": True, "run_id": None,
            "runner_request_id": record["request_id"], "session_id": session_id, "pair_id": pair_id,
            "message": production_orchestrator.RUNNER_PENDING_MESSAGE}


def _matches(record: Mapping[str, Any], kind: str, match: Mapping[str, Any]) -> bool:
    payload = record.get("payload") or {}
    return record.get("kind") == kind and all(payload.get(k) == v for k, v in match.items())


def _records(folder: str) -> Iterable[tuple[Path, dict[str, Any]]]:
    path = root() / folder
    if not path.is_dir():
        return []
    out = []
    for item in sorted(path.glob("*.json")):
        record = _read_json(item)
        if record is not None:
            out.append((item, record))
    return out


def find_live(kind: str, **match: Any) -> dict[str, Any] | None:
    """Ждущая или исполняемая заявка вида ``kind`` с такими полями payload."""
    for _path, record in _records("requests"):
        if _matches(record, kind, match):
            return {**record, "phase": "pending"}
    for _path, record in _records("active"):
        if _matches(record, kind, match) and _process_alive(record):
            return {**record, "phase": "active"}
    return None


def last_finished(kind: str, **match: Any) -> dict[str, Any] | None:
    found = [record for _path, record in _records("done") if _matches(record, kind, match)]
    return max(found, key=lambda r: float(r.get("submitted_epoch") or 0)) if found else None


def cancel_pending(kind: str, **match: Any) -> bool:
    """Снять ещё не взятую заявку. Взятую супервизором отменяют замки/заявка отмены."""
    for path, record in _records("requests"):
        if _matches(record, kind, match):
            try:
                path.unlink()
            except FileNotFoundError:
                continue  # супервизор успел взять — отмена пойдёт обычным путём
            _write_json(_dir("done") / path.name, {**record, "finished_at": _now(), "returncode": None,
                                                   "outcome": "cancelled_before_start"})
            return True
    return False


# ─── Супервизор ───

def _release_paths() -> tuple[list[str], str]:
    """Интерпретатор и каталог кода релиза, на который сейчас указывает ``current``.

    Путь релиза — РЕАЛЬНЫЙ (не через ``current``): по cwd/argv выкатка видит,
    что релиз используется, и не удаляет его, пока прогон идёт.
    """
    link = Path(os.environ.get("V3_RUNNER_RELEASE_LINK", DEFAULT_RELEASE_LINK))
    try:
        release = link.resolve(strict=True)
    except OSError:
        release = None
    if release and (release / "venv/bin/python").exists() and (release / "app").is_dir():
        return [str(release / "venv/bin/python")], str(release / "app")
    return [sys.executable], os.getcwd()


def _refreshed_env() -> dict[str, str]:
    """Окружение процесса заявки: окружение службы + перечитанные файлы настроек.

    Файлы из ``V3_RUNNER_REFRESH_ENV_FILES`` (через «:») перечитываются при
    каждом запуске: выбор моделей меняется без рестарта службы.
    """
    env = dict(os.environ)
    for name in filter(None, os.environ.get("V3_RUNNER_REFRESH_ENV_FILES", "").split(":")):
        try:
            lines = Path(name).read_text(encoding="utf-8").splitlines()
        except OSError:
            logger.warning("v3 runner: файл настроек %s не прочитан", name)
            continue
        for line in lines:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip().strip('"').strip("'")
    env["PYTHONUNBUFFERED"] = "1"
    return env


class Supervisor:
    def __init__(self) -> None:
        self._children: dict[str, subprocess.Popen] = {}
        self._stop = threading.Event()

    def stop(self, *_args: Any) -> None:
        self._stop.set()

    def _claim(self, path: Path, record: dict[str, Any]) -> None:
        active = _dir("active") / path.name
        try:
            os.rename(path, active)  # атомарно: backend мог снять заявку в этот момент
        except FileNotFoundError:
            return
        record = {**record, "claimed_at": _now()}
        _write_json(active, record)
        python, cwd = _release_paths()
        log_path = _dir("logs") / f"{record['request_id']}.log"
        try:
            with log_path.open("ab") as log:
                proc = subprocess.Popen(
                    [*python, "-m", "backend.app.services.stage_comparison.v3_runner", "child", str(active)],
                    cwd=cwd, env=_refreshed_env(), stdin=subprocess.DEVNULL, stdout=log,
                    stderr=subprocess.STDOUT, start_new_session=True,
                )
        except OSError as exc:
            logger.exception("v3 runner: не удалось запустить заявку %s", record["request_id"])
            self._finish(active, record, returncode=None, outcome="spawn_failed", error=type(exc).__name__)
            return
        self._children[record["request_id"]] = proc
        _write_json(active, {**record, "pid": proc.pid, "pid_start_time": _proc_start_time(proc.pid),
                             "release_python": python[0], "release_cwd": cwd})
        logger.info("v3 runner: заявка %s → pid %s (%s)", record["request_id"], proc.pid, cwd)

    def _finish(self, active: Path, record: Mapping[str, Any], *, returncode: int | None,
                outcome: str, error: str | None = None) -> None:
        done = _dir("done") / active.name
        if not done.exists():  # процесс заявки сам пишет итог; здесь — только если не успел
            _write_json(done, {**record, "finished_at": _now(), "returncode": returncode,
                               "outcome": outcome, "error": error})
        try:
            active.unlink()
        except FileNotFoundError:
            pass

    def _reap(self) -> None:
        for path, record in _records("active"):
            proc = self._children.get(str(record.get("request_id")))
            if proc is not None:
                code = proc.poll()
                if code is None:
                    continue
                self._children.pop(record["request_id"], None)
                self._finish(path, record, returncode=code,
                             outcome="completed" if code == 0 else "failed",
                             error=None if code == 0 else f"exit_{code}")
            elif not _process_alive(record):
                # процесс прошлого супервизора (до рестарта службы) завершился
                self._finish(path, record, returncode=None, outcome="exited", error=None)

    def _cleanup(self) -> None:
        horizon = time.time() - KEEP_DONE_DAYS * 86400
        for folder in ("done", "logs"):
            for path in (root() / folder).glob("*"):
                try:
                    if path.stat().st_mtime < horizon:
                        path.unlink()
                except OSError:
                    continue

    def tick(self) -> None:
        self._reap()
        for path, record in _records("requests"):
            if record.get("kind") in KINDS:
                self._claim(path, record)

    def serve(self) -> int:
        lock_path = root() / "supervisor.lock"
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        stream = lock_path.open("a+", encoding="utf-8")
        try:
            if _fcntl is not None:
                _fcntl.flock(stream.fileno(), _fcntl.LOCK_EX | _fcntl.LOCK_NB)
        except BlockingIOError:
            logger.error("v3 runner: супервизор уже запущен")
            return 2
        logger.info("v3 runner: супервизор запущен, каталог %s", root())
        last_cleanup = 0.0
        try:
            while not self._stop.is_set():
                try:
                    self.tick()
                    if time.time() - last_cleanup > 3600:
                        self._cleanup()
                        last_cleanup = time.time()
                except Exception:  # noqa: BLE001 — сбой одного шага не валит службу
                    logger.exception("v3 runner: ошибка шага супервизора")
                self._stop.wait(POLL_SECONDS)
        finally:
            stream.close()
        logger.info("v3 runner: супервизор остановлен; идущие прогоны продолжаются")
        return 0


# ─── Процесс заявки ───

def _run_selftest(payload: Mapping[str, Any]) -> None:
    time.sleep(float(payload.get("sleep") or 0))
    out = payload.get("out")
    if out:
        _write_json(Path(out), {"pid": os.getpid(), "cwd": os.getcwd(), "python": sys.executable,
                                "env_probe": os.environ.get(str(payload.get("env_probe") or ""), None)})
    if payload.get("fail"):
        raise RuntimeError("selftest failure requested")


def _handlers() -> dict[str, Callable[[Mapping[str, Any]], Any]]:
    def lane(p: Mapping[str, Any]) -> Any:
        from . import production_batch
        return production_batch.run_lane(p["session_id"], p["lane"], p["batch_id"])

    def pair_run(p: Mapping[str, Any]) -> Any:
        from . import production_orchestrator
        return production_orchestrator.run_production_comparison(
            p["session_id"], p["pair_id"], **dict(p.get("options") or {}))

    def consolidation(p: Mapping[str, Any]) -> Any:
        from . import production_orchestrator
        return production_orchestrator.run_consolidation_stage(p["session_id"], p["pair_id"])

    return {"lane": lane, "pair_run": pair_run, "consolidation": consolidation, "selftest": _run_selftest}


def run_child(active_path: str) -> int:
    active = Path(active_path)
    record = _read_json(active) or {}
    outcome, error, code = "completed", None, 0
    try:
        handler = _handlers()[str(record.get("kind"))]
        handler(record.get("payload") or {})
    except Exception as exc:  # noqa: BLE001 — итог пишется в done/, подробности — в лог
        logger.exception("v3 runner: заявка %s завершилась ошибкой", record.get("request_id"))
        outcome, error, code = "failed", type(exc).__name__, 1
    try:
        _write_json(_dir("done") / active.name, {**record, "finished_at": _now(), "returncode": code,
                                                 "outcome": outcome, "error": error})
    except OSError:
        logger.exception("v3 runner: итог заявки не записан")
    return code


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if argv[:1] == ["child"] and len(argv) == 2:
        return run_child(argv[1])
    if argv[:1] == ["serve"]:
        supervisor = Supervisor()
        signal.signal(signal.SIGTERM, supervisor.stop)
        signal.signal(signal.SIGINT, supervisor.stop)
        return supervisor.serve()
    if argv[:1] == ["status"]:
        print(json.dumps({"enabled": enabled(), "supervisor_alive": supervisor_alive(), "root": str(root()),
                          "pending": [r["request_id"] for _p, r in _records("requests")],
                          "active": [{"id": r["request_id"], "pid": r.get("pid"), "alive": _process_alive(r)}
                                     for _p, r in _records("active")]}, ensure_ascii=False, indent=2))
        return 0
    print("usage: python -m backend.app.services.stage_comparison.v3_runner serve|status|child <file>",
          file=sys.stderr)
    return 2


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
