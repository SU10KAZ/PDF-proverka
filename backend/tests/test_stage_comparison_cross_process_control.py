"""Управление прогоном V3 и очередью пар из другого процесса (этап 1 выноса V3).

10.12.2026: прогоны ProjectChange V3 идут в потоках backend и при идущих
прогонах портал отвечал минутами, а любая выкатка обрывала анализ. Перед
выносом прогонов в отдельный процесс управление ими перестаёт опираться только
на память backend:

* «Остановить анализ» передаётся файлом-заявкой, если прогон ведёт другой
  процесс (замок пары держит живой исполнитель);
* очередь дорожки, которую ведёт другой процесс, не помечается «прервано»;
* остановка очереди, записанная другим процессом, соблюдается;
* «подписка занята отдельным запуском» видна по state.json + замку пары.

«Другой процесс» здесь настоящий: замки держит дочерний python.
"""
from __future__ import annotations

import subprocess
import sys
import threading
import time
from contextlib import contextmanager

import pytest

from backend.tests.project_change_v3 import generic_fixture as gf

_HOLDER = (
    "import fcntl, sys, time\n"
    "f = open(sys.argv[1], 'a+')\n"
    "fcntl.flock(f.fileno(), fcntl.LOCK_EX)\n"
    "print('locked', flush=True)\n"
    "time.sleep(60)\n"
)


@contextmanager
def held_by_other_process(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen([sys.executable, "-c", _HOLDER, str(path)], stdout=subprocess.PIPE, text=True)
    try:
        assert proc.stdout.readline().strip() == "locked"
        yield proc
    finally:
        proc.kill()
        proc.wait(10)
        proc.stdout.close()


@pytest.fixture
def env(tmp_path, monkeypatch):
    root = tmp_path / "comparison"
    root.mkdir()
    monkeypatch.setenv("COMPARISON_ROOT", str(root))
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "astra62,sol62,opus55,sonnet55,agy_neon")
    built = gf.build_comparison(tmp_path)
    from backend.app.services.stage_comparison import production_batch as B
    from backend.app.services.stage_comparison import production_orchestrator as orch
    from backend.app.services.stage_comparison import production_store as S
    from backend.app.services.stage_comparison import paths

    monkeypatch.setattr(orch, "CANCEL_REQUEST_POLL_SECONDS", 0.05)
    killed: list[str] = []
    monkeypatch.setattr(orch.ai_gateway, "kill_live_processes", lambda run_id="": killed.append(run_id) or 0)
    yield {"sid": built["session_id"], "built": built, "B": B, "orch": orch, "S": S, "paths": paths,
           "killed": killed}
    for key, thread in list(B._threads.items()):
        if key[0] == built["session_id"]:
            thread.join(5)


def _running_state(env, pair_id, *, profile="opus55", run_id="run-remote"):
    env["S"].save_artifact(env["sid"], pair_id, "state", {
        "kind": "stage_comparison_production_state", "session_id": env["sid"], "pair_id": pair_id,
        "status": "RUNNING", "engine": "projectchange_v3", "run_id": run_id,
        "provenance": {"model_profile": profile},
    })


def _pair_lock(env, pair_id):
    return env["paths"].production_dir(env["sid"], pair_id) / ".pair.lock"


def _wait_for(predicate, seconds=3.0):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


# ─── Остановка прогона ───

def test_cancel_of_run_held_by_another_process_is_delivered_as_request_file(env):
    orch, S, sid = env["orch"], env["S"], env["sid"]
    _running_state(env, "p1")
    with held_by_other_process(_pair_lock(env, "p1")):
        result = orch.cancel_production_comparison(sid, "p1", requested_by="engineer")
    assert result["cancelled"] is True and result["reason_code"] == "cancel_requested"
    assert result["delivery"] == "cancel_request_file" and result["run_id"] == "run-remote"
    request = S.read_cancel_request(sid, "p1")
    assert request["run_id"] == "run-remote" and request["requested_by"] == "engineer"
    assert request["requested_epoch"] <= time.time()


def test_running_state_without_live_runner_is_not_cancelled_by_file(env):
    orch, S, sid = env["orch"], env["S"], env["sid"]
    _running_state(env, "p1")  # исполнитель умер: state RUNNING, замок свободен
    result = orch.cancel_production_comparison(sid, "p1")
    assert result["cancelled"] is False and result["reason_code"] == "run_not_owned_by_this_process"
    assert S.read_cancel_request(sid, "p1") is None


def test_run_stops_on_request_file_and_cleans_it_up(env):
    orch, S, sid = env["orch"], env["S"], env["sid"]
    control = orch._register_run(sid, "p1", "run-1", model_run=True)
    try:
        S.write_cancel_request(sid, "p1", {"requested_by": "engineer", "requested_at": "t",
                                            "requested_epoch": time.time()})
        assert _wait_for(lambda: control.cancelled)
        assert control.requested_by == "engineer"
        assert env["killed"] == ["run-1"]
    finally:
        orch._release_run(control)
    assert S.read_cancel_request(sid, "p1") is None


def test_request_by_run_id_applies_even_if_clock_is_older(env):
    orch, S, sid = env["orch"], env["S"], env["sid"]
    control = orch._register_run(sid, "p1", "run-1")
    try:
        S.write_cancel_request(sid, "p1", {"run_id": "run-1", "requested_epoch": 0})
        assert _wait_for(lambda: control.cancelled)
    finally:
        orch._release_run(control)


def test_request_left_from_previous_run_does_not_stop_the_next_one(env):
    orch, S, sid = env["orch"], env["S"], env["sid"]
    S.write_cancel_request(sid, "p1", {"run_id": "old-run", "requested_epoch": time.time() - 100})
    control = orch._register_run(sid, "p1", "run-2")
    try:
        time.sleep(0.3)
        assert not control.cancelled
    finally:
        orch._release_run(control)
    # чужая (не этому прогону) заявка не удаляется этим прогоном
    assert S.read_cancel_request(sid, "p1")["run_id"] == "old-run"


def test_watcher_stops_when_run_is_released(env):
    orch, sid = env["orch"], env["sid"]
    control = orch._register_run(sid, "p1", "run-1")
    orch._release_run(control)
    assert _wait_for(lambda: not any(t.name == "cancel-watch-p1" and t.is_alive()
                                     for t in threading.enumerate()), seconds=2)


# ─── Очередь пар ───

def _batch(B, sid, lane="codex", *, stop_requested=False, statuses=("RUNNING", "QUEUED")):
    batch = {"kind": B.KIND, "schema_version": 2, "batch_id": "b1", "status": "RUNNING", "lane": lane,
             "model_profile": "astra62", "created_at": "2026-12-10T00:00:00+00:00",
             "stop_requested": stop_requested,
             "items": [{"label": f"P{i}", "left_pdf": f"l{i}", "right_pdf": f"r{i}", "status": st,
                        "pair_id": None, "started_at": None, "finished_at": None}
                       for i, st in enumerate(statuses)]}
    B._write(sid, batch)
    return batch


def test_queue_led_by_another_process_is_not_marked_interrupted(env):
    B, sid = env["B"], env["sid"]
    _batch(B, sid)
    with held_by_other_process(B._lane_lock_path(sid, "codex")):
        assert B.status(sid, "codex")["status"] == "RUNNING"
    # процесс-владелец умер — очередь честно «прервано»
    state = B.status(sid, "codex")
    assert state["status"] == "INTERRUPTED"
    assert {i["status"] for i in state["items"]} == {"INTERRUPTED"}


def test_new_pairs_are_appended_to_queue_of_another_process(env):
    B, sid, built = env["B"], env["sid"], env["built"]
    _batch(B, sid)
    pair = {"left_pdf": built["left"]["pdf_path"], "right_pdf": built["right"]["pdf_path"], "label": "OV"}
    with held_by_other_process(B._lane_lock_path(sid, "codex")):
        result = B.start(sid, [pair], ai_mode=None, model_profile="astra62",
                         runner=lambda *a, **k: pytest.fail("второй исполнитель дорожки запущен"))
        assert result["added"] == 1 and result["batch_id"] == "b1"
        assert (sid, "codex") not in B._threads
        assert [i["status"] for i in B.status(sid, "codex")["items"]] == ["RUNNING", "QUEUED", "QUEUED"]


def test_stop_written_by_another_process_is_honoured(env):
    B, sid = env["B"], env["sid"]
    _batch(B, sid, stop_requested=True, statuses=("COMPLETED", "QUEUED", "QUEUED"))
    event = threading.Event()
    assert B._next(sid, "codex", "b1", event) is None
    assert event.is_set()
    state = B._read(sid, "codex")
    assert state["status"] == "STOPPED"
    assert [i["status"] for i in state["items"]] == ["COMPLETED", "STOPPED", "STOPPED"]


def test_worker_holds_lane_lock_while_queue_runs(env, monkeypatch):
    B, sid = env["B"], env["sid"]
    _batch(B, sid, statuses=("QUEUED",))
    started, release = threading.Event(), threading.Event()

    def runner(*_a, **_k):
        started.set()
        release.wait(5)
        return {"status": "COMPLETED"}

    monkeypatch.setattr(B.store, "create_pair", lambda *a, **k: {"pair": {"id": "px"}})
    thread = threading.Thread(target=B._work, args=(sid, "codex", "b1", threading.Event(), runner))
    thread.start()
    try:
        assert started.wait(5)
        assert B._lane_lock_held(sid, "codex")
    finally:
        release.set()
        thread.join(5)
    assert not B._lane_lock_held(sid, "codex")
    assert B._read(sid, "codex")["status"] == "DONE"


def test_lane_is_busy_while_another_process_runs_a_pair_of_that_subscription(env):
    B, sid = env["B"], env["sid"]
    _running_state(env, "p-claude", profile="opus55")
    with held_by_other_process(_pair_lock(env, "p-claude")):
        assert B._foreign_run(sid, "claude") == "p-claude"
        assert B._foreign_run(sid, "codex") is None
    # исполнитель умер: state остался RUNNING, но дорожку он больше не занимает
    assert B._foreign_run(sid, "claude") is None


# ─── Сводка (сведение дублей) в исполнителе V3 ───
# 11.12.2026: сводка пары шла в исполнителе, а портал показывал «Сведение дублей
# прервано перезапуском портала», не опрашивал ход и не мог её остановить.

def _runner_consolidation(monkeypatch, env, pair_id):
    from backend.app.services.stage_comparison import v3_runner

    def find_live(kind, **match):
        if kind == "consolidation" and match == {"session_id": env["sid"], "pair_id": pair_id}:
            return {"kind": kind, "payload": match, "phase": "active"}
        return None
    monkeypatch.setattr(v3_runner, "find_live", find_live)


def test_consolidation_running_in_runner_is_live(env, monkeypatch):
    from backend.app.services.project_change_consolidator import stage

    stage._write(env["sid"], "p1", {"status": "RUNNING", "source_run_id": "r" * 32})
    assert stage.public_status(env["sid"], "p1", "r" * 32)["status"] == "INTERRUPTED"
    _runner_consolidation(monkeypatch, env, "p1")
    public = stage.public_status(env["sid"], "p1", "r" * 32)
    assert public["status"] == "RUNNING" and public["live"] is True


def test_cancel_of_consolidation_in_runner_is_delivered_as_request_file(env, monkeypatch):
    orch, S, sid = env["orch"], env["S"], env["sid"]
    S.save_artifact(sid, "p1", "state", {
        "kind": "stage_comparison_production_state", "session_id": sid, "pair_id": "p1",
        "status": "REVIEW", "engine": "projectchange_v3", "run_id": "run-done"})
    with held_by_other_process(_pair_lock(env, "p1")):
        assert orch.cancel_production_comparison(sid, "p1")["cancelled"] is False  # чужой замок без сводки
        _runner_consolidation(monkeypatch, env, "p1")
        result = orch.cancel_production_comparison(sid, "p1", requested_by="engineer")
    assert result["cancelled"] is True and result["delivery"] == "cancel_request_file"
    assert S.read_cancel_request(sid, "p1")["requested_by"] == "engineer"


# 11.12.2026 (Спартак, пара p5ee4b809e6): сводку начала очередь подписки (заявка
# «lane», не «consolidation») — портал показывал «прервано перезапуском», а кнопка
# «Свести дубли» молча получала 409. Живость теперь по pid в файле статуса.

@contextmanager
def _sleeper():
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        yield proc
    finally:
        proc.kill()
        proc.wait(10)


def _status_of_process(stage, sid, pair_id, pid):
    from backend.app.services.stage_comparison import v3_runner

    stage._write(sid, pair_id, {"status": "RUNNING", "source_run_id": "r" * 32,
                                "pid": pid, "pid_start_time": v3_runner._proc_start_time(pid)})


def test_consolidation_of_lane_process_is_live_by_pid(env):
    from backend.app.services.project_change_consolidator import stage

    with _sleeper() as proc:
        _status_of_process(stage, env["sid"], "p1", proc.pid)
        public = stage.public_status(env["sid"], "p1", "r" * 32)
        assert public["status"] == "RUNNING" and public["live"] is True
    # процесс умер, файл остался RUNNING — это и есть прерванное сведение
    assert stage.public_status(env["sid"], "p1", "r" * 32)["status"] == "INTERRUPTED"


def test_recycled_pid_is_not_taken_for_live_consolidation(env):
    from backend.app.services.project_change_consolidator import stage

    with _sleeper() as proc:
        stage._write(env["sid"], "p1", {"status": "RUNNING", "source_run_id": "r" * 32,
                                        "pid": proc.pid, "pid_start_time": "1"})
        assert stage.public_status(env["sid"], "p1", "r" * 32)["status"] == "INTERRUPTED"


def test_retry_while_lane_consolidates_is_conflict(env, monkeypatch):
    from backend.app.services.project_change_consolidator import stage
    from backend.app.services.stage_comparison import v3_runner

    orch, S, sid = env["orch"], env["S"], env["sid"]
    S.save_artifact(sid, "p1", "state", {
        "kind": "stage_comparison_production_state", "session_id": sid, "pair_id": "p1",
        "status": "REVIEW", "engine": "projectchange_v3", "run_id": "r" * 32, "reason_code": "v3_completed"})
    monkeypatch.setattr(v3_runner, "use_runner", lambda: True)
    submitted = []
    monkeypatch.setattr(v3_runner, "submit", lambda *a, **k: submitted.append(a) or {"request_id": "x"})
    with _sleeper() as proc:
        _status_of_process(stage, sid, "p1", proc.pid)
        with pytest.raises(S.ProductionConflictError):
            orch.start_consolidation_stage(sid, "p1")
    assert submitted == []


def test_consolidation_records_its_process(env, monkeypatch):
    import os

    from backend.app.services.project_change_consolidator import stage

    seen = {}
    real_write = stage._write

    def spy(session_id, pair_id, value):
        seen.setdefault("first", dict(value))
        return real_write(session_id, pair_id, value)
    monkeypatch.setattr(stage, "_write", spy)
    monkeypatch.setattr(stage, "enabled", lambda: True)
    monkeypatch.setattr(stage, "_drop_older", lambda *a, **k: None)
    state = {"reason_code": "v3_completed", "status": "REVIEW", "run_id": "r" * 32}

    class _Provider:
        model = provider = reasoning = None
    stage.run(env["sid"], "p1", state, provider=_Provider())  # дальше упадёт на чтении прогона — не важно
    assert seen["first"]["status"] == "RUNNING" and seen["first"]["pid"] == os.getpid()
    assert seen["first"]["pid_start_time"]
