"""Исполнитель прогонов V3 вне backend (этап 2 выноса V3, 10.12.2026).

Заявка → супервизор → отдельный процесс из релиза. Процессы заявок здесь
настоящие (дочерний python), супервизор — в потоке теста.
"""
from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.tests.project_change_v3 import generic_fixture as gf
from backend.tests.test_stage_comparison_cross_process_control import held_by_other_process

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def env(tmp_path, monkeypatch):
    root = tmp_path / "comparison"
    root.mkdir()
    monkeypatch.setenv("COMPARISON_ROOT", str(root))
    monkeypatch.setenv("PROJECT_COMPARISON_ENGINE", "v3")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "astra62,sol62,opus55,sonnet55,agy_neon")
    monkeypatch.setenv("V3_RUNNER_RELEASE_LINK", str(tmp_path / "no-release"))  # код — из этого чекаута
    monkeypatch.chdir(REPO_ROOT)
    built = gf.build_comparison(tmp_path)
    from backend.app.services.stage_comparison import v3_runner as R
    yield {"R": R, "tmp": tmp_path, "built": built, "sid": built["session_id"]}


@pytest.fixture
def supervisor(env):
    R = env["R"]
    sup = R.Supervisor()
    monkey_poll = R.POLL_SECONDS
    R.POLL_SECONDS = 0.05
    thread = threading.Thread(target=sup.serve, daemon=True)
    thread.start()
    assert _wait(R.supervisor_alive)
    yield sup
    sup.stop()
    thread.join(5)
    R.POLL_SECONDS = monkey_poll


def _wait(predicate, seconds=30.0):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(0.05)
    return predicate()


def _done(R, request_id):
    path = R.root() / "done" / f"{request_id}.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


# ─── Супервизор и процесс заявки ───

def test_request_runs_in_separate_process_with_refreshed_settings(env, supervisor, monkeypatch):
    R, tmp = env["R"], env["tmp"]
    settings = tmp / "models.env"
    settings.write_text("# выбор моделей\nX_V3_PROBE='fresh'\n", encoding="utf-8")
    monkeypatch.setenv("V3_RUNNER_REFRESH_ENV_FILES", str(settings))
    out = tmp / "out.json"
    record = R.submit("selftest", {"out": str(out), "env_probe": "X_V3_PROBE"})
    assert _wait(lambda: _done(R, record["request_id"]) is not None)
    result = json.loads(out.read_text(encoding="utf-8"))
    assert result["pid"] != os.getpid()
    assert result["env_probe"] == "fresh"
    done = _done(R, record["request_id"])
    assert done["outcome"] == "completed" and done["returncode"] == 0
    assert _wait(lambda: not list((R.root() / "active").glob("*.json")))
    assert (R.root() / "logs" / f"{record['request_id']}.log").exists()


def test_failure_of_request_is_recorded(env, supervisor):
    R = env["R"]
    record = R.submit("selftest", {"fail": True})
    assert _wait(lambda: _done(R, record["request_id"]) is not None)
    done = _done(R, record["request_id"])
    assert done["outcome"] == "failed" and done["error"] == "RuntimeError" and done["returncode"] == 1


def test_supervisor_restart_does_not_stop_running_request(env):
    R, tmp = env["R"], env["tmp"]
    R_poll, R.POLL_SECONDS = R.POLL_SECONDS, 0.05
    try:
        first = R.Supervisor()
        thread = threading.Thread(target=first.serve, daemon=True)
        thread.start()
        out = tmp / "slow.json"
        record = R.submit("selftest", {"out": str(out), "sleep": 2})
        assert _wait(lambda: (R.find_live("selftest", out=str(out)) or {}).get("pid"))
        first.stop()
        thread.join(5)
        assert not R.supervisor_alive()
        assert R.find_live("selftest", out=str(out))["phase"] == "active"  # процесс жив без супервизора
        second = R.Supervisor()
        thread2 = threading.Thread(target=second.serve, daemon=True)
        thread2.start()
        assert _wait(lambda: out.exists())
        assert _wait(lambda: R.find_live("selftest", out=str(out)) is None)
        assert _done(R, record["request_id"])["outcome"] == "completed"
        second.stop()
        thread2.join(5)
    finally:
        R.POLL_SECONDS = R_poll


def test_just_claimed_request_counts_as_live(env):
    # окно между переименованием requests/ → active/ и записью claimed_at/pid
    R = env["R"]
    record = R.submit("selftest", {"marker": "m"})
    (R.root() / "active").mkdir(parents=True, exist_ok=True)
    os.rename(R.root() / "requests" / f"{record['request_id']}.json",
              R.root() / "active" / f"{record['request_id']}.json")
    assert R.find_live("selftest", marker="m")["phase"] == "active"


def test_only_one_supervisor_serves(env, supervisor):
    assert env["R"].Supervisor().serve() == 2


def test_runner_used_only_with_flag_and_live_supervisor(env, monkeypatch):
    R = env["R"]
    assert R.use_runner() is False
    monkeypatch.setenv(R.FLAG, "1")
    assert R.use_runner() is False  # супервизор не отвечает — V3 остаётся в backend
    lock = R.root() / "supervisor.lock"
    with held_by_other_process(lock):
        assert R.use_runner() is True


# ─── Интеграция с backend ───

@pytest.fixture
def runner_on(env, monkeypatch):
    R = env["R"]
    monkeypatch.setenv(R.FLAG, "1")
    with held_by_other_process(R.root() / "supervisor.lock"):  # «живой супервизор», заявки не берёт
        yield env


def test_pair_queue_is_handed_to_runner_and_not_reported_interrupted(runner_on):
    env = runner_on
    from backend.app.services.stage_comparison import production_batch as B
    built, sid = env["built"], env["sid"]
    pair = {"left_pdf": built["left"]["pdf_path"], "right_pdf": built["right"]["pdf_path"], "label": "OV"}
    result = B.start(sid, [pair], ai_mode=None, model_profile="astra62", requested_by="engineer")
    assert result["executor"] == "v3_runner"
    assert (sid, "codex") not in B._threads
    live = env["R"].find_live("lane", session_id=sid, lane="codex")
    assert live["phase"] == "pending" and live["payload"]["batch_id"] == result["batch_id"]
    assert B.status(sid, "codex")["status"] == "RUNNING"


def test_pair_run_is_pending_in_state_and_can_be_cancelled_before_start(runner_on):
    env = runner_on
    from backend.app.services.stage_comparison import production_orchestrator as orch
    from backend.app.services.stage_comparison import production_store as S
    R, sid = env["R"], env["sid"]
    answer = R.submit_pair_run(sid, gf.PAIR_ID, {"input_mode": "DOCUMENT", "model_profile": "opus55"})
    assert answer["status"] == "RUNNING" and answer["runner_pending"] is True
    with pytest.raises(S.ProductionConflictError):
        R.submit_pair_run(sid, gf.PAIR_ID, {"input_mode": "DOCUMENT"})
    state = orch.get_production_state(sid, gf.PAIR_ID)
    assert state["status"] == "RUNNING" and state["runner_pending"] is True
    assert state["message"] == orch.RUNNER_PENDING_MESSAGE
    cancelled = orch.cancel_production_comparison(sid, gf.PAIR_ID, requested_by="engineer")
    assert cancelled["cancelled"] is True and cancelled["reason_code"] == "cancelled_before_start"
    assert R.find_live("pair_run", session_id=sid, pair_id=gf.PAIR_ID) is None
    assert orch.get_production_state(sid, gf.PAIR_ID).get("runner_pending") is None


def test_failed_runner_request_is_visible_in_state(runner_on):
    env = runner_on
    from backend.app.services.stage_comparison import production_orchestrator as orch
    R, sid = env["R"], env["sid"]
    (R.root() / "done").mkdir(parents=True, exist_ok=True)
    R._write_json(R.root() / "done" / "x.json", {
        "request_id": "x", "kind": "pair_run", "payload": {"session_id": sid, "pair_id": gf.PAIR_ID},
        "submitted_at": R._now(), "submitted_epoch": time.time(), "outcome": "failed", "error": "ValueError"})
    state = orch.get_production_state(sid, gf.PAIR_ID)
    assert state["runner_error"]["error"] == "ValueError"
    assert "ValueError" in state["message"]


def test_running_run_sees_run_of_runner_process(env):
    from backend.app.services.stage_comparison import production_orchestrator as orch
    from backend.app.services.stage_comparison import production_store as S
    from backend.app.services.stage_comparison import paths
    sid = env["sid"]
    S.save_artifact(sid, "p1", "state", {"kind": "stage_comparison_production_state", "status": "RUNNING",
                                         "engine": "projectchange_v3", "run_id": "r-remote"})
    with held_by_other_process(paths.production_dir(sid, "p1") / ".pair.lock"):
        assert orch.running_run(sid, "p1") == {"run_id": "r-remote"}
    assert orch.running_run(sid, "p1") is None


def test_run_endpoint_hands_pair_to_runner(runner_on, monkeypatch):
    env = runner_on
    from backend.app.api.routers import stage_comparison as router_mod
    monkeypatch.setattr(router_mod.production, "run_production_comparison",
                        lambda *a, **k: pytest.fail("прогон пошёл в backend при живом исполнителе"))
    app = FastAPI()
    app.include_router(router_mod.router)
    client = TestClient(app)
    url = f"/api/stage-comparison/sessions/{env['sid']}/pairs/{gf.PAIR_ID}/production/run"
    response = client.post(url, json={"input_mode": "DOCUMENT"})
    assert response.status_code == 200, response.text
    assert response.json()["runner_pending"] is True
    assert client.post(url, json={"input_mode": "DOCUMENT"}).status_code == 409
