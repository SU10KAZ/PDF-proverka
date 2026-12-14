"""Очереди анализа выбранных пар: по одной в дорожке, дорожки Codex, Claude и Gemini параллельно;
в идущую очередь пары дописываются в конец, отдельный анализ той же подписки очередь ждёт.

Без моделей: прогон подменён."""
from __future__ import annotations

import json
import threading

import pytest

from backend.tests.project_change_v3 import generic_fixture as gf


@pytest.fixture
def env(tmp_path, monkeypatch):
    root = tmp_path / "comparison"
    root.mkdir()
    monkeypatch.setenv("COMPARISON_ROOT", str(root))
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "astra62,sol62,opus55,sonnet55,agy_neon")
    built = gf.build_comparison(tmp_path)
    from backend.app.services.stage_comparison import production_batch as B
    yield built, B
    for key, thread in list(B._threads.items()):
        if key[0] == built["session_id"]:
            thread.join(5)


def _pairs(built, n=1):
    one = {"left_pdf": built["left"]["pdf_path"], "right_pdf": built["right"]["pdf_path"], "label": "OV"}
    return [dict(one) for _ in range(n)]


def _wait(B, session_id, lane=None):
    for key, thread in list(B._threads.items()):
        if key[0] == session_id and (lane is None or key[1] == lane):
            thread.join(10)
    return B.status(session_id, lane)


def test_pairs_run_one_after_another_with_chosen_mode_and_model(env):
    built, B = env
    calls, active = [], []

    def runner(session_id, pair_id, **kwargs):
        active.append(pair_id)
        assert len(active) == 1  # never two at once
        calls.append((pair_id, kwargs))
        active.pop()
        return {"status": "COMPLETED", "run_id": "r" * 32, "message": "ok"}

    batch = B.start(built["session_id"], _pairs(built, 2), ai_mode="STANDARD", model_profile="opus55", runner=runner)
    assert len(batch["items"]) == 1  # the same pair twice is queued once
    done = _wait(B, built["session_id"])
    assert done["status"] == "DONE"
    assert [i["status"] for i in done["items"]] == ["COMPLETED"]
    assert done["items"][0]["pair_id"] and done["items"][0]["run_id"] == "r" * 32
    assert calls == [(done["items"][0]["pair_id"],
                      {"input_mode": "DOCUMENT", "ai_mode": "STANDARD", "model_profile": "opus55", "parallelism": 5,
                       "comparison_mode": "standard"})]


def test_a_failing_pair_does_not_stop_the_queue_and_second_queue_is_refused(env):
    built, B = env
    gate = threading.Event()

    def runner(session_id, pair_id, **kwargs):
        gate.wait(5)
        raise RuntimeError("boom")

    B.start(built["session_id"], _pairs(built), ai_mode=None, model_profile=None, runner=runner)
    with pytest.raises(B.BatchConflictError):
        B.start(built["session_id"], _pairs(built), ai_mode=None, model_profile=None, runner=runner)
    gate.set()
    done = _wait(B, built["session_id"])
    assert done["items"][0]["status"] == "FAILED" and "RuntimeError" in done["items"][0]["message"]
    assert done["status"] == "DONE"


def test_stop_leaves_remaining_pairs_unstarted(env, monkeypatch):
    built, B = env
    gate = threading.Event()
    items = [{"left_pdf": built["left"]["pdf_path"], "right_pdf": built["right"]["pdf_path"], "label": "A"},
             {"left_pdf": built["left"]["pdf_path"] + "x", "right_pdf": built["right"]["pdf_path"], "label": "B"}]

    entered = threading.Event()

    def runner(session_id, pair_id, **kwargs):
        entered.set()
        gate.wait(5)
        return {"status": "COMPLETED"}

    B.start(built["session_id"], items, ai_mode=None, model_profile=None, runner=runner)
    assert entered.wait(5)
    B.stop(built["session_id"])
    gate.set()
    done = _wait(B, built["session_id"])
    assert [i["status"] for i in done["items"]] == ["COMPLETED", "STOPPED"]
    assert done["status"] == "STOPPED"


def test_queue_lost_by_restart_is_reported_interrupted(env):
    built, B = env
    path = B._legacy_path(built["session_id"])  # прежний единый файл очереди
    path.write_text(json.dumps({"kind": B.KIND, "status": "RUNNING", "batch_id": "x", "model_profile": "astra",
                                "items": [{"label": "A", "status": "RUNNING"}, {"label": "B", "status": "QUEUED"}]}),
                    encoding="utf-8")
    state = B.status(built["session_id"])
    assert state["status"] == "INTERRUPTED" and state["lane"] == "codex"
    assert {i["status"] for i in state["items"]} == {"INTERRUPTED"}
    assert B.status(built["session_id"], "claude") is None


def test_empty_selection_is_rejected(env):
    built, B = env
    with pytest.raises(ValueError):
        B.start(built["session_id"], [{"left_pdf": "", "right_pdf": ""}], ai_mode=None, model_profile=None)


def test_endpoints_start_report_and_refuse_bad_input(tmp_path, monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from backend.app.api.routers import stage_comparison
    from backend.app.services.stage_comparison import production_batch as B

    root = tmp_path / "comparison"
    root.mkdir()
    monkeypatch.setenv("COMPARISON_ROOT", str(root))
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "astra62,sol62,opus55,sonnet55,agy_neon")
    built = gf.build_comparison(tmp_path)
    started = threading.Event()

    def fake_run(session_id, pair_id, **kwargs):
        started.set()
        return {"status": "COMPLETED", "run_id": "a" * 32}

    monkeypatch.setattr("backend.app.services.stage_comparison.production_orchestrator.run_production_comparison", fake_run)
    app = FastAPI()
    app.include_router(stage_comparison.router)
    client = TestClient(app)
    base = f"/api/stage-comparison/sessions/{built['session_id']}/production/batch"
    assert client.get(base).json() == {"batch": None, "batches": []}
    assert client.post(base, json={"pairs": []}).status_code == 422
    assert client.post(base, json={"pairs": _pairs(built), "model_profile": "no-such-model"}).status_code == 400
    response = client.post(base, json={"pairs": _pairs(built), "ai_mode": "STANDARD", "model_profile": "sonnet55"})
    assert response.status_code == 200, response.text
    assert response.json()["lane"] == "claude"
    B._threads[(built["session_id"], "claude")].join(10)
    assert started.is_set()
    view = client.get(base).json()
    state = view["batch"]
    assert state["status"] == "DONE" and state["items"][0]["status"] == "COMPLETED"
    assert [b["lane"] for b in view["batches"]] == ["claude"]
    assert client.post(base + "/stop").json()["batch"]["status"] == "DONE"
    assert client.post(base + "/stop?lane=codex").status_code == 200
    assert client.post(base + "/stop?lane=gemini").status_code == 200
    assert client.post(base + "/stop?lane=openai").status_code == 422
    removal = {"batch_id": state["batch_id"], "revision": 0, "lane": "claude"}
    assert client.post(base + "/remove", json=removal).status_code == 422
    assert client.post(base + "/remove", json={**removal, "index": 0}).status_code == 409
    assert client.post(base + "/remove", json={**removal, "index": None}).json()["batch"] is None
    assert client.get(base).json()["batch"] is None
    assert client.get("/api/stage-comparison/sessions/..%2F/production/batch").status_code in (404, 405)


@pytest.mark.parametrize('new_status,reason,expected', [
    ('REVIEW', 'v3_completed', 'REVIEW'),
    ('RUNNING', '', 'RUNNING'),
    ('FAILED', 'v3_cancelled', 'CANCELLED'),
])
def test_status_uses_newer_individual_run_without_rewriting_history(env, monkeypatch, new_status, reason, expected):
    built, B = env
    sid = built['session_id']
    original = {'kind': B.KIND, 'status': 'DONE', 'items': [{
        'pair_id': 'pair', 'status': 'FAILED', 'run_id': 'old',
        'finished_at': '2026-10-13T22:04:00+00:00', 'message': 'old failure'}]}
    B._write(sid, {**original, 'lane': 'codex'})
    monkeypatch.setattr(B.production_store, 'load_artifact', lambda *a: {
        'status': new_status, 'reason_code': reason, 'run_id': 'new',
        'started_at': '2026-10-14T05:33:46+00:00', 'message': 'current'})
    assert B.status(sid, 'codex')['items'][0]['status'] == expected
    assert B._read(sid, 'codex') == {**original, 'lane': 'codex'}


def test_status_keeps_queued_item_and_does_not_use_older_run(env, monkeypatch):
    built, B = env
    batch = {'items': [
        {'pair_id': 'pair', 'status': 'QUEUED'},
        {'pair_id': 'pair', 'status': 'FAILED', 'run_id': 'new',
         'finished_at': '2026-10-14T10:00:00+00:00'}]}
    monkeypatch.setattr(B.production_store, 'load_artifact', lambda *a: {
        'status': 'REVIEW', 'run_id': 'old', 'started_at': '2026-10-13T10:00:00+00:00'})
    B._refresh_pair_statuses(built['session_id'], batch)
    assert [i['status'] for i in batch['items']] == ['QUEUED', 'FAILED']


def test_explicit_parallelism_is_persisted_and_forwarded(env):
    built, B = env
    received = []
    def runner(session_id, pair_id, **kwargs):
        received.append(kwargs['parallelism'])
        return {'status': 'COMPLETED'}
    B.start(built['session_id'], _pairs(built), ai_mode=None, model_profile=None,
            parallelism=10, runner=runner)
    done = _wait(B, built['session_id'])
    assert done['parallelism'] == 10
    assert received == [10]


def test_capacity_pause_is_not_reported_as_completed(env):
    built, B = env
    def runner(*args, **kwargs):
        return {"status": "PAUSED", "run_id": "paused_run", "message": "Прогресс сохранён"}
    B.start(built["session_id"], _pairs(built), ai_mode=None, model_profile=None, runner=runner)
    done = _wait(B, built["session_id"])
    assert done["items"][0]["status"] == "PAUSED"
    assert done["items"][0]["run_id"] == "paused_run"


def _fake_pairs(B, monkeypatch):
    monkeypatch.setattr(B.store, "create_pair",
                        lambda session_id, left, right: {"id": "p" + str(abs(hash((left, right))))})


def test_codex_and_claude_queues_run_in_parallel_one_pair_at_a_time_each(env, monkeypatch):
    built, B = env
    _fake_pairs(B, monkeypatch)
    sid = built["session_id"]
    both_inside = threading.Barrier(2, timeout=5)
    seen = []

    def runner(session_id, pair_id, **kwargs):
        seen.append(kwargs["model_profile"])
        both_inside.wait()  # обе дорожки одновременно внутри прогона
        return {"status": "COMPLETED"}

    codex = B.start(sid, _pairs(built), ai_mode=None, model_profile="sol62", runner=runner)
    other = [{"left_pdf": built["left"]["pdf_path"] + "x", "right_pdf": built["right"]["pdf_path"], "label": "B"}]
    claude = B.start(sid, other, ai_mode=None, model_profile="opus55", runner=runner)
    assert (codex["lane"], claude["lane"]) == ("codex", "claude")
    assert _wait(B, sid, "codex")["status"] == "DONE"
    assert _wait(B, sid, "claude")["status"] == "DONE"
    assert sorted(seen) == ["opus55", "sol62"]
    assert [b["lane"] for b in B.statuses(sid)] == ["codex", "claude"]


def test_gemini_runs_in_its_own_lane_parallel_to_claude(env, monkeypatch):
    """Neon планируется по лимитам Claude (selection), но подписка своя — и очередь своя."""
    from backend.app.services.project_change_v3.contracts import MODEL_PROFILES
    assert (MODEL_PROFILES["agy_neon"].selection, MODEL_PROFILES["agy_neon"].lane) == ("claude", "gemini")
    assert MODEL_PROFILES["opus55"].lane == "claude" and MODEL_PROFILES["sol62"].lane == "codex"
    built, B = env
    _fake_pairs(B, monkeypatch)
    sid = built["session_id"]
    both_inside = threading.Barrier(2, timeout=5)
    seen = []

    def runner(session_id, pair_id, **kwargs):
        seen.append((kwargs["model_profile"], kwargs["parallelism"]))
        both_inside.wait()  # Claude и Gemini одновременно внутри прогона
        return {"status": "COMPLETED"}

    claude = B.start(sid, _pairs(built), ai_mode=None, model_profile="opus55", runner=runner)
    gemini = B.start(sid, _other(built), ai_mode=None, model_profile="agy_neon", parallelism=10,
                     comparison_mode="hybrid", runner=runner)
    assert (claude["lane"], gemini["lane"], gemini["lane_label"]) == ("claude", "gemini", "Gemini")
    assert _wait(B, sid, "claude")["status"] == "DONE"
    assert _wait(B, sid, "gemini")["status"] == "DONE"
    assert sorted(seen) == [("agy_neon", 10), ("opus55", 5)]
    assert [b["lane"] for b in B.statuses(sid)] == ["claude", "gemini"]


def _other(built, suffix="x", label="B"):
    return [{"left_pdf": built["left"]["pdf_path"] + suffix, "right_pdf": built["right"]["pdf_path"], "label": label}]


def test_same_lane_appends_with_own_settings_and_a_pair_cannot_sit_in_both_queues(env, monkeypatch):
    built, B = env
    _fake_pairs(B, monkeypatch)
    sid = built["session_id"]
    gate, entered = threading.Event(), threading.Event()
    calls = []

    def runner(session_id, pair_id, **kwargs):
        calls.append(kwargs)
        entered.set()
        gate.wait(5)
        return {"status": "COMPLETED"}

    first = B.start(sid, _pairs(built), ai_mode="FAST", model_profile="astra62", runner=runner)
    assert first["added"] == 1
    assert entered.wait(5)
    appended = B.start(sid, _other(built), ai_mode="DEEP", model_profile="sol62", parallelism=10, runner=runner)
    assert appended["batch_id"] == first["batch_id"] and appended["lane"] == "codex"
    assert appended["added"] == 1
    assert [i["status"] for i in appended["items"]] == ["RUNNING", "QUEUED"]
    with pytest.raises(B.BatchConflictError, match="уже стоят в очереди Codex"):
        B.start(sid, _other(built), ai_mode=None, model_profile="sol62", runner=runner)
    with pytest.raises(B.BatchConflictError, match="другой очереди"):
        B.start(sid, _pairs(built), ai_mode=None, model_profile="sonnet55", runner=runner)
    gate.set()
    done = _wait(B, sid, "codex")
    assert done["status"] == "DONE"
    assert [i["status"] for i in done["items"]] == ["COMPLETED", "COMPLETED"]
    assert [(c["model_profile"], c["ai_mode"], c["parallelism"]) for c in calls] == [
        ("astra62", "FAST", 5), ("sol62", "DEEP", 10)]


def test_appended_pairs_are_picked_up_and_a_finished_queue_starts_anew(env, monkeypatch):
    built, B = env
    _fake_pairs(B, monkeypatch)
    sid = built["session_id"]
    gate, entered = threading.Event(), threading.Event()
    order = []

    def runner(session_id, pair_id, **kwargs):
        order.append(kwargs["comparison_mode"])
        entered.set()
        gate.wait(5)
        return {"status": "COMPLETED"}

    B.start(sid, _pairs(built), ai_mode=None, model_profile="opus55", runner=runner)
    assert entered.wait(5)
    B.start(sid, _other(built, "y", "C"), ai_mode=None, model_profile="opus55", comparison_mode="hybrid",
            runner=runner)
    B.start(sid, _other(built, "z", "D"), ai_mode=None, model_profile="sonnet55", runner=runner)
    gate.set()
    done = _wait(B, sid, "claude")
    assert done["status"] == "DONE" and len(done["items"]) == 3
    assert order == ["standard", "hybrid", "standard"]
    again = B.start(sid, _pairs(built), ai_mode=None, model_profile="opus55", runner=runner)
    assert again["batch_id"] != done["batch_id"] and len(again["items"]) == 1
    assert _wait(B, sid, "claude")["status"] == "DONE"


def test_stopping_queue_refuses_new_pairs(env, monkeypatch):
    built, B = env
    _fake_pairs(B, monkeypatch)
    sid = built["session_id"]
    gate, entered = threading.Event(), threading.Event()

    def runner(session_id, pair_id, **kwargs):
        entered.set()
        gate.wait(5)
        return {"status": "COMPLETED"}

    B.start(sid, _pairs(built), ai_mode=None, model_profile="sol62", runner=runner)
    assert entered.wait(5)
    B.stop(sid, "codex")
    with pytest.raises(B.BatchConflictError, match="останавливается"):
        B.start(sid, _other(built), ai_mode=None, model_profile="sol62", runner=runner)
    gate.set()
    assert _wait(B, sid, "codex")["status"] == "STOPPED"


class _Control:
    def __init__(self, pair_id, model_profile):
        self.pair_id, self.model_profile = pair_id, model_profile


def test_queue_waits_for_a_separate_run_on_the_same_subscription(env, monkeypatch):
    built, B = env
    _fake_pairs(B, monkeypatch)
    sid = built["session_id"]
    from backend.app.services.stage_comparison import production_orchestrator as O
    separate = [_Control("other-pair", "opus55"), _Control("codex-pair", "sol62")]
    monkeypatch.setattr(O, "active_model_runs", lambda session_id: list(separate))
    monkeypatch.setattr(B, "WAIT_SECONDS", 0.05)
    started = threading.Event()

    def runner(session_id, pair_id, **kwargs):
        started.set()
        return {"status": "COMPLETED"}

    B.start(sid, _pairs(built), ai_mode=None, model_profile="sonnet55", runner=runner)
    for _ in range(100):
        state = B.status(sid, "claude")
        if state.get("waiting"):
            break
        threading.Event().wait(0.02)
    assert "подписка Claude занята" in state["waiting"]
    assert not started.is_set() and state["items"][0]["status"] == "QUEUED"
    separate.pop(0)  # отдельный анализ Claude закончился; Codex дорожке Claude не мешает
    done = _wait(B, sid, "claude")
    assert started.is_set()
    assert done["status"] == "DONE" and done["items"][0]["status"] == "COMPLETED"
    assert done.get("waiting") is None


def test_pair_already_running_separately_is_skipped_not_rerun(env, monkeypatch):
    built, B = env
    _fake_pairs(B, monkeypatch)
    sid = built["session_id"]
    from backend.app.services.stage_comparison import production_orchestrator as O
    monkeypatch.setattr(O, "active_model_runs", lambda session_id: [_Control("same-pair", None)])
    monkeypatch.setattr(B.store, "find_pair", lambda session_id, left, right: {"pair": {"id": "same-pair"}})
    monkeypatch.setattr(B.production_store, "load_artifact",
                        lambda *a: {"provenance": {"model_profile": "opus55"}})
    calls = []
    B.start(sid, _pairs(built), ai_mode=None, model_profile="opus55",
            runner=lambda *a, **k: calls.append(k) or {"status": "COMPLETED"})
    done = _wait(B, sid, "claude")
    assert calls == []
    assert done["items"][0]["status"] == "SKIPPED" and "отдельно" in done["items"][0]["message"]


def test_items_of_older_queues_use_the_queue_settings(env):
    built, B = env
    sid = built["session_id"]
    B._write(sid, {"kind": B.KIND, "status": "RUNNING", "batch_id": "old", "lane": "claude",
                   "ai_mode": "DEEP", "model_profile": "opus55", "comparison_mode": "hybrid", "parallelism": 20,
                   "items": [{"left_pdf": "a", "right_pdf": "b", "status": "QUEUED"}]})
    index, item, revision = B._next(sid, "claude", "old", threading.Event())
    assert index == 0
    assert {k: item[k] for k in B.SETTINGS} == {"ai_mode": "DEEP", "model_profile": "opus55",
                                               "comparison_mode": "hybrid", "parallelism": 20}


def test_stop_by_lane_leaves_the_other_queue_running(env, monkeypatch):
    built, B = env
    _fake_pairs(B, monkeypatch)
    sid = built["session_id"]
    gate = threading.Event()
    entered = threading.Barrier(3, timeout=5)

    def runner(session_id, pair_id, **kwargs):
        entered.wait()
        gate.wait(5)
        return {"status": "COMPLETED"}

    B.start(sid, _pairs(built), ai_mode=None, model_profile="astra62", runner=runner)
    other = [{"left_pdf": built["left"]["pdf_path"] + "x", "right_pdf": built["right"]["pdf_path"], "label": "B"}]
    B.start(sid, other, ai_mode=None, model_profile="sonnet55", runner=runner)
    entered.wait()
    B.stop(sid, "claude")
    assert B.status(sid, "claude")["stop_requested"] is True
    assert B.status(sid, "codex")["stop_requested"] is False
    gate.set()
    assert _wait(B, sid, "claude")["status"] == "STOPPED"
    assert _wait(B, sid, "codex")["status"] == "DONE"


def test_only_model_runs_of_the_session_are_reported(monkeypatch):
    from backend.app.services.stage_comparison import production_orchestrator as O
    monkeypatch.setattr(O, "_RUN_CONTROLS", {})
    run = O._register_run("s1", "p1", "r1", model_run=True, model_profile="opus55")
    O._register_run("s1", "p2", "r2")  # сведение дублей и прочие не-модельные прогоны
    O._register_run("s2", "p3", "r3", model_run=True)
    assert [(c.pair_id, c.model_profile) for c in O.active_model_runs("s1")] == [("p1", "opus55")]
    O._release_run(run)
    assert O.active_model_runs("s1") == []


@pytest.mark.parametrize("clear", [False, True])
def test_remove_while_running(env, monkeypatch, clear):
    built, B = env
    sid = built["session_id"]
    started, gate = threading.Event(), threading.Event()
    calls = []
    monkeypatch.setattr(B.store, "create_pair", lambda sid, left, right: {"id": left})
    monkeypatch.setattr(B.production_store, "load_artifact", lambda *args: None)

    def runner(sid, pair_id, **kwargs):
        calls.append(pair_id)
        started.set()
        gate.wait(5)
        return {"status": "REVIEW"}

    pairs = [{"left_pdf": name, "right_pdf": "r"} for name in ["a", "b", "c"]]
    batch = B.start(sid, pairs, ai_mode=None, model_profile=None, runner=runner)
    args = {"batch_id": batch["batch_id"], "revision": 0}
    try:
        assert started.wait(5)
        with pytest.raises(B.BatchConflictError):
            B.remove(sid, batch["lane"], index=0, **args)
        with pytest.raises(B.BatchConflictError):
            B.remove(sid, batch["lane"], index=None, batch_id="old", revision=0)
        B.remove(sid, batch["lane"], index=None if clear else 1, **args)
        with pytest.raises(B.BatchConflictError):
            B.remove(sid, batch["lane"], index=1, **args)
        assert [i["left_pdf"] for i in B.status(sid)["items"]] == (["a"] if clear else ["a", "c"])
    finally:
        gate.set()
    done = _wait(B, sid)
    assert calls == (["a"] if clear else ["a", "c"])
    if not clear:
        assert done["status"] == "DONE"
        B.remove(sid, batch["lane"], index=None, batch_id=batch["batch_id"], revision=1)
    assert B.status(sid) is None


def test_remove_before_claim_and_keep_other_lane(env, monkeypatch):
    built, B = env
    sid = built["session_id"]
    gate, picked = threading.Event(), threading.Event()
    calls = []

    def foreign(*args):
        picked.set()
        gate.wait(5)

    monkeypatch.setattr(B, "_foreign_run", foreign)
    monkeypatch.setattr(B.store, "create_pair", lambda sid, left, right: {"id": left})
    monkeypatch.setattr(B.production_store, "load_artifact", lambda *args: None)
    B._write(sid, {"kind": B.KIND, "lane": "claude", "batch_id": "other", "status": "DONE", "items": []})
    batch = B.start(sid, [{"left_pdf": name, "right_pdf": "r"} for name in ["a", "b"]],
                    ai_mode=None, model_profile="sol62", runner=lambda sid, pair_id, **kw: calls.append(pair_id))
    try:
        assert picked.wait(5)
        B.remove(sid, "codex", batch_id=batch["batch_id"], revision=0, index=0)
    finally:
        gate.set()
    _wait(B, sid)
    assert calls == ["b"]
    assert B.status(sid, "claude")["batch_id"] == "other"


def test_old_runner_finishes_after_queue_deletion(env):
    built, B = env
    sid = built["session_id"]
    path = B._path(sid, "codex")
    path.write_text(json.dumps({"kind": B.KIND, "status": "STOPPED", "lane": "codex",
                                "delete_after_current": True, "items": []}), encoding="utf-8")
    assert B.status(sid, repair=False) is None
    assert path.exists()
    assert B.status(sid) is None
    assert not path.exists()


def test_pause_drains_parallel_calls_then_resumes_same_pair(env, monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from backend.app.api.routers import stage_comparison
    from backend.app.services.project_change_v3 import parallel_calls as calls

    built, B = env
    sid = built["session_id"]
    app = FastAPI()
    app.include_router(stage_comparison.router)
    client = TestClient(app)
    url = f"/api/stage-comparison/sessions/{sid}/production/batch/pause"
    monkeypatch.setattr(B.store, "create_pair", lambda sid, left, right: {"id": left})
    monkeypatch.setattr(B.production_store, "load_artifact", lambda *args: None)
    sent, saved, projects = [], [], []
    ready = threading.Barrier(3, timeout=5)
    release, drained, last = threading.Event(), threading.Event(), threading.Event()

    class Provider:
        def complete(self, index):
            sent.append(index)
            if index < 2:
                ready.wait()
                assert release.wait(5)
            else:
                last.set()
            return index

    def task(index, _):
        result = yield {"index": index}
        assert result.error is None
        saved.append(result.response)
        if len(saved) == 2:
            drained.set()

    def run(sid, pair_id, **kwargs):
        projects.append(pair_id)
        if pair_id == "a":
            calls.run_items(enumerate(range(3)), start_item=task, provider=Provider(), workers=2,
                            control=calls.CallControl(), cancelled=lambda: False,
                            on_completed=lambda: None, thread_name="fake-pause")
        return {"status": "COMPLETED"}

    batch = B.start(sid, [{"left_pdf": name, "right_pdf": "r"} for name in ("a", "b")],
                    ai_mode=None, model_profile=None, runner=run)
    body = {"batch_ids": [batch["batch_id"]], "paused": True}
    try:
        ready.wait()
        assert client.post(url, json={**body, "batch_ids": ["stale"]}).status_code == 409
        state = client.post(url, json=body).json()["batch"]
        assert state["pause_requested"] and state["in_flight"] == 2
        release.set()
        assert drained.wait(5)
        assert not last.wait(0.15)
        state = B.status(sid)
        assert state["pause_requested"] and state["in_flight"] == 0
        assert sorted(saved) == [0, 1] and projects == ["a"]
        assert state["items"][1]["status"] == "QUEUED"
    finally:
        release.set()
        assert client.post(url, json={**body, "paused": False}).status_code == 200
    assert _wait(B, sid)["status"] == "DONE"
    assert sorted(saved) == sorted(sent) == [0, 1, 2]
    assert projects == ["a", "b"]


def test_pause_all_lanes_between_projects(env, monkeypatch):
    built, B = env
    _fake_pairs(B, monkeypatch)
    sid = built["session_id"]
    entered = threading.Barrier(3, timeout=5)
    release, second = threading.Event(), threading.Event()
    seen = []

    def run(sid, pair_id, **kwargs):
        seen.append(kwargs["model_profile"])
        if seen.count(kwargs["model_profile"]) == 1:
            entered.wait()
            release.wait(5)
        else:
            second.set()
        return {"status": "COMPLETED"}

    batches = [B.start(sid, _other(built, model) + _other(built, model + "2"),
                       ai_mode=None, model_profile=model, runner=run) for model in ("sol62", "opus55")]
    ids = [b["batch_id"] for b in batches]
    try:
        entered.wait()
        with pytest.raises(B.BatchConflictError):
            B.set_paused(sid, paused=True, batch_ids=ids[:1])
        B.set_paused(sid, paused=True, batch_ids=ids)
        release.set()
        assert not second.wait(0.65)
        for batch in B.statuses(sid):
            assert batch["pause_requested"]
            assert [item["status"] for item in batch["items"]] == ["COMPLETED", "QUEUED"]
    finally:
        release.set()
        B.set_paused(sid, paused=False, batch_ids=ids)
    for batch in batches:
        assert _wait(B, sid, batch["lane"])["status"] == "DONE"
    assert sorted(seen) == ["opus55", "opus55", "sol62", "sol62"]
