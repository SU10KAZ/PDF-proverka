"""3.31.0: Dedupe по пакетам, когда карточки пары не помещаются в один вызов.

Объект 256, 08.12.2026: 4297 карточек — 5,55 млн знаков одним вызовом, окно модели
475 тыс. токенов, этап 05 упал с CONTEXT_WINDOW_EXCEEDED. Что должно держаться:
* пара, которая помещается в один вызов, спрашивается как раньше (тот же call_id и вход);
* каждая карточка попадает ровно в один пакет, пакет не больше предела;
* граница пакета по возможности приходится на смену старой страницы;
* ответ каждого пакета сохраняется сразу; досборка той же моделью не спрашивает
  пакет, на который донор уже ответил.
"""
from __future__ import annotations

import json

import pytest

from backend.app.services.project_change_v3.dedupe import (
    DEDUPE_BATCH_CHARS_ENV,
    compact_change,
    dedupe_batch_chars,
    plan_dedupe_batches,
)
from backend.app.services.project_change_v3.provider import FakeProvider, ProviderError, set_test_provider
from backend.tests.project_change_v3 import generic_fixture as gf
from backend.tests.project_change_v3.test_failure_states import _stored
from backend.tests.project_change_v3.test_failure_states import env  # noqa: F401 — fixture


def _card(pc_id, old, new, text="x"):
    return {"projectchange_id": pc_id, "engineering_subject": text, "scope": "s", "locations": [],
            "change_summary": "c", "old_state": "1", "new_state": "2", "changed_parameters": [],
            "old_pages": old, "new_pages": new}


def _size(card):
    return len(json.dumps(compact_change(card), ensure_ascii=False))


def test_a_pair_that_fits_is_one_batch_in_miner_order():
    cards = [_card("b", [9], [9]), _card("a", [1], [1])]
    assert plan_dedupe_batches(cards, 10_000) == [[0, 1]]
    assert plan_dedupe_batches([], 10_000) == []


def test_every_card_is_in_exactly_one_batch_within_the_limit_ordered_by_old_page():
    cards = [_card(f"c{i:03d}", [(i * 37) % 50 + 1], [(i * 11) % 60 + 1], "т" * (i % 7 * 20)) for i in range(200)]
    limit = sum(_size(c) for c in cards) // 6
    batches = plan_dedupe_batches(cards, limit)
    assert len(batches) >= 6
    flat = [i for batch in batches for i in batch]
    assert sorted(flat) == list(range(len(cards)))
    assert all(sum(_size(cards[i]) for i in batch) <= limit for batch in batches)
    firsts = [cards[i]["old_pages"][0] for i in flat]
    assert firsts == sorted(firsts)


def test_the_cut_moves_back_to_a_change_of_the_old_page():
    # Страница 1: 6 карточек, страница 2: 6 карточек. Предел режет посреди страницы 2 —
    # граница уходит на смену страницы, а не делит карточки страницы 2.
    cards = [_card(f"p1-{i}", [1], [i + 1]) for i in range(6)] + [_card(f"p2-{i}", [2], [i + 1]) for i in range(6)]
    size = _size(cards[0])
    batches = plan_dedupe_batches(cards, size * 8)
    assert [[cards[i]["old_pages"][0] for i in batch] for batch in batches] == [[1] * 6, [2] * 6]


def test_a_card_larger_than_the_limit_goes_alone():
    cards = [_card("a", [1], [1]), _card("big", [2], [2], "я" * 5000), _card("c", [3], [3])]
    batches = plan_dedupe_batches(cards, 1000)
    assert [1] in batches and sorted(i for b in batches for i in b) == [0, 1, 2]


def test_the_limit_setting(monkeypatch):
    monkeypatch.delenv(DEDUPE_BATCH_CHARS_ENV, raising=False)
    assert dedupe_batch_chars() == 700_000
    monkeypatch.setenv(DEDUPE_BATCH_CHARS_ENV, "1200")
    assert dedupe_batch_chars() == 1200
    for bad in ("0", "-5", "много"):
        monkeypatch.setenv(DEDUPE_BATCH_CHARS_ENV, bad)
        with pytest.raises(ValueError):
            dedupe_batch_chars()


# ---- Прогон движка -----------------------------------------------------------------

def _run(session_id, **kwargs):
    from backend.app.services.stage_comparison.production_orchestrator import run_production_comparison

    return run_production_comparison(session_id, gf.PAIR_ID, input_mode="DOCUMENT", **kwargs)


def _two_card_mining():
    """R-001 даёт две карточки одного листа: Dedupe есть что делить на пакеты."""
    base = gf.fake_handlers()["MINING"]

    def mining(**kwargs):
        answer = base(**kwargs)
        if answer["region_id"] == "R-001":
            second = json.loads(json.dumps(answer["projectchanges"][0], ensure_ascii=False))
            second["projectchange_id"] = "PC-R-001-C002"
            second["change_summary"] = "Расход П1 в таблице увеличен с 1000 до 1200 м3/ч."
            answer["projectchanges"].append(second)
        return answer
    return mining


def _keep_each(**kwargs):
    return {"pair": gf.PAIR_ID, "notes": ["ок"], "decisions": [
        {"decision": "KEEP_SEPARATE", "projectchange_ids": [c["projectchange_id"]], "reason": "r"}
        for c in kwargs["data"]["projectchanges"]]}


def _provider(dedupe):
    fake = FakeProvider(handlers={**gf.fake_handlers(), "MINING": _two_card_mining(), "DEDUPE": dedupe})
    set_test_provider(fake)
    return fake


def _dedupe_ids(fake):
    return [c["call_id"] for c in fake.calls if c["stage"] == "DEDUPE"]


def test_a_pair_that_fits_keeps_the_single_dedupe_call(env, monkeypatch):  # noqa: F811
    monkeypatch.delenv(DEDUPE_BATCH_CHARS_ENV, raising=False)
    fake = _provider(_keep_each)
    state = _run(env["session_id"])
    assert state["status"] in {"REVIEW", "COMPLETED"}, state
    assert _dedupe_ids(fake) == [f"{gf.PAIR_ID}_DEDUPE"]
    kept = _stored(env["session_id"], "project_change_v3_dedupe")
    assert "batching" not in kept and kept["raw_answer"]["notes"] == ["ок"]
    assert "dedupe_batches" not in _stored(env["session_id"], "project_change_v3_result")["provenance"]


def test_an_oversized_pair_is_asked_in_batches_and_joined(env, monkeypatch):  # noqa: F811
    monkeypatch.setenv(DEDUPE_BATCH_CHARS_ENV, "1")
    fake = _provider(_keep_each)
    state = _run(env["session_id"])
    assert state["status"] in {"REVIEW", "COMPLETED"} and state["reason_code"] == "v3_completed", state
    assert _dedupe_ids(fake) == [f"{gf.PAIR_ID}_DEDUPE_B01", f"{gf.PAIR_ID}_DEDUPE_B02"]
    result = _stored(env["session_id"], "project_change_v3_result")
    assert sorted(c["projectchange_id"] for c in result["projectchanges"]) == ["PC-R-001-C001", "PC-R-001-C002"]
    assert result["provenance"]["dedupe_batches"] == {"count": 2, "max_chars": 1, "asked": 2, "reused": 0}
    kept = _stored(env["session_id"], "project_change_v3_dedupe")
    assert [b["status"] for b in kept["batching"]["batches"]] == ["ANSWERED", "ANSWERED"]
    assert kept["raw_answer"]["notes"] == ["B01: ок", "B02: ок"]
    assert len(kept["raw_answer"]["decisions"]) == 2 and kept["repairs"] == []


def test_a_failed_batch_keeps_the_answered_ones_and_resume_asks_only_the_rest(env, monkeypatch):  # noqa: F811
    monkeypatch.setenv(DEDUPE_BATCH_CHARS_ENV, "1")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_UNMATCHED_CONCURRENCY", "1")

    def second_fails(**kwargs):
        if kwargs["call_id"].endswith("_B02"):
            raise ProviderError("CONTEXT_WINDOW_EXCEEDED", "too long")
        return _keep_each(**kwargs)

    _provider(second_fails)
    donor = _run(env["session_id"])
    assert donor["status"] == "FAILED" and donor["reason_code"] == "provider_context_window_exceeded", donor
    from backend.app.services.project_change_v3 import run_storage
    saved = json.loads((run_storage.run_dir(env["session_id"], gf.PAIR_ID, donor["run_id"])
                        / "project_change_v3_dedupe.json").read_text("utf-8"))
    assert [b["status"] for b in saved["batching"]["batches"]] == ["ANSWERED", "PENDING"]
    assert saved["raw_answer"] is None

    fake = _provider(_keep_each)
    state = _run(env["session_id"], resume_from_run_id=donor["run_id"])

    assert state["status"] in {"REVIEW", "COMPLETED"} and state["reason_code"] == "v3_completed", state
    assert [c["stage"] for c in fake.calls] == ["DEDUPE"]
    assert _dedupe_ids(fake) == [f"{gf.PAIR_ID}_DEDUPE_B02"]
    kept = _stored(env["session_id"], "project_change_v3_dedupe")
    assert [b["status"] for b in kept["batching"]["batches"]] == ["REUSED", "ANSWERED"]
    assert kept["batching"]["batches"][0]["reused_from_run_id"] == donor["run_id"]
    result = _stored(env["session_id"], "project_change_v3_result")
    assert result["provenance"]["dedupe_batches"] == {"count": 2, "max_chars": 1, "asked": 1, "reused": 1}
    assert sorted(c["projectchange_id"] for c in result["projectchanges"]) == ["PC-R-001-C001", "PC-R-001-C002"]
