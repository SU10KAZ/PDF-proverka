"""Неполный ответ проверки параметров: верные строки сохраняются, недостающие спрашиваются ещё один раз.

Замер 24.12.2026 (Opus 5.5, объект 272): на пакет из 24 параметров модель ответила только по 7 с чертежом,
17 текстовых пропустила; без доработки терялись все 24. Без модели и сети.
"""
import copy

import pytest

from backend.app.services.project_change_v3 import claude_pack, engine, verification
from backend.app.services.project_change_v3.provider import FakeProvider, set_test_provider
from backend.tests.project_change_v3 import generic_fixture as gf
from backend.tests.project_change_v3.test_completed_gaps_resume import _failing, _run, _stages
from backend.tests.project_change_v3.test_failure_states import env  # noqa: F401
from backend.tests.project_change_v3.test_review_parallel import _stored, prepare


def _batch(count=3):
    source = {"side": "NEW", "physical_page": 1, "block_id": "b"}
    ids = [f"W{i}" for i in range(count)]
    return {"batch_id": "VERIFY-B001", "work_item_ids": ids, "images": [],
            "data": {"items": [{"work_item_id": i, "sources": [source]} for i in ids]}}


def _row(work_id, block="b"):
    return {"work_item_id": work_id, "verdict": "CONFIRMED",
            "evidence_refs": [{"side": "NEW", "physical_page": 1, "block_id": block}]}


@pytest.mark.parametrize("rows,kept,missing", [
    (["W0"], ["W0"], ["W1", "W2"]),                                   # пропуск
    (["W0", "W1", "W1", "W2"], ["W0", "W2"], ["W1"]),                 # повтор: какой из двух верный, неизвестно
    (["W0", "W1", "W2", "X9"], ["W0", "W1", "W2"], []),               # чужой номер отбрасывается
    ([], [], ["W0", "W1", "W2"]),
])
def test_salvage_keeps_only_unambiguous_rows(rows, kept, missing):
    answer = {"pair": "p", "results": [_row(x) for x in rows]}
    got, again = verification.salvage_answer(pair_id="p", batch=_batch(), answer=answer)
    assert ([r["work_item_id"] for r in got], again) == (kept, missing)


def test_salvage_asks_again_a_row_that_cites_a_foreign_source_and_trusts_no_other_pair():
    answer = {"pair": "p", "results": [_row("W0"), _row("W1", "чужой"), _row("W2")]}
    got, again = verification.salvage_answer(pair_id="p", batch=_batch(), answer=answer)
    assert [r["work_item_id"] for r in got] == ["W0", "W2"] and again == ["W1"]
    assert verification.salvage_answer(pair_id="другая", batch=_batch(), answer=answer) == ([], ["W0", "W1", "W2"])
    assert verification.salvage_answer(pair_id="p", batch=_batch(), answer=None) == ([], ["W0", "W1", "W2"])


def _partial(good, keep, only="VERIFY-B001"):
    """Ответ на пакет ``only`` обрывается после ``keep`` строк."""
    def wrapped(**kwargs):
        answer = copy.deepcopy(good(**kwargs))
        if kwargs["call_id"].endswith(only):
            answer["results"] = answer["results"][:keep]
        return answer
    return wrapped


def _verify_calls(fake):
    return [call_id.removeprefix(gf.PAIR_ID + "_") for stage, call_id in _stages(fake) if stage == "SOURCE_VERIFICATION"]


def _start(env, monkeypatch, wrap, reask="1", count=16):  # noqa: F811
    handlers = prepare(env, monkeypatch, "SOURCE_VERIFICATION", count)
    monkeypatch.setenv(verification.REASK_ENV, reask)
    handlers["SOURCE_VERIFICATION"] = wrap(handlers["SOURCE_VERIFICATION"])
    fake = FakeProvider(handlers=handlers)
    set_test_provider(fake)
    return _run(env["session_id"]), fake, _stored(env["session_id"], "project_change_v3_verification_results")["batches"]


def test_without_the_flag_a_partial_answer_is_rejected_whole(env, monkeypatch):  # noqa: F811
    state, fake, rows = _start(env, monkeypatch, lambda good: _partial(good, 3), reask="0")
    assert sorted(_verify_calls(fake)) == ["VERIFY-B001", "VERIFY-B002"]
    assert [r["status"] for r in rows] == ["FAILED", "ACCEPTED"]
    assert state["quality_source_verification_pending"] == 8
    assert "verify_reask" not in state["provenance"]


def test_missing_items_are_asked_again_and_nothing_is_lost(env, monkeypatch):  # noqa: F811
    state, fake, rows = _start(env, monkeypatch, lambda good: _partial(good, 3))
    assert sorted(_verify_calls(fake)) == ["VERIFY-B001", "VERIFY-B001-R1", "VERIFY-B002"]
    assert [(r["batch_id"], r["status"], len(r["work_item_ids"])) for r in rows] == [
        ("VERIFY-B001", "ACCEPTED", 3), ("VERIFY-B001-R1", "ACCEPTED", 5), ("VERIFY-B002", "ACCEPTED", 8)]
    assert "partition" in rows[0]["partial_answer"]
    assert state["quality_source_verification_pending"] == 0 and state["quality_independently_verified"] == 16
    log = state["provenance"]["verify_reask"]["batches"]
    assert len(log) == 1 and log[0]["kept"] == 3 and len(log[0]["asked_again"]) == 5 and not log[0]["failed_again"]


def test_empty_answer_is_replaced_by_the_small_batches(env, monkeypatch):  # noqa: F811
    state, fake, rows = _start(env, monkeypatch, lambda good: _partial(good, 0))
    assert [(r["batch_id"], len(r["work_item_ids"])) for r in rows] == [("VERIFY-B001-R1", 8), ("VERIFY-B002", 8)]
    assert state["quality_source_verification_pending"] == 0


def test_a_second_partial_answer_is_not_asked_a_third_time(env, monkeypatch):  # noqa: F811
    wrap = lambda good: _partial(_partial(good, 3), 1, "VERIFY-B001-R1")  # noqa: E731
    state, fake, rows = _start(env, monkeypatch, wrap)
    assert sorted(_verify_calls(fake)) == ["VERIFY-B001", "VERIFY-B001-R1", "VERIFY-B002"]
    assert [(r["batch_id"], r["status"]) for r in rows] == [
        ("VERIFY-B001", "ACCEPTED"), ("VERIFY-B001-R1", "FAILED"), ("VERIFY-B002", "ACCEPTED")]
    assert state["quality_source_verification_pending"] == 5  # пробел виден, досчёт доступен
    assert state["provenance"]["verify_reask"]["batches"][0]["failed_again"] == ["VERIFY-B001-R1"]


def test_provider_failure_is_not_reasked(env, monkeypatch):  # noqa: F811
    monkeypatch.setattr(engine, "REVIEW_TRANSIENT_RETRY_DELAYS_S", ())
    wrap = lambda good: _failing(good, lambda k: k["call_id"].endswith("VERIFY-B001"))  # noqa: E731
    state, fake, rows = _start(env, monkeypatch, wrap)
    assert sorted(_verify_calls(fake)) == ["VERIFY-B001", "VERIFY-B002"]
    assert rows[0]["status"] == "FAILED" and state["provenance"]["verify_reask"]["batches"] == []


def test_large_claude_packet_is_reasked_by_up_to_eight(env, monkeypatch):  # noqa: F811
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "opus55")
    monkeypatch.setenv(claude_pack.VERIFY_ENV, "1")
    handlers = prepare(env, monkeypatch, "SOURCE_VERIFICATION", 24)
    monkeypatch.setenv(verification.REASK_ENV, "1")
    good = handlers["SOURCE_VERIFICATION"]

    def packed(**kwargs):
        data = kwargs["data"]
        items = [dict(item, sources=[data["sources"][i] for i in item["source_ids"]]) for item in data["items"]]
        return good(**dict(kwargs, data=dict(data, items=items)))

    handlers["SOURCE_VERIFICATION"] = _partial(packed, 7)
    fake = FakeProvider(handlers=handlers)
    set_test_provider(fake)
    state = _run(env["session_id"], model_profile="opus55")
    rows = _stored(env["session_id"], "project_change_v3_verification_results")["batches"]
    assert [(r["batch_id"], len(r["work_item_ids"])) for r in rows] == [
        ("VERIFY-B001", 7), ("VERIFY-B001-R1", 8), ("VERIFY-B001-R2", 8), ("VERIFY-B001-R3", 1)]
    assert state["quality_source_verification_pending"] == 0 and state["quality_independently_verified"] == 24


def test_safeguard_refusal_stays_a_visible_gap(env, monkeypatch):  # noqa: F811
    """Отказ защиты провайдера не дробится и не переспрашивается: параметры остаются без вердикта, пробел виден."""
    from backend.app.services.project_change_v3.provider import ProviderError

    def wrap(good):
        def wrapped(**kwargs):
            if kwargs["call_id"].endswith("VERIFY-B001"):
                raise ProviderError("PROVIDER_ERROR", "API Error: safeguards flagged this message")
            return good(**kwargs)
        return wrapped

    state, fake, rows = _start(env, monkeypatch, wrap)
    assert sorted(_verify_calls(fake)) == ["VERIFY-B001", "VERIFY-B002"]
    assert rows[0]["status"] == "FAILED" and state["quality_source_verification_pending"] == 8


def test_hybrid_mode_packs_and_reasks_on_claude(env, monkeypatch):  # noqa: F811
    from backend.tests.project_change_v3 import test_hybrid_mode as hybrid

    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "opus55")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_HYBRID_ENABLED", "1")
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "1")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_VERIFY_ALL", "1")
    monkeypatch.setenv(claude_pack.VERIFY_ENV, "1")
    monkeypatch.setenv(verification.REASK_ENV, "1")
    seen = []

    def verify(**kwargs):
        data = kwargs["data"]
        seen.append((kwargs["call_id"], len(data["items"]), "sources" in data))
        results = [{"work_item_id": item["work_item_id"], "verdict": "CONFIRMED", "old_value": "1000", "new_value": "1200",
                    "unit": "", "explanation": "", "evidence_refs": [
                        {k: data["sources"][i][k] for k in ("side", "physical_page", "block_id")} for i in item["source_ids"]]}
                   for item in data["items"]]
        return {"pair": gf.PAIR_ID, "results": results[:1] if kwargs["call_id"].endswith("B001") else results}

    set_test_provider(hybrid.HybridFake({**hybrid.handlers(), "SOURCE_VERIFICATION": verify}))
    state = _run(env["session_id"], model_profile="opus55", comparison_mode="hybrid")
    assert state["reason_code"] == "v3_completed", state.get("message")
    assert all(shared for _, _, shared in seen) and seen[0][1] == 2
    assert [c.removeprefix(gf.PAIR_ID + "_") for c, _, _ in seen] == ["VERIFY-B001", "VERIFY-B001-R1"]
    assert state["quality_source_verification_pending"] == 0
    assert state["provenance"]["claude_pack"]["verification"] is True
