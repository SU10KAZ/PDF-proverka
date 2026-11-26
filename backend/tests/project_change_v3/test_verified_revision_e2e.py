"""Сквозная проверка движка: вердикт проверяющего доходит до итоговой карточки (флаг включён) и не влияет без флага.

Вердикты синтетические (FakeProvider): проверяется путь данных, а не чтение источника моделью.
"""
from backend.app.services.project_change_v3 import engine, run_storage
from backend.app.services.project_change_v3.provider import FakeProvider, set_test_provider
from backend.app.services.project_change_v3.verified_revision import VERIFY_ALL_ENV, check_application
from backend.tests.project_change_v3 import generic_fixture as gf
from backend.tests.project_change_v3.test_failure_states import env, _run  # noqa: F401
from backend.tests.project_change_v3.test_review_parallel import _stored, prepare

CORRECTED_VALUE = "value-read-by-verifier"


def _handlers(built, monkeypatch, verdict, calls=None):
    handlers = prepare(built, monkeypatch, "SOURCE_VERIFICATION", 2)

    def verify(**kwargs):
        results = []
        if calls is not None:
            calls.append(kwargs["data"])
        for n, item in enumerate(kwargs["data"]["items"]):
            first = n == 0
            results.append({
                "work_item_id": item["work_item_id"], "verdict": verdict if first else "CONFIRMED",
                "old_value": item["parameter"]["old_value"],
                "new_value": CORRECTED_VALUE if first and verdict == "CORRECTED" else item["parameter"]["new_value"],
                "unit": item["parameter"]["unit"], "explanation": "synthetic verifier answer",
                "evidence_refs": [{key: source[key] for key in ("side", "physical_page", "block_id")}
                                  for source in item["sources"]]})
        return {"pair": gf.PAIR_ID, "results": results}

    handlers["SOURCE_VERIFICATION"] = verify
    return handlers


def test_flag_off_corrected_verdict_does_not_reach_the_card(env, monkeypatch):
    monkeypatch.delenv(engine.APPLY_VERIFICATION_ENV, raising=False)
    set_test_provider(FakeProvider(_handlers(env, monkeypatch, "CORRECTED")))
    _run(env["session_id"])
    result = _stored(env["session_id"], "project_change_v3_result")
    card = result["projectchanges"][0]
    assert "verification_revision" not in card and "verification_application" not in result
    assert card["changed_parameters"][0]["new_value"] == "new-synthetic-0"      # исправление проверки потеряно
    assert _stored(env["session_id"], "project_change_v3_verified_revision") is None
    quality = _stored(env["session_id"], "project_change_v3_quality")
    assert quality["summary"]["source_verification_corrected"] == 1


def test_flag_on_corrected_verdict_reaches_the_final_card_and_the_original_is_frozen(env, monkeypatch):
    monkeypatch.setenv(engine.APPLY_VERIFICATION_ENV, "1")
    set_test_provider(FakeProvider(_handlers(env, monkeypatch, "CORRECTED")))
    state = _run(env["session_id"])
    result = _stored(env["session_id"], "project_change_v3_result")
    card = result["projectchanges"][0]
    revision = card["verification_revision"]
    assert card["changed_parameters"][0]["new_value"] == CORRECTED_VALUE
    assert revision["publication_state"] == "VERIFIED_WITH_CORRECTIONS"
    assert revision["history"][0]["reason"] == "CORRECTED" and revision["history"][0]["before"] == "new-synthetic-0"
    saved = _stored(env["session_id"], "project_change_v3_verified_revision")
    original = saved["original_projectchanges"][card["projectchange_id"]]
    assert original["changed_parameters"][0]["new_value"] == "new-synthetic-0"   # исходная карточка сохранена
    assert check_application(card, original) == []
    quality = _stored(env["session_id"], "project_change_v3_quality")
    assert quality["claims"][0]["verification_status"] == "VERIFIED_WITH_CORRECTIONS"
    assert result["verification_application"]["publication_states"]["VERIFIED_WITH_CORRECTIONS"] == 1
    assert state["verification_application"]["cards_not_publishable"] == 0
    manifest = run_storage.validate(env["session_id"], gf.PAIR_ID, state["run_id"])
    assert "project_change_v3_verified_revision" in manifest["artifacts"]        # заморожена вместе с прогоном


def test_flag_on_unreadable_parameter_limits_the_claim_and_keeps_the_confirmed_one(env, monkeypatch):
    monkeypatch.setenv(engine.APPLY_VERIFICATION_ENV, "1")
    set_test_provider(FakeProvider(_handlers(env, monkeypatch, "UNREADABLE")))
    state = _run(env["session_id"])
    card = _stored(env["session_id"], "project_change_v3_result")["projectchanges"][0]
    revision = card["verification_revision"]
    assert revision["publication_state"] == "PARTIALLY_VERIFIED"
    assert revision["limited_parameter_ordinals"] == [1] and revision["confirmed_parameter_ordinals"] == [2]
    assert card["changed_parameters"][0]["new_value"] == "new-synthetic-0"      # значение не подменяется
    assert "new-synthetic-0" not in card["change_summary"] and "new-synthetic-1" in card["change_summary"]
    assert revision["visible_limitations"]
    assert state["status"] == "REVIEW"                                           # прогон не выглядит «чистым»
    assert state["verification_application"]["cards_with_text_for_manual_review"] == 1


def test_verify_all_sends_literal_markdown_values_to_the_verifier(env, monkeypatch):
    """Без флага параметр, буквально найденный в Markdown, проверку не получает; с флагом — получает."""
    def run(flag):
        calls = []
        handlers = gf.fake_handlers()

        def verify(**kwargs):
            calls.append(kwargs["data"])
            return {"pair": gf.PAIR_ID, "results": [
                {"work_item_id": item["work_item_id"], "verdict": "CONFIRMED", "old_value": "", "new_value": "",
                 "unit": "", "explanation": "", "evidence_refs": [
                     {key: source[key] for key in ("side", "physical_page", "block_id")} for source in item["sources"]]}
                for item in kwargs["data"]["items"]]}

        handlers["SOURCE_VERIFICATION"] = verify
        set_test_provider(FakeProvider(handlers))
        if flag:
            monkeypatch.setenv(VERIFY_ALL_ENV, "1")
        else:
            monkeypatch.delenv(VERIFY_ALL_ENV, raising=False)
        return calls

    calls = run(False)
    _run(env["session_id"])
    assert calls == []                                                            # «1000»/«1200» есть в Markdown
    calls = run(True)
    _run(env["session_id"])
    assert [item["work_item_id"] for item in calls[0]["items"]] == ["VERIFY-PC-R-001-C001-P001"]
    quality = _stored(env["session_id"], "project_change_v3_quality")
    assert quality["verification_work_items"][0]["reason"] == "LITERAL_MATCH_IS_NOT_VERIFICATION"
