"""Explicit status changes in a synthetic table of contents."""
import pytest

from backend.app.services.project_change_v3 import comparison_mode, contracts
from backend.app.services.project_change_v3 import document_status as ds
from backend.tests.project_change_v3.test_failure_states import env  # noqa: F401


def recover(old, new, *, title="Содержание тома", existing=()):
    pages = {}
    docs = []
    for side, page, body in [("OLD", 2, old), ("NEW", 4, new)]:
        table = "| Обозначение | Наименование | Примечание |\n|---|---|---|\n" + body
        docs.append(f"## Page {page} — Sheet 1 — {title}\n{table}")
        pages[side, page] = dict(source_pdf=side, blocks=[
            dict(block_id=side, modality="TABLE", bbox=[0, 0, 1, 1], structured_md=table)])
    return ds.recover(pages, *docs, existing)


OLD = "| А | Схема А | |\n| | План этажа | |"
NEW = "| А | Схема А | Аннул. |\n| | План этажа | Аннул. |"


def test_two_documentary_changes_and_stable_ids():
    cards = recover(OLD, NEW)
    assert [c["engineering_subject"] for c in cards] == ["Схема А", "План этажа"]
    assert all(c["old_pages"] == [2] and c["new_pages"] == [4] for c in cards)
    assert all(c["changed_parameters"][0]["new_value"] == "Аннул." for c in cards)
    assert not recover(OLD, NEW, existing=cards)
    prior = dict(projectchange_id="PC1", engineering_subject="Схема А", change_summary="Лист аннулирован.")
    assert recover(OLD, NEW, existing=[prior]) == cards[1:]
    assert not recover(OLD, NEW, title="Перечень изменений")


@pytest.mark.parametrize("new", ["", "| А | Схема А | Не аннул. |", "| А | Схема А | Возможно аннулирование |",
                                 "| Б | Схема А | Аннул. |", NEW + "\n" + NEW])
def test_no_guess_from_absence_ambiguity_or_other_designation(new):
    assert not recover(OLD, new)
    assert not recover(NEW, NEW)


@pytest.mark.parametrize("key,mode,flag,expected", [
    ("opus55", "standard", "1", True), ("opus55", "hybrid", "1", True), ("opus55", "subjects", "1", False),
    ("opus55", "hybrid", "0", False), ("sol62", "standard", "1", False), ("agy_neon", "hybrid", "1", False)])
def test_claude_flag_scope(monkeypatch, key, mode, flag, expected):
    monkeypatch.setenv(ds.CLAUDE_ENV, flag)
    monkeypatch.setenv("PROJECT_COMPARISON_V3_HYBRID_ENABLED", "1")
    with contracts.use_profile(contracts.MODEL_PROFILES[key]), comparison_mode.selected(mode):
        assert ds.claude_enabled() is expected


@pytest.mark.parametrize("broken", [False, True])
def test_claude_run_verifies_the_recovered_card_and_survives_a_failure(env, monkeypatch, broken):  # noqa: F811
    from backend.app.services.project_change_v3 import engine
    from backend.app.services.project_change_v3.provider import FakeProvider, set_test_provider
    from backend.tests.project_change_v3 import generic_fixture as gf
    from backend.tests.project_change_v3.test_completed_gaps_resume import _run
    from backend.tests.project_change_v3.test_review_parallel import _stored, prepare

    handlers = prepare(env, monkeypatch, "SOURCE_VERIFICATION", 1)
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "opus55")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_VERIFY_ALL", "1")
    monkeypatch.setenv(ds.CLAUDE_ENV, "1")

    def fake_recover(pages, old_md, new_md, changes):
        if broken:
            raise ValueError("нет содержания")
        card = {**changes[0], "projectchange_id": "PC-DOC-1", "engineering_subject": "Схема А"}
        return [card]

    monkeypatch.setattr(ds, "recover", fake_recover)
    set_test_provider(FakeProvider(handlers=handlers))
    state = _run(env["session_id"], model_profile="opus55")
    assert state["reason_code"] == "v3_completed", state.get("message")
    result = _stored(env["session_id"], "project_change_v3_result")
    ids = [c["projectchange_id"] for c in result["projectchanges"]]
    if broken:
        assert "PC-DOC-1" not in ids and "нет содержания" in result["provenance"]["contents_status_error"]
    else:
        assert "PC-DOC-1" in ids and result["provenance"]["contents_status_cards"] == ["PC-DOC-1"]
        assert result["projectchange_regions"]["PC-DOC-1"] == "DOC-CONTENTS"
        assert state["quality_source_verification_pending"] == 0
