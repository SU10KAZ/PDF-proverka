from __future__ import annotations

import pytest

from backend.app.services.project_change_v3.verification import (
    apply_verification_results,
    build_verification_batches,
    validate_verification_answer,
)


def test_verification_batches_bind_exact_source_blocks_and_results():
    changes = [{
        "projectchange_id": "C1", "engineering_subject": "Насос",
        "changed_parameters": [{"name": "Расход", "old_value": "10", "new_value": "20", "unit": "м3/ч", "location": "Н1"}],
    }]
    records = {("NEW", 2): {"blocks": [{"block_id": "b2", "modality": "TEXT", "bbox": [0, 0, 1, 1],
                                        "structured_md": "Расход 20", "tables": []}]}}
    work = [{"work_item_id": "W1", "projectchange_id": "C1", "parameter_ordinal": 1,
             "evidence": [["NEW", 2, "b2"]]}]
    batch = build_verification_batches(work_items=work, projectchanges=changes, page_records=records)[0]
    answer = {"pair": "p", "results": [{"work_item_id": "W1", "verdict": "CONFIRMED", "old_value": "10",
              "new_value": "20", "unit": "м3/ч", "explanation": "видно", "evidence_refs": [
                  {"side": "NEW", "physical_page": 2, "block_id": "b2"}]}]}
    validate_verification_answer(pair_id="p", batch=batch, answer=answer)

    quality = {"verification_work_items": [{"work_item_id": "W1", "status": "PENDING"}],
               "summary": {"source_verification_pending": 1, "quality_complete": False}}
    apply_verification_results(quality, answer["results"])
    assert quality["summary"]["independently_verified"] == 1
    assert quality["summary"]["quality_complete"] is True


def test_verifier_cannot_cite_a_block_outside_the_work_item():
    batch = {"work_item_ids": ["W1"], "data": {"items": [{"work_item_id": "W1", "sources": [
        {"side": "NEW", "physical_page": 2, "block_id": "b2"}]}]}}
    answer = {"pair": "p", "results": [{"work_item_id": "W1", "verdict": "CORRECTED", "old_value": "",
        "new_value": "25", "unit": "", "explanation": "", "evidence_refs": [
            {"side": "NEW", "physical_page": 9, "block_id": "other"}]}]}
    with pytest.raises(ValueError, match="unavailable evidence"):
        validate_verification_answer(pair_id="p", batch=batch, answer=answer)


def _graphic_context_batch():
    records = {("NEW", 2): {"full_page_ref": "/prepared/page-2.png", "blocks": [
        {"block_id": "b2", "modality": "GRAPHIC", "bbox": [0, 0, 1, 1],
         "graphic_crop_ref": "/prepared/b2.png", "structured_md": "", "tables": []}]}}
    return build_verification_batches(
        work_items=[{"work_item_id": "W1", "projectchange_id": "C1", "parameter_ordinal": 1,
                     "evidence": [["NEW", 2, "b2"]]}],
        projectchanges=[{"projectchange_id": "C1", "changed_parameters": [{"name": "power"}]}],
        page_records=records)[0]


def _context_answer(*refs):
    return {"pair": "p", "results": [{"work_item_id": "W1", "evidence_refs": [
        {"side": side, "physical_page": page, "block_id": bid} for side, page, bid in refs]}]}


def test_supplied_graphic_overview_can_supplement_its_source_block():
    batch = _graphic_context_batch()
    validate_verification_answer(pair_id="p", batch=batch,
                                 answer=_context_answer(("NEW", 2, "b2"), ("NEW", 2, "")))


@pytest.mark.parametrize("mutation", ["other_page", "other_side", "other_work_item", "no_image", "not_context", "text_source"])
def test_overview_citation_requires_exact_supplied_graphic_context(mutation):
    batch = _graphic_context_batch()
    image = next(row for row in batch["images"] if row["label"]["kind"] == "FULL_PAGE_CONTEXT")
    if mutation == "other_page":
        image["label"]["physical_page"] = 3
    elif mutation == "other_side":
        image["label"]["side"] = "OLD"
    elif mutation == "other_work_item":
        image["label"]["work_item_id"] = "W2"
    elif mutation == "no_image":
        batch["images"].remove(image)
    elif mutation == "not_context":
        image["label"]["kind"] = "GRAPHIC_CROP"
    elif mutation == "text_source":
        batch["data"]["items"][0]["sources"][0]["modality"] = "TEXT"
    with pytest.raises(ValueError, match="unavailable evidence"):
        validate_verification_answer(pair_id="p", batch=batch,
                                     answer=_context_answer(("NEW", 2, "b2"), ("NEW", 2, "")))


def test_overview_alone_cannot_replace_source_block_binding():
    with pytest.raises(ValueError, match="unavailable evidence"):
        validate_verification_answer(pair_id="p", batch=_graphic_context_batch(),
                                     answer=_context_answer(("NEW", 2, "")))


# 3.30.0: пакет с читаемыми листами. Измерено на реальном прогоне: проверяющая модель видит фрагменты всего листа и
# ссылается на соседние блоки той же страницы и на лист, показанный для другого параметра; три пакета из восемнадцати
# были отклонены целиком, двадцать параметров остались без вердикта.
def _legible_batch():
    source = lambda side, page, block: {"side": side, "physical_page": page, "block_id": block}
    return {"work_item_ids": ["W1", "W2"], "legible": {"mode": "full", "sheets": ["NEW:2", "OLD:5"]},
            "data": {"items": [{"work_item_id": "W1", "sources": [source("NEW", 2, "notes")]},
                               {"work_item_id": "W2", "sources": [source("OLD", 5, "plan")]}]}}


def _result(work_id, *refs):
    return {"work_item_id": work_id, "verdict": "CONFIRMED", "old_value": "1", "new_value": "2", "unit": "",
            "explanation": "", "evidence_refs": [{"side": s, "physical_page": p, "block_id": b} for s, p, b in refs]}


def test_legible_batch_accepts_refs_to_the_shown_sheets_and_drops_a_stray_one():
    from backend.app.services.project_change_v3.verification import reconcile_legible_refs

    batch = _legible_batch()
    answer = {"pair": "p", "results": [
        _result("W1", ("NEW", 2, "notes"), ("NEW", 2, "scheme"), ("OLD", 5, ""), ("NEW", 9, "elsewhere")),
        _result("W2", ("OLD", 5, "plan"))]}
    with pytest.raises(ValueError, match="unavailable evidence"):           # без согласования лишняя ссылка — отказ
        validate_verification_answer(pair_id="p", batch=batch, answer=answer)
    notes = reconcile_legible_refs(batch, answer)
    assert notes == {"dropped": [{"work_item_id": "W1", "ref": ["NEW", 9, "elsewhere"]}], "unbound": []}
    assert len(answer["results"][0]["evidence_refs"]) == 3                 # соседний блок и показанный лист оставлены
    validate_verification_answer(pair_id="p", batch=batch, answer=answer, unbound=set(notes["unbound"]))


def test_a_result_bound_to_no_page_of_its_item_is_set_aside_and_the_rest_of_the_batch_is_kept():
    from backend.app.services.project_change_v3.verification import reconcile_legible_refs

    batch = _legible_batch()
    answer = {"pair": "p", "results": [_result("W1", ("OLD", 5, "plan")),   # показанный лист, но не страница W1
                                       _result("W2", ("OLD", 5, "plan"))]}
    notes = reconcile_legible_refs(batch, answer)
    assert notes["unbound"] == ["W1"] and notes["dropped"] == []
    validate_verification_answer(pair_id="p", batch=batch, answer=answer, unbound=set(notes["unbound"]))
    with pytest.raises(ValueError, match="unavailable evidence: W1"):       # без отметки — прежний отказ
        validate_verification_answer(pair_id="p", batch=batch, answer=answer)


def test_a_batch_without_legible_sheets_is_checked_as_before():
    from backend.app.services.project_change_v3.verification import reconcile_legible_refs

    batch = {"work_item_ids": ["W1"], "data": {"items": [{"work_item_id": "W1", "sources": [
        {"side": "NEW", "physical_page": 2, "block_id": "b2"}]}]}}
    answer = {"pair": "p", "results": [_result("W1", ("NEW", 2, "b2"), ("NEW", 2, "other"))]}
    assert reconcile_legible_refs(batch, answer) == {"dropped": [], "unbound": []}
    assert len(answer["results"][0]["evidence_refs"]) == 2
    with pytest.raises(ValueError, match="unavailable evidence"):
        validate_verification_answer(pair_id="p", batch=batch, answer=answer)
