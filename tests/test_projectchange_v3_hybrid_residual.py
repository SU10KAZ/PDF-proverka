import json

from backend.app.services.project_change_v3 import hybrid_residual_pass as hrp


def ev(side, page, block="b1"):
    return {"side": side, "physical_page": page, "block_id": block, "relevant_fragment": "x", "evidence_role": "y"}


def hint(hid, *evidence, old=(), new=()):
    return {"hint_id": hid, "kind": "UNRESOLVED_HINT", "engineering_subject": "s", "suspected_change": "c",
            "old_pages": list(old), "new_pages": list(new), "evidence_items": list(evidence),
            "missing_proof_or_conflict": "m"}


def card(cid, *evidence):
    return {"projectchange_id": cid, "evidence_items": list(evidence)}


def test_every_graphic_group_is_swept_even_without_hints():
    groups = hrp.plan("p", [hint("H1", ev("OLD", 50)), hint("H2", ev("NEW", 3))],
                      [card("C1", ev("OLD", 37), ev("NEW", 17))],
                      [{"group": "G001", "new": [17], "old": [37]}, {"group": "G002", "new": [18], "old": [40]}])
    assert [g.sweep for g in groups[:2]] == [[("NEW", 17), ("OLD", 37)], [("NEW", 18), ("OLD", 40)]]
    assert groups[0].hints == [] and [c["projectchange_id"] for c in groups[0].changes] == ["C1"]
    # hints outside graphic groups: reconciled by page cluster, no sweep
    assert [(g.sweep, [h["hint_id"] for h in g.hints]) for g in groups[2:]] == [([], ["H1"]), ([], ["H2"])]


def test_declared_pages_used_only_without_evidence():
    assert hrp.hint_pages(hint("H", ev("OLD", 5), old=[1, 2, 3])) == {("OLD", 5)}
    assert hrp.hint_pages(hint("H", old=[1], new=[2])) == {("OLD", 1), ("NEW", 2)}


def test_check_answer_requires_coverage_and_known_ids(tmp_path):
    for side, page in (("old", 37), ("new", 17)):
        d = tmp_path / side / f"p{page:03d}"
        d.mkdir(parents=True)
        (d / "page.json").write_text(json.dumps({"side": side.upper(), "physical_page": page,
                                                 "blocks": [{"block_id": "b1"}]}), encoding="utf-8")
    group = hrp.Group("p", 1, [hint("H1", ev("OLD", 37))], [card("C1", ev("OLD", 37))],
                      [("NEW", 17), ("OLD", 37)])
    empty = {"projectchanges": [], "unresolved_hints": [], "coverage": [],
             "dispositions": [{"hint_id": "H1", "disposition": "UNRESOLVED", "result_ids": [], "explanation": ""}]}
    assert any("coverage пуст" in e for e in hrp.check_answer(empty, group, tmp_path))
    good = dict(empty, coverage=[
        {"side": "OLD", "physical_page": 37, "item": "QF1", "status": "IN_EXISTING_CARD", "covered_by": ["C1"]},
        {"side": "NEW", "physical_page": 17, "item": "QF2", "status": "UNCHANGED", "covered_by": []}])
    assert hrp.check_answer(good, group, tmp_path) == []
    bad = dict(empty, coverage=[
        {"side": "NEW", "physical_page": 17, "item": "QF9", "status": "IN_NEW_CARD", "covered_by": ["R-X"]},
        {"side": "NEW", "physical_page": 99, "item": "QF8", "status": "UNCHANGED", "covered_by": []}])
    errors = hrp.check_answer(bad, group, tmp_path)
    assert any("без существующего id" in e for e in errors) and any("вне SWEEP_PAGES" in e for e in errors)
