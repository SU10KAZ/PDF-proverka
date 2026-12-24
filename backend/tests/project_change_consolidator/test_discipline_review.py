"""Only a complete, bound and doubly reviewed snapshot may hide a parameter."""
from copy import deepcopy
import json
import re

import pytest

from backend.app.services.project_change_consolidator import discipline_review as review
from backend.app.services.project_change_consolidator import discipline_review_policy as policy

HASHES = ["a" * 64, "b" * 64]


def param(name, old, new, unit="", location="А.2"):
    return {"name": name, "old": old, "new": new, "unit": unit, "location": location}


def refs():
    return {"OLD": [{"doc": 0, "pages": [(1, 1)]}], "NEW": [{"doc": 0, "pages": [(2, 1)]}]}


def make(*groups):
    cards = [{"id": f"c{i}", "title": "Освещение", "summary": "", "parameters": list(group), "evidence": [],
              "kind": "SOURCE_CARD", "channel": "ENGINEERING_CHANGE", "verification": {"state": "VERIFIED"}}
             for i, group in enumerate(groups, 1)]
    view = {k: f"{k}-1" for k in review._VIEW_IDS} | {"original": [], "consolidated": cards}
    # Every old action is EXCLUDE: none of them may survive an enabled review.
    preview = {"version": "v", "documents": {"OLD": [], "NEW": []}, "cards": [
        {"id": c["id"], "refs": refs(), "parameters": [
            {"ordinal": i if p else 0, "action": "EXCLUDE", "note": "старое", "location": p.get("location", ""),
             "refs": refs(), "profiles": ["LIGHT"], "topics": ["LIGHT"]}
            for i, p in enumerate(c["parameters"] or [{}], 1)]} for c in cards]}
    return view, preview


def mixed():
    view, preview = make([param("Маркировка жил кабеля", "—", "наклейки на каждой жиле"),
                          param("Высота установки светильника", "3,2 м", "3,4 м")], [])
    return view, preview, rows_for(preview, "KEEP", "EXCLUDE", "CHECK")


def rows_for(preview, *actions):
    keys = [(c["id"], p["ordinal"]) for c in preview["cards"] for p in c["parameters"]]
    return [{"id": i, "ordinal": n, "action": a, "note": f"Решение {a}", "evidence": list(HASHES)}
            for (i, n), a in zip(keys, actions, strict=True)]


def shown(preview, field="action"):
    return [p[field] for c in preview["cards"] for p in c["parameters"]]


def sign(artifact):
    body = {k: v for k, v in artifact.items() if k != "content_sha256"}
    return {**body, "content_sha256": review._digest(body)}


def save(root, view, artifact):
    text = artifact if isinstance(artifact, str) else json.dumps(artifact, ensure_ascii=False)
    (root / review.filename(view)).write_text(text, encoding="utf-8")


def assert_unavailable(view, preview):
    result = review.apply(view, preview)
    assert result["claude_review"] == "unavailable"
    assert set(shown(result)) == {"CHECK"} and set(shown(result, "note")) == {review.UNAVAILABLE_NOTE}
    assert shown(result, "refs") == shown(preview, "refs")


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv(review.ENV, str(tmp_path))
    return tmp_path


@pytest.mark.parametrize("value", [None, "", "   "])
def test_disabled_returns_the_same_preview(monkeypatch, value):
    monkeypatch.delenv(review.ENV, raising=False)
    if value is not None:
        monkeypatch.setenv(review.ENV, value)
    view, preview, _ = mixed()
    assert review.apply(view, preview) is preview and "claude_review" not in preview


def test_mixed_card_hides_only_the_minor_parameter_and_keeps_inputs(root):
    view, preview, rows = mixed()
    before = deepcopy((view, preview, rows))
    save(root, view, review.make_artifact(view, preview, rows))
    result = review.apply(view, preview)
    assert result["claude_review"] == "applied"
    assert shown(result) == ["KEEP", "EXCLUDE", "CHECK"]
    assert shown(result, "note") == [r["note"] for r in rows]
    assert shown(result, "refs") == shown(preview, "refs")
    assert (view, preview, rows) == before


def test_approved_conditions_are_bound_to_the_review_and_invalidate_earlier_decisions(root, monkeypatch):
    view, preview = make([param("Материал перегородки", "120 мм", "Кирпич 120 мм")])
    assert len(policy.APPROVED_RULES) == 8
    for number, (title, condition) in enumerate(policy.APPROVED_RULES, 1):
        assert f"{number}. {title}. {condition}" in review.POLICY

    with monkeypatch.context() as previous:
        previous.setattr(review, "POLICY", policy._GENERAL)
        save(root, view, review.make_artifact(view, preview, rows_for(preview, "EXCLUDE")))
        assert shown(review.apply(view, preview)) == ["EXCLUDE"]
    assert_unavailable(view, preview)


def test_clarifications_are_in_the_review_and_require_a_fresh_snapshot(root, monkeypatch):
    assert len(policy.APPROVED_CLARIFICATIONS) == 10
    for number, (title, condition) in enumerate(policy.APPROVED_CLARIFICATIONS, 1):
        assert f"У{number}. {title}. {condition}" in review.POLICY

    view, preview = make([param("Индекс блескости GR", "30", "29,7"),
                          param("Мощность прожекторов", "104", "112", "кВт")])
    with monkeypatch.context() as previous:
        previous.setattr(review, "POLICY", policy._BASE_POLICY)
        save(root, view, review.make_artifact(view, preview, rows_for(preview, "CHECK", "KEEP")))
    assert_unavailable(view, preview)
    save(root, view, review.make_artifact(view, preview, rows_for(preview, "EXCLUDE", "KEEP")))
    assert shown(review.apply(view, preview)) == ["EXCLUDE", "KEEP"]


def test_disputed_repeat_returns_as_check(root):
    view, preview = make([param("Площадь ПУИ", "12,0", "13", "м²")], [param("Площадь ПУИ", "12", "13,0", "м²")])
    for actions, expected in ((("EXCLUDE", "KEEP"), ["CHECK", "KEEP"]), (("EXCLUDE",) * 2, ["EXCLUDE"] * 2)):
        save(root, view, review.make_artifact(view, preview, rows_for(preview, *actions)))
        assert shown(review.apply(view, preview)) == expected


@pytest.mark.parametrize("index,field,value", [
    (0, "ordinal", True), (0, "ordinal", 1.0), (0, "id", "c2"), (0, "action", "DROP"), (0, "note", " "),
    (0, "note", "нельзя\x00"), (0, "note", "я" * 1501), (0, "evidence", []), (0, "evidence", ["A" * 64]), (0, "extra", 1),
    (1, "evidence", HASHES[:1]), (1, "evidence", HASHES[:1] * 2), (2, "action", "EXCLUDE")])
def test_invalid_row_is_rejected_in_builder_and_in_file(root, index, field, value):
    view, preview, rows = mixed()
    artifact = review.make_artifact(view, preview, rows)
    rows[index][field] = value
    with pytest.raises(ValueError):
        review.make_artifact(view, preview, rows)
    save(root, view, sign({**artifact, "rows": rows}))
    assert_unavailable(view, preview)


@pytest.mark.parametrize("change", [lambda r: r[:-1], lambda r: r + r[-1:], lambda r: r[::-1], lambda r: None])
def test_rows_must_be_complete_and_ordered(change):
    view, preview, rows = mixed()
    with pytest.raises(ValueError):
        review.make_artifact(view, preview, change(rows))


@pytest.mark.parametrize("side", ["OLD", "NEW", None])
def test_exclusion_requires_pages_and_parameter_lineage(side):
    view, preview, rows = mixed()
    if side:
        preview["cards"][0]["parameters"][1]["refs"][side] = []
    else:
        view["consolidated"][0].update(kind="CONSOLIDATED", lineage={"members": [{"id": "lost"}]})
        view["consolidated"][0]["parameters"][1]["values"] = [{"card_id": "lost"}]
    with pytest.raises(ValueError):
        review.make_artifact(view, preview, rows)


@pytest.mark.parametrize("damage", [
    lambda a: "{", lambda a: "[]", lambda a: '{"schema": "x", ' + json.dumps(a)[1:],
    lambda a: sign({**a, "model": "claude-opus-5-5"}), lambda a: sign({**a, "schema": "other/1"}),
    lambda a: sign({**a, "extra": 1}), lambda a: sign({**a, "binding_sha256": "0" * 64}),
    lambda a: {**a, "content_sha256": "0" * 64}, lambda a: sign({k: v for k, v in a.items() if k != "rows"})])
def test_damaged_or_foreign_file_keeps_everything_visible(root, damage):
    view, preview, rows = mixed()
    save(root, view, damage(review.make_artifact(view, preview, rows)))
    assert_unavailable(view, preview)


@pytest.mark.parametrize("change", [
    lambda v, p, m: v["consolidated"][0]["parameters"][1].update(new="3,5 м"),
    lambda v, p, m: v["consolidated"][0].update(title="Другое"),
    lambda v, p, m: v.update(source_result_sha256="другой"), lambda v, p, m: v.update(session_id="другой"),
    lambda v, p, m: p["cards"][0]["parameters"][0].update(note="иное"), lambda v, p, m: p["cards"].reverse(),
    lambda v, p, m: m.setattr(review, "POLICY", "иные правила"), lambda v, p, m: m.setattr(review, "RULES", {}),
    lambda v, p, m: m.setattr(review, "MAX_BYTES", 10), lambda v, p, m: m.setenv(review.ENV, "."),
    lambda v, p, m: m.setattr(review, "_REPO", review.Path(review.os.environ[review.ENV]).resolve())])
def test_stale_binding_size_and_location_are_refused(root, monkeypatch, change):
    view, preview, rows = mixed()
    save(root, view, review.make_artifact(view, preview, rows))
    monkeypatch.chdir(root)
    assert review.apply(view, preview)["claude_review"] == "applied"
    change(view, preview, monkeypatch)
    assert_unavailable(view, preview)


def test_missing_file_and_safe_filename(root):
    view, preview, _ = mixed()
    assert_unavailable(view, preview)
    names = {review.filename({**view, "session_id": s}) for s in ("../../etc/passwd", "/abs", "s")}
    assert len(names) == 3 and all(re.fullmatch(r"[0-9a-f]{64}\.json", n) for n in names)
    with pytest.raises(ValueError):
        review.filename({**view, "pair_id": None})
