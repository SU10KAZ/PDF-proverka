"""An engineer can promote individual parameters without changing the source report."""
from copy import deepcopy
import io
import json
import zipfile

import pytest
from openpyxl import Workbook

from backend.app.core.access_policy import ADMIN, VIEW, policy_for
from backend.app.services.project_change_consolidator import (
    discipline_levels as levels, discipline_report, discipline_review, report_xlsx, view,
)
from backend.tests.project_change_consolidator.test_consolidated_view import _base, _production_run, _shadow
from backend.tests.project_change_consolidator.test_discipline_report import card, mapping, param
from backend.tests.project_change_consolidator.test_e2e_production_boundary import env  # noqa: F401
from backend.tests.project_change_consolidator.test_report_xlsx import _book
from backend.tests.project_change_v3 import generic_fixture as gf


def _example(tmp_path, monkeypatch):
    monkeypatch.setenv("COMPARISON_ROOT", str(tmp_path))
    mixed = card(param(), param("Количество светильников", "4", "5", "шт."))
    mixed["title"] = "Площадь ПУИ и светильники"
    unnumbered = dict(card(), id="other", title="Смена трассы", old_state="А", new_state="Б")
    cards = [mixed, unnumbered]
    preview = discipline_report.build(mapping(), [], cards)
    preview["cards"][1]["parameters"][0].update(action="CHECK", note="Сверить трассу")
    data = dict(session_id="session", pair_id="pair", source_run_id="run", consolidator_run_id="con",
                source_result_sha256="a" * 64, shadow_result_sha256="b" * 64,
                consolidated=cards, discipline_preview=preview)
    data["discipline_returns"] = levels.read(data)
    return data


def _edit(data, cid="id", n=1, restored=True):
    state = data["discipline_returns"]
    return levels.change(data, binding=state["binding"], revision=state["revision"], card_id=cid,
                         ordinal=n, restored=restored, author="engineer")


def test_partition_returns_and_undo_are_scoped_to_one_parameter_and_one_version(tmp_path, monkeypatch):
    data = _example(tmp_path, monkeypatch)
    initial = deepcopy(data)
    first = levels.rows(data)
    assert [(r["action"], r["id"], r["n"]) for r in first] == [
        ("KEEP", "ИТ-001", "2"), ("CHECK", "ИТ-002", ""), ("EXCLUDE", "ИТ-001", "1")]
    assert first[1]["before"] == "А" and first[1]["after"] == "Б"
    assert "Площадь ПУИ" not in first[0]["title"]
    assert not list(tmp_path.rglob("*.json"))
    with pytest.raises(ValueError):
        _edit(data, n=2)
    state = _edit(data)
    assert state["revision"] == 1 and state["active"][0]["author"] == "engineer"
    with pytest.raises(levels.Conflict):
        _edit(initial, cid="other", n=0)
    assert levels.read(data) == state
    data["discipline_returns"] = state
    promoted = levels.rows(data)
    assert [r["action"] for r in promoted] == ["KEEP", "KEEP", "CHECK"]
    assert promoted[0]["restored"] and promoted[0]["source_action"] == "EXCLUDE"
    assert first[-1]["note"] in promoted[0]["note"] and promoted[0]["old"] == first[-1]["old"]
    assert levels.read(dict(data, pair_id="next"))["active"] == []
    assert levels.read(dict(data, source_result_sha256="c" * 64))["revision"] == 0
    revised = deepcopy(data)
    revised["discipline_preview"]["cards"][0]["parameters"][0]["note"] = "Иная причина"
    assert levels.read(revised)["active"] == []
    data["discipline_returns"] = _edit(data, cid="other", n=0)
    assert all(row["action"] == "KEEP" for row in levels.rows(data))
    data["discipline_returns"] = _edit(data, restored=False)
    assert levels.rows(data)[-1] == first[-1]
    data["discipline_returns"] = _edit(data, cid="other", n=0, restored=False)
    assert levels.rows(data) == first
    assert data["discipline_returns"]["revision"] == 4
    assert data["consolidated"] == initial["consolidated"]
    assert data["discipline_preview"] == initial["discipline_preview"]


def test_restoring_duplicate_keeps_matching_exclusion_on_review(tmp_path, monkeypatch):
    data = _example(tmp_path, monkeypatch)
    data["consolidated"].append(dict(card(param()), id="same"))
    data["discipline_preview"] = discipline_report.build(mapping(), [], data["consolidated"])
    data["discipline_returns"] = levels.read(data)
    data["discipline_returns"] = _edit(data)
    duplicate = next(r for r in levels.rows(data) if r["card_id"] == "same")
    assert duplicate["action"] == "CHECK" and discipline_review.REPEAT_NOTE in duplicate["note"]
    data["discipline_returns"] = _edit(data, restored=False)
    assert next(r for r in levels.rows(data) if r["card_id"] == "same")["action"] == "EXCLUDE"


@pytest.mark.parametrize("broken", ["{", "null", '{"events": []}'])
def test_broken_engineer_log_never_hides_a_parameter_or_overwrites_the_log(tmp_path, monkeypatch, broken):
    data = _example(tmp_path, monkeypatch)
    _edit(data)
    path, = tmp_path.rglob("*.json")
    path.write_text(broken, encoding="utf-8")
    data["discipline_returns"] = levels.read(data)
    assert data["discipline_returns"]["warning"] == levels.READ_ERROR
    assert {r["action"] for r in levels.rows(data)} == {"CHECK"}
    book = Workbook()
    report_xlsx._discipline_sheets(book, data)
    assert book.active.title == "Требует проверки" and book.active.max_row == 4
    with pytest.raises(levels.Conflict):
        _edit(data)
    assert path.read_text(encoding="utf-8") == broken


def test_api_return_is_visible_in_excel_and_zip_only_for_discipline_mode(env, monkeypatch, tmp_path):
    monkeypatch.delenv(discipline_review.ENV, raising=False)
    run = _production_run(env)
    con = _shadow(env, run)["consolidator_run_id"]
    base = _base(env) + f"/consolidated/{run}/{con}"
    url = base + "/discipline-report"
    client = env["client"]
    source = client.get(base).json()
    data = view.consolidated_view(env["session_id"], gf.PAIR_ID, run, con, discipline_preview=True)
    preview = data["discipline_preview"]
    marks = [{"id": c["id"], "ordinal": p["ordinal"], "action": "CHECK", "note": "Сверить документы",
              "evidence": ["a" * 64]} for c in preview["cards"] for p in c["parameters"]]
    file = tmp_path / discipline_review.filename(data)
    file.write_text(json.dumps(discipline_review.make_artifact(data, preview, marks)), encoding="utf-8")
    monkeypatch.setenv(discipline_review.ENV, str(tmp_path))
    response = client.get(url)
    assert response.status_code == 200 and response.headers["Cache-Control"] == "no-store"
    before = response.json()
    assert before["review"] == "applied" and before["revision"] == 0 and not before["warning"]
    assert len(before["rows"]) == len(marks) and all(r["action"] == "CHECK" for r in before["rows"])
    first = before["rows"][0]
    body = dict(card_id=first["card_id"], ordinal=first["ordinal"], binding=before["binding"],
                revision=0, restored=True)
    for bad in (dict(author="somebody"), dict(restored="false"), dict(ordinal=True), dict(card_id="absent")):
        assert client.post(url, json={**body, **bad}).status_code == 422
    assert client.post(url, json=dict(body, binding="f" * 64)).status_code == 409
    update = client.post(url, json=body)
    assert update.status_code == 200 and update.json() == client.get(url).json()
    assert update.json()["revision"] == 1 and update.json()["rows"][0]["restored"]
    assert client.post(url, json=body).status_code == 409
    assert client.get(base).json() == source
    assert _book(client.get(base + "/report.xlsx").content).sheetnames == list(report_xlsx.SHEETS)
    xlsx = client.get(base + "/report.xlsx?discipline_preview=true").content
    bundle = client.get(base + "/report.zip?discipline_preview=true")
    with zipfile.ZipFile(io.BytesIO(bundle.content)) as z:
        name, = [n for n in z.namelist() if n.endswith(".xlsx")]
        bundled = z.read(name)
    for content in (xlsx, bundled):
        book = _book(content)
        assert book.active.title == "Основной отчёт" and book.active.max_row == 2
        assert book.active["A2"].value == first["id"] and book.active["M2"].value == "Возвращено"
        assert book["Требует проверки"].max_row == len(marks)
    undo = dict(body, restored=False, revision=1)
    assert client.post(url, json=undo).json()["rows"] == before["rows"]
    file.write_text("{}", encoding="utf-8")
    assert client.get(url).json()["warning"] == discipline_review.UNAVAILABLE_NOTE
    assert client.post(url, json=dict(body, revision=2)).status_code == 409


def test_discipline_view_and_change_permissions_are_separate():
    route = ("/api/stage-comparison/sessions/{session_id}/pairs/{pair_id}/consolidated/"
             "{source_run_id}/{consolidator_run_id}/discipline-report")
    assert policy_for("GET", route).kind == VIEW
    assert policy_for("POST", route).kind == ADMIN
