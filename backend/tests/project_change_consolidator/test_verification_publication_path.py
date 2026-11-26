"""Полный путь вердикта проверки: Verifier → проверенная редакция → Consolidator → итоговый JSON → портал → Excel.

Все ответы моделей синтетические (FakeProvider, 0 обращений к моделям): проверяется, что вердикт не теряется
и не искажается по дороге, а не то, как модель читает источник.

Обязательные случаи: исправление числа; снятие смыслового вывода без чисел; CONFLICT; UNREADABLE;
незавершённая проверка; сохранение независимого подтверждённого утверждения; одинаковые значения у разных
карточек и на разных сторонах.
"""
from __future__ import annotations

import io
import json

import pytest
from openpyxl import load_workbook

from backend.app.services.project_change_consolidator import contracts as C
from backend.app.services.project_change_consolidator import report_xlsx, verification_gate, view
from backend.app.services.project_change_consolidator.shadow import run_shadow
from backend.app.services.project_change_consolidator.source_view import load_completed_run
from backend.app.services.project_change_consolidator.storage import SHADOW_DIR_NAME, ShadowStore
from backend.app.services.project_change_v3 import engine
from backend.app.services.project_change_v3.provider import FakeProvider, set_test_provider
from backend.app.services.project_change_v3.verified_revision import VERIFY_ALL_ENV
from backend.tests.project_change_consolidator import consolidator_fixture as cf
from backend.tests.project_change_consolidator import responses as R
from backend.tests.project_change_consolidator.test_e2e_production_boundary import env  # noqa: F401
from backend.tests.project_change_v3 import generic_fixture as gf

TABLE, SCHEME, STAMP = "PC-R-001-C001", "PC-R-002-C001", "PC-R-003-C001"


def _consolidate(call_id, pair_id, data, schema, images):
    if data["mode"] == C.MODE_SINGLETON_REVIEW:
        return R.keep_all(data, channel="DOCUMENTARY_CHANGE", flags=["DOCUMENTARY_SUSPECTED"])
    if len(data["cards"]) < 2:
        return R.keep_all(data)
    return R.merge(data)


def _run(env, monkeypatch, verdicts, *, apply=True, second_parameter=False, extra_env=None):  # noqa: F811
    """Fake V3 run with the given verdicts, then a shadow consolidation; returns everything a reader sees."""
    from backend.app.services.stage_comparison import paths

    monkeypatch.setenv(VERIFY_ALL_ENV, "1")
    if apply:
        monkeypatch.setenv(engine.APPLY_VERIFICATION_ENV, "1")
    else:
        monkeypatch.delenv(engine.APPLY_VERIFICATION_ENV, raising=False)
    for key, value in (extra_env or {}).items():
        monkeypatch.setenv(key, value)
    handlers = cf.v3_handlers()
    if second_parameter:
        mining = handlers["MINING"]

        def with_cable(**kwargs):
            answer = mining(**kwargs)
            for change in answer["projectchanges"]:
                if change["projectchange_id"] == TABLE:
                    change["changed_parameters"].append({"name": "Сечение кабеля", "old_value": "5х95",
                                                         "new_value": "5х70", "unit": "мм2", "location": "П1"})
                    change["change_summary"] = "Расход П1 увеличен с 1000 до 1200 м3/ч, кабель заменён с 5х95 на 5х70."
            return answer

        handlers["MINING"] = with_cable

    def verify(**kwargs):
        results = []
        for item in kwargs["data"]["items"]:
            row = verdicts.get(item["work_item_id"], {"verdict": "CONFIRMED"})
            results.append({
                "work_item_id": item["work_item_id"], "verdict": row["verdict"],
                "old_value": row.get("old", item["parameter"]["old_value"]),
                "new_value": row.get("new", item["parameter"]["new_value"]),
                "unit": item["parameter"]["unit"], "explanation": row.get("explanation", "синтетический вердикт"),
                "evidence_refs": [{k: s[k] for k in ("side", "physical_page", "block_id")} for s in item["sources"]]})
        return {"pair": gf.PAIR_ID, "results": results}

    handlers["SOURCE_VERIFICATION"] = verify
    set_test_provider(FakeProvider(handlers=handlers))
    client, sid = env["client"], env["session_id"]
    state = client.post(f"/api/stage-comparison/sessions/{sid}/pairs/{gf.PAIR_ID}/production/run",
                        json={"input_mode": "DOCUMENT"}).json()
    assert state["reason_code"] == "v3_completed", state
    run_id = state["run_id"]
    production = paths.production_dir(sid, gf.PAIR_ID)
    bundle = load_completed_run(sid, gf.PAIR_ID, run_id)
    sent: list[dict] = []

    def consolidate(call_id, pair_id, data, schema, images):
        sent.append(data)
        return _consolidate(call_id, pair_id, data, schema, images)

    fake = FakeProvider(handlers={C.STAGE: consolidate})
    root = production / SHADOW_DIR_NAME
    manifest = run_shadow(bundle, fake, root, max_calls=12,
                          watch_roots=[production / "runs" / run_id, production / "current_run.json"])
    assert manifest["state"] == "COMPLETED", manifest
    shadow = ShadowStore(root).load_completed(run_id, manifest["consolidator_run_id"],
                                              source_result_sha256=bundle.result_sha256)["result"]
    seen = view.consolidated_view(sid, gf.PAIR_ID, run_id, manifest["consolidator_run_id"], object_id=gf.OBJECT_ID)
    book = load_workbook(io.BytesIO(report_xlsx.build_report(seen, document_code="GEN-OV", object_label="тест")))
    cells = [str(cell.value) for sheet in book for row in sheet.iter_rows() for cell in row if cell.value is not None]
    originals = json.loads((production / "runs" / run_id / "project_change_v3_verified_revision.json").read_text(
        encoding="utf-8")) if apply else None
    return {"state": state, "result": bundle.result, "shadow": shadow, "view": seen, "cells": cells,
            "payloads": sent, "originals": originals, "manifest": manifest}


def _ids(items):
    return [x.get("projectchange_id") or x["lineage"]["member_ids"] for x in items]


def _view_item(seen, card_id):
    for item in seen["consolidated"]:
        members = [m["id"] for m in (item.get("lineage") or {}).get("members", [])]
        if item.get("projectchange_id") == card_id or card_id in members:
            return item
    raise AssertionError(card_id)


def test_without_the_flag_nothing_about_verification_appears_downstream(env, monkeypatch):  # noqa: F811
    out = _run(env, monkeypatch, {f"VERIFY-{TABLE}-P001": {"verdict": "CORRECTED", "new": "1250"}}, apply=False)
    assert "verification_application" not in out["result"]
    assert not any("verification" in item for key in ("engineering_changes", "review_items", "documentary_changes")
                   for item in out["shadow"][key])
    assert "verification_gate" not in out["shadow"]["stats"]
    assert not any("verification" in item for item in out["view"]["consolidated"])
    assert not any("Проверка по источникам" in cell for cell in out["cells"])
    assert any("1200" in cell for cell in out["cells"]) and not any("1250" in cell for cell in out["cells"])


def test_corrected_number_reaches_the_final_json_the_portal_view_and_the_workbook(env, monkeypatch):  # noqa: F811
    verdict = {"verdict": "CORRECTED", "new": "1250", "explanation": "в таблице NEW 1250"}
    out = _run(env, monkeypatch, {f"VERIFY-{TABLE}-P001": verdict, f"VERIFY-{SCHEME}-P001": verdict})
    [merged] = [x for x in out["shadow"]["engineering_changes"] if x["origin"] == "CONSOLIDATED"]
    assert merged["lineage"]["member_ids"] == [TABLE, SCHEME]
    parameter = merged["changed_parameters"][0]
    assert (parameter["old_value"], parameter["new_value"], parameter["verification"]) == ("1000", "1250", "CORRECTED")
    assert merged["verification"]["state"] == "VERIFIED_WITH_CORRECTIONS"
    assert "1250" in merged["change_summary"] and "1200" not in merged["change_summary"]
    item = _view_item(out["view"], TABLE)
    assert item["parameters"][0]["new"] == "1250" and item["parameters"][0]["verification"] == "CORRECTED"
    assert item["verification"]["label"] == view.VERIFICATION_LABELS["VERIFIED_WITH_CORRECTIONS"]
    assert any("1250" in cell for cell in out["cells"])
    assert any("[исправлено проверкой]" in cell for cell in out["cells"])
    # Исходное чтение не потеряно: оно в сохранённой исходной карточке и в истории редакции.
    assert out["originals"]["original_projectchanges"][TABLE]["changed_parameters"][0]["new_value"] == "1200"
    revised = next(c for c in out["result"]["projectchanges"] if c["projectchange_id"] == TABLE)
    assert revised["verification_revision"]["history"][0]["before"] == "1200"
    assert revised["old_state"] == "1000 м3/ч"                                     # сторона OLD не переписана
    assert revised["evidence_items"][1]["relevant_fragment"] == "П1 1200 м3/ч"     # цитата источника не тронута


@pytest.mark.parametrize("verdict, label", [("CONFLICT", "источники противоречат"), ("UNREADABLE", "не читается")])
def test_conflict_and_unreadable_never_become_a_confirmed_engineering_change(env, monkeypatch, verdict, label):  # noqa: F811
    out = _run(env, monkeypatch, {f"VERIFY-{TABLE}-P001": {"verdict": verdict, "explanation": "на схеме иначе"}})
    shadow = out["shadow"]
    assert TABLE not in _ids(shadow["engineering_changes"]) and TABLE not in _ids(shadow["documentary_changes"])
    [held] = [x for x in shadow["review_items"] if x.get("projectchange_id") == TABLE]
    assert held["decision"] == verification_gate.GATE_DECISION and held["channel"] == "REVIEW"
    assert held["flags"] == [verification_gate.FLAG_NOT_CONFIRMED]
    assert held["card"]["changed_parameters"][0]["new_value"] == "1200"            # значение не подменено
    # Неподтверждённая карточка не уходила модели сведения и не объединялась с подтверждённой.
    assert out["payloads"] and all(TABLE not in [c["card_ref"] for c in data["cards"]] for data in out["payloads"])
    published = _ids(shadow["engineering_changes"]) + _ids(shadow["documentary_changes"])
    assert all(TABLE not in members for members in published if isinstance(members, list))
    assert SCHEME in published and SCHEME not in _ids(shadow["review_items"])      # подтверждённая не удержана
    assert shadow["stats"]["verification_gate"]["held_in_review"] == 1
    item = _view_item(out["view"], TABLE)
    assert item["channel"] == "REVIEW" and item["verification"]["state"] == "REVIEW"
    assert any(label in text for text in item["verification"]["limitations"])
    assert any("Нужна проверка инженера" in cell and "Не подтверждено проверкой" in cell for cell in out["cells"])
    assert any(cell.startswith("Ограничение:") and label in cell for cell in out["cells"])
    assert out["state"]["status"] == "REVIEW"                                      # не скрыто общим «готово»


def test_unfinished_verification_keeps_every_card_out_of_the_confirmed_channel(env, monkeypatch):  # noqa: F811
    out = _run(env, monkeypatch, {}, extra_env={engine.SOURCE_VERIFICATION_MAX_BATCHES_ENV: "0"})
    shadow = out["shadow"]
    assert shadow["engineering_changes"] == [] and shadow["documentary_changes"] == []
    assert sorted(_ids(shadow["review_items"])) == [TABLE, SCHEME, STAMP]
    assert out["payloads"] == []                                                   # модели сведения нечего отдавать
    assert out["result"]["verification_application"]["publication_states"]["REVIEW"] == 3
    assert any("проверка не завершена" in cell for cell in out["cells"])


def test_semantic_claim_without_numbers_is_withdrawn_by_the_verifier(env, monkeypatch):  # noqa: F811
    same = "Примечание в штампе есть на обеих сторонах"
    out = _run(env, monkeypatch, {f"VERIFY-{STAMP}-S000": {"verdict": "CORRECTED", "old": same, "new": same}})
    shadow = out["shadow"]
    [held] = [x for x in shadow["review_items"] if x.get("projectchange_id") == STAMP]
    assert held["flags"] == [verification_gate.FLAG_WITHDRAWN] and held["verification"]["state"] == "WITHDRAWN"
    assert STAMP not in _ids(shadow["documentary_changes"]) and STAMP not in _ids(shadow["engineering_changes"])
    assert shadow["stats"]["verification_gate"]["withdrawn_by_verification"] == 1
    item = _view_item(out["view"], STAMP)
    assert item["verification"]["label"] == view.VERIFICATION_LABELS["WITHDRAWN"]
    assert any("не подтвердила изменение" in text for text in item["verification"]["limitations"])
    assert any("Снято проверкой" in cell for cell in out["cells"])
    # Сама карточка не стёрта: формулировка модели и история остаются в результате.
    assert held["card"]["change_summary"] == "Изменено оформление штампа листа."


def test_confirmed_claim_of_a_mixed_card_survives_and_the_unconfirmed_value_is_not_asserted(env, monkeypatch):  # noqa: F811
    out = _run(env, monkeypatch, {f"VERIFY-{TABLE}-P002": {"verdict": "UNREADABLE", "explanation": "мелкий шрифт"}},
               second_parameter=True)
    revised = next(c for c in out["result"]["projectchanges"] if c["projectchange_id"] == TABLE)
    assert revised["verification_revision"]["publication_state"] == "PARTIALLY_VERIFIED"
    assert "5х70" not in revised["change_summary"] and "1000 м3/ч → 1200 м3/ч" in revised["change_summary"]
    sent = [card for data in out["payloads"] for card in data["cards"]]
    item = _view_item(out["view"], TABLE)
    assert item["channel"] != "REVIEW"                                             # подтверждённая часть опубликована
    assert item["verification"]["state"] == "PARTIALLY_VERIFIED"
    assert [u["name"] for u in item["verification"]["unconfirmed_parameters"]] == ["Сечение кабеля"]
    for field in ("summary", "old_state", "new_state"):
        assert "5х70" not in item[field]                                           # неподтверждённое не утверждается
    stored = [x for key in ("engineering_changes", "documentary_changes") for x in out["shadow"][key]
              if x.get("projectchange_id") == TABLE or TABLE in (x.get("lineage") or {}).get("member_ids", [])]
    assert stored and verification_gate.FLAG_PARTIAL in stored[0]["flags"]
    assert any("[не читается]" in cell for cell in out["cells"])
    assert any(cell.startswith("Не подтверждено:") and "Сечение кабеля" in cell for cell in out["cells"])
    assert sent and all("verification" in card for card in sent)


def test_model_input_carries_parameter_statuses_and_the_extended_contract(env, monkeypatch):  # noqa: F811
    from backend.app.services.project_change_consolidator.engine import prepare
    from backend.app.services.stage_comparison import paths

    out = _run(env, monkeypatch, {f"VERIFY-{TABLE}-P002": {"verdict": "CONFLICT"}}, second_parameter=True)
    sid = env["session_id"]
    bundle = load_completed_run(sid, gf.PAIR_ID, out["state"]["run_id"])
    prepared = prepare(bundle)
    assert prepared.verification_inputs and prepared.held_by_verification == []
    assert prepared.prompt.endswith(verification_gate.PROMPT_ADDENDUM)
    assert prepared.contracts()["input_schema_sha256"] == verification_gate.input_schema_sha256(True) != C.INPUT_SCHEMA_SHA256
    cards = {card["card_ref"]: card for call in prepared.calls for card in call.payload["cards"]}
    assert [p["verification"] for p in cards[TABLE]["parameters"]] == ["CONFIRMED", "CONFLICT"]
    assert cards[TABLE]["verification"] == {"state": "PARTIALLY_VERIFIED", "unconfirmed_parameters": [
        {"name": "Сечение кабеля", "status": "CONFLICT"}]}
    assert paths.production_dir(sid, gf.PAIR_ID).is_dir()


def test_merged_text_may_not_assert_an_unconfirmed_value_by_placeholder_or_literally():
    """Одинаковое число у подтверждённого параметра другой карточки — не нарушение; у неподтверждённого — откат."""
    def merged(text, statuses=("CONFIRMED", "UNREADABLE")):
        return {"change_summary": text, "old_state": "", "new_state": "", "why_one_event": "", "manifestations": [],
                "changed_parameters": [
                    {"param_key": "P1", "verification": statuses[0],
                     "source_values": [{"old_value": "400", "new_value": "250"}]},
                    {"param_key": "P2", "verification": statuses[1],
                     "source_values": [{"old_value": "12", "new_value": "9"}]}]}

    rec = {"change_summary": "Аппарат {{P1.old}} → {{P1.new}} А.", "manifestations": []}
    assert verification_gate.merged_text_problem(merged("Аппарат 400 → 250 А."), rec) == ""
    assert "P2" in verification_gate.merged_text_problem(merged("x"), {"change_summary": "Длина {{P2.new}} м.",
                                                                      "manifestations": []})
    assert "P2" in verification_gate.merged_text_problem(merged("Аппарат 250 А, длина 9 м."), rec)
    # То же число 250 у неподтверждённого параметра P2 и у подтверждённого P1: текст говорит о подтверждённом.
    same = merged("Аппарат 250 А.")
    same["changed_parameters"][1]["source_values"] = [{"old_value": "320", "new_value": "250"}]
    assert verification_gate.merged_text_problem(same, rec) == ""
    assert verification_gate.merged_text_problem(merged("Длина 9 м.", ("CONFIRMED", "CORRECTED")), rec) == ""
