"""Границы вывода: «требование добавлено» по одним примечаниям и «исключено из проекта» по одному листу (3.30.0)."""
from __future__ import annotations

from backend.app.services.project_change_v3 import claim_guards as cg
from backend.app.services.project_change_v3.verified_revision import build_verified_revision


def block(block_id, modality, text=""):
    return {"block_id": block_id, "modality": modality, "structured_md": text, "tables": [], "bbox": [0, 0, 1, 1]}


def ev(side, page, block_id, block_type):
    return {"side": side, "physical_page": page, "block_id": block_id, "block_type": block_type, "relevant_fragment": ""}


PAGES = {
    ("OLD", 5): {"blocks": [block("og", "GRAPHIC", "Схема щита"), block("ot", "TEXT", "Примечания: кабели не распространяющие горение")]},
    ("NEW", 3): {"blocks": [block("ng", "GRAPHIC", "Схема щита"), block("nt", "TEXT", "Примечания: 5. Оболочки щитов IP31.")]},
    ("NEW", 4): {"blocks": [block("ng4", "GRAPHIC", "Схема щита ЩР-2: линия 2М-7 насос дренажный")]},
}
ADDED = {
    "projectchange_id": "PC-1", "engineering_subject": "Степень защиты оболочек щитов",
    "change_summary": "В NEW добавлено требование IP31.", "old_state": "Не указано.", "new_state": "IP31.",
    "changed_parameters": [{"name": "Степень защиты", "old_value": "не указано", "new_value": "IP31", "unit": ""}],
    "old_pages": [5], "new_pages": [3],
    "evidence_items": [ev("OLD", 5, "ot", "TEXT"), ev("NEW", 3, "nt", "TEXT")],
}
EXCLUDED = {
    "projectchange_id": "PC-2", "engineering_subject": "Питание дренажного насоса 2М-7",
    "change_summary": "Линия 2М-7 исключена из проекта.", "old_state": "Линия 2М-7 от щита ЩР-1.", "new_state": "Линии нет.",
    "changed_parameters": [], "old_pages": [5], "new_pages": [3],
    "evidence_items": [ev("OLD", 5, "og", "GRAPHIC"), ev("NEW", 3, "ng", "GRAPHIC")],
}


def checks(rows):
    return [(r["check"], r["blocking"]) for r in rows]


def test_requirement_added_from_notes_while_the_other_side_has_an_unread_drawing():
    rows = cg.findings(projectchanges=[ADDED], page_records=PAGES)
    assert checks(rows) == [("OTHER_SIDE_GRAPHIC_NOT_READ", True)]
    assert "на графике OLD (стр. 5)" in rows[0]["message_ru"] and rows[0]["parameter_ordinal"] == 1
    # Проверка по источникам прочитала графику и подтвердила параметр — причины держать карточку нет.
    assert cg.findings(projectchanges=[ADDED], page_records=PAGES, verdicts={("PC-1", 1): "CONFIRMED"}) == []
    # Доказательство NEW на графике — правило о примечаниях не применяется.
    graphic = {**ADDED, "evidence_items": [ev("OLD", 5, "og", "GRAPHIC"), ev("NEW", 3, "ng", "GRAPHIC")]}
    assert cg.findings(projectchanges=[graphic], page_records=PAGES) == []


def test_added_value_found_on_the_side_claimed_empty_blocks_even_a_confirmed_parameter():
    pages = {**PAGES, ("OLD", 5): {"blocks": [block("og", "GRAPHIC", "ЩС-1 IP31"), block("ot", "TEXT", "Примечания")],
                                   "pdf_text_layer_block": {"structured_md": "0.1,0.1,0.2,0.2|ЩС-1\n0.1,0.3,0.2,0.4|IP31"}}}
    rows = cg.findings(projectchanges=[ADDED], page_records=pages, verdicts={("PC-1", 1): "CONFIRMED"})
    assert checks(rows) == [("PRESENT_ON_THE_OTHER_SIDE", True)]
    assert rows[0]["source"] == [{"side": "OLD", "physical_page": 5, "tokens": ["IP31"]}]


def test_exclusion_is_not_proven_when_the_designation_lives_on_another_sheet_or_the_set_is_incomplete():
    rows = cg.findings(projectchanges=[EXCLUDED], page_records=PAGES)
    assert checks(rows) == [("EXCLUSION_BEYOND_THE_SHEET", True)]
    assert "«2М-7» найдено на NEW4" in rows[0]["message_ru"]
    alone = {key: value for key, value in PAGES.items() if key != ("NEW", 4)}
    assert cg.findings(projectchanges=[EXCLUDED], page_records=alone) == []           # возразить нечем
    partial = {"NEW": {"complete": True, "sheets": [{"sheet_no": "1", "status": "ATTACHED"},
                                                     {"sheet_no": "2", "status": "LISTED_NOT_ATTACHED"}]}}
    rows = cg.findings(projectchanges=[EXCLUDED], page_records=alone, registers=partial)
    assert checks(rows) == [("EXCLUSION_BEYOND_THE_SHEET", True)] and "не приложено листов содержания: 1" in rows[0]["message_ru"]
    unread = {"NEW": {"complete": False, "sheets": []}}
    assert "прочитано не полностью" in cg.findings(projectchanges=[EXCLUDED], page_records=alone, registers=unread)[0]["message_ru"]
    full = {"NEW": {"complete": True, "sheets": [{"sheet_no": "1", "status": "ATTACHED"}]}}
    assert cg.findings(projectchanges=[EXCLUDED], page_records=alone, registers=full) == []
    local = {**EXCLUDED, "change_summary": "На схеме щита ЩР-1 линия 2М-7 отсутствует.", "new_state": "На схеме щита линии нет."}
    assert cg.findings(projectchanges=[local], page_records=alone, registers=partial) == []   # локальная формулировка


def test_blocking_finding_sends_a_confirmed_card_to_the_engineer_with_the_concrete_reason():
    rows = cg.findings(projectchanges=[ADDED], page_records=PAGES)
    work = [{"work_item_id": "VERIFY-PC-1-P001", "projectchange_id": "PC-1", "parameter_ordinal": 1,
             "status": "CONFIRMED", "result": {"verdict": "CONFIRMED"}}]
    free = build_verified_revision(ADDED, work)
    assert free["verification_revision"]["publication_state"] == "VERIFIED"
    held = build_verified_revision(ADDED, work, cg.blocking_by_card(rows)["PC-1"])
    revision = held["verification_revision"]
    assert revision["publication_state"] == "REVIEW"
    assert revision["held_by_guards"] == [{"finding_id": "CG-001", "check": "OTHER_SIDE_GRAPHIC_NOT_READ",
                                           "parameter_ordinal": 1}]
    assert any("на графике OLD" in text for text in revision["visible_limitations"])
    assert held["changed_parameters"] == ADDED["changed_parameters"]                  # карточка не правится


def test_findings_join_the_source_checks_of_the_run():
    rows = cg.findings(projectchanges=[ADDED, EXCLUDED], page_records=PAGES)
    merged = cg.merge_into_source_checks(None, rows, pair_id="p", run_id="r")
    assert merged["summary"] == {"findings_total": 2, "by_check": {"OTHER_SIDE_GRAPHIC_NOT_READ": 1,
                                                                    "EXCLUSION_BEYOND_THE_SHEET": 1},
                                 "claim_guard_blocking": 2}
    existing = {"enabled": {"absence": True}, "findings": [{"check": "ABSENCE_CONTRADICTED"}],
                "summary": {"findings_total": 1, "by_check": {"ABSENCE_CONTRADICTED": 1}}}
    merged = cg.merge_into_source_checks(existing, rows, pair_id="p", run_id="r")
    assert merged["summary"]["findings_total"] == 3 and merged["enabled"] == {"absence": True, "claim_guards": True}
    assert existing["summary"]["findings_total"] == 1                                 # исходный объект не изменён
