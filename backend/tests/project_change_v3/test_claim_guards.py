"""Границы вывода: «требование добавлено» по одним примечаниям и «исключено из проекта» по одному листу (3.30.0)."""
from __future__ import annotations

from backend.app.services.project_change_v3 import claim_guards as cg
from backend.app.services.project_change_v3 import verified_revision as vr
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


# Карточка повторяет реальный ответ боевого прогона (Sonnet 5.5, 24.11.2026): содержание NEW занимает две
# страницы, прочитана первая, сделан вывод «доказано исчезновение листа из состава тома».
SHEET_GONE = {
    "projectchange_id": "PC-U-001-C001",
    "engineering_subject": "Состав графической части тома — лист «Принципиальная схема системы заземления и молниезащиты»",
    "change_summary": "В перечне графической части NEW (18 листов) такого листа нет. Доказано исчезновение листа из состава тома.",
    "old_state": "В графической части OLD есть лист 2 «Принципиальная схема системы заземления и молниезащиты».",
    "new_state": "В перечне графической части NEW (стр. 3) листа заземления и молниезащиты нет.",
    "changed_parameters": [{"name": "Лист в составе графической части", "old_value": "присутствует (лист 2)",
                            "new_value": "отсутствует в перечне листов 1–18", "unit": "", "location": ""}],
    "old_pages": [30], "new_pages": [3],
    "evidence_items": [{"side": "OLD", "physical_page": 30, "block_type": "GRAPHIC"},
                       {"side": "NEW", "physical_page": 3, "block_type": "TABLE"}],
}
TWO_PAGE_CONTENTS = {
    "OLD": {"complete": True, "toc_page_groups": [[3]], "sheets": [
        {"sheet_no": "2", "title": "Принципиальная схема системы заземления и молниезащиты", "status": "ATTACHED", "pdf_page": 30}]},
    "NEW": {"complete": True, "toc_page_groups": [[3, 4]], "sheets": [
        {"sheet_no": "2", "title": "Принципиальная схема 1ГРЩ", "status": "LISTED_NOT_ATTACHED"},
        {"sheet_no": "19", "title": "Схема заземления и молниезащиты", "status": "LISTED_NOT_ATTACHED"}]},
}


def test_sheet_claimed_gone_while_the_second_contents_page_lists_it():
    rows = [r for r in cg.findings(projectchanges=[SHEET_GONE], page_records={}, registers=TWO_PAGE_CONTENTS)
            if r["check"] == "CONTENTS_CLAIM_NOT_SUPPORTED"]
    assert len(rows) == 2 and all(r["blocking"] for r in rows)
    assert "NEW лист 19 «Схема заземления и молниезащиты» (в содержании есть, не приложен)" in rows[0]["message_ru"]
    assert "содержание занимает стр. 3, 4, карточка ссылается без стр. 4" in rows[1]["message_ru"]


def test_contents_claim_is_left_alone_when_the_whole_contents_is_cited_and_the_sheet_is_not_listed():
    gone = {**SHEET_GONE, "new_pages": [3, 4]}
    without = {**TWO_PAGE_CONTENTS, "NEW": {**TWO_PAGE_CONTENTS["NEW"], "sheets": TWO_PAGE_CONTENTS["NEW"]["sheets"][:1],
                                            "toc_page_groups": [[3, 4]]}}
    rows = cg.findings(projectchanges=[gone], page_records={}, registers=without)
    assert [r for r in rows if r["check"] == "CONTENTS_CLAIM_NOT_SUPPORTED"] == []
    # Карточка без вывода об отсутствии листа реестром не проверяется.
    renamed = {**SHEET_GONE, "change_summary": "Лист переименован.", "new_state": "Лист 19 «Схема заземления и молниезащиты».",
               "changed_parameters": []}
    assert cg.findings(projectchanges=[renamed], page_records={}, registers=TWO_PAGE_CONTENTS) == []


def test_part_of_the_contents_matters_only_on_the_side_claimed_empty():
    # «В содержании OLD документа не было, в NEW появился»: пустой заявлена сторона OLD, её содержание — одна страница.
    added = {"projectchange_id": "PC-A-001-C004", "engineering_subject": "Состав текстовой части тома — таблица отличий",
             "change_summary": "В текстовую часть добавлен документ, которого не было в содержании OLD.",
             "old_state": "Текстовая часть: четыре позиции.", "new_state": "Текстовая часть: пять позиций.",
             "changed_parameters": [{"name": "Таблица основных отличий", "old_value": "отсутствует в содержании",
                                     "new_value": "включена, на 4 листах", "unit": "", "location": ""}],
             "old_pages": [3], "new_pages": [3],
             "evidence_items": [{"side": "OLD", "physical_page": 3, "block_type": "TABLE"},
                                {"side": "NEW", "physical_page": 3, "block_type": "TABLE"}]}
    assert cg.findings(projectchanges=[added], page_records={}, registers=TWO_PAGE_CONTENTS) == []


def test_a_word_is_matched_from_its_beginning_and_a_disclaimed_conclusion_is_not_a_claim():
    # Измерено на реальных ответах: «дымоудаления» принималось за «удалён», «демонтирование … не установлено» — за
    # вывод об исключении; карточки уходили инженеру без причины.
    partial = {"NEW": {"complete": True, "sheets": [{"sheet_no": "4", "status": "LISTED_NOT_ATTACHED"}]}}
    smoke = {"projectchange_id": "PC-1", "engineering_subject": "Питающая цепь установки дымоудаления ДВ1",
             "change_summary": "Изменены расчётная мощность, защита и кабель.", "new_state": "40,7 кВт; автомат 100 А.",
             "changed_parameters": [], "old_pages": [5], "new_pages": [7], "evidence_items": []}
    assert cg.findings(projectchanges=[smoke], page_records={}, registers=partial) == []
    hedged = {**smoke, "engineering_subject": "Питание вентиляции",
              "new_state": "Изменён уровень распределения; физическое демонтирование старых щитов не установлено."}
    assert cg.findings(projectchanges=[hedged], page_records={}, registers=partial) == []
    claimed = {**hedged, "new_state": "Старые щиты демонтированы."}
    assert [r["check"] for r in cg.findings(projectchanges=[claimed], page_records={}, registers=partial)] == ["EXCLUSION_BEYOND_THE_SHEET"]
    # Оговорка в одном предложении не снимает вывод, сделанный в другом.
    both = {**SHEET_GONE, "change_summary": "Доказано исчезновение листа из состава тома. Демонтаж решений эти страницы не доказывают."}
    assert any(r["check"] == "CONTENTS_CLAIM_NOT_SUPPORTED" for r in cg.findings(projectchanges=[both], page_records={}, registers=TWO_PAGE_CONTENTS))


def _shield_card(parameters):
    return {"projectchange_id": "PC-9", "engineering_subject": "Щит ЩД-7", "change_summary": "Исходный текст.",
            "old_state": "", "new_state": "", "changed_parameters": [
                {"name": n, "old_value": o, "new_value": w, "unit": "", "location": ""} for n, o, w in parameters],
            "old_pages": [5], "new_pages": [3],
            "evidence_items": [ev("OLD", 5, "og", "GRAPHIC"), ev("NEW", 3, "ng", "GRAPHIC")]}


def _scoped_revision(card, verdict="CONFIRMED"):
    pages = {("OLD", 5): {"blocks": [block("og", "GRAPHIC", "ЩД-7 существует")]}, ("NEW", 3): {"blocks": []}}
    holds = cg.blocking_by_card(cg.findings(projectchanges=[card], page_records=pages))
    work = [{"projectchange_id": "PC-9", "parameter_ordinal": i, "work_item_id": f"W{i}", "status": verdict, "result": {}}
            for i, _ in enumerate(card["changed_parameters"], start=1)]
    scoped = cg.scope_to_parameters(holds, [card])
    return holds, scoped, build_verified_revision(card, work, holds["PC-9"]), build_verified_revision(card, work, scoped["PC-9"])


def test_parameter_finding_holds_what_rests_on_the_same_empty_side_and_keeps_the_rest():
    """24.12.2026, ИОС5.4: девять карточек задержаны целиком, хотя подтверждены 55 параметров из 60."""
    card = _shield_card([("Щит", "не показан", "ЩД-7"), ("Мощность щита", "щита на схеме нет", "5,5 кВт"),
                         ("Насос", "0 шт.", "1 шт."), ("Кабель", "3х2,5", "5х4"), ("Реле", "РТ-10", "отсутствует")])
    holds, scoped, whole, partial = _scoped_revision(card)
    assert whole["verification_revision"]["publication_state"] == "REVIEW"      # без новой области — как раньше
    assert [(r["parameter_ordinal"], r["check"]) for r in scoped["PC-9"]] == [
        (1, "PRESENT_ON_THE_OTHER_SIDE"), (2, "SAME_SIDE_CLAIMED_EMPTY"), (3, "SAME_SIDE_CLAIMED_EMPTY")]
    revision = partial["verification_revision"]
    assert revision["publication_state"] == "PARTIALLY_VERIFIED"
    assert revision["confirmed_parameter_ordinals"] == [4, 5]                   # «убрано из NEW» сторону OLD не оспаривает
    assert [(s["verification"], s.get("verifier_verdict")) for s in revision["parameter_status"][:2]] == [
        ("CONFLICT", "CONFIRMED")] * 2
    assert "ЩД-7" not in partial["change_summary"] and "5,5" not in partial["change_summary"]
    assert "5х4" in partial["change_summary"]
    assert any("«Щит»" in text and "OLD5" in text for text in revision["visible_limitations"])
    assert vr.check_application(partial, card) == []
    assert "scope" not in holds["PC-9"][0]                                      # исходные сигналы не меняются


def test_card_stays_with_the_engineer_when_nothing_independent_is_left_or_the_value_leaks():
    only = _shield_card([("Щит", "не показан", "ЩД-7"), ("Мощность", "нет", "5,5 кВт")])
    assert _scoped_revision(only)[3]["verification_revision"]["publication_state"] == "REVIEW"
    leak = _shield_card([("Щит", "не показан", "ЩД-7"), ("Питание", "от ВРУ-1", "от ВРУ-2 через ЩД-7")])
    revision = _scoped_revision(leak)[3]["verification_revision"]
    assert revision["publication_state"] == "REVIEW" and "задержана целиком" in revision["visible_limitations"][-1]


def test_finding_about_the_whole_card_still_holds_the_card():
    card = _shield_card([("Щит", "не показан", "ЩД-7"), ("Кабель", "3х2,5", "5х4")])
    row = {"check": "EXCLUSION_BEYOND_THE_SHEET", "projectchange_id": "PC-9", "parameter_ordinal": None,
           "blocking": True, "message_ru": "Вывод об исключении не доказан.", "finding_id": "CG-9"}
    scoped = cg.scope_to_parameters({"PC-9": [row]}, [card])["PC-9"]
    assert scoped == [row]
    work = [{"projectchange_id": "PC-9", "parameter_ordinal": i, "work_item_id": f"W{i}", "status": "CONFIRMED", "result": {}}
            for i in (1, 2)]
    assert build_verified_revision(card, work, scoped)["verification_revision"]["publication_state"] == "REVIEW"


def test_summary_counts_cards_held_whole_and_parameters_held(monkeypatch):
    card = _shield_card([("Щит", "не показан", "ЩД-7"), ("Кабель", "3х2,5", "5х4")])
    _h, _s, whole, partial = _scoped_revision(card)
    assert vr.application_summary([whole])["cards_held_by_guards"] == 1
    assert "parameters_held_by_guards" not in vr.application_summary([whole])
    summary = vr.application_summary([partial])
    assert (summary["cards_held_by_guards"], summary["parameters_held_by_guards"]) == (0, 1)
    monkeypatch.delenv(cg.PARAMETER_SCOPE_ENV, raising=False)
    assert not cg.parameter_scope_enabled()
