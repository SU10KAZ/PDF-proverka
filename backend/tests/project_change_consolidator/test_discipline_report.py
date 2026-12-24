"""The preview can only move individual parameter rows to a reversible log."""
from copy import deepcopy

from openpyxl import Workbook
import pytest

from backend.app.services.project_change_consolidator import discipline_report as dr, report_xlsx
from backend.app.services.project_change_v3 import discipline_map as dm
from backend.tests.project_change_v3.test_discipline_map import assembly, page


def mapping(code="ЭОМ", title="Силовое электрооборудование", old="Силовое электрооборудование и внутреннее освещение"):
    return dm.build({"left": {"document_code": "ИОС1.1"}, "right": {"document_code": code}},
                    [page("OLD", 1, old), page("NEW", 1, title)], {"structure_sha256": "test"})


def light():
    return mapping("ЭО", "Внутреннее освещение", "Внутреннее освещение")


def param(name="Площадь ПУИ", old="12,0", new="13", unit="м²", location="А.2"):
    return {"name": name, "old": old, "new": new, "unit": unit, "verification": "CONFIRMED", "location": location}


def ev(*numbers):
    return [{"side": "OLD", "physical_page": 1}] + [{"side": "NEW", "physical_page": i} for i in numbers]


def card(*params):
    return {"id": "id", "title": "Изменения", "summary": "", "parameters": list(params),
            "kind": "SOURCE_CARD", "channel": "ENGINEERING_CHANGE", "evidence": ev(1),
            "verification": {"state": "VERIFIED"}}


def actions(m, *cards, originals=()):
    return [p["action"] for c in dr.build(m, originals, cards)["cards"] for p in c["parameters"]]


def test_mixed_card_keeps_equipment_and_original_ids_and_text():
    c = card(param(), param("Количество светильников", "4", "5", "шт."))
    c["title"] = "Площадь ПУИ и количество светильников"
    c["parameters"][1]["location"] = "=E3"
    plain = deepcopy(c)
    view = {"consolidated": [c], "discipline_preview": dr.build(mapping(), [], [c])}
    book = Workbook()
    report_xlsx._discipline_sheets(book, view)
    kept, log = book["Основной отчёт"], book["Исключённые"]
    assert kept.max_row == log.max_row == 2
    assert kept["A2"].value == log["A2"].value == "ИТ-001"
    assert kept["D2"].value == "Количество светильников" and kept["H2"].data_type == "s"
    assert "ПУИ" not in kept["C2"].value and log["D2"].value == "Площадь ПУИ"
    assert log["B2"].value == "1" and kept["B2"].value == "2"
    assert c == plain


@pytest.mark.parametrize("name,before,after", [
    ("Расположение светильников", "стена", "потолок"),
    ("Высота установки светильника", "3,2 м", "3,4 м"),
    ("Нормируемая освещённость", "50", "100"),
    ("Расчётная освещённость", "80 лк", "90 лк"),
    ("Цветовая температура", "3000 К", "4000 К"),
    ("Степень защиты IP", "IP44", "IP65"),
    ("Состав групп освещения", "гр. 1", "гр. 2"), ("Цвет потолка", "белый", "тёмный")])
def test_dedicated_lighting_rules_never_applied_to_all_eom(name, before, after):
    c = card(param(name, before, after, ""))
    assert actions(light(), c) == ["EXCLUDE"]
    assert "EXCLUDE" not in actions(mapping(), c)


@pytest.mark.parametrize("before,after", [("12 шт.", "8 шт."), ("ЩО-1, гр. 3", "ЩАО-1, гр. 3"),
                                          ("гр. 1", "гр. 2, питание от нового щита"), ("—", "гр. 1")])
def test_group_label_cannot_mask_a_change_in_supply_or_quantity(before, after):
    assert actions(light(), card(param("Состав групп освещения", before, after, ""))) == ["CHECK"]


def test_power_on_shared_page_and_ambiguous_code_protect_lighting():
    p = param("Расположение светильников", "А", "Б", "")
    assert actions(mapping("АО", "Архитектурное освещение", "Освещение. Питание ЩФО"), card(p)) == ["CHECK"]
    assert actions(mapping("XYZ", "Внутреннее освещение", "Освещение"), card(p)) == ["CHECK"]
    mixed = card(p, param("Высота установки светильников", "2", "3", "м"))
    mixed["summary"] = "Количество светильников уменьшилось"
    assert actions(light(), mixed) == ["CHECK", "CHECK"]


def test_any_protected_duplicate_vetoes_other_exclusions_in_the_pair():
    a, b = card(param()), card(param("Площадь", "12.00", "13,0", location="А.2, ПУИ"))
    b.update(id="other", conflicts=[{"source": "HINT"}])
    assert actions(mapping(), a, b) == ["CHECK", "CHECK"]
    assert actions(mapping(), b, a) == ["CHECK", "CHECK"]
    assert actions(mapping(), a, card(param(location="Б.3"))) == ["EXCLUDE", "EXCLUDE"]


def test_mixed_assembly_preserves_all_sources_and_nonconsecutive_pages(tmp_path):
    m = dm.build(*assembly(tmp_path)[:3])
    c = card(dict(param(), values=[{"card_id": "a"}]), dict(param("Кабель"), values=[{"card_id": "b"}]))
    c.update(kind="CONSOLIDATED", lineage={"members": [{"id": "a"}, {"id": "b"}]}, evidence=ev(1, 2, 3))
    originals = [{"id": "a", "evidence": ev(2)}, {"id": "b", "evidence": ev(1, 3)}]
    v = dr.build(m, originals, [c])["cards"][0]
    assert len(v["refs"]["NEW"]) == 3
    a, b = v["parameters"]
    assert a["refs"]["NEW"] == [{"doc": 1, "pages": [(2, 2)]}]
    assert a["action"] == "CHECK"
    assert b["profiles"] == ["EOM", "KR"] and b["action"] == "KEEP"
    assert len(b["refs"]["NEW"]) == 2


@pytest.mark.parametrize("ids", [[], ["a", "a"], ["b"]])
def test_missing_or_duplicate_original_never_authorizes_an_exclusion(ids):
    c = card(dict(param(), values=[{"card_id": "a"}]))
    c.update(kind="CONSOLIDATED", lineage={"members": [{"id": "a"}]})
    assert actions(mapping(), c, originals=[dict(id=i, evidence=ev(1)) for i in ids]) == ["CHECK"]


def test_no_inference_from_missing_pages_or_only_a_family():
    c = card(param())
    assert actions(mapping(old="ИОС1.1"), c) == ["CHECK"]
    c["evidence"].append({"side": "NEW", "physical_page": 9})
    assert actions(mapping(), c) == ["CHECK"]
    assert actions(mapping(), card(param("Площадь обогрева ПУИ"))) == ["KEEP"]
    assert actions(mapping("АР", "Архитектурные решения", "Архитектурные решения"), card(param())) == ["KEEP"]
    assert actions(mapping(), card()) == ["KEEP"]


def test_no_exclusion_when_lighting_page_is_graphic_only():
    m = light()
    m["old_topics"].clear()
    c = card(param("Расположение светильников", "стена", "потолок", ""))
    assert actions(m, c) == ["CHECK"]


def test_repeat_veto_applies_to_short_and_qualified_room_references_and_lighting():
    a = card(param(location="СРВС.18 / 7.СРВС.18, ПУИ"))
    b = card(param(location="СРВС.18"))
    b.update(id="other", channel="REVIEW")
    assert actions(mapping(), a, b) == ["CHECK", "CHECK"]
    c = card(param("Высота установки светильника", "2,7", "3", "м"))
    other = dict(c, id="other", channel="REVIEW")
    assert actions(light(), other, c) == ["CHECK", "CHECK"]
