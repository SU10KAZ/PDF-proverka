"""Содержание тома, продолжающееся на следующей странице (R-TOC-01), и его целостность при порциях (3.30.0).

Пример синтетический: ни шифров, ни номеров страниц реального объекта правило не знает.
"""
from __future__ import annotations

from backend.app.services.project_change_v3 import mapper_portions as mp
from backend.app.services.project_change_v3 import toc_register as tr

STAMP = "> **Stamp:** Code: {code} | Stage: П | Sheet: {sheet} | Наименование листа: {title}"


def volume(toc_pages=2, attached=(1, 2, 5), listed=range(1, 7)):
    listed = list(listed)
    half = (len(listed) + 1) // 2 if toc_pages == 2 else len(listed)
    lines = ["## Page 1 — Sheet 1 — Содержание тома", STAMP.format(code="АБ-1-С", sheet=1, title="Содержание тома"),
             "| Обозначение | Наименование | Примечание |", "|---|---|---|",
             f"| АБ-1-С | Содержание тома | На {toc_pages} листах |"]
    lines += [f"| АБ-1 лист {n} | Схема щита {n} | |" for n in listed[:half]]
    page = 1
    if toc_pages == 2:
        page = 2
        lines += ["## Page 2 — Sheet 2", STAMP.format(code="АБ-1-С", sheet=2, title=""), "| 1 | 2 | 3 |"]
        lines += [f"| АБ-1 лист {n} | Схема щита {n} | |" for n in listed[half:]]
    lines += [f"## Page {page + 1} — Sheet 1 — Пояснительная записка",
              STAMP.format(code="АБ-1-ПЗ", sheet=1, title="Пояснительная записка")]      # другая часть тома
    for offset, n in enumerate(attached, start=2):
        lines += [f"## Page {page + offset} — Sheet {n} — Схема щита {n}",
                  STAMP.format(code="AБ-1", sheet=n, title=f"Схема щита {n}")]          # латинская A в шифре
    return "\n".join(lines)


def test_rows_are_read_from_every_contents_page_and_statuses_are_separate():
    register = tr.build_register(volume())
    assert register["complete"] and register["toc_page_groups"] == [[1, 2]] and register["declared_toc_pages"] == 2
    assert {s["sheet_no"]: s["status"] for s in register["sheets"]} == {
        "1": "ATTACHED", "2": "ATTACHED", "5": "ATTACHED",
        "3": "LISTED_NOT_ATTACHED", "4": "LISTED_NOT_ATTACHED", "6": "LISTED_NOT_ATTACHED"}
    # Лист 1 записки (другая часть тома со своей нумерацией) не принят за лист 1 чертежей.
    assert next(s for s in register["sheets"] if s["sheet_no"] == "1")["pdf_page"] == 4
    assert tr.sheet_status(register, "6") == "LISTED_NOT_ATTACHED" and tr.sheet_status(register, "40") == "NOT_LISTED"
    assert tr.absence_claim_allowed(register)


def test_first_contents_page_alone_is_an_incomplete_reading_and_forbids_absence():
    register = tr.build_register(volume(), only_pages={1})
    assert not register["complete"] and not tr.absence_claim_allowed(register)
    assert any("объявлено на 2 листах" in reason for reason in register["incomplete_reasons"])
    assert any("приложенные листы не найдены" in reason for reason in register["incomplete_reasons"])
    assert tr.sheet_status(register, "6") == "UNKNOWN_TOC_READ_INCOMPLETE"       # не «исключён»
    whole = tr.build_register(volume())
    lost = {s["sheet_no"] for s in whole["sheets"]} - {s["sheet_no"] for s in register["sheets"]}
    assert lost == {"4", "6"}                                                    # выглядели бы исчезнувшими


def test_contents_split_between_portions_is_detected_and_new_units_keep_it_together():
    groups = tr.toc_page_groups(volume())
    assert groups == [[1, 2]]
    assert tr.split_violations({"порция 1": [1], "порция 2": [2, 3]}, groups) == [
        {"unit": "порция 1", "toc_pages": [1, 2], "present": [1], "missing": [2]},
        {"unit": "порция 2", "toc_pages": [1, 2], "present": [2], "missing": [1]}]
    assert tr.split_violations({"порция 1": [1, 2], "порция 2": [3]}, groups) == []
    structure = [{"side": "NEW", "physical_page": n, "blocks": []} for n in (1, 2, 3, 4)]
    assert mp.new_units(structure, None) == [("стр. 1", [1]), ("стр. 2", [2]), ("стр. 3", [3]), ("стр. 4", [4])]
    assert mp.new_units(structure, None, keep_together=groups) == [
        ("содержание, стр. 1–2", [1, 2]), ("стр. 3", [3]), ("стр. 4", [4])]


def test_register_reaches_every_call_of_its_pair_and_no_other(tmp_path):
    registers = {"OLD": tr.build_register(volume(toc_pages=1)), "NEW": tr.build_register(volume())}
    tr.remember("pair-with-register", tmp_path, registers)
    data = tr.attach({"pair": "pair-with-register", "pages": []})
    assert set(data["sheet_register"]) == {"OLD", "NEW"} and data["sheet_register"]["NEW"]["complete"] is True
    assert data["sheet_register"]["NEW"]["contents_pages"] == [[1, 2]]
    assert tr.attach(data) is data                                                # повторно не добавляется
    other = {"pair": "another-pair", "pages": []}
    assert tr.attach(other) is other
    tr.forget("pair-with-register")                                                # следующий прогон пары без реестра
    plain = {"pair": "pair-with-register", "pages": []}
    assert tr.attach(plain) is plain
    tr.remember("pair-with-register", tmp_path, registers)
    portion = mp.MapperPortion(index=1, total=2, label="стр. NEW 1–2", new_pages=[1, 2])
    structure = [{"side": "OLD", "physical_page": 1, "blocks": []}, {"side": "NEW", "physical_page": 1, "blocks": []},
                 {"side": "NEW", "physical_page": 2, "blocks": []}, {"side": "NEW", "physical_page": 3, "blocks": []}]
    assert "sheet_register" in mp.portion_data("pair-with-register", structure, portion)
    assert "sheet_register" not in mp.portion_data("another-pair", structure, portion)


def test_titles_without_a_counterpart_are_candidates_only():
    old = [{"sheet_no": "2", "title": "Принципиальная схема заземления и молниезащиты"},
           {"sheet_no": "7", "title": "План расположения насосной станции"}]
    new = [{"sheet_no": "19", "title": "Схема заземления и молниезащиты"}]
    assert [row["sheet_no"] for row in tr.titles_without_counterpart(old, new)] == ["7"]


# Формат другого объекта (измерено на реальных томах): заголовок страницы без номера и названия листа, название —
# в штампе и во внутреннем заголовке; содержание перечисляет документы тома, а не листы.
def bare_volume(sheet_rows=False, stray_table=False):
    stamp = "> **Stamp:** Code: {code} | Stage: П | Sheet: {sheet} | Object: ЖИЛОЙ ДОМ | Name: {name} | Organization: ООО"
    lines = ["## Page 1", "Титульный лист",
             "## Page 2", stamp.format(code="АБ-2.С", sheet=1, name="Содержание"), "##### Содержание",
             "| Обозначение | Наименование | Примечание |", "|---|---|---|",
             "| АБ-2.С | Содержание |  |", "| АБ-2.ТЧ | Текстовая часть | 12 |", "| АБ-2.ГЧ | Графическая часть | 9 |"]
    if sheet_rows:
        lines += ["| АБ-2 лист 1 | Схема сети | |", "| АБ-2 лист 2 | План этажа | |"]
    lines += ["## Page 3", stamp.format(code="АБ-2.ТЧ", sheet=1, name="Текстовая часть"), "Текст"]
    if stray_table:
        lines += ["| Решение стадии 1 | Решение стадии 2 | Примечание |", "|---|---|---|",
                  "| ГЧ лист 24 | Контур заменён шиной | изменено |"]
    lines += ["## Page 4", stamp.format(code="АБ-2", sheet=1, name="Схема сети"), "Схема"]
    return "\n".join(lines)


def test_contents_is_found_by_the_stamp_and_a_contents_of_documents_gives_no_register_of_sheets():
    register = tr.build_register(bare_volume())
    assert register["toc_page_groups"] == [[2]] and register["sheets"] == [] and not register["complete"]
    assert "перечисляет документы тома, а не листы (строк: 3)" in register["incomplete_reasons"][0]
    assert not tr.absence_claim_allowed(register)                          # вывод об отсутствии листа запрещён
    with_sheets = tr.build_register(bare_volume(sheet_rows=True))
    assert with_sheets["complete"] and [s["status"] for s in with_sheets["sheets"]] == ["ATTACHED", "LISTED_NOT_ATTACHED"]


def test_a_table_elsewhere_that_mentions_a_sheet_is_not_a_contents():
    # Таблица отличий с «лист 24» в первой графе раньше давала «полный» реестр из одного листа.
    register = tr.build_register(bare_volume(stray_table=True))
    assert register["sheets"] == [] and not register["complete"]
    no_contents = "\n".join(line for line in bare_volume(stray_table=True).splitlines()
                            if "Содержание" not in line)
    register = tr.build_register(no_contents)
    assert register["toc_page_groups"] == [] and register["incomplete_reasons"] == ["страницы содержания тома не найдены"]


def test_a_contents_inside_a_text_part_and_the_next_document_do_not_extend_the_volume_contents():
    # Измерено на реальных томах: шифр в штампе один на весь том, за содержанием идёт «Заверение» (лист 2), а
    # пояснительная записка открывается собственным содержанием.
    stamp = "> **Stamp:** Code: АБ-3.С | Stage: П | Sheet: {sheet} | Object: ДОМ | Name: {name} | Organization: ООО"
    md = "\n".join([
        "## Page 1", "### BLOCK #1 [TEXT]: blk_1", stamp.format(sheet=1, name="Содержание"), "##### Содержание",
        "| АБ-3.С | Содержание |  |", "| АБ-3.ТЧ | Текстовая часть | 12 |",
        "## Page 2", "### BLOCK #2 [TEXT]: blk_2", stamp.format(sheet=2, name="Лист"), "##### Заверение проектной документации",
        "## Page 3", "### BLOCK #3 [TEXT]: blk_3", stamp.format(sheet=1, name="Пояснительная записка"), "##### Содержание",
        "| ГЧ лист 5 | Изменена трасса | изменено |",
        "## Page 4", stamp.format(sheet=2, name=""), "| ГЧ лист 6 | Изменён кабель | изменено |"])
    register = tr.build_register(md)
    assert register["toc_page_groups"] == [[1]] and register["sheets"] == [] and not register["complete"]


def test_multi_dot_sheet_numbers_sort_naturally_without_float_error():
    samples = ["10", "2.3.10", "2.3.02", "2", "1", ".", "А-1"]
    assert sorted(samples, key=tr._sheet_sort_key) == ["1", "2", "2.3.02", "2.3.10", "10", ".", "А-1"]

    md = "\n".join([
        "## Page 1 — Sheet 1 — Содержание тома",
        STAMP.format(code="КР2", sheet="1", title="Содержание тома"),
        "| Обозначение | Наименование | Примечание |",
        "|---|---|---|",
        "| КР2 лист 1 | Содержание | |",
        "## Page 2 — Sheet 2.3.02 — Схема колонн",
        "Схема колонн",
        "## Page 3 — Sheet 2.3.10 — Узел опирания",
        "Узел опирания",
    ])
    register = tr.build_register(md)
    assert [s["sheet_no"] for s in register["sheets"]] == ["1", "2.3.02", "2.3.10"]
    assert [s["status"] for s in register["sheets"]] == ["LISTED_NOT_ATTACHED", "ATTACHED", "ATTACHED"]
