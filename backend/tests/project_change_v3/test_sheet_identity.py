"""Сверка марки и названия листа: распознанный штамп, текстовый слой PDF, содержание тома (3.30.0)."""
from __future__ import annotations

from backend.app.services.project_change_v3 import sheet_identity as si

STAMP = ("Code: МП-100-ЭОМ | Stage: П | Sheet: 9 | Наименование проекта: Объект | "
         "Наименование листа: Силовое электрооборудование. Принципиальная схема 1ВРУ | Organization: X")
BBOX = [0.9, 0.9, 1.0, 1.0]


def layer(*rows):
    """rows: (x, y, text) — строки текстового слоя с центрами в заданных точках."""
    return {"structured_md": "\n".join(f"{x - 0.01:.3f},{y - 0.005:.3f},{x + 0.01:.3f},{y + 0.005:.3f}|{t}" for x, y, t in rows)}


def register(title):
    return {"sheets": [{"sheet_no": "9", "title": title, "status": "ATTACHED"}]}


def test_designation_is_corrected_only_when_an_independent_place_agrees_with_the_layer():
    in_stamp = layer((0.95, 0.95, "Принципиальная схема 1.5ВРУ"), (0.95, 0.97, "9"))
    [field] = si.page_fields(stamp_text=STAMP, stamp_bbox=BBOX, layer_block=in_stamp,
                             register=register("Принципиальная схема 1.5ВРУ"))
    assert (field["status"], field["recognised_reading"], field["pdf_text_layer_reading"], field["used_value"]) == (
        "CORRECTED_FROM_PDF", "1ВРУ", "1.5ВРУ", "1.5ВРУ")
    assert field["grounds"] == ["текстовый слой PDF в области штампа", "строка этого листа в содержании тома"]
    fixed = si.corrected_text(STAMP, [field])
    assert "схема 1.5ВРУ [исправлено по PDF:" in fixed and "в распознанном тексте «1ВРУ»" in fixed   # исходное чтение видно
    assert fixed.endswith("| Organization: X")
    # Второй независимый источник — то же обозначение на поле листа.
    body = layer((0.95, 0.95, "Принципиальная схема 1.5ВРУ"), (0.3, 0.2, "1.5ВРУ"))
    [field] = si.page_fields(stamp_text=STAMP, stamp_bbox=BBOX, layer_block=body, register=None)
    assert field["status"] == "CORRECTED_FROM_PDF" and "на поле листа" in field["grounds"][1]


def test_text_layer_alone_never_corrects_a_critical_field():
    in_stamp = layer((0.95, 0.95, "Принципиальная схема 1.5ВРУ"))
    [field] = si.page_fields(stamp_text=STAMP, stamp_bbox=BBOX, layer_block=in_stamp, register=None)
    assert field["status"] == "EXTRACTION_SUSPECT" and field["used_value"] == "1ВРУ"
    assert si.corrected_text(STAMP, [field]) == STAMP                         # текст не меняется


def test_real_contradiction_inside_the_pdf_is_not_turned_into_a_recognition_error():
    in_stamp = layer((0.95, 0.95, "Принципиальная схема 1.5ВРУ"))
    [field] = si.page_fields(stamp_text=STAMP, stamp_bbox=BBOX, layer_block=in_stamp,
                             register=register("Принципиальная схема 1ВРУ"))
    assert field["status"] == "PDF_INTERNAL_CONFLICT" and field["used_value"] == "1ВРУ"
    assert si.corrected_text(STAMP, [field]) == STAMP


def test_agreement_look_alike_letters_and_absent_designations_raise_nothing():
    same = layer((0.95, 0.95, "Принципиальная схема 1ВРУ"))
    assert si.page_fields(stamp_text=STAMP, stamp_bbox=BBOX, layer_block=same, register=None) == []
    latin = STAMP.replace("1ВРУ", "1BPY")                                      # латиница вместо кириллицы — одно чтение
    assert si.page_fields(stamp_text=latin, stamp_bbox=BBOX, layer_block=same, register=None) == []
    other = layer((0.95, 0.95, "План этажа на отм. -6,900"))                 # похожего обозначения в слое нет
    assert si.page_fields(stamp_text=STAMP, stamp_bbox=BBOX, layer_block=other, register=None) == []
    assert si.page_fields(stamp_text="Code: X | Sheet: 1", stamp_bbox=BBOX, layer_block=same, register=None) == []


def test_sheet_without_a_text_layer_is_only_compared_with_the_contents():
    [field] = si.page_fields(stamp_text=STAMP, stamp_bbox=BBOX, layer_block=None,
                             register=register("Принципиальная схема 1.5ВРУ"))
    assert field["status"] == "EXTRACTION_SUSPECT" and field["contents_reading"] == "1.5ВРУ"
    assert field["pdf_text_layer_reading"] is None and field["used_value"] == "1ВРУ"
    assert si.page_fields(stamp_text=STAMP, stamp_bbox=BBOX, layer_block=None,
                          register=register("Принципиальная схема 1ВРУ")) == []
