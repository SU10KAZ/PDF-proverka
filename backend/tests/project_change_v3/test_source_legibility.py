"""Читаемый источник крупного листа (3.30.0): признаки берутся из самой страницы, без привязки к объекту."""
from __future__ import annotations

import fitz
import pytest

from backend.app.services.project_change_v3 import source_legibility as sl
from backend.app.services.project_change_v3.verification import build_verification_batches

GRAPHIC = {"block_id": "g1", "modality": "GRAPHIC", "bbox": [0.0, 0.0, 0.9, 1.0], "graphic_crop_ref": "g1.png",
           "structured_md": "схема"}
NOTES = {"block_id": "t1", "modality": "TEXT", "bbox": [0.9, 0.0, 1.0, 1.0], "graphic_crop_ref": "",
         "structured_md": "Примечания"}


def _sheet(tmp_path, *, width=4000, height=1200, layer=True, rotation=0, words=40):
    doc = fitz.open()
    page = doc.new_page(width=width, height=height)
    if layer:
        for i in range(words):
            page.insert_text((60 + (i % 20) * 180, 80 + (i // 20) * 400), f"QF{i} 16A", fontsize=7)
        page.insert_text((3000, 1000), "MARK-7 250A", fontsize=7)
    else:
        for i in range(30):
            page.draw_line((50, 40 + i * 30), (width - 50, 40 + i * 30))
    if rotation:
        page.set_rotation(rotation)
    path = tmp_path / f"sheet_{layer}_{rotation}.pdf"
    doc.save(path)
    return fitz.open(path)[0]


def _record(side="NEW", page_no=7):
    return {"side": side, "physical_page": page_no, "blocks": [dict(GRAPHIC), dict(NOTES)], "full_page_ref": "full.png"}


def test_large_sheet_with_a_text_layer_gets_tiles_at_a_legible_scale_and_the_layer_with_places(tmp_path):
    page = _sheet(tmp_path)
    record = _record()
    sl.prepare_page(page, "NEW", 7, record, tmp_path / "p007", sl.Policy())
    assessment = record["legibility"]
    assert assessment["text_layer"] == "PRESENT" and assessment["font_source"] == "TEXT_LAYER"
    assert assessment["font_pt"] == 7.0 and assessment["font_px_existing"] < 9 and assessment["needs_tiles"]
    assert assessment["tile_px_per_pt"] == pytest.approx(12 / 7, abs=0.01)
    tiles = record["legible_tiles"]
    assert len(tiles) == assessment["tiles"] >= 4
    assert all(max(t["size_px"]) <= 1568 + 1 for t in tiles)
    # Соседние фрагменты перекрываются: граница не разрезает надпись.
    first, second = tiles[0], tiles[1]
    assert second["bbox"][0] < first["bbox"][2]
    assert {t["block_id"] for t in tiles} <= {"g1", ""} and tiles[0]["block_id"] == "g1"
    # Каждая строка слоя лежит в координатах показанной страницы и попадает хотя бы в один фрагмент.
    line = next(l for l in record["pdf_text_layer_block"]["structured_md"].splitlines() if l.endswith("MARK-7 250A"))
    x0, y0, x1, y1 = (float(v) for v in line.split("|")[0].split(","))
    assert 0 <= x0 < x1 <= 1 and 0 <= y0 < y1 <= 1
    cx, cy = (x0 + x1) / 2, (y0 + y1) / 2
    assert any(t["bbox"][0] <= cx <= t["bbox"][2] and t["bbox"][1] <= cy <= t["bbox"][3] for t in tiles)
    assert abs(cx - 3000 / 4000) < 0.02 and abs(cy - 1000 / 1200) < 0.02


def test_rotated_sheet_keeps_the_displayed_orientation(tmp_path):
    page = _sheet(tmp_path, rotation=90)
    assert (round(page.rect.width), round(page.rect.height)) == (1200, 4000)
    record = _record()
    sl.prepare_page(page, "NEW", 7, record, tmp_path / "p007r", sl.Policy())
    line = next(l for l in record["pdf_text_layer_block"]["structured_md"].splitlines() if l.endswith("MARK-7 250A"))
    x0, y0, x1, y1 = (float(v) for v in line.split("|")[0].split(","))
    assert 0 <= x0 < x1 <= 1 and 0 <= y0 < y1 <= 1                       # после поворота координаты остаются в листе
    # Надпись стояла у правого нижнего угла неповёрнутого листа; на показанном листе она у левого нижнего.
    assert (x0 + x1) / 2 < 0.25 and (y0 + y1) / 2 > 0.7
    with fitz.open(record["legible_tiles"][0]["ref"]) as image:
        assert image[0].rect.width <= 1569 and image[0].rect.height <= 1569


def test_sheet_without_a_text_layer_uses_the_assumed_lettering_and_small_sheet_gets_no_tiles(tmp_path):
    page = _sheet(tmp_path, layer=False)
    record = _record("OLD", 3)
    sl.prepare_page(page, "OLD", 3, record, tmp_path / "p003", sl.Policy())
    assert record["legibility"]["text_layer"] == "ABSENT" and record["legibility"]["font_source"] == "ASSUMED"
    assert "pdf_text_layer_block" not in record and record["legible_tiles"]
    small = _sheet(tmp_path, width=595, height=842)
    record = _record()
    sl.prepare_page(small, "NEW", 7, record, tmp_path / "small", sl.Policy())
    assert record["legibility"]["needs_tiles"] is False and "legible_tiles" not in record


def test_scan_is_not_enlarged_beyond_its_own_resolution(tmp_path):
    source = fitz.open()
    source.new_page(width=400, height=120).draw_rect(fitz.Rect(5, 5, 395, 115))
    pixmap = source[0].get_pixmap(matrix=fitz.Matrix(1, 1))                # 400 px на 4000 pt = 0,1 px/pt
    doc = fitz.open()
    page = doc.new_page(width=4000, height=1200)
    page.insert_image(page.rect, pixmap=pixmap)
    assessment = sl.assess(page, [dict(GRAPHIC)], False, sl.Policy())
    assert assessment["limited_by_scan_resolution"] is True
    assert assessment["tile_px_per_pt"] == assessment["scan_native_px_per_pt"] == pytest.approx(0.1, abs=0.01)


def test_page_view_levels_and_the_untouched_page_without_legibility(tmp_path):
    plain = {"side": "OLD", "physical_page": 1, "blocks": [dict(NOTES)], "full_page_ref": "f.png"}
    assert sl.page_view(plain) == (plain, [])
    page = _sheet(tmp_path)
    record = _record()
    sl.prepare_page(page, "NEW", 7, record, tmp_path / "p007", sl.Policy())
    levels = sl.PageLevels()
    sl.use_levels(tmp_path, levels)
    try:
        view, tiles = sl.page_view(record, work_dir=tmp_path)
        assert view["pdf_text_layer"] == "PRESENT" and view["blocks"][-1]["block_id"] == "pdf_text_layer_new_p007"
        assert "," in view["blocks"][-1]["structured_md"].splitlines()[0].split("|")[0]
        assert tiles and tiles[0]["label"]["kind"] == "LEGIBLE_TILE" and tiles[0]["label"]["block_id"] == "g1"
        assert not {"legibility", "pdf_text_layer_block", "legible_tiles"} & set(view)
        assert sl.lower_heaviest(levels, [record], "не помещается")
        view, tiles = sl.page_view(record, work_dir=tmp_path)             # уровень 1: текст слоя без координат
        assert "|" not in view["blocks"][-1]["structured_md"].splitlines()[0] and tiles
        sl.lower_heaviest(levels, [record], "не помещается")
        view, tiles = sl.page_view(record, work_dir=tmp_path)             # уровень 2: только фрагменты
        assert view["pdf_text_layer"] == "NOT_INCLUDED" and tiles and len(view["blocks"]) == 2
        sl.lower_heaviest(levels, [record], "не помещается")
        view, tiles = sl.page_view(record, work_dir=tmp_path)             # уровень 3: только текст слоя
        assert view["pdf_text_layer"] == "PRESENT" and not tiles
        sl.lower_heaviest(levels, [record], "не помещается")
        assert sl.page_view(record, work_dir=tmp_path)[1] == [] and not sl.lower_heaviest(levels, [record], "x")
        assert [e["to"] for e in levels.report()["events"]] == [
            "tiles+layer_text", "tiles_only", "layer_text_only", "none"]
    finally:
        sl.use_levels(tmp_path, None)


def test_evidence_read_on_a_tile_or_in_the_layer_is_bound_to_the_source_block(tmp_path):
    page = _sheet(tmp_path)
    record = _record()
    sl.prepare_page(page, "NEW", 7, record, tmp_path / "p007", sl.Policy())
    tile = record["legible_tiles"][2]
    answer = {"projectchanges": [{"projectchange_id": "PC-1", "evidence_items": [
        {"side": "NEW", "physical_page": 7, "block_id": "g1", "block_type": "GRAPHIC", "bbox": GRAPHIC["bbox"],
         "crop_ref": tile["name"], "relevant_fragment": "QF5 16A", "evidence_role": "Новое состояние"},
        {"side": "NEW", "physical_page": 7, "block_id": "pdf_text_layer_new_p007", "block_type": "TEXT",
         "bbox": [0, 0, 1, 1], "crop_ref": "", "relevant_fragment": "MARK-7 250A", "evidence_role": "Марка"},
        {"side": "NEW", "physical_page": 7, "block_id": "t1", "block_type": "TEXT", "bbox": NOTES["bbox"],
         "crop_ref": "", "relevant_fragment": "Примечания", "evidence_role": "Примечание"}]}], "unresolved_hints": []}
    fixed, changes = sl.normalize_legible_evidence(answer, {("NEW", 7): record})
    on_tile, from_layer, untouched = fixed["projectchanges"][0]["evidence_items"]
    assert on_tile["crop_ref"] == "g1.png" and f"[фрагмент {tile['name'][:-4]}]" in on_tile["evidence_role"]
    assert on_tile["relevant_fragment"] == "QF5 16A"                       # цитата не меняется
    assert (from_layer["block_id"], from_layer["block_type"], from_layer["crop_ref"]) == ("g1", "GRAPHIC", "g1.png")
    assert from_layer["bbox"] == GRAPHIC["bbox"] and sl.LAYER_MARK in from_layer["evidence_role"]
    assert untouched["evidence_role"] == "Примечание"
    assert [c["kind"] for c in changes] == ["TILE_NAMED_AS_CROP", "TEXT_LAYER_CITED_AS_BLOCK"]
    assert sl.cited_tiles(fixed["projectchanges"][0]["evidence_items"]) == {tile["name"]}
    assert set(on_tile) == {"side", "physical_page", "block_id", "block_type", "bbox", "crop_ref", "relevant_fragment",
                            "evidence_role"}                               # форма доказательства — как в схеме Miner


def test_microscopic_marks_do_not_set_the_scale_and_the_tiles_are_bounded(tmp_path):
    # Измерено на реальном листе (объект 272): 1 152 символа меток 0,1 pt в штриховке перевешивали надписи 7–9 pt,
    # масштаб выходил 120 px/pt — десятки тысяч фрагментов на лист, подготовка источников не завершалась.
    doc = fitz.open()
    page = doc.new_page(width=2384, height=1684)                           # лист A1
    for i in range(40):
        page.insert_text((60 + (i % 20) * 110, 80 + (i // 20) * 400), f"QF{i} 16A", fontsize=7)
    for i in range(1200):
        page.insert_text((500 + (i % 60) * 0.7, 900 + (i // 60) * 0.7), "К2", fontsize=0.1)
    path = tmp_path / "marks.pdf"
    doc.save(path)
    page = fitz.open(path)[0]
    assert sl.dominant_font_pt(page) == 0.1                                # прежняя оценка: преобладает микротекст
    record = _record()
    sl.prepare_page(page, "NEW", 7, record, tmp_path / "p007m", sl.Policy())
    assessment = record["legibility"]
    assert assessment["font_pt"] == 7.0 and assessment["font_source"] == "TEXT_LAYER"
    assert assessment["tile_px_per_pt"] == pytest.approx(12 / 7, abs=0.01) and "tile_scale_limited_by" not in assessment
    assert 4 <= len(record["legible_tiles"]) <= 12

    # Лист, где весь текст мелкий по-настоящему: масштаб ограничен политикой, ограничение записано, а не скрыто.
    doc = fitz.open()
    small = doc.new_page(width=3370, height=2384)                          # лист A0
    for i in range(60):
        small.insert_text((60 + (i % 20) * 160, 80 + (i // 20) * 700), f"QF{i} 16A", fontsize=2.2)
    path = tmp_path / "small.pdf"
    doc.save(path)
    small = fitz.open(path)[0]
    record = _record()
    sl.prepare_page(small, "NEW", 8, record, tmp_path / "p008s", sl.Policy())
    assessment = record["legibility"]
    assert assessment["font_pt"] == 2.2 and assessment["tile_px_per_pt_wanted"] == pytest.approx(5.45, abs=0.01)
    assert assessment["tile_scale_limited_by"] == "MAX_TILES_PER_PAGE" and assessment["tile_px_per_pt"] < 4.0
    assert len(record["legible_tiles"]) <= 48 and assessment["font_px_on_tile"] < 12
    # Текст без единой правдоподобной надписи: размер берётся предполагаемый, источник оценки назван честно.
    doc = fitz.open()
    marks = doc.new_page(width=2384, height=1684)
    for i in range(60):
        marks.insert_text((500 + i * 0.7, 900), "К2", fontsize=0.1)
    path = tmp_path / "only_marks.pdf"
    doc.save(path)
    assessment = sl.assess(fitz.open(path)[0], [], True, sl.Policy())
    assert assessment["font_pt"] == 7.0 and assessment["font_source"] == "ASSUMED"


def test_evidence_placed_by_the_frame_of_a_tile_is_bound_to_the_block(tmp_path):
    # Измерено на gpt-6.1-sol (автоматическая упаковка, прежний промпт): местом доказательства указана рамка фрагмента.
    page = _sheet(tmp_path)
    record = _record()
    sl.prepare_page(page, "NEW", 7, record, tmp_path / "p007", sl.Policy())
    tile, other = record["legible_tiles"][1], record["legible_tiles"][2]
    answer = {"projectchanges": [{"projectchange_id": "PC-1", "evidence_items": [
        {"side": "NEW", "physical_page": 7, "block_id": "g1", "block_type": "GRAPHIC", "bbox": list(tile["bbox"]),
         "crop_ref": tile["name"], "relevant_fragment": "QF5 16A", "evidence_role": "Рамка и имя фрагмента"},
        {"side": "NEW", "physical_page": 7, "block_id": "g1", "block_type": "GRAPHIC", "bbox": list(other["bbox"]),
         "crop_ref": "g1.png", "relevant_fragment": "QF6 25A", "evidence_role": "Рамка фрагмента, кадр блока"},
        {"side": "NEW", "physical_page": 7, "block_id": "g1", "block_type": "GRAPHIC", "bbox": [0.11, 0.12, 0.13, 0.14],
         "crop_ref": "g1.png", "relevant_fragment": "QF7", "evidence_role": "Произвольная рамка"}]}], "unresolved_hints": []}
    fixed, changes = sl.normalize_legible_evidence(answer, {("NEW", 7): record})
    named, framed, arbitrary = fixed["projectchanges"][0]["evidence_items"]
    assert named["bbox"] == GRAPHIC["bbox"] and named["crop_ref"] == "g1.png"
    assert framed["bbox"] == GRAPHIC["bbox"] and f"[фрагмент {other['name'][:-4]}]" in framed["evidence_role"]
    assert arbitrary["bbox"] == [0.11, 0.12, 0.13, 0.14]                  # рамка не от фрагмента — не трогается
    assert [c["kind"] for c in changes] == ["TILE_NAMED_AS_CROP", "TILE_FRAME_AS_BBOX"]
    assert changes[0]["cited_bbox"] == list(tile["bbox"])                  # исходная рамка сохранена в журнале привязок


def test_verifier_gets_the_tiles_and_the_layer_once_per_batch_within_the_budget(tmp_path):
    page = _sheet(tmp_path)
    record = _record()
    sl.prepare_page(page, "NEW", 7, record, tmp_path / "p007", sl.Policy())
    old = {"side": "OLD", "physical_page": 2, "blocks": [{"block_id": "ot", "modality": "TEXT", "bbox": [0, 0, 1, 1],
                                                          "structured_md": "QF1 10A", "graphic_crop_ref": ""}]}
    pages = {("NEW", 7): record, ("OLD", 2): old}
    change = {"projectchange_id": "PC-1", "engineering_subject": "Щит", "changed_parameters": [
        {"name": f"Номинал {i}", "old_value": "10", "new_value": "16", "unit": "А", "location": ""} for i in range(3)]}
    items = [{"work_item_id": f"VERIFY-PC-1-P00{i}", "projectchange_id": "PC-1", "parameter_ordinal": i,
              "evidence": [["OLD", 2, "ot"], ["NEW", 7, "g1"]]} for i in (1, 2, 3)]
    plain = build_verification_batches(work_items=items, projectchanges=[change], page_records=pages)
    assert "page_text_layers" not in plain[0]["data"] and "legible" not in plain[0]
    assert all(image["label"]["kind"] != "LEGIBLE_TILE" for image in plain[0]["images"])
    [batch] = build_verification_batches(work_items=items, projectchanges=[change], page_records=pages,
                                         legible=True, fits=lambda data, images: True)
    tiles = [image for image in batch["images"] if image["label"]["kind"] == "LEGIBLE_TILE"]
    assert len(tiles) == len(record["legible_tiles"])                      # один раз на пакет, не на каждое задание
    assert tiles[0]["label"]["work_item_ids"] == [item["work_item_id"] for item in items]
    assert batch["data"]["page_text_layers"][0]["physical_page"] == 7 and batch["legible"]["mode"] == "full"
    # Бюджет вызова: по одному заданию в пакете, а не помещающееся задание идёт с меньшим объёмом и пометкой.
    split = build_verification_batches(work_items=items, projectchanges=[change], page_records=pages, legible=True,
                                       fits=lambda data, images: len(data["items"]) == 1)
    assert [len(b["work_item_ids"]) for b in split] == [1, 1, 1] and [b["batch_id"] for b in split] == [
        "VERIFY-B001", "VERIFY-B002", "VERIFY-B003"]
    [reduced] = build_verification_batches(work_items=items[:1], projectchanges=[change], page_records=pages,
                                           legible=True, fits=lambda data, images: "page_text_layers" not in data)
    assert reduced["legible"] == {"mode": "tiles", "sheets": ["NEW:7"], "tiles": len(tiles), "text_layers": 0,
                                  "reduced_to_fit": True}
