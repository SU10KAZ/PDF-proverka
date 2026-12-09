import pytest

from backend.app.services.project_change_v3 import text_stream as ts


def block(bid, modality="TEXT", md="", desc="", tables=(), btype="text"):
    return {"block_id": bid, "modality": modality, "source_block_type": btype, "structured_md": md,
            "existing_description": desc, "tables": list(tables)}


def page(no, blocks, side="OLD"):
    return {"side": side, "physical_page": no, "source_pdf": "/x/a/b/c/doc.pdf", "blocks": blocks}


def test_stamp_goes_to_header_and_graphic_is_marked():
    p = ts.page_stream(page(3, [block("s", md="Лист 2  ЭОМ", btype="stamp"),
                                 block("g", "GRAPHIC", md="Схема ВРУ1", desc="Схема ВРУ1"),
                                 block("t", md="Кабель 4х10")]))
    assert "Лист 2 ЭОМ" in p.render_header()
    assert [u.block_id for u in p.units] == ["g", "t"]
    assert "[OLD p3 g | ОПИСАНИЕ ЧЕРТЕЖА | машинное описание" in p.units[0].render()


def test_table_added_only_when_md_lacks_it():
    same = block("a", "TABLE", md="| A | B |\n|1|2|", tables=["| A | B |\n| 1 | 2 |"])
    other = block("b", "TABLE", md="Заголовок", tables=["| X |\n| 9 |"])
    assert ts.block_text(same) == "| A | B |\n|1|2|"
    assert ts.block_text(other).endswith("| X |\n| 9 |")


def test_portions_cover_every_block_once_with_cuts():
    pages = [ts.page_stream(page(n, [block(f"b{n}_{i}", md=("строка %d-%d\n" % (n, i)) * 40) for i in range(3)]))
             for n in range(1, 8)]
    big = ts.page_stream(page(8, [block("huge", md="\n".join(f"длинная строка таблицы {i}" for i in range(2000)))]))
    pages.append(big)
    portions = ts.make_portions(pages, 4000)
    assert len(portions) > 3
    assert all(p.tokens <= 4000 for p in portions)
    ts.validate_portions(pages, portions)  # no exception = exact coverage


def test_validation_catches_lost_block():
    pages = [ts.page_stream(page(n, [block(f"b{n}", md="текст " * 50)])) for n in range(1, 4)]
    portions = ts.make_portions(pages, 300)
    portions[1].pages[0].units.clear()
    with pytest.raises(ts.TextStreamError):
        ts.validate_portions(pages, portions)
