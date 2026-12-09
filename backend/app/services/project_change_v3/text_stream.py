"""Text stream of one comparison side for the hybrid method (text separately, graphics separately).

No model calls and no changes to sources on disk. Every block of every page goes into the stream
under its own label ``[OLD p12 blk_…]``, so a change found in the stream is bound to a page and a
block exactly as in the Miner evidence. A graphic block is represented by its recognition
description (machine-made, to be confirmed by the image); the image itself goes to the graphic
stream. Stamps become the page header: they identify the sheet and are not compared as content.

Portions are cut on page boundaries; a page larger than the budget is cut on block boundaries and
a block larger than the budget on line boundaries. ``validate_portions`` proves that every block
text is in the portions exactly once, in order and without losses.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from pathlib import Path
import re
from typing import Any, Iterable

VERSION = "projectchange_v3_text_stream/1"
KIND_TEXT, KIND_TABLE, KIND_GRAPHIC, KIND_STAMP = "ТЕКСТ", "ТАБЛИЦА", "ОПИСАНИЕ ЧЕРТЕЖА", "ШТАМП"
GRAPHIC_NOTE = "машинное описание чертежа; изменение только по нему подтверждается изображением"


class TextStreamError(ValueError):
    pass


def estimate_tokens(text: str) -> int:
    """The engine's own cautious estimator: UTF-8 bytes / 2 (transport.measure_request)."""
    return (len(text.encode("utf-8")) + 1) // 2


def _squash(text: str) -> str:
    return re.sub(r"\s+", "", text or "").casefold()


def block_kind(block: dict[str, Any]) -> str:
    if block.get("source_block_type") == "stamp":
        return KIND_STAMP
    return {"TABLE": KIND_TABLE, "GRAPHIC": KIND_GRAPHIC}.get(block.get("modality"), KIND_TEXT)


def block_text(block: dict[str, Any]) -> str:
    """Block content once: structured MD, plus a recognised table only when MD does not hold it."""
    text = (block.get("structured_md") or "").strip()
    if block.get("modality") == "GRAPHIC" and not text:
        text = (block.get("existing_description") or "").strip()
    squashed = _squash(text)
    extra = [t.strip() for t in block.get("tables") or [] if t and _squash(t) not in squashed]
    return "\n\n".join([text, *extra]).strip()


@dataclass
class Unit:
    """One block (or one line-cut piece of a block) of the stream."""
    side: str
    page: int
    block_id: str
    kind: str
    text: str
    part: int = 1
    parts: int = 1

    @property
    def label(self) -> str:
        piece = f" | часть {self.part}/{self.parts}" if self.parts > 1 else ""
        note = f" | {GRAPHIC_NOTE}" if self.kind == KIND_GRAPHIC else ""
        return f"[{self.side} p{self.page} {self.block_id} | {self.kind}{piece}{note}]"

    def render(self) -> str:
        return f"{self.label}\n{self.text}"


@dataclass
class PageStream:
    side: str
    page: int
    document: str
    header: str
    units: list[Unit] = field(default_factory=list)

    def render_header(self) -> str:
        return f"=== {self.side} стр. {self.page} | {self.document} | {self.header or 'штамп не распознан'} ==="


def page_stream(record: dict[str, Any], document: str = "") -> PageStream:
    side, page_no = record["side"], int(record["physical_page"])
    stamps, units = [], []
    for block in record.get("blocks") or []:
        kind, text = block_kind(block), block_text(block)
        if kind == KIND_STAMP:
            if text:
                stamps.append(" ".join(text.split()))
            continue
        if text:
            units.append(Unit(side, page_no, block["block_id"], kind, text))
    return PageStream(side, page_no, document or Path(record.get("source_pdf") or "").parent.parent.parent.name,
                      " / ".join(stamps), units)


def load_side(source_dir: Path | str, side: str) -> list[PageStream]:
    """Pages of one side from a prepared V3 source folder (``source/old|new/pNNN/page.json``)."""
    root = Path(source_dir) / side.lower()
    records = [json.loads(p.read_text(encoding="utf-8")) for p in root.glob("p*/page.json")]
    records.sort(key=lambda r: int(r["physical_page"]))
    if not records:
        raise TextStreamError(f"нет страниц стороны {side} в {root}")
    docs: dict[str, str] = {}
    for r in records:
        docs.setdefault(r.get("source_pdf_sha256") or "", f"документ {len(docs) + 1}")
    return [page_stream(r, docs[r.get("source_pdf_sha256") or ""]) for r in records]


@dataclass
class Portion:
    side: str
    index: int
    pages: list[PageStream]

    def render(self) -> str:
        out = []
        for page in self.pages:
            out.append(page.render_header())
            out.extend(unit.render() for unit in page.units)
        return "\n\n".join(out)

    @property
    def tokens(self) -> int:
        return estimate_tokens(self.render())

    @property
    def page_numbers(self) -> list[int]:
        return sorted({p.page for p in self.pages})


def _split_unit(unit: Unit, budget: int) -> list[Unit]:
    """Cut a block into consecutive slices (line, else word, else hard boundary); slices join back exactly."""
    limit = max(64, budget - 128)  # tokens of text per slice; the label takes the rest
    text, pieces, start = unit.text, [], 0
    while start < len(text):
        end, size = start, 0
        while end < len(text) and size + len(text[end].encode("utf-8")) <= 2 * limit:
            size += len(text[end].encode("utf-8"))
            end += 1
        if end < len(text):
            window = text[start:end]
            cut = max(window.rfind("\n"), window.rfind(" "))
            if cut > len(window) // 4:
                end = start + cut + 1
        pieces.append(text[start:end])
        start = end
    return [Unit(unit.side, unit.page, unit.block_id, unit.kind, piece, i, len(pieces))
            for i, piece in enumerate(pieces, 1)]


def make_portions(pages: list[PageStream], budget_tokens: int) -> list[Portion]:
    """Greedy cut on page boundaries; oversized pages and blocks are cut, never trimmed."""
    portions: list[Portion] = []
    current: list[PageStream] = []

    def tokens(items):
        return Portion("", 0, items).tokens

    def close():
        nonlocal current
        if current:
            portions.append(Portion(current[0].side, len(portions) + 1, current))
            current = []

    for page in pages:
        if tokens([page]) <= budget_tokens:
            if current and tokens([*current, page]) > budget_tokens:
                close()
            current.append(page)
            continue
        close()
        empty = PageStream(page.side, page.page, page.document, page.header)
        room = budget_tokens - tokens([empty])
        if room < 256:
            raise TextStreamError(f"штамп стр. {page.page} занимает почти весь бюджет порции")
        piece = empty
        for unit in page.units:
            alone = PageStream(page.side, page.page, page.document, page.header, [unit])
            for part in (_split_unit(unit, room) if tokens([alone]) > budget_tokens else [unit]):
                trial = PageStream(page.side, page.page, page.document, page.header, [*piece.units, part])
                if piece.units and tokens([trial]) > budget_tokens:
                    current = [piece]
                    close()
                    piece = PageStream(page.side, page.page, page.document, page.header, [part])
                else:
                    piece = trial
        current = [piece]
        close()
    close()
    validate_portions(pages, portions)
    return portions


def _fingerprint(units: Iterable[Unit]) -> str:
    h = hashlib.sha256()
    for u in units:
        h.update(f"{u.side}|{u.page}|{u.block_id}|{u.kind}\x00{u.text}\x01".encode("utf-8"))
    return h.hexdigest()


def validate_portions(pages: list[PageStream], portions: list[Portion]) -> None:
    """Each block text in exactly one place, in source order; cut pieces join back to the block."""
    joined: list[Unit] = []
    for portion in portions:
        for page in portion.pages:
            for unit in page.units:
                if joined and unit.part > 1 and joined[-1].block_id == unit.block_id \
                        and joined[-1].page == unit.page and joined[-1].side == unit.side:
                    prev = joined[-1]
                    joined[-1] = Unit(prev.side, prev.page, prev.block_id, prev.kind, prev.text + unit.text)
                else:
                    joined.append(Unit(unit.side, unit.page, unit.block_id, unit.kind, unit.text))
    source = [Unit(u.side, u.page, u.block_id, u.kind, u.text) for p in pages for u in p.units]
    if _fingerprint(joined) != _fingerprint(source):
        raise TextStreamError("порции текстового потока не совпадают с исходными блоками (пропуск, повтор или порядок)")


def side_summary(pages: list[PageStream]) -> dict[str, Any]:
    by_kind: dict[str, int] = {}
    for page in pages:
        for unit in page.units:
            by_kind[unit.kind] = by_kind.get(unit.kind, 0) + estimate_tokens(unit.render())
    headers = sum(estimate_tokens(p.render_header()) for p in pages)
    return {"pages": len(pages), "documents": len({p.document for p in pages}),
            "blocks": sum(len(p.units) for p in pages), "tokens_by_kind": by_kind,
            "tokens_headers": headers, "tokens_total": sum(by_kind.values()) + headers}
