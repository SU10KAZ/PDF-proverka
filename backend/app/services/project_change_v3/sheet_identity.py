"""Critical readings of a sheet: its title and designation in the stamp (3.30.0,
``PROJECT_COMPARISON_V3_SHEET_IDENTITY=1``; off by default).

The title of a sheet tells the Mapper what the sheet IS.  One wrong character in a designation («1ВРУ»
for «1.5ВРУ») makes the sheet look like a different switchboard.  Three readings of the title exist:

* the recognised stamp of the Markdown (``Наименование листа: …``);
* the PDF text layer inside the stamp area of the page — when the page has a layer;
* the row of the same sheet in the contents of the volume.

Nothing is corrected only because a text layer exists.  A designation of the recognised stamp is
replaced only when the text layer reads it differently AND an independent place agrees with the layer:
the contents row of this sheet, or the same designation elsewhere on the page.  Then the status is
``CORRECTED_FROM_PDF`` and the original reading and the grounds stay with the page.  When the contents
supports the recognised reading against the layer, the PDF contradicts itself: ``PDF_INTERNAL_CONFLICT``,
nothing is corrected.  When nothing can arbitrate — ``EXTRACTION_SUSPECT``: both readings, no correction.
"""
from __future__ import annotations

import os
import re
from difflib import SequenceMatcher
from typing import Any

SHEET_IDENTITY_ENV = "PROJECT_COMPARISON_V3_SHEET_IDENTITY"
IDENTITY_VERSION = "projectchange_v3_sheet_identity/1"
TITLE_KEY_RE = re.compile(r"Наименование листа:\s*(.*?)(?:\s*\|\s*[A-Za-zА-Яа-яЁё ]+:|$)", re.S)
SHEET_KEY_RE = re.compile(r"\bSheet:\s*(\S+)")
# A designation: a token with a digit (marks of boards, levels, scales, ciphers).
TOKEN_RE = re.compile(r"[0-9A-Za-zА-Яа-яЁё]+(?:[.,\-/][0-9A-Za-zА-Яа-яЁё]+)*")
# Latin and Cyrillic look-alikes are one letter for the comparison (recognition mixes the alphabets).
_CONFUSABLES = str.maketrans("ABCEHKMOPTXYaceopxyk", "АВСЕНКМОРТХУасеорхук")


def enabled() -> bool:
    from . import mixed
    return not mixed.enabled() and os.environ.get(SHEET_IDENTITY_ENV, "0").strip() == "1"


def norm(token: str) -> str:
    return str(token or "").translate(_CONFUSABLES).casefold().replace(",", ".")


def squash(token: str) -> str:
    return re.sub(r"[^0-9a-zа-яё]", "", norm(token))


def critical_tokens(text: str) -> list[str]:
    return [t for t in TOKEN_RE.findall(str(text or "")) if any(ch.isdigit() for ch in t)]


def stamp_title(stamp_text: str) -> str:
    match = TITLE_KEY_RE.search(str(stamp_text or ""))
    return match.group(1).strip() if match else ""


def stamp_sheet(stamp_text: str) -> str:
    match = SHEET_KEY_RE.search(str(stamp_text or ""))
    return match.group(1) if match else ""


def _has(tokens: list[str], token: str) -> bool:
    wanted = norm(token)
    return any(norm(t) == wanted for t in tokens)


def _near(token: str, candidates: list[str]) -> str | None:
    """A designation of the layer that looks like a misreading of ``token`` (same letters, close digits)."""
    base = squash(token)
    letters = re.sub(r"\d", "", base)
    best, score = None, 0.0
    for candidate in candidates:
        other = squash(candidate)
        if other == base or re.sub(r"\d", "", other) != letters or not letters:
            continue
        ratio = SequenceMatcher(None, base, other).ratio()
        if ratio >= 0.7 and ratio > score:
            best, score = candidate, ratio
    return best


def layer_lines_in(bbox: list[float], layer_block: dict[str, Any] | None) -> tuple[list[str], list[str]]:
    """Text-layer lines inside a block and outside it (lines of the stored layer carry their boxes)."""
    inside, outside = [], []
    for line in str((layer_block or {}).get("structured_md") or "").splitlines():
        coords, _, text = line.partition("|")
        try:
            x0, y0, x1, y1 = (float(v) for v in coords.split(","))
        except ValueError:
            continue
        cx, cy = (x0 + x1) / 2, (y0 + y1) / 2
        (inside if bbox[0] <= cx <= bbox[2] and bbox[1] <= cy <= bbox[3] else outside).append(text)
    return inside, outside


def reconcile_title(*, md_title: str, stamp_layer_lines: list[str], body_layer_lines: list[str],
                    toc_title: str | None) -> list[dict[str, Any]]:
    """Designations of the recognised title against the text layer and the contents row."""
    out: list[dict[str, Any]] = []
    layer_tokens = critical_tokens(" ".join(stamp_layer_lines))
    body_tokens = critical_tokens(" ".join(body_layer_lines))
    toc_tokens = critical_tokens(toc_title or "")
    for token in critical_tokens(md_title):
        if stamp_layer_lines:
            if _has(layer_tokens, token):
                continue                               # the layer reads the same
            other = _near(token, layer_tokens)
            if other is None:
                continue                               # the layer has no such designation at all: no basis
            row = {"field": "sheet_title", "recognised_reading": token, "pdf_text_layer_reading": other,
                   "recognised_title": md_title, "contents_title": toc_title or None}
            grounds = []
            if _has(toc_tokens, other):
                grounds.append("строка этого листа в содержании тома")
            if _has(body_tokens, other) and not _has(body_tokens, token):
                grounds.append("то же обозначение на поле листа в текстовом слое")
            if toc_title and _has(toc_tokens, token) and not _has(toc_tokens, other):
                # The stamp of the PDF and its own contents disagree: a real contradiction, not a misreading.
                row.update(status="PDF_INTERNAL_CONFLICT", used_value=token,
                           grounds=["штамп в текстовом слое PDF и содержание тома дают разные обозначения"])
            elif grounds:
                row.update(status="CORRECTED_FROM_PDF", used_value=other,
                           grounds=["текстовый слой PDF в области штампа", *grounds])
            else:
                row.update(status="EXTRACTION_SUSPECT", used_value=token,
                           grounds=["текстовый слой PDF расходится с распознанным штампом; второго источника нет — "
                                    "нужно прочтение по изображению"])
            out.append(row)
        elif toc_title:
            # No text layer: two recognised readings (stamp and contents) can only be compared, not corrected.
            if _has(toc_tokens, token):
                continue
            other = _near(token, toc_tokens)
            if other is not None:
                out.append({"field": "sheet_title", "recognised_reading": token, "pdf_text_layer_reading": None,
                            "contents_reading": other, "recognised_title": md_title, "contents_title": toc_title,
                            "status": "EXTRACTION_SUSPECT", "used_value": token,
                            "grounds": ["распознанный штамп и распознанное содержание тома расходятся; текстового "
                                        "слоя нет — нужно прочтение по изображению"]})
    return out


def corrected_text(text: str, fields: list[dict[str, Any]]) -> str:
    """Stamp text with corrected designations; the original reading stays visible next to each."""
    for row in fields:
        if row.get("status") != "CORRECTED_FROM_PDF":
            continue
        pattern = re.compile(rf"(?<![0-9A-Za-zА-Яа-яЁё.,]){re.escape(row['recognised_reading'])}(?![0-9A-Za-zА-Яа-яЁё])")
        note = (f"{row['pdf_text_layer_reading']} [исправлено по PDF: {'; '.join(row['grounds'])}; "
                f"в распознанном тексте «{row['recognised_reading']}»]")
        text = pattern.sub(lambda _m: note, text, count=1)
    return text


def page_fields(*, stamp_text: str, stamp_bbox: list[float] | None, layer_block: dict[str, Any] | None,
                register: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Critical fields of one page (empty: nothing to say — the readings agree or cannot be compared)."""
    title = stamp_title(stamp_text)
    if not title:
        return []
    sheet_no = stamp_sheet(stamp_text)
    toc_title = None
    for sheet in (register or {}).get("sheets") or []:
        if sheet["sheet_no"] == sheet_no and sheet.get("title"):
            toc_title = sheet["title"]
    inside, outside = layer_lines_in(stamp_bbox, layer_block) if (layer_block and stamp_bbox) else ([], [])
    fields = reconcile_title(md_title=title, stamp_layer_lines=inside, body_layer_lines=outside, toc_title=toc_title)
    for row in fields:
        row["version"] = IDENTITY_VERSION
        row["sheet_no"] = sheet_no
    return fields
