"""Contents of the volume as a register of sheets (3.30.0, ``PROJECT_COMPARISON_V3_TOC_INTEGRITY=1``).

A contents table often continues on the next page; a planner that cuts both sides into portions, or a
reader that stops after the first page, then «loses» every sheet listed on the continuation and reports
it as removed.  The register is built once, deterministically, from the whole Markdown of a side and is
given to every Mapper call and to the review of unmatched pages — whatever the portions are.

Rules (no object, cipher or page number is known here; every sign comes from the document itself):

* rows of the contents are read from ALL its pages; pages of one contents are consecutive, carry the same
  cipher in the stamp and sheet numbers that go up by one;
* the reading is INCOMPLETE when the contents says «на N листах» and rows were found on fewer pages, or
  when an attached sheet (its number is in a page stamp) is missing among the rows.  With an incomplete
  reading nobody may conclude that a sheet or a solution is absent;
* a sheet listed in the contents but not attached is ``LISTED_NOT_ATTACHED`` — not «removed»;
* a contents page is recognised by its title in the page heading, in the stamp («Name: Содержание») or in a
  heading inside the page; rows are read from the contents pages only — a table elsewhere in the volume
  that happens to mention «лист N» is not a contents;
* a contents that lists the documents of the volume and not its sheets gives no register of sheets: the
  reading is INCOMPLETE and says so (measured on another object, where every volume is built this way).
"""
from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

TOC_INTEGRITY_ENV = "PROJECT_COMPARISON_V3_TOC_INTEGRITY"
REGISTER_VERSION = "projectchange_v3_sheet_register/2"

PAGE_RE = re.compile(r"^## Page (\d+)(?: — Sheet (\S+))?(?: — (.*))?$")
ROW_RE = re.compile(r"^\|\s*([^|]*?)\s*\|\s*([^|]+?)\s*\|\s*([^|]*?)\s*\|\s*$")
SHEET_IN_CIPHER_RE = re.compile(r"\bлист\s+(\d+(?:\.\d+)?)\b", re.IGNORECASE)
PAGES_NOTE_RE = re.compile(r"на\s+(\d+)\s+лист", re.IGNORECASE)
STAMP_RE = re.compile(r"\*\*Stamp:\*\*\s*Code:\s*([^|]+?)\s*\|.*?\bSheet:\s*(\d+)")
TOC_TITLE_RE = re.compile(r"^\s*(содержание|ведомость\s+(?:рабочих\s+)?чертежей|состав\s+тома)", re.IGNORECASE)
STAMP_NAME_RE = re.compile(r"\*\*Stamp:\*\*.*?\bName:\s*([^|]+?)\s*(?:\||$)")
INNER_HEADING_RE = re.compile(r"^#{3,6}\s+(.+?)\s*$")


def enabled() -> bool:
    return os.environ.get(TOC_INTEGRITY_ENV, "0").strip() == "1"


def _pages(markdown: str) -> list[dict[str, Any]]:
    pages: list[dict[str, Any]] = []
    page = None
    for line in markdown.splitlines():
        head = PAGE_RE.match(line)
        if head:
            page = {"page": int(head.group(1)), "sheet": head.group(2), "title": (head.group(3) or "").strip(),
                    "code": None, "stamp_sheet": None, "stamp_name": "", "headings": []}
            pages.append(page)
            continue
        if page is None:
            continue
        if "**Stamp:**" in line and page["code"] is None and not page["stamp_name"]:
            name = STAMP_NAME_RE.search(line)                 # the name is read even when the sheet number is not
            page["stamp_name"] = name.group(1).strip() if name else ""
            stamp = STAMP_RE.search(line)
            if stamp:
                page["code"], page["stamp_sheet"] = stamp.group(1).strip(), int(stamp.group(2))
            continue
        inner = INNER_HEADING_RE.match(line)
        if inner and not inner.group(1).startswith("BLOCK #") and len(page["headings"]) < 6:
            page["headings"].append(inner.group(1).strip())
    return pages


GENERIC_STAMP_NAME_RE = re.compile(r"^\s*(лист|листов)?\s*$", re.IGNORECASE)


def _is_contents(item: dict[str, Any]) -> bool:
    """The contents OF THE VOLUME: named so in the page heading or in the stamp; a heading inside the page
    counts only when the stamp names no other document (a text part has a contents of its own)."""
    if TOC_TITLE_RE.match(item["title"]) or TOC_TITLE_RE.match(item["stamp_name"]):
        return True
    return bool(GENERIC_STAMP_NAME_RE.match(item["stamp_name"])
                and any(TOC_TITLE_RE.match(text) for text in item["headings"]))


def _may_continue(item: dict[str, Any]) -> bool:
    """A continuation page of a contents carries no title of another document."""
    named = item["stamp_name"]
    if not (GENERIC_STAMP_NAME_RE.match(named) or TOC_TITLE_RE.match(named)):
        return False
    return all(TOC_TITLE_RE.match(text) for text in item["headings"])


def toc_page_groups(markdown: str) -> list[list[int]]:
    """Pages of one contents: the first is titled as contents; the next ones follow it with the same
    cipher in the stamp and the sheet number one higher."""
    groups: list[list[dict[str, Any]]] = []
    current = None
    for item in _pages(markdown):
        continues = bool(current and item["page"] == current[-1]["page"] + 1 and item["code"]
                         and item["code"] == current[-1]["code"]
                         and item["stamp_sheet"] == (current[-1]["stamp_sheet"] or 0) + 1
                         and _may_continue(item))
        if TOC_TITLE_RE.match(item["title"]) or (not continues and _is_contents(item)):
            current = [item]
            groups.append(current)
        elif continues:
            current.append(item)
        else:
            current = None
    return [[item["page"] for item in group] for group in groups]


def parse_rows(markdown: str, *, only_pages: set[int] | None = None,
               contents_pages: set[int] | None = None) -> dict[str, Any]:
    """Rows of the contents (``only_pages`` imitates an incomplete reading in tests).

    ``contents_pages`` — the pages recognised as a contents; rows are read from them only.  ``other_rows``
    counts the rows of the contents that name a document of the volume and no sheet.
    """
    page, rows, declared, other = 0, [], None, 0
    for line in markdown.splitlines():
        head = PAGE_RE.match(line)
        if head:
            page = int(head.group(1))
            continue
        if only_pages is not None and page not in only_pages:
            continue
        if contents_pages is not None and page not in contents_pages:
            continue
        row = ROW_RE.match(line)
        if not row:
            continue
        cipher, title, note = row.groups()
        if set(cipher) <= set("-: ") or cipher.strip() in {"1", "Обозначение"}:
            continue                                   # table rule, the row of column numbers, the header
        sheet = SHEET_IN_CIPHER_RE.search(cipher)
        pages_note = PAGES_NOTE_RE.search(note or "")
        if TOC_TITLE_RE.match(title) and pages_note:
            declared = int(pages_note.group(1))
        if sheet:
            rows.append({"sheet_no": sheet.group(1), "title": title.strip(), "toc_page": page,
                         "cipher": cipher[:sheet.start()].strip()})
        elif cipher.strip() and title.strip():
            other += 1
    return {"rows": rows, "toc_pages_read": sorted({r["toc_page"] for r in rows}), "declared_toc_pages": declared,
            "other_rows": other}


_LOOKALIKES = str.maketrans("ABCEHKMOPTXY", "АВСЕНКМОРТХУ")


def cipher_key(cipher: Any) -> str:
    """A cipher for comparison: one alphabet for look-alike letters, letters and digits only."""
    return re.sub(r"[^0-9A-ZА-ЯЁ]", "", str(cipher or "").upper().translate(_LOOKALIKES))


def same_cipher(a: str, b: str) -> bool:
    """Equal, or one misread character apart (recognition confuses single letters of a cipher)."""
    return bool(a) and len(a) == len(b) and sum(x != y for x, y in zip(a, b)) <= 1


def attached_sheets(markdown: str, toc_pages: set[int], rows: list[dict[str, Any]] | None = None) -> dict[str, int]:
    """Sheet numbers of the attached pages of the part the contents lists by sheets.

    A volume has several parts with their own sheet numbering (text part, calculations, drawings).  The
    rows «<cipher> лист N» name the cipher of the listed part; a page belongs to it when the cipher in
    its stamp is the same.  Without ciphers in the stamps the page headings are used.
    """
    pages = [item for item in _pages(markdown) if item["page"] not in toc_pages]
    ciphers: dict[str, int] = {}
    for row in rows or []:
        key = cipher_key(row.get("cipher"))
        if key:
            ciphers[key] = ciphers.get(key, 0) + 1
    listed = max(ciphers, key=ciphers.get) if ciphers else ""
    stamped = [item for item in pages if item["stamp_sheet"] is not None and cipher_key(item["code"])]
    out: dict[str, int] = {}
    if listed and stamped:
        for item in stamped:
            if same_cipher(cipher_key(item["code"]), listed):
                out.setdefault(str(item["stamp_sheet"]), item["page"])
        return out
    for item in pages:
        if item["sheet"] and item["title"]:
            out.setdefault(str(item["sheet"]), item["page"])
    return out


def completeness(toc: dict[str, Any], attached: dict[str, int]) -> dict[str, Any]:
    listed = {r["sheet_no"] for r in toc["rows"]}
    reasons = []
    if not toc["rows"] and toc.get("contents_found") is False:
        reasons.append("страницы содержания тома не найдены")
    elif not toc["rows"] and toc.get("other_rows"):
        reasons.append(f"содержание перечисляет документы тома, а не листы (строк: {toc['other_rows']}); "
                       "реестр листов по нему не строится")
    elif not toc["rows"]:
        reasons.append("строки содержания не найдены")
    if toc["declared_toc_pages"] and len(toc["toc_pages_read"]) < toc["declared_toc_pages"]:
        reasons.append(f"содержание объявлено на {toc['declared_toc_pages']} листах, строки прочитаны "
                       f"с {len(toc['toc_pages_read'])} страниц")
    missing = sorted(s for s in attached if s not in listed)
    if toc["rows"] and missing:
        reasons.append(f"приложенные листы не найдены в содержании: {missing}")
    return {"complete": not reasons, "reasons": reasons}


def _sheet_sort_key(sheet_no: str) -> tuple[int, tuple[int, ...], str]:
    """Natural sort key for numeric and multi-dot sheet numbers (e.g. 2.3.02)."""
    if re.fullmatch(r"\d+(?:\.\d+)*", sheet_no):
        return (0, tuple(int(part) for part in sheet_no.split(".")), sheet_no)
    return (1, (), sheet_no)


def build_register(markdown: str, *, only_pages: set[int] | None = None) -> dict[str, Any]:
    """Register of one side: every listed or attached sheet with its status."""
    groups = toc_page_groups(markdown)
    toc_pages = {page for group in groups for page in group}
    toc = parse_rows(markdown, only_pages=only_pages, contents_pages=toc_pages)
    toc["contents_found"] = bool(groups)
    attached = attached_sheets(markdown, toc_pages, toc["rows"])
    state = completeness(toc, attached)
    titles = {row["sheet_no"]: row for row in toc["rows"]}
    sheets = []
    for sheet_no in sorted(set(titles) | set(attached), key=_sheet_sort_key):
        row = titles.get(sheet_no)
        if sheet_no in attached:
            status = "ATTACHED"
        elif row is not None:
            status = "LISTED_NOT_ATTACHED"             # listed, not attached: not «removed»
        else:
            status = "NOT_LISTED"
        sheets.append({"sheet_no": sheet_no, "title": row["title"] if row else "", "status": status,
                       **({"pdf_page": attached[sheet_no]} if sheet_no in attached else {}),
                       **({"listed": False} if row is None else {})})
    return {"version": REGISTER_VERSION, "complete": state["complete"], "incomplete_reasons": state["reasons"],
            "toc_page_groups": groups, "toc_pages_read": toc["toc_pages_read"],
            "declared_toc_pages": toc["declared_toc_pages"], "sheets": sheets}


def sheet_status(register: dict[str, Any], sheet_no: str) -> str:
    for sheet in register["sheets"]:
        if sheet["sheet_no"] == str(sheet_no):
            return sheet["status"]
    return "NOT_LISTED" if register["complete"] else "UNKNOWN_TOC_READ_INCOMPLETE"


def absence_claim_allowed(register: dict[str, Any]) -> bool:
    return bool(register.get("complete"))


def split_violations(page_sets: dict[str, list[int]], groups: list[list[int]]) -> list[dict[str, Any]]:
    """Units (portions, regions) that received only a part of the pages of one contents."""
    out = []
    for name, pages in page_sets.items():
        have = set(pages)
        for group in groups:
            inside = [p for p in group if p in have]
            if inside and len(inside) < len(group):
                out.append({"unit": name, "toc_pages": group, "present": inside,
                            "missing": [p for p in group if p not in have]})
    return out


_STOP = {"принципиальная", "принципиальные", "схема", "схемы", "план", "планы", "сети", "сеть", "системы",
         "система", "этажа", "этаж", "части", "отм", "м1", "на", "и", "в", "ого", "го"}


def topic_stems(title: str) -> set[str]:
    return {word[:6] for word in re.findall(r"[а-яёa-z]{3,}", title.casefold()) if word not in _STOP}


def titles_without_counterpart(rows: list[dict[str, Any]], other_rows: list[dict[str, Any]], *,
                               threshold: float = 0.5) -> list[dict[str, Any]]:
    """Titles with no title of the same topic on the other side — CANDIDATES only, never a conclusion."""
    other = [topic_stems(r["title"]) for r in other_rows]
    out = []
    for row in rows:
        stems = topic_stems(row["title"])
        if stems and max((len(stems & o) / len(stems) for o in other), default=0.0) < threshold:
            out.append(row)
    return out


def model_view(registers: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """The register as a model receives it (both sides, compact)."""
    return {side: {"complete": reg["complete"], "incomplete_reasons": reg["incomplete_reasons"],
                   "contents_pages": reg["toc_page_groups"],
                   "sheets": [{k: v for k, v in sheet.items() if k != "listed"} for sheet in reg["sheets"]]}
            for side, reg in registers.items()}


# Registers of the runs in flight, by the run's work directory (set by the source preparation).
_RUN_REGISTERS: dict[str, dict[str, dict[str, Any]]] = {}
_PAIR_WORK_DIR: dict[str, str] = {}


def remember(pair_id: str, work_dir: Any, registers: dict[str, dict[str, Any]]) -> None:
    key = str(Path(work_dir).resolve())
    _RUN_REGISTERS[key] = registers
    _PAIR_WORK_DIR[str(pair_id)] = key


def forget(pair_id: str) -> None:
    """A run of the pair without a register: nothing of an earlier run may reach its calls."""
    _RUN_REGISTERS.pop(_PAIR_WORK_DIR.pop(str(pair_id), ""), None)


def registers_for(pair_id: str) -> dict[str, dict[str, Any]] | None:
    return _RUN_REGISTERS.get(_PAIR_WORK_DIR.get(str(pair_id), ""))


def attach(data: dict[str, Any]) -> dict[str, Any]:
    """Mapper / unmatched call data with the register of its pair (unchanged when there is none)."""
    registers = registers_for(str(data.get("pair") or ""))
    if not registers or "sheet_register" in data:
        return data
    return {**data, "sheet_register": model_view(registers)}
