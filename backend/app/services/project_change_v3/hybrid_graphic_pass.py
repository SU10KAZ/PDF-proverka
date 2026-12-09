"""Graphic pass of the hybrid method: drawings of linked pages, without the text already compared.

Groups come from the page map of the text pass: a NEW page with graphics goes once, together with
every OLD page with graphics linked to it (SAME_SHEET / PART_OF; RELATED only when the NEW page
has no closer link). Neighbouring NEW pages are packed into one call while the request fits.
The model sees full pages, crops of graphic blocks and legibility tiles; the PDF text layer and
the text blocks are not sent (the text pass compared them). Text-pass findings of the group pages
go along: not to be repeated, and those resting on a drawing description are confirmed here.
Used by the engine in mode «V2 — гибридный» (hybrid_search.py) and by the experiment stand.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from pathlib import Path
from typing import Any

from . import transport
from .contracts import DETAIL, EVIDENCE_REF_V31, HINT_V31, N, PAIR_ID, S, STRINGS, obj
from .provider import build_codex_payload

VERSION = "projectchange_v3_hybrid_graphic_pass/2"
PROMPT = (Path(__file__).parent / "prompts" / "hybrid" / "GRAPHIC_PASS_PROMPT.txt").read_text(encoding="utf-8")
PROMPT_SHA256 = hashlib.sha256(PROMPT.encode("utf-8")).hexdigest()
CLOSE = ("SAME_SHEET", "PART_OF")

GRAPHIC_CHANGE = obj(
    projectchange_id=S, engineering_subject=S, scope=S, locations=STRINGS, change_summary=S,
    old_state=S, new_state=S, changed_parameters={"type": "array", "items": DETAIL},
    evidence_items={"type": "array", "items": EVIDENCE_REF_V31}, confidence=N, why_one_event=S,
)
CONFIRMATION = obj(
    finding_id=S,
    verdict={"type": "string", "enum": ["CONFIRMED", "CORRECTED", "REJECTED", "UNREADABLE", "NOT_IN_GROUP"]},
    explanation=S,
    evidence_items={"type": "array", "items": EVIDENCE_REF_V31},
)
SCHEMA = obj(
    pair=PAIR_ID, group=S,
    projectchanges={"type": "array", "items": GRAPHIC_CHANGE},
    unresolved_hints={"type": "array", "items": HINT_V31},
    confirmations={"type": "array", "items": CONFIRMATION},
    coverage_notes=STRINGS,
)


def load_record(source: Path, side: str, page: int) -> dict[str, Any]:
    return json.loads((source / side.lower() / f"p{page:03d}" / "page.json").read_text(encoding="utf-8"))


def _rebase(ref: str, source: Path) -> str:
    marker = "/project_change_v3/source/"
    return str(source / ref.split(marker, 1)[1]) if marker in ref else ref


def has_graphic(record: dict[str, Any]) -> bool:
    return any(b.get("modality") == "GRAPHIC" for b in record.get("blocks") or [])


def graphic_links(links: list[dict[str, Any]], graphic: set[tuple[str, int]]) -> dict[int, set[int]]:
    """NEW page with graphics -> OLD pages with graphics to compare it with."""
    close: dict[int, set[int]] = {}
    related: dict[int, set[int]] = {}
    for link in links:
        target = close if link["relation"] in CLOSE else related
        for b in link["new_pages"]:
            if ("NEW", b) not in graphic:
                continue
            olds = {a for a in link["old_pages"] if ("OLD", a) in graphic}
            if olds:
                target.setdefault(b, set()).update(olds)
    return {b: close.get(b) or related[b] for b in sorted(set(close) | set(related))}


def page_view(record: dict[str, Any], source: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Graphic blocks of a page and its images (full page, crops, tiles); no text layer, no text blocks."""
    side, page_no = record["side"], int(record["physical_page"])
    stamp = " / ".join(" ".join((b.get("structured_md") or "").split())
                       for b in record["blocks"] if b.get("source_block_type") == "stamp")
    blocks, images = [], []
    for b in record["blocks"]:
        if b.get("modality") != "GRAPHIC":
            continue
        blocks.append({"block_id": b["block_id"], "bbox": b["bbox"],
                       "description": b.get("existing_description") or b.get("structured_md") or ""})
        if b.get("graphic_crop_ref"):
            images.append({"path": _rebase(b["graphic_crop_ref"], source), "label": {
                "side": side, "physical_page": page_no, "kind": "GRAPHIC_CROP", "block_id": b["block_id"],
                "bbox": b["bbox"]}})
    images.append({"path": _rebase(record["full_page_ref"], source), "label": {
        "side": side, "physical_page": page_no, "kind": "FULL_PAGE_CONTEXT", "block_id": "", "bbox": [0, 0, 1, 1]}})
    for t in record.get("legible_tiles") or []:
        images.append({"path": _rebase(t["ref"], source), "label": {
            "side": side, "physical_page": page_no, "kind": "LEGIBLE_TILE", "block_id": t["block_id"],
            "bbox": t["bbox"], "grid": t["grid"], "px_per_pt": t["px_per_pt"]}})
    return {"side": side, "physical_page": page_no, "stamp": stamp, "graphic_blocks": blocks}, images


@dataclass
class Group:
    pair_id: str
    index: int
    new_pages: list[int]
    old_pages: list[int]
    findings: list[dict[str, Any]] = field(default_factory=list)

    @property
    def name(self) -> str:
        return f"G{self.index:03d}"

    def payload(self, source: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        pages, images = [], []
        for side, numbers in (("OLD", self.old_pages), ("NEW", self.new_pages)):
            for n in numbers:
                view, imgs = page_view(load_record(source, side, n), source)
                pages.append(view)
                images.extend(imgs)
        data = {"pair": self.pair_id, "group": self.name, "pages": pages, "TEXT_PASS_FINDINGS": self.findings}
        return data, images


def text_findings(answers: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = []
    for a in answers:
        for c in a["projectchanges"]:
            rows.append({"finding_id": c["projectchange_id"], "kind": "PROJECTCHANGE",
                         "engineering_subject": c["engineering_subject"], "summary": c["change_summary"],
                         "needs_image_confirmation": c["needs_image_confirmation"],
                         "pages": sorted({(e["side"], e["physical_page"]) for e in c["evidence_items"]})})
        for h in a["unresolved_hints"]:
            rows.append({"finding_id": h["hint_id"], "kind": h["kind"],
                         "engineering_subject": h["engineering_subject"], "summary": h["suspected_change"],
                         "missing": h["missing_proof_or_conflict"], "needs_image_confirmation": True,
                         "pages": sorted({("OLD", p) for p in h["old_pages"]} | {("NEW", p) for p in h["new_pages"]})})
    return rows


def measure(group: Group, source: Path, selection: str) -> dict[str, Any]:
    data, images = group.payload(source)
    payload, paths, _ = build_codex_payload(PROMPT, data, images)
    return transport.measure_request(payload, paths, SCHEMA, selection=selection, stage="Miner")


def plan_groups(pair_id: str, source: Path, links: list[dict[str, Any]], findings: list[dict[str, Any]],
                selection: str = "claude", token_cap: int = 300_000) -> list[Group]:
    """Pack NEW pages (with their OLD partners) while the request fits the provider and the cap."""
    graphic = {(side, int(p.name[1:])) for side in ("OLD", "NEW")
               for p in (source / side.lower()).glob("p*") if has_graphic(load_record(source, side, int(p.name[1:])))}
    olds_of = graphic_links(links, graphic)
    groups: list[Group] = []

    def make(news, olds):
        keys = {("NEW", b) for b in news} | {("OLD", a) for a in olds}
        rows = [f for f in findings if {tuple(k) for k in f["pages"]} & keys]
        return Group(pair_id, len(groups) + 1, sorted(news), sorted(olds), rows)

    news, olds = [], set()
    for b in olds_of:
        trial = make([*news, b], olds | olds_of[b])
        m = measure(trial, source, selection)
        if news and (not m["fits"] or m["estimated_input_tokens"] > token_cap):
            groups.append(make(news, olds))
            news, olds = [], set()
        news.append(b)
        olds |= olds_of[b]
    if news:
        groups.append(make(news, olds))
    for g in groups:
        m = measure(g, source, selection)
        if not m["fits"]:
            raise ValueError(f"группа {g.name} не помещается в запрос: {m['errors']}")
    return groups
