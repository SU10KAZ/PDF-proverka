"""Residual reconciliation of the hybrid method: hints the text and graphic passes left open.

Hints sharing a page are one cluster (union-find on pages); a cluster is one call with the full
sources of its pages (text-stream blocks and drawings). The model pairs «only in OLD» with «only
in NEW» parts that are one replacement event, and must account for every hint exactly once
(``check_answer``). Research stage: run by the experiment stand, not wired into the engine yet.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
from pathlib import Path
from typing import Any

from . import hybrid_graphic_pass as hgp, text_stream as ts, transport
from .contracts import DETAIL, EVIDENCE_REF_V31, N, PAIR_ID, S, STRINGS, obj
from .provider import build_codex_payload

VERSION = "projectchange_v3_hybrid_residual_pass/1"
PROMPT = (Path(__file__).parent / "prompts" / "hybrid" / "RESIDUAL_PASS_PROMPT.txt").read_text(encoding="utf-8")
PROMPT_SHA256 = hashlib.sha256(PROMPT.encode("utf-8")).hexdigest()
DISPOSITIONS = ["MERGED_INTO_CHANGE", "COVERED_BY_EXISTING", "ADDED_ONLY", "REMOVED_ONLY", "UNRESOLVED"]

CHANGE = obj(
    projectchange_id=S, engineering_subject=S, scope=S, locations=STRINGS, change_summary=S,
    old_state=S, new_state=S, changed_parameters={"type": "array", "items": DETAIL},
    evidence_items={"type": "array", "items": EVIDENCE_REF_V31}, confidence=N, why_one_event=S,
)
DISPOSITION = obj(hint_id=S, disposition={"type": "string", "enum": DISPOSITIONS}, result_ids=STRINGS,
                  explanation=S)
SCHEMA = obj(pair=PAIR_ID, group=S, projectchanges={"type": "array", "items": CHANGE},
             dispositions={"type": "array", "items": DISPOSITION}, coverage_notes=STRINGS)


def hint_pages(h: dict[str, Any]) -> set[tuple[str, int]]:
    """Pages a hint rests on: its evidence; declared pages only when it cites none.

    Declared pages are wide («листы 9, 18, 21» from a table of contents) and would glue every
    hint into one cluster; the cited blocks are where the open question actually is.
    """
    cited = {(e["side"], e["physical_page"]) for e in h.get("evidence_items") or []}
    return cited or ({("OLD", p) for p in h.get("old_pages") or []} | {("NEW", p) for p in h.get("new_pages") or []})


def clusters(hints: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    parent = list(range(len(hints)))

    def find(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    owner: dict[tuple[str, int], int] = {}
    for i, h in enumerate(hints):
        for key in hint_pages(h):
            if key in owner:
                parent[find(i)] = find(owner[key])
            else:
                owner[key] = i
    groups: dict[int, list[dict[str, Any]]] = {}
    for i, h in enumerate(hints):
        groups.setdefault(find(i), []).append(h)
    return list(groups.values())


@dataclass
class Group:
    pair_id: str
    index: int
    hints: list[dict[str, Any]]
    changes: list[dict[str, Any]]

    @property
    def name(self) -> str:
        return f"R{self.index:03d}"

    @property
    def pages(self) -> list[tuple[str, int]]:
        return sorted(set().union(*(hint_pages(h) for h in self.hints)))

    def payload(self, source: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        text_blocks, drawings, images = [], [], []
        for side, page in self.pages:
            record = hgp.load_record(source, side, page)
            stream = ts.page_stream(record)
            text_blocks.append("\n\n".join([stream.render_header(), *(u.render() for u in stream.units
                                                                     if u.kind != ts.KIND_GRAPHIC)]))
            if hgp.has_graphic(record):
                view, imgs = hgp.page_view(record, source)
                drawings.append(view)
                images.extend(imgs)
        data = {"pair": self.pair_id, "group": self.name, "RESIDUAL_HINTS": self.hints,
                "EXISTING_CHANGES": self.changes, "TEXT_SOURCES": "\n\n".join(text_blocks),
                "DRAWINGS": drawings}
        return data, images


def measure(group: Group, source: Path, selection: str) -> dict[str, Any]:
    data, images = group.payload(source)
    payload, paths, _ = build_codex_payload(PROMPT, data, images)
    return transport.measure_request(payload, paths, SCHEMA, selection=selection, stage="Miner")


def plan(pair_id: str, hints: list[dict[str, Any]], changes: list[dict[str, Any]]) -> list[Group]:
    """One group per page cluster; existing changes go to the groups whose pages they touch."""
    result = []
    for i, cluster in enumerate(clusters(hints), 1):
        keys = set().union(*(hint_pages(h) for h in cluster))
        related = [c for c in changes if {(e["side"], e["physical_page"]) for e in c["evidence_items"]} & keys]
        result.append(Group(pair_id, i, cluster, related))
    return result


def check_answer(answer: dict[str, Any], group: Group, source: Path) -> list[str]:
    errors = []
    expected = [h["hint_id"] for h in group.hints]
    got = [d["hint_id"] for d in answer["dispositions"]]
    missing, extra = set(expected) - set(got), set(got) - set(expected)
    dup = {x for x in got if got.count(x) > 1}
    if missing:
        errors.append(f"подсказки без решения: {sorted(missing)}")
    if extra:
        errors.append(f"решения о неизвестных подсказках: {sorted(extra)}")
    if dup:
        errors.append(f"подсказки с двумя решениями: {sorted(dup)}")
    new_ids = {c["projectchange_id"] for c in answer["projectchanges"]}
    old_ids = {c["projectchange_id"] for c in group.changes}
    for d in answer["dispositions"]:
        pool = new_ids if d["disposition"] == "MERGED_INTO_CHANGE" else old_ids
        if d["disposition"] in ("MERGED_INTO_CHANGE", "COVERED_BY_EXISTING") and not (set(d["result_ids"]) & pool):
            errors.append(f"{d['hint_id']}: {d['disposition']} без существующей карточки {d['result_ids']}")
    blocks = {(side, page, b["block_id"]) for side, page in group.pages
              for b in hgp.load_record(source, side, page)["blocks"]}
    for c in answer["projectchanges"]:
        for e in c["evidence_items"]:
            if (e["side"], e["physical_page"], e["block_id"]) not in blocks:
                errors.append(f"{c['projectchange_id']}: {e['side']} p{e['physical_page']} {e['block_id']} не из группы")
    return errors
