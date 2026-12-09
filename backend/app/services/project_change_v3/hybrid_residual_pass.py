"""Residual reconciliation and completeness sweep of the hybrid method.

Every group of the graphic pass gets one call, hints or not: the model accounts for each open hint
(``dispositions``) and walks the drawings of the group (``SWEEP_PAGES``), listing every compared item
with the card that covers it (``coverage``). An item listed by the graphic pass only as a member of
an «OLD list / NEW list» — never paired — is caught here instead of being lost. Hints whose pages
lie outside every graphic group are grouped by page (union-find) and only reconciled.
Every hint and every coverage item is checked by code (``check_answer``).
Used by the engine in mode «V2 — гибридный» (hybrid_search.py) and by the experiment stand.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
from pathlib import Path
from typing import Any

from . import hybrid_graphic_pass as hgp, text_stream as ts, transport
from .contracts import DETAIL, EVIDENCE_REF_V31, HINT_V31, N, PAIR_ID, S, STRINGS, obj
from .provider import build_codex_payload

VERSION = "projectchange_v3_hybrid_residual_pass/2"
PROMPT = (Path(__file__).parent / "prompts" / "hybrid" / "RESIDUAL_PASS_PROMPT.txt").read_text(encoding="utf-8")
PROMPT_SHA256 = hashlib.sha256(PROMPT.encode("utf-8")).hexdigest()
DISPOSITIONS = ["MERGED_INTO_CHANGE", "COVERED_BY_EXISTING", "ADDED_ONLY", "REMOVED_ONLY", "UNRESOLVED"]
COVERAGE_STATUS = ["IN_EXISTING_CARD", "UNCHANGED", "IN_NEW_CARD", "IN_NEW_HINT", "ONLY_OLD", "ONLY_NEW"]

CHANGE = obj(
    projectchange_id=S, engineering_subject=S, scope=S, locations=STRINGS, change_summary=S,
    old_state=S, new_state=S, changed_parameters={"type": "array", "items": DETAIL},
    evidence_items={"type": "array", "items": EVIDENCE_REF_V31}, confidence=N, why_one_event=S,
)
DISPOSITION = obj(hint_id=S, disposition={"type": "string", "enum": DISPOSITIONS}, result_ids=STRINGS,
                  explanation=S)
COVERAGE_ITEM = obj(side={"type": "string", "enum": ["OLD", "NEW"]},
                    physical_page={"type": "integer", "minimum": 1}, item=S,
                    status={"type": "string", "enum": COVERAGE_STATUS}, covered_by=STRINGS)
SCHEMA = obj(pair=PAIR_ID, group=S, projectchanges={"type": "array", "items": CHANGE},
             unresolved_hints={"type": "array", "items": HINT_V31},
             dispositions={"type": "array", "items": DISPOSITION},
             coverage={"type": "array", "items": COVERAGE_ITEM}, coverage_notes=STRINGS)


def hint_pages(h: dict[str, Any]) -> set[tuple[str, int]]:
    """Pages a hint rests on: its evidence; declared pages only when it cites none.

    Declared pages are wide («листы 9, 18, 21» from a table of contents) and would glue every
    hint into one cluster; the cited blocks are where the open question actually is.
    """
    cited = {(e["side"], e["physical_page"]) for e in h.get("evidence_items") or []}
    return cited or ({("OLD", p) for p in h.get("old_pages") or []} | {("NEW", p) for p in h.get("new_pages") or []})


def card_pages(c: dict[str, Any]) -> set[tuple[str, int]]:
    return {(e["side"], e["physical_page"]) for e in c.get("evidence_items") or []}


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
    sweep: list[tuple[str, int]] = field(default_factory=list)

    @property
    def name(self) -> str:
        return f"R{self.index:03d}"

    @property
    def pages(self) -> list[tuple[str, int]]:
        return sorted(set(self.sweep).union(*(hint_pages(h) for h in self.hints)))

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
                "EXISTING_CHANGES": self.changes,
                "SWEEP_PAGES": [{"side": s, "physical_page": p} for s, p in self.sweep],
                "TEXT_SOURCES": "\n\n".join(text_blocks), "DRAWINGS": drawings}
        return data, images


def measure(group: Group, source: Path, selection: str) -> dict[str, Any]:
    data, images = group.payload(source)
    payload, paths, _ = build_codex_payload(PROMPT, data, images)
    return transport.measure_request(payload, paths, SCHEMA, selection=selection, stage="Miner")


def plan(pair_id: str, hints: list[dict[str, Any]], changes: list[dict[str, Any]],
         graphic_groups: list[dict[str, Any]]) -> list[Group]:
    """A sweep group per graphic group (with the hints on its pages); other hints by page cluster."""
    result, used = [], set()

    def related(keys):
        return [c for c in changes if card_pages(c) & keys]

    for gg in graphic_groups:
        keys = {("OLD", a) for a in gg["old"]} | {("NEW", b) for b in gg["new"]}
        own = [h for h in hints if h["hint_id"] not in used and hint_pages(h) & keys]
        used |= {h["hint_id"] for h in own}
        pages = keys.union(*(hint_pages(h) for h in own))
        result.append(Group(pair_id, len(result) + 1, own, related(pages), sorted(keys)))
    for cluster in clusters([h for h in hints if h["hint_id"] not in used]):
        pages = set().union(*(hint_pages(h) for h in cluster))
        result.append(Group(pair_id, len(result) + 1, cluster, related(pages)))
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
    hint_ids = {h["hint_id"] for h in answer["unresolved_hints"]}
    old_ids = {c["projectchange_id"] for c in group.changes}
    for d in answer["dispositions"]:
        pool = new_ids if d["disposition"] == "MERGED_INTO_CHANGE" else old_ids
        if d["disposition"] in ("MERGED_INTO_CHANGE", "COVERED_BY_EXISTING") and not (set(d["result_ids"]) & pool):
            errors.append(f"{d['hint_id']}: {d['disposition']} без существующей карточки {d['result_ids']}")
    sweep = set(group.sweep)
    if sweep and not answer["coverage"]:
        errors.append("проверка полноты не выполнена: coverage пуст")
    pools = {"IN_EXISTING_CARD": old_ids, "IN_NEW_CARD": new_ids, "IN_NEW_HINT": hint_ids}
    for item in answer["coverage"]:
        if (item["side"], item["physical_page"]) not in sweep:
            errors.append(f"полнота: {item['side']} p{item['physical_page']} «{item['item']}» вне SWEEP_PAGES")
        pool = pools.get(item["status"])
        if pool is not None and not (set(item["covered_by"]) & pool):
            errors.append(f"полнота: «{item['item']}» {item['status']} без существующего id {item['covered_by']}")
    blocks = {(side, page, b["block_id"]) for side, page in group.pages
              for b in hgp.load_record(source, side, page)["blocks"]}
    for c in [*answer["projectchanges"], *answer["unresolved_hints"]]:
        for e in c["evidence_items"]:
            if (e["side"], e["physical_page"], e["block_id"]) not in blocks:
                errors.append(f"{c.get('projectchange_id') or c.get('hint_id')}: "
                              f"{e['side']} p{e['physical_page']} {e['block_id']} не из группы")
    return errors
