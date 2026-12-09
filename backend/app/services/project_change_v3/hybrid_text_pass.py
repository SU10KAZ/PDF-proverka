"""Text pass of the hybrid method: one call per OLD×NEW text-stream portion pair.

One call gives two things: page correspondences of the pair (the map for the graphic pass)
and change cards in the compact Miner format (evidence = side + physical_page + block_id).
Used by the engine in mode «V2 — гибридный» (hybrid_search.py) and by the experiment stand.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
from pathlib import Path
from typing import Any

from . import text_stream as ts
from .contracts import (DETAIL, EVIDENCE_REF_V31, HINT_V31, N, PAGES, PAIR_ID, S, STRINGS, obj)

VERSION = "projectchange_v3_hybrid_text_pass/2"
PROMPT_PATH = Path(__file__).parent / "prompts" / "hybrid" / "TEXT_PASS_PROMPT.txt"
PROMPT = PROMPT_PATH.read_text(encoding="utf-8")
PROMPT_SHA256 = hashlib.sha256(PROMPT.encode("utf-8")).hexdigest()

PAGE_LINK = obj(old_pages=PAGES, new_pages=PAGES,
                relation={"type": "string", "enum": ["SAME_SHEET", "PART_OF", "RELATED"]}, reason=S)
TEXT_CHANGE = obj(
    projectchange_id=S, engineering_subject=S, scope=S, locations=STRINGS, change_summary=S,
    old_state=S, new_state=S, changed_parameters={"type": "array", "items": DETAIL},
    evidence_items={"type": "array", "items": EVIDENCE_REF_V31}, confidence=N, why_one_event=S,
    needs_image_confirmation={"type": "boolean"},
)
SCHEMA = obj(
    pair=PAIR_ID, portion_pair=S,
    page_links={"type": "array", "items": PAGE_LINK},
    projectchanges={"type": "array", "items": TEXT_CHANGE},
    unresolved_hints={"type": "array", "items": HINT_V31},
    coverage_notes=STRINGS,
)


@dataclass
class Job:
    pair_id: str
    old: ts.Portion
    new: ts.Portion
    old_total: int
    new_total: int

    @property
    def portion_pair(self) -> str:
        return f"O{self.old.index}N{self.new.index}"

    def data(self) -> dict[str, Any]:
        # The OLD portion goes first: requests sharing it share the longest possible prefix,
        # so the provider can serve the repeated OLD text from its prompt cache.
        return {
            "old_portion": {"index": self.old.index, "of": self.old_total, "pages": self.old.page_numbers,
                            "text": self.old.render()},
            "new_portion": {"index": self.new.index, "of": self.new_total, "pages": self.new.page_numbers,
                            "text": self.new.render()},
            "pair": self.pair_id, "portion_pair": self.portion_pair,
        }


def jobs(pair_id: str, old: list[ts.PageStream], new: list[ts.PageStream], budget_tokens: int) -> list[Job]:
    """All OLD×NEW portion pairs: no routing, nothing can be missed by a router."""
    po, pn = ts.make_portions(old, budget_tokens), ts.make_portions(new, budget_tokens)
    return [Job(pair_id, a, b, len(po), len(pn)) for a in po for b in pn]


def check_answer(answer: dict[str, Any], job: Job) -> list[str]:
    """Deterministic checks the schema cannot express: cited blocks and pages exist in the pair."""
    blocks = {(u.side, u.page, u.block_id) for portion in (job.old, job.new)
              for page in portion.pages for u in page.units}
    old_pages, new_pages = set(job.old.page_numbers), set(job.new.page_numbers)
    errors = []
    for link in answer.get("page_links") or []:
        if not set(link["old_pages"]) <= old_pages or not set(link["new_pages"]) <= new_pages:
            errors.append(f"связь вне порций: OLD {link['old_pages']} NEW {link['new_pages']}")
    for card in [*(answer.get("projectchanges") or []), *(answer.get("unresolved_hints") or [])]:
        for ev in card.get("evidence_items") or []:
            if (ev["side"], ev["physical_page"], ev["block_id"]) not in blocks:
                errors.append(f"{card.get('projectchange_id') or card.get('hint_id')}: блока "
                              f"{ev['side']} p{ev['physical_page']} {ev['block_id']} нет в порциях")
    return errors
