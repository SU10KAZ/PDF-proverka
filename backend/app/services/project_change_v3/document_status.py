"""Recover explicit changes of document status from paired contents tables."""
from __future__ import annotations

import hashlib
import os
import re
from collections import defaultdict

from .toc_register import toc_page_groups

#: The same check for Claude Code profiles (standard and hybrid mode); off by default.
CLAUDE_ENV = "PROJECT_COMPARISON_V3_CLAUDE_CONTENTS_STATUS"


def claude_enabled(profile=None) -> bool:
    from .claude_pack import applicable
    from .comparison_mode import HYBRID, STANDARD

    return os.environ.get(CLAUDE_ENV, "0").strip() == "1" and applicable(profile, (STANDARD, HYBRID))


def norm(value):
    return " ".join(value.casefold().split())


def rows(pages, side, markdown):
    result = defaultdict(list)
    for group in toc_page_groups(markdown):
        for number in group:
            page = pages.get((side, number), {})
            for block in page.get("blocks", []):
                if block.get("modality") != "TABLE":
                    continue
                active = False
                for line in (block.get("structured_md") or "").splitlines():
                    if not line.strip().startswith("|"):
                        active = False
                        continue
                    cells = [cell.strip() for cell in line.strip()[1:].removesuffix("|").split("|")]
                    if len(cells) != 3:
                        active = False
                        continue
                    if list(map(norm, cells)) == ["обозначение", "наименование", "примечание"]:
                        active = True
                        continue
                    code, title, status = cells
                    if not active or not re.search(r"[а-яa-z]", title, re.I):
                        continue
                    result[norm(title)].append((code, title, status, dict(
                        side=side, source_pdf=page["source_pdf"], physical_page=number,
                        block_id=block["block_id"], block_type="TABLE", bbox=block["bbox"],
                        crop_ref="", relevant_fragment=line.strip(), evidence_role=f"Содержание тома {side}")))
    return result


def recover(pages, old_md, new_md, changes):
    old, new = rows(pages, "OLD", old_md), rows(pages, "NEW", new_md)
    recovered = []
    for key, entries in new.items():
        if len(entries) != 1 or len(old.get(key, [])) != 1:
            continue
        code, title, status, after = entries[0]
        prior_code, _, previous, before = old[key][0]
        if norm(code) != norm(prior_code) or previous or not re.fullmatch(
                r"аннул\.?|аннулирован(?:а|о|ы)?", norm(status)):
            continue
        cid = "PC-DOC-" + hashlib.sha256(key.encode()).hexdigest()[:16]
        if any(c["projectchange_id"] == cid or already_reported(c, key) for c in changes):
            continue
        location = "Содержание тома" + (f", позиция {code}" if code else "")
        recovered.append(dict(
            projectchange_id=cid, engineering_subject=title, scope="LOCAL", locations=[location],
            change_summary=f"В содержании тома у позиции «{title}» появилась отметка «{status}».",
            old_state="Позиция указана без отметки об аннулировании.",
            new_state=f"В графе «Примечание» указано «{status}».",
            changed_parameters=[dict(name="Статус документа в содержании тома",
                                     old_value="Без отметки об аннулировании", new_value=status,
                                     unit="", location=location)],
            old_pages=[before["physical_page"]], new_pages=[after["physical_page"]],
            evidence_items=[before, after], modalities=["TABLE"], confidence=1.0,
            why_one_event="Совпадают наименование и обозначение позиции. Инженерные последствия не установлены.",
            dedupe_lineage=[cid], dedupe_reason="Уникальная строка содержания на обеих стадиях."))
    return recovered


def already_reported(card, key):
    text = norm(" ".join(card.get(k) or "" for k in ("engineering_subject", "change_summary", "new_state")))
    params = card.get("changed_parameters") or []
    if "аннул" not in text and not any("аннул" in norm(p.get("new_value") or "") for p in params):
        return False
    return key in text or any(
        e.get("side") == "NEW" and key in norm(e.get("relevant_fragment") or "")
        for e in card.get("evidence_items") or [])
