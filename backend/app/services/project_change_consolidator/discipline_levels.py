"""Three report lists and reversible, parameter-level engineer decisions.

The automatic preview is immutable. A separate file belongs to exactly one
verified comparison and set of automatic decisions. Reading never creates it.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from backend.app.services.common.atomic_json import load_modify_save
from backend.app.services.stage_comparison.paths import pair_dir

from . import discipline_review
from .discipline_report import _repeat_key, profile_names

logger = logging.getLogger(__name__)
SHEETS = {"KEEP": "Основной отчёт", "CHECK": "Требует проверки", "EXCLUDE": "Исключённые"}
LABELS = {"KEEP": "Оставить", "CHECK": "Проверить", "EXCLUDE": "Исключено"}
READ_ERROR = "Не удалось прочитать решения инженера. Все параметры направлены на проверку"
STALE = "Отчёт изменился. Обновите список и проверьте решение ещё раз"


class Conflict(Exception):
    """A stale request or a change that cannot be made on this report."""


def _path(view: dict, binding: str) -> Path:
    return pair_dir(view["session_id"], view["pair_id"]) / "project_change_discipline_returns" / (binding + ".json")


def _eligible(view: dict) -> set:
    return {(c["id"], r["ordinal"]) for c in view["discipline_preview"]["cards"]
            for r in c["parameters"] if r["action"] in ("CHECK", "EXCLUDE")}


def _state(view: dict, binding: str, log: dict) -> dict:
    if (not isinstance(log, dict) or log.get("binding") != binding
            or not isinstance(log.get("events"), list)):
        raise ValueError("Invalid discipline return log")
    active = {}
    eligible = _eligible(view)
    for event in log["events"]:
        if (not isinstance(event, dict) or type(event.get("ordinal")) is not int
                or type(event.get("restored")) is not bool
                or any(not isinstance(event.get(k), str) or not event[k] for k in ("card_id", "author", "at"))):
            raise ValueError("Invalid discipline decision")
        key = event["card_id"], event["ordinal"]
        if key not in eligible or event["restored"] == (key in active):
            raise ValueError("Unexpected discipline return")
        if event["restored"]:
            active[key] = event
        else:
            del active[key]
    return {"binding": binding, "revision": len(log["events"]), "active": list(active.values()), "warning": ""}


def read(view: dict) -> dict:
    preview = view["discipline_preview"]
    warning = discipline_review.UNAVAILABLE_NOTE
    if preview.get("claude_review") != "unavailable":
        binding = discipline_review._binding(view, preview)
        try:
            try:
                raw = _path(view, binding).read_text(encoding="utf-8")
            except FileNotFoundError:
                return _state(view, binding, {"binding": binding, "events": []})
            return _state(view, binding, json.loads(raw))
        except (OSError, ValueError, RecursionError):
            logger.exception("Cannot read discipline returns for %s", binding)
            warning = READ_ERROR
    return {"binding": None, "revision": 0, "active": [], "warning": warning}


def change(view: dict, *, binding: str, revision: int, card_id: str, ordinal: int,
           restored: bool, author: str) -> dict:
    """Only return an eligible row to KEEP or undo that return. Never hide a KEEP."""
    state = view["discipline_returns"]
    if state["warning"] or binding != state["binding"]:
        raise Conflict(state["warning"] or STALE)
    key = card_id, ordinal
    if key not in _eligible(view):
        raise ValueError("Параметр отсутствует или уже включён в основной отчёт по правилам")

    def mutate(log):
        current = _state(view, binding, log)
        if current["revision"] != revision or restored == any(
                (e["card_id"], e["ordinal"]) == key for e in current["active"]):
            raise Conflict(STALE)
        log["events"].append({"card_id": card_id, "ordinal": ordinal, "restored": restored,
                              "author": author, "at": datetime.now(timezone.utc).isoformat()})
        return log

    try:
        updated = load_modify_save(_path(view, binding), mutate, default={"binding": binding, "events": []})
    except (ValueError, RecursionError) as exc:
        raise Conflict(READ_ERROR) from exc
    return _state(view, binding, updated)


def _source(documents: list, refs: list) -> str:
    lines = []
    for ref in refs:
        doc = documents[ref["doc"]]
        pages = ", ".join(str(local) for _, local in ref["pages"])
        lines.append(f"{doc['code']} [{doc['version']}] · {pages}")
    return "\n".join(lines)


def rows(view: dict) -> list[dict]:
    """One row per parameter (or the unparameterized card), shared by UI and exports."""
    from .report_xlsx import it_id

    preview = view["discipline_preview"]
    documents = preview["documents"]
    state = view.get("discipline_returns") or {}
    restored = {(e["card_id"], e["ordinal"]) for e in state.get("active", [])}
    units = discipline_review._units(view, preview)
    # A restored repeat must not leave an identical area/light change hidden.
    repeats = {_repeat_key(p, r["location"]) for c, p, r in units if (c["id"], r["ordinal"]) in restored}
    repeats.discard(None)
    labels = {c["id"]: it_id(i) for i, c in enumerate(view["consolidated"])}
    partial = {c["id"] for c, _, r in units
               if r["action"] != "KEEP" and (c["id"], r["ordinal"]) not in restored}
    result = []
    for card, param, row in units:
        cid, n = card["id"], row["ordinal"]
        returned = (cid, n) in restored
        original = action = row["action"]
        note = row["note"]
        if state.get("warning"):
            action, note = "CHECK", state["warning"]
        elif returned:
            action = "KEEP"
            note = f"Возвращено инженером из списка «{SHEETS[original]}». {note}"
        elif original == "EXCLUDE" and repeats and _repeat_key(param, row["location"]) in repeats:
            action, note = "CHECK", f"{discipline_review.REPEAT_NOTE}. {note}"
        # A shared title may describe a parameter left out of the main report.
        title = "Часть параметров в других списках" if cid in partial and action == "KEEP" else card.get("title")
        result.append({
            "card_id": cid, "id": labels[cid], "ordinal": n, "n": str(n) if n else "",
            "title": title, "name": param.get("name"),
            "before": param.get("old") if n else card.get("old_state"),
            "after": param.get("new") if n else card.get("new_state"), "unit": param.get("unit"),
            "location": row["location"], "profiles": profile_names(row["profiles"]),
            "old": _source(documents["OLD"], row["refs"]["OLD"]),
            "new": _source(documents["NEW"], row["refs"]["NEW"]),
            "topics": profile_names(row["topics"]) if row["topics"] else "",
            "action": action, "source_action": original, "restored": returned, "note": note,
        })
    # Preserve IT order in the main report and exclusions. Keep identical
    # questions together within a discipline in the review list.
    return sorted(result, key=lambda r: (1, r["profiles"], r["note"].casefold())
                  if r["action"] == "CHECK" else (0 if r["action"] == "KEEP" else 2,))


def presentation(view: dict) -> dict:
    state = view["discipline_returns"]
    return {"binding": state["binding"], "revision": state["revision"], "warning": state["warning"],
            "review": view["discipline_preview"].get("claude_review", "rules"), "rows": rows(view)}
