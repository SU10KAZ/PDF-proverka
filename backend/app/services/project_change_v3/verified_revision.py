"""Verified revision of ProjectChange cards: verification verdicts reach the published card (3.30.0).

Off by default (``PROJECT_COMPARISON_V3_APPLY_VERIFICATION``): without the flag nothing here runs and the
result is byte-identical to 3.29.1.  Pure functions: no disk, no model.

A card is a set of separate claims.  Every changed parameter (name, OLD value, NEW value, unit, place) is
one claim and gets its own status; the prose of the card (``change_summary`` / ``old_state`` / ``new_state``)
is a statement that DEPENDS on those claims.

* CONFIRMED  — the claim stays as it is.
* CORRECTED  — the value of THIS parameter on THIS side is replaced by the verifier's reading.  The same
  number on the other side, in another parameter or another device is never touched.  A dependent mention
  is replaced only when it unambiguously belongs to this parameter; otherwise the prose goes to manual
  review.  When the corrected OLD and NEW values are equal, the change is not there: WITHDRAWN.
* CONFLICT / UNREADABLE / PENDING / FAILED / NOT_VERIFIED — the value is not edited and is not published
  as a confirmed change; the limitation is visible on the card.

Confirmed claims of a mixed card are kept: the card becomes PARTIALLY_VERIFIED and its prose is rebuilt
deterministically from the confirmed parameters only, so no unverified value is asserted in the text.
The original card is never lost: it is returned separately, and every edit is in ``history``.
"""
from __future__ import annotations

import copy
import hashlib
import json
import os
import re
from typing import Any

REVISION_SCHEMA = "projectchange_v3_verified_revision/1"
APPLY_VERIFICATION_ENV = "PROJECT_COMPARISON_V3_APPLY_VERIFICATION"
# Every parameter is read independently (a literal match with Markdown is not a verification), and a
# card without parameters gets one work item for its statement.
VERIFY_ALL_ENV = "PROJECT_COMPARISON_V3_VERIFY_ALL"
STATEMENT_ORDINAL = 0
RENDER_MAX_VALUE_CHARS = 180
RENDER_MAX_PROSE_CHARS = 1100

CONFIRMED_STATES = ("CONFIRMED", "CORRECTED")
LIMITED_STATES = ("CONFLICT", "UNREADABLE", "PENDING", "FAILED", "NOT_VERIFIED")
# States in which the card may stay in the channel of engineering changes.
PUBLISHABLE_STATES = ("VERIFIED", "VERIFIED_WITH_CORRECTIONS", "PARTIALLY_VERIFIED")
ALL_STATES = (*PUBLISHABLE_STATES, "WITHDRAWN", "REVIEW")

SIDE_TEXT_FIELDS = {"OLD": ("old_state",), "NEW": ("new_state",)}
BOTH_SIDES_FIELDS = ("change_summary",)
PROSE_FIELDS = ("change_summary", "old_state", "new_state")
VALUE_KEY = {"OLD": "old_value", "NEW": "new_value"}
LIMITATION_RU = {
    "CONFLICT": "источники противоречат друг другу",
    "UNREADABLE": "значение надёжно не читается",
    "PENDING": "проверка не завершена",
    "FAILED": "проверка не завершена (сбой вызова)",
    "NOT_VERIFIED": "независимая проверка не выполнялась",
}


def apply_enabled() -> bool:
    from . import mixed
    return os.environ.get(APPLY_VERIFICATION_ENV, "1" if mixed.enabled() else "0").strip() == "1"


def verify_all_enabled() -> bool:
    from . import mixed
    return os.environ.get(VERIFY_ALL_ENV, "1" if mixed.enabled() else "0").strip() == "1"


def _norm(value: Any) -> str:
    """Canonical value for comparison: whitespace, decimal comma/point, multiplication sign."""
    text = re.sub(r"\s+", " ", str(value if value is not None else "")).strip().casefold()
    return text.replace(",", ".").replace("×", "x").replace("х", "x")


def _literal_pattern(value: str) -> re.Pattern[str] | None:
    """The value as a separate token (never a part of a longer number or designation)."""
    core = str(value or "").strip()
    if not core:
        return None
    escaped = "".join("[.,]" if ch in ".," else r"\s+" if ch.isspace() else re.escape(ch)
                      for ch in re.sub(r"\s+", " ", core))
    # «ВА-250», «ЩР-1»: a number glued to letters by a hyphen is a part of a designation, not the value.
    return re.compile(rf"(?<![0-9A-Za-zА-Яа-яЁё.,])(?<![A-Za-zА-Яа-яЁё]-){escaped}(?![0-9A-Za-zА-Яа-яЁё]|[.,][0-9])",
                      re.IGNORECASE)


def _count(text: str, value: str) -> int:
    pattern = _literal_pattern(value)
    return len(pattern.findall(text or "")) if pattern else 0


def _is_prose_value(value: str) -> bool:
    """A verbal value (no digit): a literal replacement in prose is unreliable."""
    return not any(ch.isdigit() for ch in str(value or ""))


def _other_owners(card: dict[str, Any], ordinal: int, side: str, stale: str,
                  field_sides: tuple[str, ...]) -> list[str]:
    """Who else in this card legitimately carries the same value on the sides the field speaks about."""
    owners = []
    for index, parameter in enumerate(card.get("changed_parameters") or [], start=1):
        for other_side in field_sides:
            if index == ordinal and other_side == side:
                continue
            if _norm(parameter.get(VALUE_KEY[other_side])) == _norm(stale):
                owners.append(f"P{index}.{other_side}")
    return owners


def _apply_corrected_side(card: dict[str, Any], ordinal: int, side: str, stale: str, verified: str,
                          work: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    history, dependents = [], []
    parameter = card["changed_parameters"][ordinal - 1]
    parameter[VALUE_KEY[side]] = verified
    history.append({"field": f"changed_parameters[{ordinal}].{VALUE_KEY[side]}", "side": side, "before": stale,
                    "after": verified, "reason": "CORRECTED", "work_item_id": work["work_item_id"]})
    targets = ([(name, (side,)) for name in SIDE_TEXT_FIELDS[side]]
               + [(name, ("OLD", "NEW")) for name in BOTH_SIDES_FIELDS])
    for name, field_sides in targets:
        text = str(card.get(name) or "")
        row = {"field": name, "parameter_ordinal": ordinal, "side": side, "stale_value": stale,
               "verified_value": verified}
        occurrences = _count(text, stale)
        if occurrences == 0:
            # No number/designation in the field — nothing to edit.  A verbal value may have been retold
            # in other words: this cannot be checked literally, so the prose goes to manual review.
            row["status"] = "UNCHECKED_PROSE" if _is_prose_value(stale) and text else "NO_MENTION"
        else:
            owners = _other_owners(card, ordinal, side, stale, field_sides)
            if occurrences == 1 and not owners:
                card[name] = _literal_pattern(stale).sub(lambda _m: str(verified), text, count=1)
                history.append({"field": name, "side": side, "before": text, "after": card[name],
                                "reason": "DEPENDENT_STATEMENT_OF_CORRECTED_PARAMETER",
                                "work_item_id": work["work_item_id"]})
                row["status"] = "REPLACED"
            else:
                row.update({"status": "AMBIGUOUS", "occurrences": occurrences, "same_value_also_belongs_to": owners})
        dependents.append(row)
    return history, dependents


def _value_text(value: Any, unit: Any) -> str:
    text = str(value or "").strip() or "—"
    unit = str(unit or "").strip()
    return f"{text} {unit}" if unit and text != "—" and unit.casefold() not in text.casefold() else text


def _short_text(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    cut = text[: max(1, limit - 1)]
    space = cut.rfind(" ")
    if space >= limit // 2:
        cut = cut[:space]
    return cut.rstrip(" ,;:-") + "…"


def _join_bounded(prefix: str, items: list[str], limit: int) -> str:
    if not items:
        return f"{prefix}." if prefix else ""
    taken = [items[0]]
    length = len(prefix) + len(items[0]) + 1
    for item in items[1:]:
        candidate = length + 2 + len(item)
        if candidate > limit:
            break
        taken.append(item)
        length = candidate
    omitted = len(items) - len(taken)
    joined = "; ".join(taken)
    if omitted > 0:
        joined += f"; и ещё {omitted} подтвержд. парам. (см. таблицу параметров)"
    return f"{prefix}{joined}."


def _render_confirmed(card: dict[str, Any], confirmed: list[int]) -> dict[str, str]:
    """Prose built 1-to-1 from confirmed parameters (deterministic, bounded)."""
    compact_places = len(confirmed) > 3
    rows = []
    for ordinal in confirmed:
        p = card["changed_parameters"][ordinal - 1]
        place = str(p.get("location") or "").strip()
        name = str(p.get("name") or f"параметр {ordinal}").strip()
        label = name if (not place or (compact_places and len(place) > 40)) else f"{name} ({place})"
        old_txt = _short_text(_value_text(p.get("old_value"), p.get("unit")), RENDER_MAX_VALUE_CHARS)
        new_txt = _short_text(_value_text(p.get("new_value"), p.get("unit")), RENDER_MAX_VALUE_CHARS)
        rows.append((label, old_txt, new_txt))
    return {
        "change_summary": _join_bounded(
            "Подтверждено проверкой по источникам: ",
            [f"{label}: {old} → {new}" for label, old, new in rows],
            RENDER_MAX_PROSE_CHARS,
        ),
        "old_state": _join_bounded("", [f"{label}: {old}" for label, old, _new in rows], RENDER_MAX_PROSE_CHARS),
        "new_state": _join_bounded("", [f"{label}: {new}" for label, _old, new in rows], RENDER_MAX_PROSE_CHARS),
    }


def original_sha256(card: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(card, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()


def build_verified_revision(card: dict[str, Any], work_items: list[dict[str, Any]],
                            holds: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """A new revision of one card from its verification work items.  The input card is not modified.

    ``holds`` — blocking findings of the claim guards for this card (claim_guards.py): a card that would
    be published goes to the engineer instead, with the concrete reason of every finding.  A hold with
    ``scope`` PARAMETER doubts one parameter: it is published as not confirmed, the rest of the card stays.
    """
    revised = copy.deepcopy(card)
    revised.pop("verification_revision", None)
    parameters = revised.get("changed_parameters") or []
    by_ordinal = {int(w["parameter_ordinal"]): w for w in work_items}
    history: list[dict[str, Any]] = []
    dependents: list[dict[str, Any]] = []
    limitations: list[str] = []
    manual_review: list[dict[str, Any]] = []
    statuses: list[dict[str, Any]] = []

    for ordinal, parameter in enumerate(parameters, start=1):
        work = by_ordinal.get(ordinal)
        name = str(parameter.get("name") or f"параметр {ordinal}")
        if work is None:
            statuses.append({"parameter_ordinal": ordinal, "name": name, "verification": "NOT_VERIFIED"})
            limitations.append(f"«{name}»: {LIMITATION_RU['NOT_VERIFIED']}.")
            continue
        verdict = str(work.get("status") or "PENDING")
        result = work.get("result") or {}
        row = {"parameter_ordinal": ordinal, "name": name, "verification": verdict,
               "work_item_id": work["work_item_id"]}
        if verdict == "CORRECTED":
            row["original_values"] = {k: parameter.get(k) for k in ("old_value", "new_value", "unit")}
            row["corrected_sides"] = []
            for side in ("OLD", "NEW"):
                stale, verified = str(parameter.get(VALUE_KEY[side]) or ""), str(result.get(VALUE_KEY[side]) or "")
                # An empty reading of a side sets nothing: the value of that side is left alone.
                if verified and _norm(verified) != _norm(stale):
                    h, d = _apply_corrected_side(revised, ordinal, side, stale, verified, work)
                    history += h
                    dependents += d
                    row["corrected_sides"].append(side)
            new_unit = str(result.get("unit") or "")
            if new_unit and _norm(new_unit) != _norm(parameter.get("unit")):
                history.append({"field": f"changed_parameters[{ordinal}].unit", "before": parameter.get("unit"),
                                "after": new_unit, "reason": "CORRECTED", "work_item_id": work["work_item_id"]})
                parameter["unit"] = new_unit
                row["unit_corrected"] = True
            if not row["corrected_sides"] and not row.get("unit_corrected"):
                row["verification"] = "CONFIRMED"      # the verifier read the same values
            elif _norm(parameter.get("old_value")) == _norm(parameter.get("new_value")):
                row["verification"] = "WITHDRAWN"
                limitations.append(
                    f"«{name}»: проверка не подтвердила изменение — на обеих сторонах "
                    f"{_value_text(parameter.get('new_value'), parameter.get('unit'))}"
                    + (f" ({str(result.get('explanation')).rstrip('. ')})" if result.get("explanation") else "") + ".")
        elif verdict in ("CONFLICT", "UNREADABLE"):
            row["verifier_reading"] = {k: result.get(k) for k in ("old_value", "new_value", "unit")}
            limitations.append(f"«{name}»: {LIMITATION_RU[verdict]}"
                               + (f" — {str(result.get('explanation')).rstrip('. ')}" if result.get("explanation") else "")
                               + ".")
        elif verdict != "CONFIRMED":            # PENDING / FAILED / anything unknown is not a confirmation
            row["verification"] = verdict if verdict in LIMITED_STATES else "PENDING"
            limitations.append(f"«{name}»: {LIMITATION_RU[row['verification']]}.")
        statuses.append(row)

    parameter_holds: dict[int, list[dict[str, Any]]] = {}
    for hold in holds or []:
        if hold.get("scope") == "PARAMETER":
            parameter_holds.setdefault(int(hold["parameter_ordinal"]), []).append(hold)
    for row in statuses:
        own = parameter_holds.get(row["parameter_ordinal"])
        if not own:
            continue
        row["held_by_guard"] = [hold.get("finding_id") for hold in own]
        if row["verification"] in CONFIRMED_STATES:
            # The contract of the consumers has a closed list of statuses; «источники противоречат» is what
            # the guard found.  The verdict of the verifier itself is kept next to it.
            row["verifier_verdict"], row["verification"] = row["verification"], "CONFLICT"
        limitations += [f"«{row['name']}»: {hold.get('message_ru') or hold.get('check')}" for hold in own]

    verdicts = [s["verification"] for s in statuses]
    confirmed = [s["parameter_ordinal"] for s in statuses if s["verification"] in CONFIRMED_STATES]
    withdrawn = [s["parameter_ordinal"] for s in statuses if s["verification"] == "WITHDRAWN"]
    limited = [s["parameter_ordinal"] for s in statuses if s["verification"] in LIMITED_STATES]
    stale_prose = [d for d in dependents if d["status"] in ("AMBIGUOUS", "UNCHECKED_PROSE")
                   and d["parameter_ordinal"] in confirmed]
    prose = "CORRECTED_IN_PLACE" if any(h["reason"] == "DEPENDENT_STATEMENT_OF_CORRECTED_PARAMETER" for h in history) else "ORIGINAL"
    statement = None

    if not parameters:
        # A card without parameters: the claim is the statement itself (one work item, ordinal 0).
        work = by_ordinal.get(STATEMENT_ORDINAL)
        verdict = str((work or {}).get("status") or "NOT_VERIFIED")
        result = (work or {}).get("result") or {}
        statement = {"verification": verdict if verdict in (*CONFIRMED_STATES, *LIMITED_STATES) else "PENDING",
                     **({"work_item_id": work["work_item_id"]} if work else {})}
        if verdict == "CONFIRMED":
            state = "VERIFIED"
        elif verdict == "CORRECTED":
            statement["verifier_reading"] = {k: result.get(k) for k in ("old_value", "new_value")}
            same = bool(result.get("old_value")) and _norm(result.get("old_value")) == _norm(result.get("new_value"))
            statement["verification"] = "WITHDRAWN" if same else "CORRECTED"
            state = "WITHDRAWN" if same else "REVIEW"
            limitations.append(
                ("Проверка не подтвердила изменение: на обеих сторонах — " if same else
                 "Проверка прочитала источники иначе: было — ") + str(result.get("old_value") or "—")
                + ("" if same else f"; стало — {result.get('new_value') or '—'}")
                + (f" ({str(result.get('explanation')).rstrip('. ')})" if result.get("explanation") else "") + ".")
            if not same:
                manual_review.append({"reason": "STATEMENT_CORRECTED_BY_VERIFIER", "fields": list(PROSE_FIELDS)})
        else:
            state = "REVIEW"
            limitations.append(f"Утверждение карточки: {LIMITATION_RU[statement['verification']]}"
                               + (f" — {str(result.get('explanation')).rstrip('. ')}" if result.get("explanation") else "")
                               + ".")
    elif confirmed and not limited and not withdrawn and not stale_prose:
        state = "VERIFIED_WITH_CORRECTIONS" if "CORRECTED" in verdicts else "VERIFIED"
    elif confirmed:
        # Confirmed claims are kept; the text may assert only them.
        state = "PARTIALLY_VERIFIED"
        for row in stale_prose:
            manual_review.append({"reason": row["status"], "field": row["field"],
                                  "parameter_ordinal": row["parameter_ordinal"],
                                  "stale_value": row["stale_value"], "verified_value": row["verified_value"]})
        if limited or withdrawn:
            manual_review.append({"reason": "CARD_HAS_UNCONFIRMED_PARAMETERS", "fields": list(PROSE_FIELDS),
                                  "parameter_ordinals": [*limited, *withdrawn]})
        rendered = _render_confirmed(revised, confirmed)
        for field, text in rendered.items():
            before = str(revised.get(field) or "")
            if before != text:
                history.append({"field": field, "before": before, "after": text,
                                "reason": "PROSE_REBUILT_FROM_CONFIRMED_PARAMETERS"})
                revised[field] = text
        prose = "REBUILT_FROM_CONFIRMED_PARAMETERS"
        limitations.append("Текст карточки собран только из подтверждённых параметров; исходная формулировка "
                           "сохранена в истории и требует ручной проверки.")
    elif withdrawn and not limited:
        state = "WITHDRAWN"
    else:
        state = "REVIEW"

    held = list(holds or [])
    whole = [row for row in held if row.get("scope") != "PARAMETER"]
    if whole:
        limitations += [str(row.get("message_ru") or row.get("check")) for row in whole]
        if state in PUBLISHABLE_STATES:
            state = "REVIEW"
    revised["verification_revision"] = {
        **({"held_by_guards": [{"finding_id": row.get("finding_id"), "check": row.get("check"),
                                "parameter_ordinal": row.get("parameter_ordinal"),
                                **({"scope": row["scope"]} if row.get("scope") else {})} for row in held]} if held else {}),
        "schema": REVISION_SCHEMA, "revision": 2 if history else 1, "publication_state": state,
        "parameter_status": statuses, **({"statement_status": statement} if statement is not None else {}),
        "confirmed_parameter_ordinals": confirmed, "withdrawn_parameter_ordinals": withdrawn,
        "limited_parameter_ordinals": limited,
        "dependent_statements": dependents, "prose": prose, "manual_review": manual_review,
        "visible_limitations": limitations, "history": history, "original_sha256": original_sha256(card),
    }
    if parameter_holds and state in PUBLISHABLE_STATES and check_application(revised, card):
        # A confirmed parameter repeats the doubted value inside its own: the card cannot be published in part.
        revised["verification_revision"]["publication_state"] = "REVIEW"
        limitations.append("Сомнительное значение повторяется в подтверждённых параметрах, поэтому карточка "
                           "задержана целиком.")
    return revised


def apply_verified_revisions(projectchanges: list[dict[str, Any]], quality: dict[str, Any],
                             holds_by_card: dict[str, list[dict[str, Any]]] | None = None,
                             ) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Revisions of every card and the untouched originals (by projectchange_id)."""
    by_change: dict[str, list[dict[str, Any]]] = {}
    for work in quality.get("verification_work_items") or []:
        by_change.setdefault(str(work.get("projectchange_id") or ""), []).append(work)
    originals = {str(card.get("projectchange_id") or ""): copy.deepcopy(card) for card in projectchanges}
    revised = [build_verified_revision(card, by_change.get(str(card.get("projectchange_id") or ""), []),
                                       (holds_by_card or {}).get(str(card.get("projectchange_id") or "")))
               for card in projectchanges]
    return revised, originals


def sync_quality_claims(quality: dict[str, Any], revised: list[dict[str, Any]]) -> dict[str, Any]:
    """Claim statuses of the quality ledger follow the revisions instead of staying initial."""
    states = {str(c.get("projectchange_id")): c["verification_revision"] for c in revised}
    for claim in quality.get("claims") or []:
        revision = states.get(str(claim.get("projectchange_id")))
        if revision:
            claim["verification_status"] = revision["publication_state"]
            by_ordinal = {s["parameter_ordinal"]: s["verification"] for s in revision["parameter_status"]}
            for parameter in claim.get("parameters") or []:
                parameter["verification_status"] = by_ordinal.get(parameter.get("parameter_ordinal"), "NOT_VERIFIED")
    return quality


def application_summary(revised: list[dict[str, Any]]) -> dict[str, Any]:
    """Counts for the result and the run state: nothing is hidden behind one «complete»."""
    states = {state: 0 for state in ALL_STATES}
    parameters = {name: 0 for name in (*CONFIRMED_STATES, "WITHDRAWN", *LIMITED_STATES)}
    manual, confirmed_outside = 0, 0
    for card in revised:
        revision = card["verification_revision"]
        states[revision["publication_state"]] += 1
        for row in revision["parameter_status"]:
            parameters[row["verification"]] = parameters.get(row["verification"], 0) + 1
        manual += bool(revision["manual_review"])
        if revision["publication_state"] not in PUBLISHABLE_STATES:
            confirmed_outside += len(revision["confirmed_parameter_ordinals"])
    held_parameters = sum(1 for card in revised for row in card["verification_revision"]["parameter_status"]
                          if row.get("held_by_guard"))
    return {"schema": REVISION_SCHEMA, "cards": len(revised), "publication_states": states,
            "cards_held_by_guards": sum(
                1 for card in revised if card["verification_revision"].get("held_by_guards")
                and (card["verification_revision"]["publication_state"] not in PUBLISHABLE_STATES
                     or any(not row.get("scope") for row in card["verification_revision"]["held_by_guards"]))),
            **({"parameters_held_by_guards": held_parameters} if held_parameters else {}),
            "parameters": parameters, "cards_with_text_for_manual_review": manual,
            "cards_not_publishable": states["REVIEW"] + states["WITHDRAWN"],
            "confirmed_parameters_in_not_publishable_cards": confirmed_outside}


def check_application(revised_card: dict[str, Any], original: dict[str, Any]) -> list[str]:
    """Contract of the application; returns violations (empty = fulfilled).

    The check is about the parameter and its dependent statements, never «zero occurrences of the stale
    value in the whole text»: the stale value may legitimately stay on the other side, in another
    parameter, in evidence quotes and in the history.
    """
    problems: list[str] = []
    revision = revised_card.get("verification_revision") or {}
    if revision.get("original_sha256") != original_sha256(original):
        problems.append("исходная карточка не соответствует сохранённой контрольной сумме")
    parameters = revised_card.get("changed_parameters") or []
    state = revision.get("publication_state")
    for entry in revision.get("history") or []:
        if entry.get("reason") != "CORRECTED" or "side" not in entry:
            continue
        ordinal = int(re.search(r"\[(\d+)\]", entry["field"]).group(1))
        side = entry["side"]
        if _norm(parameters[ordinal - 1].get(VALUE_KEY[side])) != _norm(entry["after"]):
            problems.append(f"параметр {ordinal} ({side}) не несёт проверенного значения")
        other = "OLD" if side == "NEW" else "NEW"
        touched = any(h.get("side") == other and h["field"] == f"changed_parameters[{ordinal}].{VALUE_KEY[other]}"
                      for h in revision["history"])
        if (parameters[ordinal - 1].get(VALUE_KEY[other])
                != (original.get("changed_parameters") or [])[ordinal - 1].get(VALUE_KEY[other]) and not touched):
            problems.append(f"параметр {ordinal}: сторона {other} изменена без вердикта")
    corrected = {int(re.search(r"\[(\d+)\]", h["field"]).group(1)) for h in revision.get("history") or []
                 if h.get("reason") == "CORRECTED"}
    for index, (after, before) in enumerate(zip(parameters, original.get("changed_parameters") or []), start=1):
        if index not in corrected and after != before:
            problems.append(f"параметр {index} изменён без вердикта CORRECTED")
    for row in revision.get("dependent_statements") or []:
        text = str(revised_card.get(row["field"]) or "")
        if row["status"] == "REPLACED" and revision.get("prose") == "CORRECTED_IN_PLACE":
            if _count(text, row["verified_value"]) < 1:
                problems.append(f"{row['field']}: проверенное значение параметра {row['parameter_ordinal']} не появилось")
        elif row["status"] in ("AMBIGUOUS", "UNCHECKED_PROSE") and state in ("VERIFIED", "VERIFIED_WITH_CORRECTIONS"):
            problems.append(f"{row['field']}: зависимое утверждение не переформулировано, а карточка опубликована как проверенная")
    limited = set(revision.get("limited_parameter_ordinals") or []) | set(revision.get("withdrawn_parameter_ordinals") or [])
    if limited and state in ("VERIFIED", "VERIFIED_WITH_CORRECTIONS"):
        problems.append("параметры без подтверждения опубликованы как проверенные")
    if limited and not revision.get("visible_limitations"):
        problems.append("ограничение проверки не вынесено в видимые оговорки")
    if state == "PARTIALLY_VERIFIED":
        for ordinal in limited:
            p = parameters[ordinal - 1]
            for side, fields in (("OLD", ("old_state", "change_summary")), ("NEW", ("new_state", "change_summary"))):
                value = str(p.get(VALUE_KEY[side]) or "")
                owners = [o for o in revision.get("confirmed_parameter_ordinals") or []
                          if _norm(parameters[o - 1].get("old_value")) == _norm(value)
                          or _norm(parameters[o - 1].get("new_value")) == _norm(value)]
                if value and not _is_prose_value(value) and not owners and any(
                        _count(str(revised_card.get(f) or ""), value) for f in fields):
                    problems.append(f"текст частично подтверждённой карточки утверждает неподтверждённое значение параметра {ordinal}")
    return problems
