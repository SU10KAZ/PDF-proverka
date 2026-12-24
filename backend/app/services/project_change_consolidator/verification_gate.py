"""Verification statuses of V3 cards on their way through the Consolidator (1.2.0).

Data-driven: everything here acts only on cards that carry ``verification_revision`` (V3 3.30.0 with
``PROJECT_COMPARISON_V3_APPLY_VERIFICATION=1``).  A source result without revisions is processed exactly as
by 1.1.0 — same payloads, same prompt, same output.

Rules:
* a card that is not publishable (REVIEW / WITHDRAWN) is never sent to the model and never leaves the
  review channel: CONFLICT, UNREADABLE and an unfinished verification cannot turn into a confirmed
  engineering change by being merged with a confirmed card;
* of a publishable card the model sees every parameter with its status; a merged card may not assert an
  unconfirmed value in its text — neither by a placeholder nor literally (group rollback ``V1``);
* after the merge the statuses are restored deterministically from the member cards, not from the model.
"""
from __future__ import annotations

import copy
from typing import Any

from .contracts import INPUT_SCHEMA, S, sha256_json

PUBLISHABLE_STATES = ("VERIFIED", "VERIFIED_WITH_CORRECTIONS", "PARTIALLY_VERIFIED")
STATE_ORDER = ("VERIFIED", "VERIFIED_WITH_CORRECTIONS", "PARTIALLY_VERIFIED", "WITHDRAWN", "REVIEW")
CONFIRMED_PARAMETER = ("CONFIRMED", "CORRECTED")
PARAMETER_STATES = (*CONFIRMED_PARAMETER, "WITHDRAWN", "CONFLICT", "UNREADABLE", "PENDING", "FAILED", "NOT_VERIFIED")
PROSE_FIELDS = ("change_summary", "old_state", "new_state", "why_one_event")
GATE_DECISION = "VERIFICATION_GATE"
FLAG_NOT_CONFIRMED = "VERIFICATION_NOT_CONFIRMED"
FLAG_WITHDRAWN = "WITHDRAWN_BY_VERIFICATION"
FLAG_PARTIAL = "PARTIALLY_VERIFIED"

PROMPT_ADDENDUM = (
    "\n\nПРОВЕРКА ПО ИСТОЧНИКАМ. У карточки может быть поле verification: state — итог независимой "
    "проверки её параметров (VERIFIED, VERIFIED_WITH_CORRECTIONS, PARTIALLY_VERIFIED); "
    "unconfirmed_parameters — параметры, которые проверка не подтвердила. У параметра поле verification: "
    "CONFIRMED или CORRECTED — значение подтверждено либо исправлено проверкой; любое другое значение "
    "(CONFLICT, UNREADABLE, PENDING, FAILED, NOT_VERIFIED, WITHDRAWN) — параметр не подтверждён. "
    "Неподтверждённый параметр включай в parameters как обычно, но в change_summary, old_state, new_state, "
    "why_one_event и local_note не ссылайся на него плейсхолдером, не пиши его значения и не делай по нему "
    "выводов. Если у любой карточки группы есть unconfirmed_parameters, claim_status объединённой карточки — "
    "PARTIALLY_SUPPORTED_BY_MEMBERS."
)


def revision(card: dict[str, Any]) -> dict[str, Any] | None:
    value = card.get("verification_revision")
    return value if isinstance(value, dict) and value.get("publication_state") else None


def has_revisions(cards: Any) -> bool:
    return any(revision(card) for card in cards)


def publishable(card: dict[str, Any]) -> bool:
    """A card without a revision is outside the gate (the source run did not apply verification)."""
    rev = revision(card)
    return rev is None or rev["publication_state"] in PUBLISHABLE_STATES


def parameter_statuses(card: dict[str, Any]) -> dict[int, str]:
    rev = revision(card) or {}
    return {int(row["parameter_ordinal"]): str(row["verification"]) for row in rev.get("parameter_status") or []}



def unconfirmed_parameters(card: dict[str, Any], *, with_values: bool) -> list[dict[str, Any]]:
    rows = []
    statuses = parameter_statuses(card)
    for ordinal, parameter in enumerate(card.get("changed_parameters") or [], start=1):
        status = statuses.get(ordinal, "NOT_VERIFIED")
        if status in CONFIRMED_PARAMETER:
            continue
        row = {"name": str(parameter.get("name") or ""), "status": status}
        if with_values:
            row.update({"parameter_ordinal": ordinal, "old_value": parameter.get("old_value"),
                        "new_value": parameter.get("new_value"), "unit": parameter.get("unit"),
                        "location": parameter.get("location")})
        rows.append(row)
    return rows


def card_verification(card: dict[str, Any], card_id: str = "") -> dict[str, Any] | None:
    """What stays with the card in the consolidated result (values of unconfirmed parameters included)."""
    rev = revision(card)
    if rev is None:
        return None
    return {
        "state": rev["publication_state"],
        "parameter_status": {f"p{ordinal}": status for ordinal, status in sorted(parameter_statuses(card).items())},
        **({"statement_status": rev["statement_status"]["verification"]} if rev.get("statement_status") else {}),
        "unconfirmed_parameters": [{**row, **({"card_id": card_id} if card_id else {})}
                                   for row in unconfirmed_parameters(card, with_values=True)],
        "visible_limitations": list(rev.get("visible_limitations") or []),
        "manual_review": copy.deepcopy(rev.get("manual_review") or []),
        "text": rev.get("prose"),
        "corrections": sum(1 for h in rev.get("history") or [] if h.get("reason") == "CORRECTED"),
    }


def worst_state(states: list[str]) -> str:
    return max(states, key=STATE_ORDER.index) if states else "VERIFIED"


def merged_verification(cards: dict[str, Any], members: list[str], parameters: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Verification of a consolidated card, computed from its members (never taken from the model)."""
    member_cards = {cid: cards[cid].card for cid in members}
    if not has_revisions(member_cards.values()):
        return None
    states = {cid: (revision(card) or {}).get("publication_state", "NOT_APPLIED") for cid, card in member_cards.items()}
    known = [state for state in states.values() if state in STATE_ORDER]
    unconfirmed, limitations, manual = [], [], []
    for cid, card in member_cards.items():
        own = card_verification(card, cid)
        if own:
            unconfirmed += own["unconfirmed_parameters"]
            limitations += [f"{cid}: {text}" for text in own["visible_limitations"]]
            manual += [{**row, "card_id": cid} for row in own["manual_review"]]
    state = worst_state(known)
    if unconfirmed and state in ("VERIFIED", "VERIFIED_WITH_CORRECTIONS"):
        state = "PARTIALLY_VERIFIED"
    return {"state": state, "member_states": states,
            "parameter_status": {p["param_key"]: p.get("verification") for p in parameters},
            "unconfirmed_parameters": unconfirmed, "visible_limitations": limitations, "manual_review": manual}


def merged_parameter_status(cards: dict[str, Any], refs: list[str]) -> str | None:
    """Status of a merged parameter: confirmed only when every source parameter is."""
    from .contracts import PARAM_REF_RE

    statuses = []
    for ref in refs:
        match = PARAM_REF_RE.fullmatch(ref)
        card = cards[match.group(1)].card
        if revision(card) is None:
            continue
        statuses.append(parameter_statuses(card).get(int(match.group(2)), "NOT_VERIFIED"))
    if not statuses:
        return None
    bad = [status for status in statuses if status not in CONFIRMED_PARAMETER]
    return bad[0] if bad else ("CORRECTED" if "CORRECTED" in statuses else "CONFIRMED")


def merged_text_problem(card: dict[str, Any], rec: dict[str, Any]) -> str:
    """Why the text of a merged card would assert an unconfirmed value ('' — it does not)."""
    from backend.app.services.project_change_v3.verified_revision import _count, _is_prose_value, _norm

    from .contracts import PLACEHOLDER_RE

    parameters = card.get("changed_parameters") or []
    unconfirmed = {p["param_key"]: p for p in parameters
                   if p.get("verification") is not None and p["verification"] not in CONFIRMED_PARAMETER}
    if not unconfirmed:
        return ""
    raw = [str(rec.get(field) or "") for field in PROSE_FIELDS]
    raw += [str(m.get("local_note") or "") for m in rec.get("manifestations") or []]
    used = {m.group(1) for text in raw for m in PLACEHOLDER_RE.finditer(text)} & set(unconfirmed)
    if used:
        return f"текст ссылается на неподтверждённые параметры {sorted(used)}"
    confirmed_values = {_norm(row.get(key)) for p in parameters if p["param_key"] not in unconfirmed
                        for row in p.get("source_values") or [] for key in ("old_value", "new_value")}
    texts = [str(card.get(field) or "") for field in PROSE_FIELDS]
    texts += [str(m.get("local_note") or "") for m in card.get("manifestations") or []]
    for key, parameter in unconfirmed.items():
        for row in parameter.get("source_values") or []:
            for value in (row.get("old_value"), row.get("new_value")):
                value = str(value or "")
                if (value and not _is_prose_value(value) and _norm(value) not in confirmed_values
                        and any(_count(text, value) for text in texts)):
                    return f"текст содержит неподтверждённое значение параметра {key}"
    return ""


def with_declared_conflict(rec: dict[str, Any], member_cards: list[dict[str, Any]]) -> dict[str, Any]:
    """``PROMPT_ADDENDUM`` asks for PARTIALLY_SUPPORTED_BY_MEMBERS whenever a member has unconfirmed parameters, while
    K3 asks for CONTAINS_UNRESOLVED_CONFLICT whenever a conflict touches a parameter.  A group with both cannot satisfy
    the two rules with one label: 123 merges that followed the addendum were rolled back.  For exactly that case the
    stronger warning is published; the unconfirmed parameters stay visible through ``verification``.  Any other
    mismatch is left for K3.  The model answer itself is not modified."""
    if rec["claim_status"] != "PARTIALLY_SUPPORTED_BY_MEMBERS":
        return rec
    if not any((card.get("verification") or {}).get("unconfirmed_parameters") for card in member_cards):
        return rec
    if not any(c["affected_param_keys"] or c["source"] == "MEMBER_DISAGREEMENT" for c in rec["open_conflicts"]):
        return rec
    return {**rec, "claim_status": "CONTAINS_UNRESOLVED_CONFLICT"}


def gate_flags(card: dict[str, Any]) -> list[str]:
    state = (revision(card) or {}).get("publication_state")
    return [FLAG_WITHDRAWN] if state == "WITHDRAWN" else [FLAG_NOT_CONFIRMED]


def gate_summary(items: list[dict[str, Any]]) -> dict[str, Any] | None:
    rows = [(item, item.get("verification")) for item in items]
    if not any(v for _item, v in rows):
        return None
    states: dict[str, int] = {}
    held, withdrawn, confirmed_held, unconfirmed = 0, 0, 0, 0
    for item, verification in rows:
        if not verification:
            continue
        states[verification["state"]] = states.get(verification["state"], 0) + 1
        unconfirmed += len(verification.get("unconfirmed_parameters") or [])
        if verification["state"] not in PUBLISHABLE_STATES:
            held += 1
            withdrawn += verification["state"] == "WITHDRAWN"
            confirmed_held += sum(1 for status in (verification.get("parameter_status") or {}).values()
                                  if status in CONFIRMED_PARAMETER)
    return {"items_by_state": states, "held_in_review": held, "withdrawn_by_verification": withdrawn,
            "confirmed_parameters_in_held_items": confirmed_held, "unconfirmed_parameters": unconfirmed}


# ---- input contract with verification fields (the base INPUT_SCHEMA constant stays untouched) -------------

def input_schema(with_verification: bool) -> dict[str, Any]:
    if not with_verification:
        return INPUT_SCHEMA
    schema = copy.deepcopy(INPUT_SCHEMA)
    card = schema["properties"]["cards"]["items"]
    card["properties"]["verification"] = {
        "type": "object", "additionalProperties": False, "required": ["state", "unconfirmed_parameters"],
        "properties": {"state": {"enum": list(PUBLISHABLE_STATES)},
                       "unconfirmed_parameters": {"type": "array", "items": {
                           "type": "object", "additionalProperties": False, "required": ["name", "status"],
                           "properties": {"name": S, "status": S}}}}}
    card["properties"]["parameters"]["items"]["properties"]["verification"] = {"enum": list(PARAMETER_STATES)}
    return schema


def payload_has_verification(payload: dict[str, Any]) -> bool:
    return any("verification" in card for card in payload.get("cards") or [])


def input_schema_sha256(with_verification: bool) -> str:
    return sha256_json(input_schema(with_verification))
