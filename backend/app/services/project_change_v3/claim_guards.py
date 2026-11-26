"""Limits of a conclusion: deterministic guards against two recurring false claims (3.30.0,
``PROJECT_COMPARISON_V3_CLAIM_GUARDS=1``; off by default; 0 model calls).

Both claims were measured on real answers (Stories ЭОМ, the A–D Miner series): a model writes

* «a requirement was ADDED», because it stands in the notes of NEW and not in the notes of OLD — while the
  OLD drawing shows the same thing graphically;
* «a consumer was EXCLUDED from the project», because its line is absent on the scheme of ONE board —
  while it may be fed from another board, or the other side of the pair is simply not attached in full.

A guard never edits or removes a card.  A finding names the concrete reason; a BLOCKING finding sends the
card to the engineer (the verified revision becomes REVIEW), a non-blocking one is a visible note.

* ``PRESENT_ON_THE_OTHER_SIDE`` — the «added»/«removed» value is literally found on the side that was
  claimed empty (Markdown, tables or the PDF text layer of the card's own pages).  Blocking.
* ``OTHER_SIDE_GRAPHIC_NOT_READ`` — the claim rests on text of one side, the other side of the card has
  graphic sheets, and the independent verification did not confirm the parameter.  Blocking.
* ``EXCLUSION_BEYOND_THE_SHEET`` — an exclusion is claimed while (a) the designation of the excluded item
  is found on another page of that side, or (b) the contents of that side lists sheets that are not
  attached (or was not read in full): absence on the attached sheets proves no exclusion.  Blocking.
"""
from __future__ import annotations

import os
import re
from typing import Any

CLAIM_GUARDS_ENV = "PROJECT_COMPARISON_V3_CLAIM_GUARDS"
GUARDS_VERSION = "projectchange_v3_claim_guards/1"
ABSENT = re.compile(
    r"не\s+(?:указ|предусм|показ|зада|обознач|примен|выполн|нормир|был|бы[лт]и|существ|приведен|определ)"
    r"|отсутств|^\s*(?:нет|—|-|–)?\s*$", re.I)
EXCLUSION = re.compile(r"исключ[её]н|исключен|исключа|удал[её]н|удален|демонтир|отмен[её]н|отменен|упраздн"
                       r"|больше\s+не\s+предусм|из\s+проекта", re.I)
TOKEN = re.compile(r"[0-9A-Za-zА-Яа-яЁё]+(?:[.\-/][0-9A-Za-zА-Яа-яЁё]+)*")
_LOOKALIKES = str.maketrans("ABCEHKMOPTXYaceopxyk", "АВСЕНКМОРТХУасеорхук")
CONFIRMED = ("CONFIRMED", "CORRECTED")


def enabled() -> bool:
    return os.environ.get(CLAIM_GUARDS_ENV, "0").strip() == "1"


def _norm(text: Any) -> str:
    return str(text or "").translate(_LOOKALIKES).casefold().replace(",", ".").replace("ё", "е")


def value_tokens(text: Any) -> dict[str, str]:
    """Designation-like tokens of a value (a letter and a digit together, at least three characters):
    comparison key → the token as it is written."""
    out: dict[str, str] = {}
    for token in TOKEN.findall(str(text or "")):
        squashed = re.sub(r"[^0-9a-zа-я]", "", _norm(token))
        if len(squashed) >= 3 and any(c.isdigit() for c in squashed) and any(c.isalpha() for c in squashed):
            out.setdefault(squashed, token)
    return out


def _page_tokens(record: dict[str, Any]) -> set[str]:
    parts = []
    for block in record.get("blocks") or []:
        parts.append(str(block.get("structured_md") or ""))
        parts.extend(str(t) for t in block.get("tables") or [])
    layer = record.get("pdf_text_layer_block")
    if layer:
        parts.extend(line.partition("|")[2] for line in str(layer.get("structured_md") or "").splitlines())
    return set(value_tokens(" ".join(parts)))


def _absence_claims(change: dict[str, Any]):
    """(parameter ordinal, side claimed empty, the value present on the other side, wording)."""
    for ordinal, p in enumerate(change.get("changed_parameters") or [], start=1):
        old, new = str(p.get("old_value") or ""), str(p.get("new_value") or "")
        name = str(p.get("name") or "")
        if new.strip() and ABSENT.search(old) and not ABSENT.fullmatch(new.strip() or "x"):
            yield ordinal, "OLD", new, f"{name}: {old or '(пусто)'} → {new}"
        elif old.strip() and ABSENT.search(new) and not ABSENT.fullmatch(old.strip() or "x"):
            yield ordinal, "NEW", old, f"{name}: {old} → {new or '(пусто)'}"


def _evidence(change: dict[str, Any], side: str) -> list[dict[str, Any]]:
    return [e for e in change.get("evidence_items") or [] if str(e.get("side")) == side]


def _card_pages(change: dict[str, Any], side: str) -> list[int]:
    pages = {int(p) for p in change.get(side.lower() + "_pages") or []}
    pages |= {int(e.get("physical_page") or 0) for e in _evidence(change, side)}
    return sorted(p for p in pages if p)


def findings(*, projectchanges: list[dict[str, Any]], page_records: dict[tuple[str, int], dict[str, Any]],
             verdicts: dict[tuple[str, int], str] | None = None,
             registers: dict[str, dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """Guard findings of every card.  ``verdicts``: (projectchange_id, parameter ordinal) → verification verdict."""
    verdicts = verdicts or {}
    tokens = {key: _page_tokens(record) for key, record in page_records.items()}
    out: list[dict[str, Any]] = []
    for change in projectchanges:
        cid = str(change.get("projectchange_id") or "")
        for ordinal, empty_side, value, wording in _absence_claims(change):
            present_side = "NEW" if empty_side == "OLD" else "OLD"
            verdict = verdicts.get((cid, ordinal))
            wanted = value_tokens(value)
            hit = next(((page, sorted(wanted[key] for key in set(wanted) & tokens.get((empty_side, page), set())))
                        for page in _card_pages(change, empty_side)
                        if set(wanted) & tokens.get((empty_side, page), set())), None)
            verb = "появление" if empty_side == "OLD" else "исключение"
            if hit:
                page, found = hit
                out.append({"check": "PRESENT_ON_THE_OTHER_SIDE", "projectchange_id": cid, "parameter_ordinal": ordinal,
                            "blocking": True, "claim": wording[:300],
                            "source": [{"side": empty_side, "physical_page": page, "tokens": found}],
                            "message_ru": f"Заявлено {verb} «{value}», но на {empty_side}{page} то же обозначение есть "
                                          f"({', '.join(found)}). Проверьте сторону {empty_side}."})
                continue
            text_only = bool(_evidence(change, present_side)) and all(
                e.get("block_type") in ("TEXT", "TABLE") for e in _evidence(change, present_side))
            graphic_pages = [page for page in _card_pages(change, empty_side)
                             if any(b.get("modality") == "GRAPHIC" for b in
                                    (page_records.get((empty_side, page)) or {}).get("blocks") or [])]
            if text_only and graphic_pages and verdict not in CONFIRMED:
                out.append({"check": "OTHER_SIDE_GRAPHIC_NOT_READ", "projectchange_id": cid, "parameter_ordinal": ordinal,
                            "blocking": True, "claim": wording[:300],
                            "source": [{"side": empty_side, "physical_page": page} for page in graphic_pages],
                            "message_ru": f"{verb.capitalize()} «{value}» заявлено по тексту {present_side}; на графике "
                                          f"{empty_side} (стр. {', '.join(map(str, graphic_pages))}) то же могло быть "
                                          "показано обозначением, а проверка по источникам параметр не подтвердила."})
        text = " ".join(str(change.get(k) or "") for k in ("change_summary", "new_state", "engineering_subject"))
        if EXCLUSION.search(text):
            # Excluded from NEW: the designation may live on another NEW page, or NEW may be incomplete.
            names = value_tokens(" ".join([str(change.get("engineering_subject") or ""),
                                           *[str(p.get(k) or "") for p in change.get("changed_parameters") or []
                                             for k in ("name", "location", "old_value")]]))
            own = set(_card_pages(change, "NEW"))
            elsewhere = sorted({(page, names[key]) for (side, page), have in tokens.items()
                                if side == "NEW" and page not in own for key in set(names) & have
                                if sum(1 for (s2, _p), h in tokens.items() if s2 == "NEW" and key in h) <= 3})
            register = (registers or {}).get("NEW")
            not_attached = [s["sheet_no"] for s in (register or {}).get("sheets") or [] if s["status"] == "LISTED_NOT_ATTACHED"]
            if elsewhere:
                page, token = elsewhere[0]
                out.append({"check": "EXCLUSION_BEYOND_THE_SHEET", "projectchange_id": cid, "parameter_ordinal": None,
                            "blocking": True, "claim": text[:300],
                            "source": [{"side": "NEW", "physical_page": p, "tokens": [t]} for p, t in elsewhere[:5]],
                            "message_ru": f"Заявлено исключение, но обозначение «{token}» найдено на NEW{page}: "
                                          "вывод об исключении из проекта не доказан, возможен перенос."})
            elif register is not None and (not register.get("complete") or not_attached):
                reason = ("содержание NEW прочитано не полностью" if not register.get("complete") else
                          f"в NEW не приложено листов содержания: {len(not_attached)}")
                out.append({"check": "EXCLUSION_BEYOND_THE_SHEET", "projectchange_id": cid, "parameter_ordinal": None,
                            "blocking": True, "claim": text[:300], "source": [],
                            "message_ru": f"Заявлено исключение, но {reason}. Отсутствие на приложенных листах "
                                          "не доказывает исключения из проекта."})
    for index, finding in enumerate(out, start=1):
        finding["finding_id"] = f"CG-{index:03d}"
        finding["version"] = GUARDS_VERSION
    return out


def verdict_map(quality: dict[str, Any]) -> dict[tuple[str, int], str]:
    return {(str(w.get("projectchange_id")), int(w.get("parameter_ordinal") or 0)): str(w.get("status"))
            for w in quality.get("verification_work_items") or []}


def merge_into_source_checks(source_checks: dict[str, Any] | None, rows: list[dict[str, Any]], *,
                             pair_id: str, run_id: str) -> dict[str, Any]:
    """Guard findings next to the other deterministic source checks of the run (one artifact, one count)."""
    result = dict(source_checks or {"pair_id": pair_id, "run_id": run_id, "schema": "projectchange_v3_source_checks/1",
                                    "enabled": {}, "findings": [], "summary": {"findings_total": 0, "by_check": {}},
                                    "note": "Детерминированные сигналы для проверки человеком; карточки не меняются и не удаляются."})
    result["enabled"] = {**result.get("enabled", {}), "claim_guards": True}
    result["findings"] = [*result.get("findings", []), *rows]
    counts = dict(result["summary"].get("by_check") or {})
    for row in rows:
        counts[row["check"]] = counts.get(row["check"], 0) + 1
    result["summary"] = {**result["summary"], "findings_total": len(result["findings"]), "by_check": counts,
                         "claim_guard_blocking": sum(1 for row in rows if row.get("blocking"))}
    return result


def blocking_by_card(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        if row.get("blocking"):
            out.setdefault(str(row["projectchange_id"]), []).append(row)
    return out
