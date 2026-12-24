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
* ``CONTENTS_CLAIM_NOT_SUPPORTED`` — a sheet is claimed absent from the volume (measured on a real answer:
  «доказано исчезновение листа из состава тома», read from the first page of a two-page contents) while
  (a) the contents of both sides list a sheet of that title, or (b) the card cites only a part of the
  pages the contents of a side occupies.  Blocking.
"""
from __future__ import annotations

import os
import re
from typing import Any

from .toc_register import topic_stems

CLAIM_GUARDS_ENV = "PROJECT_COMPARISON_V3_CLAIM_GUARDS"
# Off by default: a finding about ONE parameter holds that parameter (and what depends on it), not the card.
PARAMETER_SCOPE_ENV = "PROJECT_COMPARISON_V3_GUARD_HOLD_PARAMETER"
PARAMETER_SCOPE = "PARAMETER"
GUARDS_VERSION = "projectchange_v3_claim_guards/3"
ABSENT = re.compile(
    r"не\s+(?:указ|предусм|показ|зада|обознач|примен|выполн|нормир|был|бы[лт]и|существ|приведен|определ)"
    r"|отсутств|^\s*(?:нет|—|-|–)?\s*$", re.I)
# Wider reading of «this side is empty», used only to hold more next to a finding, never to raise one:
# «нет (там приямок …)», «венткамеры на схеме нет», «0 шт.», «без насоса», «только приямок».
EMPTY_SIDE = re.compile(ABSENT.pattern + r"|(?<![a-zа-яё])(?:нет|без|только)(?![a-zа-яё])|(?<![a-zа-яё])не\s"
                        r"|^\s*0(?![.,]?\d)", re.I)
# A word is matched from its beginning: «дымоудаления» is not «удалён» (measured on real answers, where every
# card about smoke exhaust was taken for a claim of removal).
EXCLUSION = re.compile(r"(?<![a-zа-яё])(?:исключ[её]н|исключен|исключа|удал[её]н|удален|демонтир|демонтаж|отмен[её]н"
                       r"|отменен|упраздн|исчезнов|исчез(?:л|ает)|изъят|больше\s+не\s+предусм|из\s+проекта)", re.I)
SHEET_ABSENCE = re.compile(r"(?<![a-zа-яё])(?:исчезнов|исчез(?:л|ает)|из\s+состава\s+тома|выбыл|не\s+вош[её]л"
                           r"|листа?\s+(?:больше\s+)?нет"
                           r"|(?:нет|отсутству\w*)\s+в\s+(?:перечне|содержании|составе|ведомости))", re.I)
# A sentence that itself says the conclusion is NOT drawn is not a claim («демонтирование не установлено»).
NOT_CLAIMED = re.compile(r"не\s+(?:установлен|доказ|утвержда|означа|подтвержд|следует|явля|свидетельств)"
                         r"|нельзя\s+(?:считать|утверждать|установить|заключить)|без\s+вывода|не\s+вывод", re.I)
SENTENCE = re.compile(r"(?<=[.;!?])\s+")


def asserted(pattern: re.Pattern[str], text: str) -> bool:
    """The pattern occurs in a sentence that does not disclaim the conclusion."""
    return any(pattern.search(sentence) and not NOT_CLAIMED.search(sentence) for sentence in SENTENCE.split(text))
QUOTED = re.compile(r"«([^«»]{8,200})»")
TOKEN = re.compile(r"[0-9A-Za-zА-Яа-яЁё]+(?:[.\-/][0-9A-Za-zА-Яа-яЁё]+)*")
_LOOKALIKES = str.maketrans("ABCEHKMOPTXYaceopxyk", "АВСЕНКМОРТХУасеорхук")
CONFIRMED = ("CONFIRMED", "CORRECTED")


def enabled() -> bool:
    return os.environ.get(CLAIM_GUARDS_ENV, "0").strip() == "1"


def _norm(text: Any) -> str:
    return str(text or "").translate(_LOOKALIKES).casefold().replace(",", ".").replace("ё", "е")


def parameter_scope_enabled() -> bool:
    return os.environ.get(PARAMETER_SCOPE_ENV, "0").strip() == "1"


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
        if asserted(EXCLUSION, text):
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
                why = "; ".join(str(r) for r in register.get("incomplete_reasons") or [])
                reason = ("содержание NEW прочитано не полностью" + (f" ({why})" if why else "")
                          if not register.get("complete") else
                          f"в NEW не приложено листов содержания: {len(not_attached)}")
                out.append({"check": "EXCLUSION_BEYOND_THE_SHEET", "projectchange_id": cid, "parameter_ordinal": None,
                            "blocking": True, "claim": text[:300], "source": [],
                            "message_ru": f"Заявлено исключение, но {reason}. Отсутствие на приложенных листах "
                                          "не доказывает исключения из проекта."})
        if registers and asserted(SHEET_ABSENCE, _card_text(change)):
            out.extend(_contents_findings(change, registers))
    for index, finding in enumerate(out, start=1):
        finding["finding_id"] = f"CG-{index:03d}"
        finding["version"] = GUARDS_VERSION
    return out


def _card_text(change: dict[str, Any]) -> str:
    parts = [str(change.get(k) or "") for k in ("engineering_subject", "change_summary", "old_state", "new_state")]
    parts += [str(p.get(k) or "") for p in change.get("changed_parameters") or [] for k in ("name", "old_value", "new_value")]
    return " ".join(parts)


def _listed(title: str, register: dict[str, Any]) -> dict[str, Any] | None:
    """A sheet of the register whose title is on the same topic (at least two topic words, all of them)."""
    stems = topic_stems(title)
    if len(stems) < 2:
        return None
    for sheet in register.get("sheets") or []:
        if stems <= topic_stems(str(sheet.get("title") or "")):
            return sheet
    return None


def _sheet_ru(side: str, sheet: dict[str, Any]) -> str:
    where = f"стр. {sheet['pdf_page']}" if sheet.get("pdf_page") else "в содержании есть, не приложен"
    return f"{side} лист {sheet['sheet_no']} «{sheet.get('title')}» ({where})"


def _contents_findings(change: dict[str, Any], registers: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    cid, text = str(change.get("projectchange_id") or ""), _card_text(change)
    out: list[dict[str, Any]] = []
    for title in dict.fromkeys(QUOTED.findall(text)):
        found = {side: _listed(title, reg) for side, reg in registers.items()}
        if all(found.get(side) for side in ("OLD", "NEW")):
            out.append({"check": "CONTENTS_CLAIM_NOT_SUPPORTED", "projectchange_id": cid, "parameter_ordinal": None,
                        "blocking": True, "claim": text[:300],
                        "source": [{"side": side, "sheet_no": found[side]["sheet_no"], "title": found[side].get("title"),
                                    "status": found[side].get("status")} for side in ("OLD", "NEW")],
                        "message_ru": f"Заявлено отсутствие листа «{title}», но лист этой темы есть в содержании обеих "
                                      f"сторон: {_sheet_ru('OLD', found['OLD'])}; {_sheet_ru('NEW', found['NEW'])}."})
            break
    # The side claimed empty: only its contents has to be cited in full.
    empty = {side for _ordinal, side, _value, _wording in _absence_claims(change)}
    empty |= {side for side in ("OLD", "NEW") if asserted(SHEET_ABSENCE, str(change.get(side.lower() + "_state") or ""))}
    for side, register in registers.items():
        if empty and side not in empty:
            continue
        cited = set(_card_pages(change, side))
        for group in register.get("toc_page_groups") or []:
            if len(group) > 1 and cited & set(group) and not set(group) <= cited:
                missing = sorted(set(group) - cited)
                out.append({"check": "CONTENTS_CLAIM_NOT_SUPPORTED", "projectchange_id": cid, "parameter_ordinal": None,
                            "blocking": True, "claim": text[:300],
                            "source": [{"side": side, "contents_pages": group, "cited": sorted(cited & set(group))}],
                            "message_ru": f"Вывод об отсутствии листа опирается на часть содержания {side}: содержание "
                                          f"занимает стр. {', '.join(map(str, group))}, карточка ссылается без стр. "
                                          f"{', '.join(map(str, missing))}."})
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


def scope_to_parameters(holds: dict[str, list[dict[str, Any]]],
                        projectchanges: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Holds of a parameter finding limited to the parameters it puts in doubt.

    24.12.2026: nine cards of one pair were held whole for one designation of one parameter; the independent
    verification had confirmed 55 of their 60 parameters.  The finding says «this side is not empty», so it
    doubts every parameter of the card that claims the SAME side empty («щит появился» and «мощность щита:
    не было → 5 кВт» stand or fall together); those are held with it.  A parameter with a value read on both
    sides does not rest on that claim and keeps its own verdict.  A finding about the whole card (exclusion,
    contents) still holds the card.
    """
    cards = {str(c.get("projectchange_id") or ""): c for c in projectchanges}
    out: dict[str, list[dict[str, Any]]] = {}
    for cid, rows in holds.items():
        card = cards.get(cid) or {}
        claims = {ordinal: (side, wording) for ordinal, side, _value, wording in _absence_claims(card)}
        scoped = [{**row, "scope": PARAMETER_SCOPE} if row.get("parameter_ordinal") in claims else row for row in rows]
        direct = {row["parameter_ordinal"]: row for row in scoped if row.get("scope") == PARAMETER_SCOPE}
        doubted = {claims[ordinal][0]: row for ordinal, row in reversed(direct.items())}
        for ordinal, p in enumerate(card.get("changed_parameters") or [], start=1):
            side = next((s for s in doubted if EMPTY_SIDE.search(str(p.get(s.lower() + "_value") or ""))), None)
            if ordinal in direct or side is None:
                continue
            cause = doubted[side]
            wording = f"{p.get('name')}: {p.get('old_value') or '(пусто)'} → {p.get('new_value') or '(пусто)'}"
            scoped.append({"check": "SAME_SIDE_CLAIMED_EMPTY", "projectchange_id": cid, "parameter_ordinal": ordinal,
                           "blocking": True, "claim": wording[:300], "source": cause.get("source") or [],
                           "finding_id": cause.get("finding_id"), "version": GUARDS_VERSION, "scope": PARAMETER_SCOPE,
                           "message_ru": f"Параметр тоже опирается на отсутствие данных на стороне {side}, а оно "
                                         "поставлено под сомнение для этой карточки. Проверьте сторону " + side + "."})
        out[cid] = scoped
    return out
