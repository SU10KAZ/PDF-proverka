"""Deterministic apply_dedupe ? no model calls."""
from __future__ import annotations

import json
import math
import os
import re
from typing import Any

# Lossless merge (off by default, the legacy merge stays byte-identical):
# the representative of a MERGE group is the member whose own text carries the
# most designations and numbers of the group, not merely the first id the model
# listed; every member's text is kept, and what the representative still does
# not say is recorded as a residual instead of disappearing.
DEDUPE_LOSSLESS_ENV = "PROJECT_COMPARISON_V3_DEDUPE_LOSSLESS"
TEXT_FIELDS = ("engineering_subject", "scope", "change_summary", "old_state", "new_state")
_TOKEN = re.compile(r"[0-9A-Za-zА-Яа-яЁёØø][0-9A-Za-zА-Яа-яЁёØø.,/×\-]*")
_PARAM_STOPWORDS = {
    "для", "при", "над", "под", "или", "всех", "без", "проезд", "участ", "части", "данн",
    "колич", "число", "помещ", "этаж", "систе", "разво", "услов", "допус", "миним", "общий",
    "общая", "основ", "корпу", "парам", "значе", "требо", "нормы",
}
_LOC_ZONES = (
    "насос", "подзем", "кровл", "сануз", "мойк", "корид", "лестн", "техн",
    "газон", "фасад", "подвал", "чердак", "паркинг", "вестиб", "лифт", "вент", "щитов", "иту", "итп",
)
_BOILERPLATE_TOKENS = {"old", "new", "тэп", "пз", "0", "0.0"}
_ABSENT_RE = re.compile(
    r"(?:^0(?:\.0+)?(?:\s*\(|$)|^[-—–]$|не указан|не показан|не предусмотрен|отсутству|нет в old)",
    re.IGNORECASE,
)
_NUM_RE = re.compile(r"\d+(?:[.,]\d+)?")
_CODE_RE = re.compile(r"тип\s*\d+|профиль\s*\d+-\d+|разрез\s*\d+-\d+|узел\s*\d+|[a-z]+\d+|\b\d+-\d+\b")


def dedupe_lossless_enabled() -> bool:
    return os.environ.get(DEDUPE_LOSSLESS_ENV, "").strip() == "1"


# 3.31.0: Dedupe по пакетам. Объект 256, 08.12.2026: 4297 карточек — 5,55 млн знаков
# одним вызовом, окно gpt-6.2-sol в Codex 475 тыс. токенов → CONTEXT_WINDOW_EXCEEDED.
# 700 тыс. знаков ≈ 257 тыс. токенов входа: столько Dedupe на Sol уже проходил не раз.
# Пара, которая помещается в один вызов, спрашивается как раньше, байт в байт.
DEDUPE_BATCH_CHARS_ENV = "PROJECT_COMPARISON_V3_DEDUPE_BATCH_CHARS"
DEFAULT_DEDUPE_BATCH_CHARS = 700_000


def dedupe_batch_chars() -> int:
    raw = os.environ.get(DEDUPE_BATCH_CHARS_ENV, "").strip()
    if not raw:
        return DEFAULT_DEDUPE_BATCH_CHARS
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{DEDUPE_BATCH_CHARS_ENV} must be a positive integer, got {raw!r}") from None
    if value < 1:
        raise ValueError(f"{DEDUPE_BATCH_CHARS_ENV} must be a positive integer, got {raw!r}")
    return value


def _first_page(pages: Any) -> int:
    numbers = []
    for page in pages or []:
        try:
            numbers.append(int(page))
        except (TypeError, ValueError):
            continue
    return min(numbers) if numbers else 1 << 62


def plan_dedupe_batches(changes: list[dict[str, Any]], max_chars: int) -> list[list[int]]:
    """Индексы карточек для каждого вызова Dedupe.

    Помещается в ``max_chars`` — один пакет в порядке Miner (вызов как до 3.31.0).
    Иначе карточки идут по первой старой странице, затем по первой новой, и режутся
    на равные пакеты не больше ``max_chars``; граница по возможности переносится на
    смену старой страницы. Повторы склеиваются только внутри пакета: на 1228
    слияниях 74 прошлых прогонов при пакетах объекта 256 целиком в один пакет
    попадает 93,7 % слияний, ещё 2,7 % — частично. Карточка одна больше предела —
    идёт отдельным пакетом.
    """
    if not changes:
        return []
    sizes = [len(json.dumps(compact_change(c), ensure_ascii=False)) for c in changes]
    total = sum(sizes)
    if total <= max_chars:
        return [list(range(len(changes)))]
    target = total / math.ceil(total / max_chars)
    keys = [_first_page(c.get("old_pages")) for c in changes]
    order = sorted(range(len(changes)),
                   key=lambda i: (keys[i], _first_page(changes[i].get("new_pages")), i))
    batches: list[list[int]] = []
    current: list[int] = []
    size = 0
    for i in order:
        if current and size + sizes[i] > target:
            cut = len(current)
            tail = 0
            for pos in range(len(current) - 1, 0, -1):
                tail += sizes[current[pos]]
                if size - tail < target / 2:
                    break
                if keys[current[pos]] != keys[current[pos - 1]]:
                    cut = pos
                    break
            batches.append(current[:cut])
            current = current[cut:]
            size = sum(sizes[j] for j in current)
            if current and size + sizes[i] > max_chars:
                batches.append(current)
                current, size = [], 0
        current.append(i)
        size += sizes[i]
    batches.append(current)
    return batches


def compact_change(change: dict[str, Any]) -> dict[str, Any]:
    return {
        k: change[k]
        for k in (
            "projectchange_id",
            "engineering_subject",
            "scope",
            "locations",
            "change_summary",
            "old_state",
            "new_state",
            "changed_parameters",
            "old_pages",
            "new_pages",
        )
    }


def salient_tokens(text: Any) -> set[str]:
    """Designations and numbers of a text: what a merge must not lose.

    A token counts when it carries a digit (Ду200, 3В1, 52,45, 40/110), is a
    Latin word (Wilo, MVL, PE-X) or a Cyrillic abbreviation (ВПВ, МОП).
    """
    out = set()
    for raw in _TOKEN.findall(str(text or "")):
        token = raw.rstrip(".,-/")
        if not token:
            continue
        has_digit = any(ch.isdigit() for ch in token)
        latin = re.fullmatch(r"[A-Za-z][A-Za-z\-]+", token) is not None
        abbreviation = sum(ch.isupper() for ch in token) >= 2 and re.fullmatch(r"[А-ЯЁ\-]+", token) is not None
        if has_digit or latin or abbreviation:
            out.add(token.casefold().replace(",", ".").replace("×", "x").replace("х", "x"))
    return out


def _card_text(change: dict[str, Any]) -> str:
    return " ".join(str(change.get(field) or "") for field in TEXT_FIELDS)


def _unique(rows: list[Any]) -> list[Any]:
    seen: set[str] = set()
    out = []
    for row in rows:
        key = repr(sorted(row.items())) if isinstance(row, dict) else repr(row)
        if key not in seen:
            seen.add(key)
            out.append(row)
    return out


def _norm_units(unit: Any) -> set[str]:
    s = re.sub(r"\s+", " ", str(unit or "")).strip().casefold()
    if s in ("", "-", "—", "–", "конструктив"):
        return set()
    s = s.replace("м2", "м²").replace("м3", "м³").replace("кв.м", "м²").replace("куб.м", "м³")
    return {p.strip() for p in s.split("/") if p.strip() and p.strip() not in ("-", "—", "–")}


def _norm_val(value: Any) -> str:
    return (
        re.sub(r"\s+", " ", str(value or ""))
        .strip()
        .casefold()
        .replace(",", ".")
        .replace("×", "x")
        .replace("х", "x")
        .replace("ё", "е")
    )


def _norm_dates(text: str) -> str:
    text = re.sub(r"(\b\d{2}\.\d{2}\.)20(\d{2})г?\.?", r"\1\2", text)
    return re.sub(r"(\b\d{2}\.\d{2}\.\d{2})г\.?", r"\1", text)


def _is_absent(value: Any) -> bool:
    s = _norm_val(value)
    if not s:
        return True
    if re.match(r"^0(?:\.0+)?(?:\s*\(|$)", s):
        return True
    if _ABSENT_RE.search(s):
        nums = [float(x.replace(",", ".")) for x in _NUM_RE.findall(s)]
        return all(n == 0.0 for n in nums)
    return False


def _val_tokens(value: Any) -> set[str]:
    s = _norm_dates(_norm_val(value))
    out: set[str] = set()
    for raw in _NUM_RE.findall(s):
        try:
            f = float(raw)
            out.add(str(int(f)) if f.is_integer() else f"{f:g}")
        except ValueError:
            out.add(raw)
    return out


def _name_stems(text: Any) -> set[str]:
    s = _norm_val(text)
    out: set[str] = set()
    for w in re.findall(r"[a-zа-я0-9]{3,}", s):
        st = w[:5] if len(w) >= 6 and re.match(r"[а-я]+$", w) else w
        if st not in _PARAM_STOPWORDS:
            out.add(st)
    return out


def _name_codes(text: Any) -> set[str]:
    s = _norm_val(text)
    return {re.sub(r"\s+", " ", c) for c in _CODE_RE.findall(s)}


def _loc_zones(text: Any) -> set[str]:
    s = _norm_val(text)
    return {z for z in _LOC_ZONES if z in s}


def _norm_salient(text: Any) -> set[str]:
    s = _norm_dates(str(text or ""))
    out: set[str] = set()
    for t in salient_tokens(s):
        if t in _BOILERPLATE_TOKENS:
            continue
        if re.fullmatch(r"\d+\.\d+", t):
            try:
                f = float(t)
                t = str(int(f)) if f.is_integer() else f"{f:g}"
            except ValueError:
                pass
        out.add(t)
    return out


def _param_tokens(p: dict[str, Any]) -> set[str]:
    return _norm_salient(
        f"{p.get('name', '')} {p.get('location', '')} {p.get('old_value', '')} {p.get('new_value', '')}"
    )


def _side_compatible(a: Any, b: Any) -> int:
    na, nb = _norm_dates(_norm_val(a)), _norm_dates(_norm_val(b))
    if na == nb:
        return 2
    if _is_absent(a) and _is_absent(b):
        return 1
    ta, tb = _val_tokens(a), _val_tokens(b)
    if ta and tb:
        inter = ta & tb
        if not inter:
            return 0
        if ta == tb:
            if len(na) > 35 and len(nb) > 35:
                sa, sb = _name_stems(a), _name_stems(b)
                if sa and sb and len(sa & sb) / min(len(sa), len(sb)) < 0.35:
                    return 0
            return 2 if len(ta) >= 2 else 1
        if len(inter) / max(len(ta), len(tb)) >= 0.75:
            return 2 if len(inter) >= 2 else 1
    return 0


def parameter_subsumes(keeper: dict[str, Any], candidate: dict[str, Any]) -> bool:
    """True iff keeper covers candidate strictly/equally without losing any salient token or location zone."""
    ua, ub = _norm_units(keeper.get("unit")), _norm_units(candidate.get("unit"))
    if ua and ub and not (ua & ub):
        return False
    ca, cb = _name_codes(keeper.get("name")), _name_codes(candidate.get("name"))
    if ca and cb and not (ca & cb):
        return False
    so = _side_compatible(keeper.get("old_value"), candidate.get("old_value"))
    sn = _side_compatible(keeper.get("new_value"), candidate.get("new_value"))
    if not so or not sn:
        return False
    kz = _loc_zones(f"{keeper.get('location', '')} {keeper.get('name', '')}")
    cz = _loc_zones(f"{candidate.get('location', '')} {candidate.get('name', '')}")
    if cz - kz:
        return False
    if _param_tokens(candidate) - _param_tokens(keeper):
        return False
    wa, wb = _name_stems(keeper.get("name")), _name_stems(candidate.get("name"))
    if not wa or not wb:
        return False
    inter = wa & wb
    if so >= 2 and sn >= 2 and len(inter) >= 1:
        return True
    return len(inter) >= 2 and len(inter) / min(len(wa), len(wb)) >= 0.5


def parameters_equivalent(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """Whether one parameter record strictly/equally subsumes the other."""
    return parameter_subsumes(a, b) or parameter_subsumes(b, a)


def dedupe_merged_parameters(member_params: list[tuple[int, dict[str, Any]]]) -> list[dict[str, Any]]:
    """Collapse exact and strictly subsumed cross-member parameters while keeping distinct ones."""
    seen_exact: set[str] = set()
    kept: list[tuple[int, dict[str, Any]]] = []
    for mi, p in member_params:
        key = repr(sorted(p.items())) if isinstance(p, dict) else repr(p)
        if key in seen_exact:
            continue
        seen_exact.add(key)
        action: tuple[int, bool] | None = None
        if isinstance(p, dict):
            for idx, (kmi, kp) in enumerate(kept):
                if kmi == mi or not isinstance(kp, dict):
                    continue
                if parameter_subsumes(kp, p):
                    action = (idx, False)
                    break
                if parameter_subsumes(p, kp):
                    action = (idx, True)
                    break
        if action is None:
            kept.append((mi, p))
        elif action[1]:
            kept[action[0]] = (mi, p)
    return [p for _, p in kept]


def _lossless_merge(members: list[dict[str, Any]], ids: list[str], reason: str) -> dict[str, Any]:
    tokens = [salient_tokens(_card_text(m)) for m in members]
    best = max(range(len(members)), key=lambda i: (len(tokens[i]), -i))  # ties keep the model order
    order = [best, *[i for i in range(len(members)) if i != best]]
    canonical = dict(members[best])
    canonical["dedupe_lineage"] = [ids[i] for i in order]
    canonical["dedupe_reason"] = reason
    canonical["dedupe_canonical_reselected"] = best != 0
    canonical["dedupe_members"] = [
        {"projectchange_id": ids[i], **{field: members[i].get(field) for field in TEXT_FIELDS}} for i in order
    ]
    canonical["dedupe_residual"] = {
        ids[i]: sorted(tokens[i] - tokens[best]) for i in order[1:] if tokens[i] - tokens[best]
    }
    for field in ("locations", "modalities"):
        canonical[field] = list(dict.fromkeys(x for i in order for x in members[i][field]))
    for field in ("old_pages", "new_pages"):
        canonical[field] = sorted({x for m in members for x in m[field]})
    canonical["evidence_items"] = _unique([x for i in order for x in members[i]["evidence_items"]])
    canonical["changed_parameters"] = dedupe_merged_parameters(
        [(i, p) for i in order for p in members[i]["changed_parameters"]]
    )
    return canonical


def repair_decisions(changes: list[dict[str, Any]], raw: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Make a Dedupe answer an exact partition without inventing a merge (engine 3.11.0).

    Dedupe only decides what to merge; a wrong decision must not throw away the
    whole paid run.  A decision that cannot be applied as given is NOT applied:
    its known cards stay separate.  A card the answer does not mention stays
    separate.  Valid decisions are applied exactly as before, so a valid answer
    comes back unchanged with no repairs.
    """
    known = [c["projectchange_id"] for c in changes]
    known_set = set(known)
    decisions = list(raw.get("decisions") or [])
    mentions: dict[str, int] = {}
    for decision in decisions:
        for pc_id in decision.get("projectchange_ids") or []:
            mentions[pc_id] = mentions.get(pc_id, 0) + 1
    repairs: list[dict[str, Any]] = []
    out: list[dict[str, Any]] = []
    placed: set[str] = set()

    def separate(pc_id: str, reason: str) -> None:
        if pc_id in known_set and pc_id not in placed:
            placed.add(pc_id)
            out.append({"decision": "KEEP_SEPARATE", "projectchange_ids": [pc_id], "reason": reason})

    for index, decision in enumerate(decisions):
        ids = list(decision.get("projectchange_ids") or [])
        kind = decision.get("decision")
        problems = []
        if not ids:
            problems.append("empty")
        if any(i not in known_set for i in ids):
            problems.append("unknown_id")
        if any(mentions.get(i, 0) > 1 for i in ids):
            problems.append("id_in_several_decisions")
        if len(set(ids)) != len(ids):
            problems.append("id_repeated")
        if kind == "KEEP_SEPARATE" and len(ids) > 1:
            problems.append("keep_separate_with_several_ids")
        if kind == "MERGE_DUPLICATES" and len(set(ids)) < 2:
            problems.append("merge_of_one")
        if kind not in {"KEEP_SEPARATE", "MERGE_DUPLICATES"}:
            problems.append("unknown_decision")
        if not problems:
            out.append(decision)
            placed.update(ids)
            continue
        repairs.append({
            "decision_index": index, "decision": kind, "projectchange_ids": ids, "problems": problems,
            "unknown_ids": [i for i in ids if i not in known_set],
            "applied": "KEEP_SEPARATE for every known card of the decision",
        })
        for pc_id in ids:
            separate(pc_id, f"Решение Dedupe №{index + 1} не применено ({', '.join(problems)}): карточка оставлена отдельной.")
    missing = [pc_id for pc_id in known if pc_id not in placed]
    if missing:
        repairs.append({"decision_index": None, "decision": None, "projectchange_ids": missing,
                        "problems": ["not_mentioned"], "unknown_ids": [],
                        "applied": "KEEP_SEPARATE for every card the answer does not mention"})
        for pc_id in missing:
            separate(pc_id, "Карточка не упомянута в ответе Dedupe: оставлена отдельной.")
    if not repairs:
        return raw, []
    return {**raw, "decisions": out}, repairs


def apply_dedupe(
    pair: str,
    changes: list[dict[str, Any]],
    raw: dict[str, Any],
    *,
    lossless: bool = False,
) -> list[dict[str, Any]]:
    """Apply a frozen dedupe decision payload to mined ProjectChanges.

    ``raw`` must already be model output (or a fixture). This function is
    purely deterministic and never calls a model.
    """
    by_id = {c["projectchange_id"]: c for c in changes}
    seen: list[str] = []
    output: list[dict[str, Any]] = []
    for decision in raw["decisions"]:
        ids = decision["projectchange_ids"]
        if (
            not ids
            or any(i not in by_id for i in ids)
            or (decision["decision"] == "KEEP_SEPARATE" and len(ids) != 1)
            or (decision["decision"] == "MERGE_DUPLICATES" and len(ids) < 2)
        ):
            raise RuntimeError(f"Pair {pair} invalid dedupe decision")
        seen.extend(ids)
        members = [by_id[i] for i in ids]
        if lossless and len(members) > 1:
            output.append(_lossless_merge(members, ids, decision["reason"]))
            continue
        canonical = dict(members[0])
        canonical["dedupe_lineage"] = ids
        canonical["dedupe_reason"] = decision["reason"]
        if len(members) > 1:
            for field in ("locations", "modalities"):
                canonical[field] = list(
                    dict.fromkeys(x for m in members for x in m[field])
                )
            for field in ("old_pages", "new_pages"):
                canonical[field] = sorted({x for m in members for x in m[field]})
            for field in ("evidence_items", "changed_parameters"):
                canonical[field] = [x for m in members for x in m[field]]
        output.append(canonical)
    if len(seen) != len(set(seen)) or set(seen) != set(by_id):
        raise RuntimeError(f"Pair {pair} dedupe is not exact partition")
    return output
