"""Read-only parameter projection over a verified consolidated view.

The original IT numbers and original workbook remain authoritative. References
on a source card are an upper bound on a parameter's sources, not proof that
every page contains this value. Never route using the first member alone.
"""
from __future__ import annotations

import re
from collections import Counter, defaultdict
from decimal import Decimal

from backend.app.services.project_change_v3.discipline_scope import RULES, _FAMILIES

_ELECTRIC = {"EOM", "LIGHT"}
_AREA = re.compile(r"площадь(?:\s+.+)?", re.I)
_ROOM = re.compile(r"\bПУИ\b|уборочн\w* инвентар|хранени\w* (?:бытов\w* )?мусор|\bспальн[ия]", re.I)
_DEPENDENCY = re.compile(
    r"нагрузк|обогрев|отаплив|мощност|сечени|категори|кабел|привязк|подключ|перепланир|"
    r"порог|удельн|расч[её]т|кВт|доступ|переназнач|назначени[ея]|оборудован|щит|допустим|питани", re.I)
_SENSITIVE = re.compile(r"техническ|венткамер|насосн|\bСС\b|аппаратн|серверн|ИБП|ВРУ|ИТП|электро|щит", re.I)
_NUMBER = re.compile(r"\d{1,6}(?:[.,]\d{1,3})?")
_LIGHT_ONLY = re.compile(
    r"(?:(?:расположение|размещение|позиция|координаты|перемещение|высота (?:установки|монтажа)) светильник(?:а|ов)"
    r"|(?:цветовая температура|степень защиты IP)(?: светильник(?:а|ов))?"
    r"|(?:нормируемая|расч[её]тная) освещ[её]нность|состав групп освещения|(?:цвет|высота) потолка)", re.I)
_POWER = re.compile(r"пита[ню]|\bщит|электрощит|кабел|сечени|автомат\b|номинал|выключател|присоедин|защитн\w* провод", re.I)
_LIGHT_CHANGE = re.compile(
    r"тип|модел|количеств|мощност|производител|креплен|датчик|управлен|авари|эвакуац|"
    r"\d\s*(?:шт|к?Вт|В|А|светильник)\b|\b(?:Щ[А-Я]*|ВРУ|РП|QF)[- .]?\d", re.I)
_MEASURE = re.compile(r"\d+(?:[.,]\d+)?\s*(?:м|мм|К|лк|люкс)?", re.I)


def _pages(evidence: list, index: dict) -> tuple[dict, bool]:
    found = defaultdict(set)
    valid = True
    for e in evidence:
        side = e.get("side")
        n = e.get("physical_page", e.get("page"))
        if type(n) is not int or (side, n) not in index:
            valid = False
            continue
        doc, local = index[side, n]
        found[side, doc].add((n, local))
    refs = {side: [{"doc": i, "pages": sorted(pages)} for (s, i), pages in sorted(found.items()) if s == side]
            for side in ("OLD", "NEW")}
    return refs, valid and all(refs.values())


def _for_parameter(card, param, originals):
    if card.get("kind") != "CONSOLIDATED" or not param:
        return card["evidence"], True
    ids = {v.get("card_id") for v in param.get("values") or []}
    members = {m["id"] for m in (card.get("lineage") or {}).get("members", [])}
    if not ids or not ids <= members or any(not originals.get(i) for i in ids):
        return card["evidence"], False
    return [e for i in ids for e in originals[i]], True


def _scope(refs, mapping):
    docs = mapping["documents"]
    old = [docs["OLD"][r["doc"]] for r in refs["OLD"]]
    new = [docs["NEW"][r["doc"]] for r in refs["NEW"]]
    topics = {k for r in refs["OLD"] for n, _ in r["pages"] for k in mapping["old_topics"].get(str(n), [])}
    new_keys = {k for doc in new for k in doc["profiles"]}
    if not docs["OLD"] or not docs["NEW"]:
        return new_keys, topics, "Не подтверждены состав, версия или границы сборки"
    if not old or not new or any(not doc["profiles"] for doc in new):
        return new_keys, topics, "Не определён документ или раздел РД"
    if len(new) > 1 or len(old) > 1:
        return new_keys, topics, "Сверить несколько документов"
    if len(new_keys) > 1 and not new_keys <= _ELECTRIC:
        return new_keys, topics, "На стыке разделов РД"
    profiles = set(old[0]["profiles"])
    families = old[0]["families"]
    if not profiles:
        if families and any(new_keys & _FAMILIES.get(family, set()) for family in families):
            return new_keys, topics, "В П определена только общая группа разделов"
        return new_keys, topics, "Уточнить раздел П"
    if not profiles & new_keys:
        return new_keys, topics, ("Смежное решение на странице П" if topics & new_keys
                                  else "Сверить область П и РД")
    if families and any(not new_keys & _FAMILIES.get(family, set()) for family in families):
        return new_keys, topics, "Проверить соответствие шифру П"
    if new_keys == {"LIGHT"} and any(not mapping["old_topics"].get(str(n))
                                      for ref in refs["OLD"] for n, _ in ref["pages"]):
        return new_keys, topics, "На странице П недостаточно текстовых данных для правила освещения"
    if new_keys <= _ELECTRIC and not new[0]["named_electric"]:
        return new_keys, topics, "Электротехнический профиль не подтверждён шифром и заголовком РД"
    if new_keys <= _ELECTRIC and (not profiles <= _ELECTRIC or not new_keys <= profiles):
        return new_keys, topics, "Смешанный раздел П"
    return new_keys, topics, ""


def _protected(card):
    params = card.get("parameters")
    if card.get("conflicts") or set(card.get("flags") or []) - {"COMPOSITE_CARD"}:
        return "Проверить отметки и противоречия карточки"
    if (card.get("verification") or {}).get("state") not in {"VERIFIED", "VERIFIED_WITH_CORRECTIONS"}:
        return "Не завершена проверка по источникам"
    if card.get("channel") != "ENGINEERING_CHANGE" or not params:
        return "Сохранить отдельный разбор карточки"
    if any(card.get(k) for k in ("covered_by", "related_engineering_card_ref", "possible_same_event",
                                  "quantity_review", "scheme_review")):
        return "Есть связи с другими решениями или проверками"
    if any(p.get("verification") != "CONFIRMED" or p.get("status", "CONSISTENT") != "CONSISTENT"
           for p in params):
        return "Не все значения подтверждены"
    return ""


def _decision(card, param, keys, topics, location, reason):
    name = str(param.get("name") or "").strip()
    area = bool(_AREA.fullmatch(name)) and str(param.get("unit")).lower() in {"м²", "м2", "кв. м"}
    light = bool(_LIGHT_ONLY.fullmatch(name))
    # Evidence quality and a request for additional engineering review are
    # separate. Escalate only a potential exclusion, never every visible row.
    if not keys or not keys <= _ELECTRIC or not (area or light) or _POWER.search(name):
        return "KEEP", reason or "Сохранить параметр раздела"
    if reason:
        return "CHECK", reason
    before, after = (str(param.get(k) or "").strip() for k in ("old", "new"))
    if before == after or any(re.fullmatch(
            r"[-—–]*|не (?:указан.*|определ.*|найден.*)|нет данных|н/д", t, re.I) for t in (before, after)):
        return "CHECK", "Сверить сопоставимость значений"
    title = card.get("title") or ""
    context = title + " " + (card.get("summary") or "")
    if area:
        subject = name + " " + location
        if len(card["parameters"]) == 1:
            subject += " " + title
        if _DEPENDENCY.search(subject + " " + context) or _SENSITIVE.search(subject):
            return "KEEP", "Площадь может влиять на инженерное решение"
        if (_ROOM.search(subject) and _NUMBER.fullmatch(before) and _NUMBER.fullmatch(after)
                and Decimal(before.replace(",", ".")) != Decimal(after.replace(",", "."))):
            return "EXCLUDE", "Справочная площадь в электротехническом разделе"
        return "CHECK", "Уточнить назначение помещения и влияние площади"
    if keys == {"LIGHT"} and light:
        if "LIGHT" not in topics:
            return "CHECK", "Страница П не подтверждает тему освещения"
        if "EOM" in topics:
            return "CHECK", "На странице П есть также электроснабжение"
        detail = " | ".join((before, after, param.get("unit") or "", location, context,
                             card.get("old_state") or "", card.get("new_state") or ""))
        if _LIGHT_CHANGE.search(detail) or _POWER.search(detail):
            return "CHECK", "Возможны изменения оборудования или управления"
        if "групп" in name.lower() and not all(re.fullmatch(
                r"(?:гр(?:уппа)?\.?\s*\d+[,. ]*\s*)+", text, re.I) for text in (before, after)):
            return "CHECK", "Уточнить состав и количество светильников"
        if re.search("температура|высота|освещённость|освещенность", name, re.I) and not all(
                _MEASURE.fullmatch(text) for text in (before, after)):
            return "CHECK", "Сверить составное значение"
        return "EXCLUDE", "Согласованное исключение для отдельного раздела освещения"
    return "KEEP", "Сохранить параметр раздела"


def _repeat_key(p, location):
    """Conservative veto only. Alias matches can never create an exclusion."""
    name = str(p.get("name") or "").strip()
    unit = str(p.get("unit") or "").lower()
    values = tuple(str(p.get(k) or "").strip().casefold() for k in ("old", "new"))
    # A short identifier may be paired with its building-qualified spelling.
    room = " ".join(location.partition(",")[0].casefold().split())
    short, _, qualified = room.partition("/")
    if qualified.strip().endswith("." + short.strip()):
        room = short.strip()
    if room and _AREA.fullmatch(name) and unit in {"м²", "м2", "кв. м"} and all(
            _NUMBER.fullmatch(v) for v in values):
        return "area", room, tuple(Decimal(v.replace(",", ".")) for v in values)
    if room and _LIGHT_ONLY.fullmatch(name) and all(values):
        return "light", room, name.casefold(), unit, values
    return None


def build(mapping: dict, originals: list, cards: list) -> dict:
    """Partition each card's original ordinal list. Never edit a card or analysis."""
    index = {}
    for side, docs in mapping["documents"].items():
        for i, doc in enumerate(docs):
            for n in range(doc["start"], doc["end"] + 1):
                j = n - doc["start"]
                index[side, n] = (i, doc["source_pages"][j] if "source_pages" in doc else j + 1)
    counts = Counter(c["id"] for c in originals)
    sources = {c["id"]: c.get("evidence") for c in originals if counts[c["id"]] == 1}
    repeats = defaultdict(list)
    changes = []
    for card in cards:
        refs, valid = _pages(card["evidence"], index)
        _, _, guard = _scope(refs, mapping)
        if not valid and not guard:
            guard = "Ссылки карточки неполны"
        params = []
        protection = _protected(card)
        for ordinal, p in enumerate(card.get("parameters") or [{}], 1):
            evidence, linked = _for_parameter(card, p, sources)
            selected, ok = _pages(evidence, index)
            keys, topics, reason = _scope(selected, mapping)
            if not linked or (not ok and not reason):
                reason = "Неполная связь параметра с источниками"
            location = p.get("location") or ", ".join(p.get("locations") or [])
            causes = dict.fromkeys(filter(None, (reason, guard, protection)))
            action, note = _decision(card, p, keys, topics, location, ". ".join(causes))
            params.append({"ordinal": ordinal if p else 0, "action": action, "note": note, "location": location,
                           "refs": selected, "profiles": sorted(keys), "topics": sorted(topics)})
            key = _repeat_key(p, location)
            if key:
                repeats[key].append(params[-1])
        changes.append({"id": card["id"], "refs": refs, "parameters": params})
    for key, group in repeats.items():
        if any(p["action"] != "EXCLUDE" for p in group):
            for p in group:
                if p["action"] == "EXCLUDE":
                    p.update(action="CHECK", note=("Та же площадь сохранена в другой карточке"
                                                   if key[0] == "area" else "Есть защищённый повтор в другой карточке"))

    return {"version": mapping["version"], "documents": mapping["documents"], "cards": changes}


def profile_names(keys):
    return ", ".join(RULES[k].name for k in keys) or "Не определён"
