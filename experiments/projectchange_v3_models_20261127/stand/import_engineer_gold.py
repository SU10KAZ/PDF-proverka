"""Приёмка эталона инженера: книга Excel с решениями → scoring/gold/markup_v1.json (0 обращений к моделям).

Вход — книга, в которую инженер внёс решения по предварительной разметке (листы «Утверждения», «Отрицательные
примеры», «Расхождения с аудитом»; столбцы «Решение инженера», «Верное значение», «Комментарий»).

Что делает:
  1. сверяет, что исходные столбцы книги (идентификаторы, «было», «стало», класс, «основное») совпадают с
     предварительной разметкой: решения относятся именно к ней;
  2. переносит решения в копию разметки. Значения «было / стало» берутся из столбца «Верное значение» там, где инженер
     поставил «исправить». Правки класса и признака «основное» инженер пишет словами в комментарии — они перечислены
     ниже явно (CLASS_CHANGES, CORE_CHANGES, CLAIM_CLASS), и для каждой проверяется, что нужная фраза в комментарии
     есть. Если книга изменится, скрипт остановится, а не применит решения молча;
  3. предложенные инженером новые утверждения сохраняет в разметке отдельно (``proposed_by_engineer_not_scored``):
     ответы моделей по ним не размечались, в счёт они не входят;
  4. пишет markup_v1.json, запись о версии в GOLD_VERSION.json и ACTIVE.json — файл, по которому все расчёты
     выбирают действующую разметку (common.markup_path, scoring/score.py).

Предварительная разметка не меняется: расчёт по ней повторяется с PCV3_MARKUP=<…>/markup_preliminary.json.

Запуск: python .../stand/import_engineer_gold.py --xlsx <книга> [--version engineer-1]
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import re
from collections import Counter
from pathlib import Path

import openpyxl

import common

# Правки, которые инженер записал словами в столбце «Комментарий»: (идентификатор, обязательная фраза комментария).
CLASS_CHANGES = {"E16": ("СПОРНО", "E16.1", "КЛАСС кандидата E16: СПОРНО вместо ИЗМЕНЕНИЕ"),
                 "D01": ("ДОКУМЕНТАЛЬНОЕ", "D01.1", "КЛАСС: ДОКУМЕНТАЛЬНОЕ вместо СПОРНО")}
CORE_CHANGES = {"E01.4": (True, "ОСНОВНОЕ: исправить «нет» на «да»"),
                "E01.5": (True, "ОСНОВНОЕ: исправить «нет» на «да»")}
CLAIM_CLASS = {"E02.2": ("УТОЧНЕНИЕ", "Класс утверждения — УТОЧНЕНИЕ")}
# Новые утверждения, предложенные инженером (источник — комментарий указанной строки). В счёт не входят.
PROPOSED = [
    {"id": "E04.7", "source_row": "E04.2", "marker": "E04.7", "class": "ИЗМЕНЕНИЕ", "core": False,
     "what": "Точка подключения АВР секции РП3: в OLD — от секций РП b1.1 / b1.2 после QF1/QF2, в NEW — от ВП1/ВП2 до QF"},
    {"id": "E16.а", "source_row": "E16.1", "marker": "Предлагаю два утверждения", "class": "СПОРНО", "core": False,
     "what": "Линии «Системы АСУ» на схеме NEW не показаны"},
    {"id": "E16.б", "source_row": "E16.1", "marker": "Предлагаю два утверждения", "class": "СПОРНО", "core": True,
     "what": "Добавлены 7 линий питания автоматики шкафов 1.5ШАУ-П от РП3; «число линий АСУ увеличено с 2 до 7» не засчитывать"},
    {"id": "X04", "source_row": "N04", "marker": "предлагаю добавить кандидат по образцу X01", "class": "СПОРНО", "core": True,
     "what": "Линия ЩУ-Л2.5 лифта пожарных подразделений (10,5 кВт, РП b1.3/1) на схеме 1.5ВРУ NEW не показана"},
    {"id": "X05", "source_row": "N05", "marker": "кандидат класса СПОРНО", "class": "СПОРНО", "core": True,
     "what": "Линия 1.5ЩР-Конд b1.1 (20/14 кВт, РП b1.1/12) на схеме NEW не показана"},
]
EXPECTED_DECISIONS = {"подтверждаю": 56, "исправить": 3, "спорно": 2}


def table(ws) -> list[dict]:
    rows = ws.iter_rows(values_only=True)
    header = [str(h).strip() if h is not None else "" for h in next(rows)]
    return [dict(zip(header, r)) for r in rows if any(v is not None for v in r)]


def text(value) -> str:
    return "" if value is None else str(value).strip()


def split_value(value: str) -> dict:
    """«Было: … Стало: … Вывод: …» → части; порядок частей в книге — именно такой."""
    parts = {}
    for key, pattern in (("old", r"Было:\s*(.*?)(?=\s*Стало:|\s*Вывод:|$)"), ("new", r"Стало:\s*(.*?)(?=\s*Вывод:|$)"),
                         ("conclusion", r"Вывод:\s*(.*)$")):
        m = re.search(pattern, value, re.S)
        if m and m.group(1).strip():
            parts[key] = m.group(1).strip()
    return parts


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--xlsx", required=True)
    ap.add_argument("--version", default="engineer-1")
    ap.add_argument("--out", default="markup_v1.json")
    args = ap.parse_args()
    gold_dir = common.kit() / "scoring" / "gold"
    base_path = gold_dir / "markup_preliminary.json"
    base = common.read_json(base_path)
    xlsx = Path(args.xlsx).resolve()
    wb = openpyxl.load_workbook(xlsx, data_only=True)
    claims = table(wb["Утверждения"])
    negatives = table(wb["Отрицательные примеры"])
    audit = table(wb["Расхождения с аудитом"])
    intro = [text(r[0]) for r in wb["Читать первым"].iter_rows(values_only=True) if r and r[0]]

    by_claim = {c["claim_id"]: (cand, c) for cand in base["candidates"] for c in cand["claims"]}
    problems = []
    if {text(r["№"]) for r in claims} != set(by_claim):
        problems.append("состав утверждений книги не совпадает с предварительной разметкой")
    for r in claims:
        cand, c = by_claim.get(text(r["№"]), (None, None))
        if c is None:
            continue
        if text(r["Было (OLD стр. 37)"]) != text(c["old"]) or text(r["Стало (NEW стр. 17)"]) != text(c["new"]):
            problems.append(f"{r['№']}: исходные «было / стало» в книге отличаются от предварительной разметки")
        if text(r["Класс (предв.)"]) != cand["class"] or (text(r["Основное"]) == "да") != bool(c["core"]):
            problems.append(f"{r['№']}: исходные класс или «основное» в книге отличаются от предварительной разметки")
    decisions = Counter(text(r["Решение инженера"]) for r in claims)
    if dict(decisions) != EXPECTED_DECISIONS:
        problems.append(f"решения в книге {dict(decisions)} не совпадают с перенесёнными {EXPECTED_DECISIONS}")
    comment = {text(r["№"]): text(r["Комментарий"]) for r in claims}
    comment.update({text(r["№"]): text(r["Комментарий"]) for r in negatives})
    for unit, (_, row, marker) in CLASS_CHANGES.items():
        if marker not in comment.get(row, ""):
            problems.append(f"{unit}: в комментарии строки {row} нет фразы «{marker}»")
    for claim_id, (_, marker) in {**CORE_CHANGES, **CLAIM_CLASS}.items():
        if marker not in comment.get(claim_id, ""):
            problems.append(f"{claim_id}: в комментарии нет фразы «{marker}»")
    for item in PROPOSED:
        if item["marker"] not in comment.get(item["source_row"], ""):
            problems.append(f"{item['id']}: в комментарии строки {item['source_row']} нет фразы «{item['marker']}»")
    if any(text(r["Решение инженера"]) != "подтверждаю" for r in negatives + audit):
        problems.append("среди отрицательных примеров или расхождений с аудитом есть решение, отличное от «подтверждаю»")
    if problems:
        raise SystemExit("книга не принята:\n  " + "\n  ".join(problems))

    markup = copy.deepcopy(base)
    changes = []
    row_of = {text(r["№"]): r for r in claims}
    for cand in markup["candidates"]:
        if cand["id"] in CLASS_CHANGES:
            new_class = CLASS_CHANGES[cand["id"]][0]
            changes.append({"what": "класс единицы", "id": cand["id"], "was": cand["class"], "now": new_class})
            cand["class_preliminary"], cand["class"] = cand["class"], new_class
        for c in cand["claims"]:
            r = row_of[c["claim_id"]]
            c["engineer_decision"] = text(r["Решение инженера"])
            c["engineer_comment"] = text(r["Комментарий"])
            if text(r["Верное значение"]):
                c["engineer_correct_value"] = text(r["Верное значение"])
            if c["claim_id"] in CORE_CHANGES:
                new_core = CORE_CHANGES[c["claim_id"]][0]
                changes.append({"what": "признак «основное»", "id": c["claim_id"], "was": bool(c["core"]), "now": new_core})
                c["core_preliminary"], c["core"] = c["core"], new_core
            if c["claim_id"] in CLAIM_CLASS:
                c["claim_class"] = CLAIM_CLASS[c["claim_id"]][0]
                changes.append({"what": "класс утверждения (на счёт не влияет: утверждение неосновное)", "id": c["claim_id"],
                                "was": cand.get("class_preliminary", cand["class"]), "now": c["claim_class"]})
            if c["engineer_decision"] == "исправить":
                parts = split_value(text(r["Верное значение"]))
                if not ({"old", "new"} & set(parts)):
                    raise SystemExit(f"{c['claim_id']}: в «Верном значении» нет частей «Было:» / «Стало:»")
                for side in ("old", "new"):
                    if side in parts:
                        c[f"{side}_preliminary"], c[side] = c[side], parts[side]
                if "conclusion" in parts:
                    c["engineer_conclusion"] = parts["conclusion"]
                changes.append({"what": "текст значения (числа и предметы те же; переразметка ответов не требуется)",
                                "id": c["claim_id"], "sides": sorted({"old", "new"} & set(parts))})
    neg_row = {text(r["№"]): r for r in negatives}
    for n in markup["negative_examples"]:
        n["engineer_decision"] = text(neg_row[n["id"]]["Решение инженера"])
        n["engineer_comment"] = text(neg_row[n["id"]]["Комментарий"])
    markup["audit_differences_engineer"] = [
        {"unit": text(r["Позиция аудита"]), "what": text(r["Что"]), "decision": text(r["Решение инженера"]),
         "comment": text(r["Комментарий"])} for r in audit]
    markup["proposed_by_engineer_not_scored"] = [
        {**{k: v for k, v in item.items() if k != "marker"}, "engineer_text": comment[item["source_row"]]} for item in PROPOSED]
    markup["rules_from_engineer"] = [
        "E01: изменение найдено полностью, если найдены E01.1, E01.4 и E01.5; E01.2 и E01.3 — неосновные.",
        "E01.2–E01.4: значение NEW сравнивается с зимним значением OLD (расчётный максимум); сравнение с летним значением и вывод «нагрузка ввода 2 выросла» не засчитываются.",
        "E09.1: засчитывать «добавлены КМ1–КМ9 в линиях зарядных станций с управлением от пожарной сигнализации»; не засчитывать «в прежнем проекте отключения зарядных станций при пожаре не было» и «контакторы добавлены корректировкой по ТХ2».",
        "E16: «число линий АСУ увеличено с 2 до 7» не засчитывать; параметры новых линий — описание новых линий, без вывода об изменении мощности или сечения.",
    ]
    status = (f"ЭТАЛОН {args.version}: решения инженера (Репников) по предварительной разметке; проверка датирована 26.11.2026, "
              "книга получена 30.11.2026. Область — одна пара листов ЭОМ, не эталон всего тома")
    markup["status"] = status
    markup["engineer_review"] = {"version": args.version, "workbook": xlsx.name, "workbook_sha256": hashlib.sha256(xlsx.read_bytes()).hexdigest(),
                                 "decisions": dict(decisions), "negative_examples_confirmed": len(negatives),
                                 "audit_differences_confirmed": len(audit), "intro": intro, "changes": changes,
                                 "base": base_path.name, "base_sha256": hashlib.sha256(base_path.read_bytes()).hexdigest()}
    out = gold_dir / args.out
    common.write_json(out, markup)
    version = common.read_json(gold_dir / "GOLD_VERSION.json")
    history = [h for h in version.get("history", []) if h.get("version") != args.version]
    history.append({"version": args.version, "date": "2026-11-30", "file": out.name, "sha256": hashlib.sha256(out.read_bytes()).hexdigest(),
                    "change": "решения инженера перенесены из книги " + xlsx.name, "changes": changes})
    version["history"] = history
    version["active"] = {"version": args.version, "file": out.name, "status": status}
    common.write_json(gold_dir / "GOLD_VERSION.json", version)
    common.write_json(gold_dir / "ACTIVE.json", {"markup": out.name, "version": args.version,
                                                 "note": "действующая разметка всех расчётов; PCV3_MARKUP имеет приоритет"})
    main_units = [c["id"] for c in markup["candidates"] if c["class"] == "ИЗМЕНЕНИЕ"]
    print(json.dumps({"written": str(out), "version": args.version, "main_units": len(main_units),
                      "core_claims": len(common.main_core_claims(markup)), "changes": changes}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
