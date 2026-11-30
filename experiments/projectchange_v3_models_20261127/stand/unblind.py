"""Метки обезличенных ответов → файл меток серии для единого счёта (0 обращений к моделям).

Оценщик работает с папкой scoring/blind/<набор>/answers; ключ соответствия лежит отдельно — scoring/blind_keys/<набор>.json. Его метки —
scoring/blind/<набор>/labels/answer_<код>.labels.json (формат — scoring/RULES.md). Этот скрипт проверяет метки
(каждая карточка размечена, метки и идентификаторы разметки существуют) и раскладывает их по вызовам серии.

Запуск: python .../stand/unblind.py <набор> [--evaluator "…"]   → scoring/adjudication_<серия>.json
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import common

LABELS = {"TP", "UNSUPPORTED", "FP_SEMANTIC", "DUP", "OUT_OF_GOLD_PENDING", "NEUTRAL"}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("blind_set")
    ap.add_argument("--evaluator", default="делегированные агенты-разметчики (Claude Fable 5.2), работавшие вслепую по scoring/RULES.md")
    args = ap.parse_args()
    scoring = common.kit() / "scoring"
    base = scoring / "blind" / args.blind_set
    # Ключ соответствия хранится отдельно от папки, которую получает оценщик.
    key = common.read_json(scoring / "blind_keys" / f"{args.blind_set}.json")
    markup = common.read_json(common.markup_path())
    claims = {c["claim_id"] for cand in markup["candidates"] for c in cand["claims"]}
    units = {cand["id"] for cand in markup["candidates"]}
    negatives = {n["id"] for n in markup["negative_examples"]}
    by_series: dict[str, dict] = {}
    problems, missing = [], []
    for answer in key["answers"]:
        path = base / "labels" / f"answer_{answer['answer']}.labels.json"
        if not path.exists():
            missing.append(answer["answer"])
            continue
        labels = common.read_json(path)
        cards, hints = {}, {}
        for code, source_id in answer["cards"].items():
            row = (labels.get("cards") or {}).get(code)
            if not row or not row.get("claims"):
                problems.append(f"{answer['answer']}: карточка {code} без меток")
                continue
            for claim in row["claims"]:
                if claim.get("label") not in LABELS:
                    problems.append(f"{code}: неизвестная метка {claim.get('label')}")
                bad = [g for g in claim.get("gold") or [] if g not in claims]
                if bad:
                    problems.append(f"{code}: нет утверждений разметки {bad}")
            bad = [n for n in row.get("negative_violations") or [] if n not in negatives]
            if bad:
                problems.append(f"{code}: нет отрицательных примеров {bad}")
            cards[source_id] = {"claims": [{"label": c["label"], "gold": list(c.get("gold") or []), "text": c.get("text", "")}
                                           for c in row["claims"]],
                                "negative_violations": list(row.get("negative_violations") or [])}
        for code, source_id in answer["hints"].items():
            row = (labels.get("hints") or {}).get(code) or {}
            bad = [g for g in row.get("gold_candidates") or [] if g not in units]
            if bad:
                problems.append(f"{code}: нет единиц разметки {bad}")
            hints[source_id] = {"gold_candidates": [g for g in row.get("gold_candidates") or [] if g in units], "note": row.get("note", "")}
        extra = set((labels.get("cards") or {})) - set(answer["cards"])
        if extra:
            problems.append(f"{answer['answer']}: метки для несуществующих карточек {sorted(extra)}")
        by_series.setdefault(answer["series"], {})[answer["call"]] = {"cards": cards, "hints": hints}
    print(json.dumps({"answers": len(key["answers"]), "without_labels": missing, "problems": problems[:40],
                      "problems_total": len(problems)}, ensure_ascii=False, indent=1))
    if problems or missing:
        raise SystemExit(1)
    for series, calls in by_series.items():
        target = scoring / f"adjudication_{series}.json"
        common.write_json(target, {"series": series, "markup": markup.get("status"), "evaluator": args.evaluator,
                                   "blind": True, "blind_set": args.blind_set,
                                   "rules": "scoring/RULES.md (R1–R19, единые решения H1–H9)", "calls": calls})
        print("записано:", target.name, "вызовов:", len(calls))


if __name__ == "__main__":
    main()
