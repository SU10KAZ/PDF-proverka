"""Проверка файла меток обезличенного ответа (без ключа соответствия, 0 обращений к моделям).

Запуск: python labels_check.py <answers/answer_NNN.json> <labels/answer_NNN.labels.json> [--markup gold/markup_preliminary.json]
Код возврата 0 — файл меток пригоден для счёта.
"""
import argparse
import json
from collections import Counter
from pathlib import Path

LABELS = {"TP", "UNSUPPORTED", "FP_SEMANTIC", "DUP", "OUT_OF_GOLD_PENDING", "NEUTRAL"}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("answer")
    ap.add_argument("labels")
    ap.add_argument("--markup", default=str(Path(__file__).resolve().parent / "gold" / "markup_preliminary.json"))
    args = ap.parse_args()
    answer = json.loads(Path(args.answer).read_text(encoding="utf-8"))
    labels = json.loads(Path(args.labels).read_text(encoding="utf-8"))
    markup = json.loads(Path(args.markup).read_text(encoding="utf-8"))
    claims = {c["claim_id"] for cand in markup["candidates"] for c in cand["claims"]}
    units = {cand["id"] for cand in markup["candidates"]}
    negatives = {n["id"] for n in markup["negative_examples"]}
    problems, counts = [], Counter()
    cards = {c["card"] for c in answer["cards"]}
    hints = {h["hint"] for h in answer["hints"]}
    if labels.get("answer") != answer["answer"]:
        problems.append(f"поле answer: {labels.get('answer')} вместо {answer['answer']}")
    for card in sorted(cards):
        row = (labels.get("cards") or {}).get(card)
        if not row or not row.get("claims"):
            problems.append(f"карточка {card} без меток")
            continue
        for claim in row["claims"]:
            counts[claim.get("label")] += 1
            if claim.get("label") not in LABELS:
                problems.append(f"{card}: неизвестная метка {claim.get('label')}")
            bad = [g for g in claim.get("gold") or [] if g not in claims]
            if bad:
                problems.append(f"{card}: нет утверждений разметки {bad} (нужен вид E01.1)")
            if claim.get("label") == "TP" and not claim.get("gold"):
                problems.append(f"{card}: метка TP без утверждения разметки")
            if claim.get("label") != "TP" and not str(claim.get("text") or "").strip():
                problems.append(f"{card}: метка {claim.get('label')} без пояснения в поле text")
        bad = [n for n in row.get("negative_violations") or [] if n not in negatives]
        if bad:
            problems.append(f"{card}: нет отрицательных примеров {bad}")
    for extra in sorted(set(labels.get("cards") or {}) - cards):
        problems.append(f"метки для несуществующей карточки {extra}")
    for hint in sorted(hints):
        row = (labels.get("hints") or {}).get(hint)
        if row is None:
            problems.append(f"подсказка {hint} не размечена (нужна запись, пусть с пустым списком)")
            continue
        bad = [g for g in row.get("gold_candidates") or [] if g not in units]
        if bad:
            problems.append(f"{hint}: нет единиц разметки {bad} (нужен вид E20)")
    print(json.dumps({"answer": answer["answer"], "cards": len(cards), "hints": len(hints), "labels": dict(counts),
                      "problems": problems}, ensure_ascii=False, indent=1))
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
