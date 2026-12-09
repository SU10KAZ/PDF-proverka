"""Оценка текстового прохода: карта страниц против карт стандартных прогонов + сводка карточек.

  python text_pass_score.py --pass-dir <results>/text_pass/<label> --ref <semantic_map.json> [--ref ...]

Эталона карты нет, поэтому сравнение идёт с картами полного перебора Sol:
* «согласие» C — пары страниц OLD×NEW, которые есть не меньше чем в половине карт;
* «объединение» U — пары хотя бы одной карты.
Полнота по новой странице: у страницы NEW из C текстовая карта даёт хотя бы одну её OLD-пару из C.
Карточки изменений здесь только считаются; их качество — по эталону, отдельно.
"""
from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path


def pairs_of(regions, old_key="old_pages", new_key="new_pages"):
    out = set()
    for r in regions:
        for a in r.get(old_key) or []:
            for b in r.get(new_key) or []:
                out.add((int(a), int(b)))
    return out


def by_new(pairs):
    m = {}
    for a, b in pairs:
        m.setdefault(b, set()).add(a)
    return m


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pass-dir", required=True)
    ap.add_argument("--ref", action="append", required=True)
    args = ap.parse_args()

    refs = [pairs_of(json.loads(Path(p).read_text(encoding="utf-8"))["regions"]) for p in args.ref]
    count = Counter(p for ref in refs for p in ref)
    consensus = {p for p, n in count.items() if n * 2 >= len(refs)}
    union = set(count)

    answers, errors = [], []
    for f in sorted(Path(args.pass_dir).glob("O*N*.json")):
        if f.name.endswith(".error.json"):
            errors.append(f.name)
            continue
        answers.append(json.loads(f.read_text(encoding="utf-8")))
    errors += [f.name for f in Path(args.pass_dir).glob("*.error.json")]
    text = set()
    for a in answers:
        text |= pairs_of(a["answer"]["page_links"])

    def new_recall(ref):
        rn, tn = by_new(ref), by_new(text)
        hit = [b for b, olds in rn.items() if tn.get(b, set()) & olds]
        miss = sorted(b for b in rn if b not in set(hit))
        return len(hit), len(rn), miss

    hc, nc, miss_c = new_recall(consensus)
    hu, nu, _ = new_recall(union)
    cards = [c for a in answers for c in a["answer"]["projectchanges"]]
    hints = [h for a in answers for h in a["answer"]["unresolved_hints"]]
    usage = Counter()
    for a in answers:
        for k, v in (a.get("usage") or {}).items():
            if isinstance(v, (int, float)):
                usage[k] += v
    report = {
        "answers": len(answers), "errors": sorted(set(errors)), "reference_maps": len(refs),
        "pairs": {"text": len(text), "consensus": len(consensus), "union": len(union),
                  "text_in_consensus": len(text & consensus), "text_in_union": len(text & union)},
        "pair_recall_consensus": round(len(text & consensus) / max(1, len(consensus)), 3),
        "pair_recall_union": round(len(text & union) / max(1, len(union)), 3),
        "text_pairs_outside_union": round(len(text - union) / max(1, len(text)), 3),
        "new_page_recall_consensus": f"{hc}/{nc}", "new_page_recall_union": f"{hu}/{nu}",
        "new_pages_missed_consensus": miss_c[:80],
        "cards": len(cards), "cards_needs_image": sum(bool(c.get("needs_image_confirmation")) for c in cards),
        "hints": len(hints), "check_errors": sum(len(a.get("check_errors") or []) for a in answers),
        "usage": dict(usage), "seconds": [a.get("seconds") for a in answers],
    }
    print(json.dumps(report, ensure_ascii=False, indent=1))
    (Path(args.pass_dir) / "score.json").write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
