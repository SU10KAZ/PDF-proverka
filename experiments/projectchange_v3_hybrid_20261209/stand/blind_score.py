"""Счёт по меткам разметчика: исход единиц класса «ИЗМЕНЕНИЕ» по основным утверждениям, как в score.py прежних
сравнений (FULL — все основные утверждения единицы имеют TP; PARTIAL — часть; UNSUPPORTED_ONLY; MISSED).

  python blind_score.py <scoring> <набор> <папка меток> [<папка меток> ...]
Несколько папок меток (разные разметчики) считаются отдельно, расхождения по единицам выводятся.
"""
from __future__ import annotations

from collections import Counter
import json
from pathlib import Path
import sys


def outcome(labels: dict, units: dict) -> dict:
    tp, uns = set(), set()
    counts = Counter()
    for card in labels["cards"].values():
        for claim in card["claims"]:
            counts[claim["label"]] += 1
            if claim["label"] == "TP":
                tp |= set(claim.get("gold") or [])
            elif claim["label"] == "UNSUPPORTED":
                uns |= set(claim.get("gold") or [])
    hinted = {u for h in labels.get("hints", {}).values() for u in h.get("gold_candidates") or []}
    result = {}
    for uid, core in units.items():
        hit = [c for c in core if c in tp]
        if len(hit) == len(core):
            result[uid] = "FULL"
        elif hit:
            result[uid] = "PARTIAL"
        elif any(c in uns for c in core):
            result[uid] = "UNSUPPORTED_ONLY"
        else:
            result[uid] = "MISSED" + (" (подсказкой)" if uid in hinted else "")
    return {"units": result, "labels": dict(counts),
            "full": sum(v == "FULL" for v in result.values()), "partial": sum(v == "PARTIAL" for v in result.values())}


def main():
    scoring, name, *dirs = sys.argv[1:]
    scoring = Path(scoring)
    active = json.loads((scoring / "gold" / "ACTIVE.json").read_text(encoding="utf-8"))
    markup = json.loads((scoring / "gold" / active["markup"]).read_text(encoding="utf-8"))
    units = {c["id"]: [x["claim_id"] for x in c["claims"] if x.get("core")]
             for c in markup["candidates"] if c["class"] == "ИЗМЕНЕНИЕ"}
    key = json.loads((scoring / "blind_keys" / f"{name}.json").read_text(encoding="utf-8"))
    report = {}
    for d in dirs:
        for f in sorted(Path(d).glob("answer_*.labels.json")):
            labels = json.loads(f.read_text(encoding="utf-8"))
            meta = next(a for a in key["answers"] if a["answer"] == labels["answer"])
            res = outcome(labels, units)
            report.setdefault(labels["answer"], {"kind": meta["kind"], "spec": meta.get("labels") or meta.get(
                "a2t_eom_answer"), "raters": {}})["raters"][Path(d).name] = res
    for code, row in sorted(report.items()):
        print(f"{code} {row['kind']} {row['spec']}")
        rs = row["raters"]
        for r, res in rs.items():
            print(f"   {r}: полностью {res['full']}, частично {res['partial']} из {len(units)}; метки {res['labels']}")
        if len(rs) > 1:
            names = list(rs)
            diff = {u: [rs[n]['units'][u] for n in names] for u in units
                    if len({rs[n]['units'][u] for n in names}) > 1}
            print(f"   расхождения: {diff or 'нет'}")
    out = scoring / f"scores_{name}.json"
    out.write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
