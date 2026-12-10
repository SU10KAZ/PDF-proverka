"""Обезличенный набор из сквозных прогонов гибрида (серия scoring/series/e2e_eom_final, область OLD 37 ↔ NEW 17–19).

  python blind_export_e2e.py --results <results> --a2-scoring <комплект A2>/scoring --run <имя вызова серии> ...
      --anchor 001 --seed 20261210 --set hybrid_e2e_eom
Формат ответа — как у набора hybrid_eom_v2 (blind_export.py); контрольный ответ — размеченный ответ A2t.
"""
from __future__ import annotations

import argparse
import json
import random
from pathlib import Path

from blind_export import CARD_KEYS, HINT_KEYS, REGION, recode, scrub


def blind(code: str, response: dict):
    cards, hints, kc, kh = [], [], {}, {}
    for i, c in enumerate(response["projectchanges"], 1):
        cid = f"{code}-C{i:02d}"
        ev = c.get("evidence_items") or []
        row = {"card": cid, **{k: scrub(c.get(k, "")) for k in CARD_KEYS},
               "old_pages": sorted({e["physical_page"] for e in ev if e["side"] == "OLD"}),
               "new_pages": sorted({e["physical_page"] for e in ev if e["side"] == "NEW"}),
               "evidence": [{"side": e["side"], "physical_page": e["physical_page"], "block_type": e.get("block_type", ""),
                             "relevant_fragment": scrub(e.get("relevant_fragment", "")),
                             "evidence_role": scrub(e.get("evidence_role", ""))} for e in ev]}
        cards.append(row)
        kc[cid] = c["projectchange_id"]
    for i, h in enumerate(response["unresolved_hints"], 1):
        hid = f"{code}-H{i:02d}"
        hints.append({"hint": hid, **{k: scrub(h.get(k, "")) for k in HINT_KEYS}})
        kh[hid] = h["hint_id"]
    return {"answer": code, "region": REGION, "cards": cards, "hints": hints}, kc, kh


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", required=True)
    ap.add_argument("--a2-scoring", required=True)
    ap.add_argument("--run", action="append", required=True)
    ap.add_argument("--anchor", default="001")
    ap.add_argument("--seed", type=int, default=20261210)
    ap.add_argument("--set", default="hybrid_e2e_eom")
    a = ap.parse_args()
    ws, a2 = Path(a.results) / "scoring", Path(a.a2_scoring)
    items = [("run", r) for r in a.run] + [("anchor", a.anchor)]
    random.Random(a.seed).shuffle(items)
    out = ws / "blind" / a.set
    (out / "answers").mkdir(parents=True, exist_ok=True)
    key = {"seed": a.seed, "answers": []}
    for i, (kind, spec) in enumerate(items, 1):
        code = f"{i:03d}"
        if kind == "run":
            resp = json.loads((ws / "series" / "e2e_eom_final" / spec / "response_attempt_1.json").read_text("utf-8"))
            answer, kc, kh = blind(code, resp)
            key["answers"].append({"answer": code, "kind": "hybrid_e2e", "run": spec, "cards": kc, "hints": kh})
        else:
            src = json.loads((a2 / "blind" / "a2t_eom" / "answers" / f"answer_{spec}.json").read_text("utf-8"))
            answer = recode(src, code)
            key["answers"].append({"answer": code, "kind": "anchor_a2t", "a2t_eom_answer": spec})
        (out / "answers" / f"answer_{code}.json").write_text(json.dumps(answer, ensure_ascii=False, indent=1), "utf-8")
        print(code, "карточек", len(answer["cards"]), "подсказок", len(answer["hints"]))
    (ws / "blind_keys" / f"{a.set}.json").write_text(json.dumps(key, ensure_ascii=False, indent=1), "utf-8")


if __name__ == "__main__":
    main()
