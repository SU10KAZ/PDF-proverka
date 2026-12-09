"""Обезличенный набор для слепой разметки гибрида на эталоне ЭОМ в формате прежних сравнений.

  python blind_export.py --results <results> --run-dir <прогон с исходниками> --a2-scoring <комплект A2>/scoring \
      --hybrid eom_opus_t1:eom_opus_g1:eom_opus_r1 --hybrid ... --anchor 001 --seed 20261209

Ответ гибрида = карточки текстового прохода (кроме опровергнутых графикой) + графического + сверки остатков;
подсказки — те, что сверка оставила открытыми (не «сведено» и не «уже есть»). Контрольный ответ — уже размеченный
ответ A2t из комплекта A2 (его метки известны: по ним видно, совпадают ли новые разметчики с прежними).
Рабочая папка разметки — <results>/scoring (правила, эталон, проверка меток копируются из комплекта A2).
Ключ — <results>/scoring/blind_keys/hybrid_eom.json, разметчикам не передаётся.
"""
from __future__ import annotations

import argparse
import json
import random
import re
import shutil
from pathlib import Path

FILE_NAME = re.compile(r"\b(?:tile|crop|page)_[\w\-]+(?:\.png)?|pdf_text_layer_\w+|blk_[0-9a-f]{8,}|LEGIBLE_TILE", re.I)
CARD_KEYS = ("engineering_subject", "scope", "locations", "change_summary", "old_state", "new_state",
             "changed_parameters", "why_one_event", "confidence")
HINT_KEYS = ("kind", "engineering_subject", "suspected_change", "missing_proof_or_conflict", "old_pages", "new_pages")
REGION = {"old_pages": [37], "new_pages": [17, 18, 19]}


def scrub(v):
    if isinstance(v, str):
        return FILE_NAME.sub("[источник]", v)
    if isinstance(v, list):
        return [scrub(x) for x in v]
    if isinstance(v, dict):
        return {k: scrub(x) for k, x in v.items()}
    return v


def load_dir(d: Path, prefix: str):
    return [json.loads(f.read_text(encoding="utf-8"))["answer"] for f in sorted(d.glob(prefix + "*.json"))
            if not f.name.endswith(".error.json")]


def modality(source: Path, side: str, page: int, block: str) -> str:
    rec = json.loads((source / side.lower() / f"p{page:03d}" / "page.json").read_text(encoding="utf-8"))
    for b in rec["blocks"]:
        if b["block_id"] == block:
            return b["modality"]
    return "GRAPHIC" if block.startswith("tile") else ""


def hybrid_answer(results: Path, source: Path, t: str, g: str, r: str):
    text = load_dir(results / "text_pass" / t, "O")
    graphic = load_dir(results / "graphic_pass" / g, "G")
    residual = load_dir(results / "residual_pass" / r, "R")
    verdicts = {c["finding_id"]: c["verdict"] for a in graphic for c in a["confirmations"]}
    cards = [c for a in text for c in a["projectchanges"] if verdicts.get(c["projectchange_id"]) != "REJECTED"]
    cards += [c for a in graphic for c in a["projectchanges"]]
    cards += [c for a in residual for c in a["projectchanges"]]
    closed = {d["hint_id"] for a in residual for d in a["dispositions"]
              if d["disposition"] in ("MERGED_INTO_CHANGE", "COVERED_BY_EXISTING")}
    hints = [h for a in [*text, *graphic] for h in a["unresolved_hints"] if h["hint_id"] not in closed]
    hints += [h for a in residual for h in a.get("unresolved_hints") or []]
    return cards, hints


def to_blind(code: str, cards, hints, source: Path):
    out_cards, out_hints, key_cards, key_hints = [], [], {}, {}
    for i, c in enumerate(cards, 1):
        cid = f"{code}-C{i:02d}"
        ev = c.get("evidence_items") or []
        row = {"card": cid, **{k: scrub(c.get(k, "")) for k in CARD_KEYS},
               "old_pages": sorted({e["physical_page"] for e in ev if e["side"] == "OLD"}),
               "new_pages": sorted({e["physical_page"] for e in ev if e["side"] == "NEW"}),
               "evidence": [{"side": e["side"], "physical_page": e["physical_page"],
                             "block_type": modality(source, e["side"], e["physical_page"], e["block_id"]),
                             "relevant_fragment": scrub(e["relevant_fragment"]),
                             "evidence_role": scrub(e["evidence_role"])} for e in ev]}
        if "scope" not in c:
            row["scope"] = ""
        out_cards.append(row)
        key_cards[cid] = c["projectchange_id"]
    for i, h in enumerate(hints, 1):
        hid = f"{code}-H{i:02d}"
        out_hints.append({"hint": hid, **{k: scrub(h.get(k, "")) for k in HINT_KEYS}})
        key_hints[hid] = h["hint_id"]
    return {"answer": code, "region": REGION, "cards": out_cards, "hints": out_hints}, key_cards, key_hints


def recode(answer: dict, code: str):
    old = answer["answer"]
    text = json.dumps(answer, ensure_ascii=False).replace(f'"{old}-', f'"{code}-')
    result = json.loads(text)
    result["answer"] = code
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", required=True)
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--a2-scoring", required=True)
    ap.add_argument("--hybrid", action="append", required=True, help="метки текст:графика:остатки")
    ap.add_argument("--anchor", default="001", help="код ответа в наборе a2t_eom комплекта A2")
    ap.add_argument("--seed", type=int, default=20261209)
    ap.add_argument("--set", default="hybrid_eom", help="имя набора: blind/<набор>, blind_keys/<набор>.json")
    args = ap.parse_args()
    results, a2 = Path(args.results), Path(args.a2_scoring)
    source = Path(args.run_dir) / "project_change_v3" / "source"
    ws = results / "scoring"
    ws.mkdir(exist_ok=True)
    for name in ("RULES.md", "labels_check.py"):
        shutil.copy2(a2 / name, ws / name)
    for d in ("gold", "blind/examples"):
        if not (ws / d).exists():
            shutil.copytree(a2 / d, ws / d)

    items = [("hybrid", spec) for spec in args.hybrid] + [("anchor", args.anchor)]
    random.Random(args.seed).shuffle(items)
    blind = ws / "blind" / args.set
    (blind / "answers").mkdir(parents=True, exist_ok=True)
    (blind / "labels").mkdir(exist_ok=True)
    key = {"seed": args.seed, "answers": []}
    for i, (kind, spec) in enumerate(items, 1):
        code = f"{i:03d}"
        if kind == "hybrid":
            cards, hints = hybrid_answer(results, source, *spec.split(":"))
            answer, kc, kh = to_blind(code, cards, hints, source)
            key["answers"].append({"answer": code, "kind": "hybrid", "labels": spec, "cards": kc, "hints": kh})
        else:
            src = json.loads((a2 / "blind" / "a2t_eom" / "answers" / f"answer_{spec}.json").read_text(encoding="utf-8"))
            answer = recode(src, code)
            key["answers"].append({"answer": code, "kind": "anchor_a2t", "a2t_eom_answer": spec})
        (blind / "answers" / f"answer_{code}.json").write_text(json.dumps(answer, ensure_ascii=False, indent=1),
                                                               encoding="utf-8")
        print(code, kind, spec, "карточек", len(answer["cards"]), "подсказок", len(answer["hints"]))
    (ws / "blind_keys").mkdir(exist_ok=True)
    (ws / "blind_keys" / f"{args.set}.json").write_text(json.dumps(key, ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
