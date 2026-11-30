"""Перенос решений инженера в метки: обезличенный набор карточек для повторной разметки единиц E01 и E16.

Зачем. Эталон инженера (engineer-1) изменил не только классы единиц, но и то, какие выводы засчитываются: единица E16
стала спорной (сопоставление двух линий «Системы АСУ» с семью линиями «Автоматика» не засчитывается), утверждения
E01.4 и E01.5 стали основными, режимы «Пожар» и «Аварийный с учётом пожара» признаны сопоставимыми. Метки, поставленные
до этих решений, по затронутым карточкам пересматриваются вслепую: разметчик получает карточки без кода ответа и без
прежних меток, правила и выдержку из эталона инженера.

Запуск из корня рабочей копии:
  python .../stand/engineer_transfer_set.py build     — собрать набор scoring/blind/engineer_v1_transfer/
  python .../stand/engineer_transfer_set.py compare   — сверить ответы разметчиков между собой и с прежними метками

В набор входят (отбор формальный, по полям прежних меток и по тексту карточек, без оценки содержания):
  E16 — все карточки с меткой, у которой в gold есть E16.1 или E16.2, и все карточки, где метка без gold говорит о
        линиях «Системы АСУ» или «Автоматика»;
  E01 — все карточки, где числа обеих сторон утверждения E01.1, E01.4 или E01.5 названы, а утверждение не зачтено;
        все карточки, где рядом с итогом 531,3 названа установленная мощность вводов (542,28; 229,4);
        контрольные карточки E01 — по одной на ответ из заданного списка.
"""
from __future__ import annotations

import argparse
import json
import random
import re
from pathlib import Path

import common

SETS = ("miner_G1", "e2e_eom_final")
NAME = "engineer_v1_transfer"
SEED = 20261130
E01_NUMBERS = {"E01.1": (["795,68"], ["531,3"]),
               "E01.4": (["334,45", "570,9", "375,19", "294,02", "501,9"], ["271,4", "469,1", "308,7"]),
               "E01.5": (["260,26", "482,6", "317,63"], ["209,7", "373", "245,5"])}
ASU = re.compile(r"Систем\w* АСУ|лини\w* АСУ|ветв\w* АСУ|[Аа]втоматик", re.U)
INPUTS = re.compile(r"542,28|229,4")
CONTROL_E01 = 6      # сколько контрольных карточек E01 добавить (берутся первые по перемешанному порядку)


def has(number: str, text: str) -> bool:
    return re.search(r"(?<![\d,])" + re.escape(number) + r"(?!\d)", text) is not None


def select(scoring: Path) -> list[dict]:
    chosen = []
    for blind_set in SETS:
        for path in sorted((scoring / "blind" / blind_set / "answers").glob("answer_*.json")):
            answer = common.read_json(path)
            labels = common.read_json(scoring / "blind" / blind_set / "labels_original" / path.name.replace(".json", ".labels.json"))
            credited = {g for card in labels["cards"].values() for c in card["claims"] if c["label"] in ("TP", "DUP") for g in c.get("gold") or []}
            for card in answer["cards"]:
                claims = labels["cards"][card["card"]]["claims"]
                text = json.dumps(card, ensure_ascii=False)
                why = []
                if any(g.startswith("E16") for c in claims for g in c.get("gold") or []):
                    why.append("E16: прежняя метка с gold E16")
                elif any(not (c.get("gold") or []) and ASU.search(str(c.get("text") or "")) and "АСУД" not in str(c.get("text") or "") for c in claims):
                    why.append("E16: прежняя метка без gold говорит о линиях АСУ или автоматики")
                for claim, (olds, news) in E01_NUMBERS.items():
                    if claim not in credited and any(has(x, text) for x in olds) and any(has(x, text) for x in news):
                        why.append(f"E01: числа {claim} названы, утверждение не зачтено")
                gold_e01 = any(g.startswith("E01") for c in claims for g in c.get("gold") or [])
                if gold_e01 and INPUTS.search(text):
                    why.append("E01: названа установленная мощность вводов")
                chosen.append({"set": blind_set, "source_card": card["card"], "card": card, "why": why, "control_e01": gold_e01 and not why})
    rng = random.Random(SEED)
    controls = [c for c in chosen if c["control_e01"]]
    rng.shuffle(controls)
    keep = [c for c in chosen if c["why"]] + controls[:CONTROL_E01]
    for c in keep:
        if not c["why"]:
            c["why"] = ["E01: контрольная карточка"]
    rng.shuffle(keep)
    return keep


def build(scoring: Path) -> None:
    out = scoring / "blind" / NAME
    (out / "cards").mkdir(parents=True, exist_ok=True)
    for old in (out / "cards").glob("card_*.json"):
        old.unlink()
    markup = common.read_json(common.markup_path())
    units = [c for c in markup["candidates"] if c["id"] in ("E01", "E16")]
    slim = [{"id": u["id"], "title": u.get("title"), "class": u["class"], "class_preliminary": u.get("class_preliminary"), "disputed": u.get("disputed"),
             "claims": [{k: cl.get(k) for k in ("claim_id", "core", "what", "old", "new", "engineer_decision", "engineer_comment")} for cl in u["claims"]]}
            for u in units]
    common.write_json(out / "GOLD_ENGINEER_E01_E16.json", {
        "source": f"gold/{common.markup_path().name}, единицы E01 и E16 (эталон инженера engineer-1)",
        "units": slim,
        "rules_from_engineer": [r for r in markup.get("rules_from_engineer", []) if r.startswith(("E01", "E16"))],
        "proposed_by_engineer_not_scored": [p for p in markup.get("proposed_by_engineer_not_scored", []) if p["id"].startswith("E16")]})
    key = []
    for n, item in enumerate(select(scoring), start=1):
        code = f"T{n:02d}"
        card = {**item["card"], "card": code}
        common.write_json(out / "cards" / f"card_{code}.json", card)
        key.append({"code": code, "set": item["set"], "source_card": item["source_card"], "why": item["why"]})
    common.write_json(scoring / "blind_keys" / f"{NAME}.json", {"seed": SEED, "cards": key})
    print(f"карточек: {len(key)} → {out}")


def compare(scoring: Path) -> None:
    """Сверка по каждому утверждению эталона: прежняя метка карточки и метки разметчиков набора."""
    out = scoring / "blind" / NAME
    key = common.read_json(scoring / "blind_keys" / f"{NAME}.json")["cards"]
    answers = {p.stem.replace("labels_", ""): common.read_json(p) for p in sorted(out.glob("labels_*.json"))}
    ids = ("E01.1", "E01.2", "E01.3", "E01.4", "E01.5", "E16.1", "E16.2")

    def status(claims: list[dict]) -> dict:
        """Статус каждого утверждения эталона в карточке: TP (в т. ч. DUP) сильнее FP_SEMANTIC, тот — сильнее остальных."""
        rank = {"TP": 3, "FP_SEMANTIC": 2, "UNSUPPORTED": 1}
        state: dict[str, str] = {}
        for c in claims:
            label = "TP" if c["label"] == "DUP" else c["label"]
            for g in c.get("gold") or []:
                if g in ids and rank.get(label, 0) > rank.get(state.get(g), 0):
                    state[g] = label
        return state

    def false_claims(claims: list[dict]) -> list[str]:
        return [f"{'+'.join(c.get('gold') or []) or '-'}: {str(c.get('text') or '')[:160]}" for c in claims if c["label"] == "FP_SEMANTIC"
                and (c.get("unit") in ("E01", "E16") or any(g in ids for g in c.get("gold") or []))]

    rows = []
    for item in key:
        old = common.read_json(scoring / "blind" / item["set"] / "labels_original" / f"answer_{item['source_card'].split('-')[0]}.labels.json")
        before_claims = old["cards"][item["source_card"]]["claims"]
        row = {"code": item["code"], "set": item["set"], "source_card": item["source_card"], "why": item["why"],
               "before": status(before_claims), "before_false": false_claims(before_claims), "evaluators": {}}
        for name, doc in answers.items():
            card = (doc.get("cards") or {}).get(item["code"])
            if card is None:        # разметчик этой карточки не получал (третий разметчик размечал часть набора)
                continue
            claims = card.get("claims") or []
            row["evaluators"][name] = {"status": status(claims), "false": false_claims(claims), "doubt": card.get("doubt") or ""}
        states = [e["status"] for e in row["evaluators"].values()]
        # Согласие — по статусу каждого утверждения эталона; число меток на одно высказывание у разметчиков может различаться.
        row["agree"] = all(s == states[0] for s in states)
        votes: dict[str, int] = {}
        for s in states:
            votes[json.dumps(s, ensure_ascii=False, sort_keys=True)] = votes.get(json.dumps(s, ensure_ascii=False, sort_keys=True), 0) + 1
        row["majority"] = json.loads(max(votes, key=votes.get)) if votes else {}
        row["votes"] = sorted(votes.values(), reverse=True)
        row["changed"] = row["majority"] != row["before"] or any(len(e["false"]) != len(row["before_false"]) for e in row["evaluators"].values())
        rows.append(row)
    common.write_json(out / "COMPARE.json", {"evaluators": sorted(answers), "claim_ids": list(ids), "rows": rows,
                                             "cards": len(rows), "changed": sum(r["changed"] for r in rows),
                                             "disagree": sum(not r["agree"] for r in rows)})
    for row in rows:
        if not row["changed"] and row["agree"]:
            continue
        print(row["code"], row["set"], row["source_card"], "|", "; ".join(row["why"]), "|",
              "СОГЛАСНЫ" if row["agree"] else f"РАСХОЖДЕНИЕ, голоса {row['votes']}, большинство: {row['majority']}")
        print("    было:", row["before"], "| ложных:", len(row["before_false"]))
        for name, e in row["evaluators"].items():
            print(f"    {name}:", e["status"], "| ложных:", len(e["false"]), "|", " || ".join(e["false"])[:330], ("| сомнение: " + e["doubt"][:200]) if e["doubt"] else "")
    print(f"карточек: {len(rows)}; с изменением: {sum(r['changed'] for r in rows)}; с расхождением разметчиков: {sum(not r['agree'] for r in rows)}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=("build", "compare"))
    args = ap.parse_args()
    scoring = common.kit() / "scoring"
    build(scoring) if args.action == "build" else compare(scoring)


if __name__ == "__main__":
    main()
