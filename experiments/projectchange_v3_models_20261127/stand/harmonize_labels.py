"""Выравнивание меток разметчиков: одинаковые случаи получают одинаковое решение.

Ответы размечают несколько разметчиков; однотипные спорные случаи они решают по-разному. Файл решений
``scoring/harmonization_<набор>.json`` содержит единые решения (со ссылкой на правило или прецедент этапа 3) и перечень
правок меток. Скрипт применяет правки к файлам ``blind/<набор>/labels/``; исходные метки разметчиков сохраняются без
изменений в ``blind/<набор>/labels_original/``. Модели при этом не раскрываются: работа идёт по обезличенным кодам.

Формат правки:
  {"card": "008-C04", "ruling": "H1", "match": {"label": "FP_SEMANTIC", "text": "<подстрока текста метки>"},
   "set": {"label": "NEUTRAL", "gold": [], "note": "<что добавить в начало текста>"}, "drop_violation": "N07"}
  {"card": "015-C02", "ruling": "H3", "add": {"label": "TP", "gold": ["E05.1"], "text": "..."}}

Запуск: python .../stand/harmonize_labels.py <набор>          — применить (повторный запуск ничего не меняет)
        python .../stand/harmonize_labels.py <набор> --check  — только проверить, что всё применено
"""
from __future__ import annotations

import argparse
import shutil
import subprocess
import sys

import common


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("blind_set")
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()
    scoring = common.kit() / "scoring"
    spec = common.read_json(scoring / f"harmonization_{args.blind_set}.json")
    labels_dir = scoring / "blind" / args.blind_set / "labels"
    original = scoring / "blind" / args.blind_set / "labels_original"
    if not original.exists():
        if args.check:
            raise SystemExit("исходные метки разметчиков не сохранены — выравнивание не применялось")
        shutil.copytree(labels_dir, original)
    applied, pending, problems = 0, 0, []
    docs: dict[str, dict] = {}
    for edit in spec["edits"]:
        code = edit["card"].split("-")[0]
        path = labels_dir / f"answer_{code}.labels.json"
        doc = docs.setdefault(code, common.read_json(path))
        base = common.read_json(original / path.name)
        card, card_base = doc["cards"].get(edit["card"]), base["cards"].get(edit["card"])
        if card is None or card_base is None:
            problems.append(f"{edit['card']}: карточки нет в файле меток")
            continue
        tag = f"[{edit['ruling']}] "
        if "add" in edit:
            new = {**edit["add"], "text": tag + edit["add"]["text"]}
            if new in card["claims"]:
                applied += 1
            else:
                card["claims"].append(new)
                pending += 1
            continue
        match = edit["match"]
        hits = [i for i, c in enumerate(card_base["claims"]) if c["label"] == match["label"] and match["text"] in str(c.get("text") or "")
                and (match.get("gold") is None or sorted(c.get("gold") or []) == sorted(match["gold"]))]
        if len(hits) != 1:
            problems.append(f"{edit['card']}: исходных меток, подходящих под условие, — {len(hits)} (нужна одна)")
            continue
        source = card_base["claims"][hits[0]]
        target = {"label": edit["set"]["label"], "gold": edit["set"].get("gold", source.get("gold") or []),
                  "text": tag + edit["set"]["note"] + " | разметчик: " + source["label"] + " — " + str(source.get("text") or "")}
        if target in card["claims"]:
            applied += 1
        else:
            current = [i for i, c in enumerate(card["claims"]) if c == source]
            if len(current) != 1:
                problems.append(f"{edit['card']}: метка разметчика в рабочем файле не найдена или изменена")
                continue
            card["claims"][current[0]] = target
            pending += 1
        drop = edit.get("drop_violation")
        if drop and drop in (card.get("negative_violations") or []):
            card["negative_violations"] = [v for v in card["negative_violations"] if v != drop]
    if problems:
        print("\n".join(problems))
        return 1
    if args.check:
        print(f"правок: {len(spec['edits'])}, применено: {applied}, не применено: {pending}")
        return 1 if pending else 0
    for code, doc in docs.items():
        common.write_json(labels_dir / f"answer_{code}.labels.json", doc)
    failed = 0
    for code in sorted(docs):
        proc = subprocess.run([sys.executable, str(scoring / "labels_check.py"), str(scoring / "blind" / args.blind_set / "answers" / f"answer_{code}.json"),
                               str(labels_dir / f"answer_{code}.labels.json")], capture_output=True, text=True)
        if proc.returncode:
            failed += 1
            print(f"answer_{code}: проверка меток не пройдена\n{proc.stdout[-600:]}")
    print(f"правок: {len(spec['edits'])}, внесено сейчас: {pending}, уже было: {applied}, файлов: {len(docs)}, не прошли проверку: {failed}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
