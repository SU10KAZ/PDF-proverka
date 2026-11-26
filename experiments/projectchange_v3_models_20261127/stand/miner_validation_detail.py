"""Разбор проверки прослеживаемости по каждой карточке ответов Miner (без обращений к моделям).

Движок отклоняет ответ целиком по первой непрослеживаемой карточке. Здесь та же проверка выполняется по каждому
доказательству каждой карточки, чтобы было видно, сколько карточек и доказательств её не проходят и по какой причине.

Запуск: PYTHONPATH=. <venv>/python .../stand/miner_validation_detail.py
Результат: miner/VALIDATION_DETAIL.json, miner/VALIDATION_DETAIL.md
"""
from __future__ import annotations

from collections import Counter

import common
import run_miner
from backend.app.services.project_change_v3.validate import known_blocks_for_region


def reason(evidence: dict, known: dict) -> str:
    block = known.get((evidence.get("side"), evidence.get("physical_page"), evidence.get("block_id")))
    if block is None:
        same_page = [k for k in known if k[0] == evidence.get("side") and k[1] == evidence.get("physical_page")]
        return "блока с таким идентификатором нет на странице области" if same_page else "страница вне области"
    if evidence.get("block_type") != block["modality"]:
        return "тип блока не совпадает с источником"
    if evidence.get("bbox") != block["bbox"]:
        return "рамка блока не совпадает с источником"
    if evidence.get("block_type") == "GRAPHIC" and evidence.get("crop_ref") != block["graphic_crop_ref"]:
        return "ссылка на фрагмент графики не совпадает"
    return ""


def main() -> None:
    kit = common.kit()
    base = kit / "inputs" / "miner" / "G1"
    loaded = run_miner.load_input(base)
    data = loaded["data"]
    pages = run_miner.pages_for_validation(data, kit / "inputs" / "miner" / "G1_pages")
    known = known_blocks_for_region(data["frozen_region"], pages)
    rows = []
    for meta_path in sorted((kit / "miner").glob("*/*/meta.json")):
        meta = common.read_json(meta_path)
        call_dir = meta_path.parent
        attempt = meta.get("final_attempt") or meta.get("attempts") or 1
        bound_path = call_dir / f"response_bound_attempt_{attempt}.json"
        if not bound_path.exists():
            candidates = sorted(call_dir.glob("response_bound_attempt_*.json"))
            if not candidates:
                rows.append({"call": f"{call_dir.parent.name}/{call_dir.name}", "note": "ответа нет"})
                continue
            bound_path = candidates[-1]
        answer = common.read_json(bound_path)
        cards = []
        for change in answer.get("projectchanges") or []:
            reasons = Counter()
            for evidence in change.get("evidence_items") or []:
                why = reason(evidence, known)
                if why:
                    reasons[why] += 1
            cards.append({"projectchange_id": change["projectchange_id"], "evidence_items": len(change.get("evidence_items") or []),
                          "untraceable": sum(reasons.values()), "reasons": dict(reasons)})
        validation = common.read_json(call_dir / bound_path.name.replace("response_bound", "validation"))
        rows.append({"call": f"{call_dir.parent.name}/{call_dir.name}", "validation_after_binding": validation["after_binding"]["status"],
                     "cards": len(cards), "cards_untraceable": sum(1 for c in cards if c["untraceable"]),
                     "evidence_items": sum(c["evidence_items"] for c in cards),
                     "evidence_untraceable": sum(c["untraceable"] for c in cards),
                     "reasons": dict(sum((Counter(c["reasons"]) for c in cards), Counter())), "by_card": cards})
    common.write_json(kit / "miner" / "VALIDATION_DETAIL.json", {"note": "проверка движка validate_miner, разложенная по карточкам; ответ после привязки доказательств", "rows": rows})
    lines = ["# Проверка прослеживаемости доказательств по карточкам (Miner, область G1)", "",
             "Движок отклоняет ответ целиком по первой карточке с непрослеживаемым доказательством. Таблица показывает,",
             "сколько карточек и доказательств в каждом ответе эту проверку не проходят (ответ после привязки доказательств).", "",
             "| Ответ | Проверка движка | Карточек | из них с непрослеживаемым доказательством | Доказательств | из них непрослеживаемых | Причины |",
             "|---|---|---:|---:|---:|---:|---|"]
    for row in rows:
        if "note" in row:
            lines.append(f"| {row['call']} | — | — | — | — | — | {row['note']} |")
            continue
        why = "; ".join(f"{k}: {v}" for k, v in row["reasons"].items()) or "—"
        lines.append(f"| {row['call']} | {row['validation_after_binding']} | {row['cards']} | {row['cards_untraceable']} | "
                     f"{row['evidence_items']} | {row['evidence_untraceable']} | {why} |")
    (kit / "miner" / "VALIDATION_DETAIL.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines[5:]))


if __name__ == "__main__":
    main()
