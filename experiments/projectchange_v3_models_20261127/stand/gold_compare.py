"""Что изменил эталон инженера: показатели до (предварительная разметка) и после (действующая разметка).

Сравнивает снимок расчёта по предварительной разметке (``preliminary_0/``, сделан перед приёмкой эталона) с текущими
итогами комплекта. Ничего не оценивает сам: читает готовые итоги счёта. Пишет GOLD_V1_COMPARISON.md и
gold_v1_comparison.json в корень комплекта.

Запуск: python .../stand/gold_compare.py
"""
from __future__ import annotations

import json
import statistics

import common

ORDER = ["opus55", "sonnet55", "haiku55", "sol61", "sol62", "astra62"]
NAMES = {"opus55": "Opus 5.5", "sonnet55": "Sonnet 5.5", "haiku55": "Haiku 5.5", "sol61": "Sol 6.1 (базовая)",
         "sol62": "Sol 6.2", "astra62": "Astra 6.2"}
MAIN = "ИЗМЕНЕНИЕ"


def med(values: list) -> str:
    values = [v for v in values if v is not None]
    if not values:
        return "—"
    m = statistics.median(values)
    m = int(m) if float(m).is_integer() else round(m, 1)
    return f"{m} ({', '.join(str(v) for v in values)})"


def miner(scores: dict) -> dict:
    out = {}
    for call in scores["calls"]:
        if call.get("status") != "ANSWERED":
            continue
        pc = call["per_class"].get(MAIN, {})
        out.setdefault(call["variant"], {})[call["repeat"]] = {"full": pc.get("FULL"), "partial": pc.get("PARTIAL"),
                                                             "core": call.get("core_claims_tp")}
    return out


def e2e(paths: dict) -> dict:
    out = {}
    for run in paths["runs"]:
        if "units_full" not in run:
            continue
        out.setdefault(run["variant"], {})[run["label"]] = {
            "found": run["units_full"]["found"], "report": run["units_full"]["published"],
            "core_report": run["core_claims"]["published"], "false_report": run["false_claims"]["published"],
            "lost_search": run["places"]["SEARCH_MISSED"] + run["places"]["SEARCH_HINT_ONLY"] + run["places"]["MAPPING"],
            "lost_verification": run["places"]["LOST_VERIFICATION"], "lost_consolidation": run["places"]["LOST_CONSOLIDATION"]}
    return out


def main() -> None:
    kit = common.kit()
    before_dir = kit / "preliminary_0"
    markup = common.read_json(common.markup_path())
    before_markup = common.read_json(kit / "scoring" / "gold" / "markup_preliminary.json")
    units = lambda m: sum(1 for c in m["candidates"] if c["class"] == MAIN)
    n0, n1 = units(before_markup), units(markup)
    c0, c1 = len(common.main_core_claims(before_markup)), len(common.main_core_claims(markup))
    m0 = miner(common.read_json(before_dir / "scoring" / "scores_miner_G1.json"))
    m1 = miner(common.read_json(kit / "scoring" / "scores_miner_G1.json"))
    e0 = e2e(common.read_json(before_dir / "e2e" / "E2E_UNIT_PATHS.json"))
    e1 = e2e(common.read_json(kit / "e2e" / "E2E_UNIT_PATHS.json"))
    k0 = {r["label"]: r for r in common.read_json(before_dir / "scoring" / "consolidator_scores.json")["runs"]}
    k1 = {r["label"]: r for r in common.read_json(kit / "scoring" / "consolidator_scores.json")["runs"]}
    review = markup.get("engineer_review") or {}
    lines = ["# Пересчёт по эталону инженера: что изменилось", "",
             f"Действующая разметка: {markup.get('status')}.", "",
             f"Единиц класса «{MAIN}»: было {n0}, стало {n1}. Основных утверждений: было {c0}, стало {c1}. "
             "Ответы моделей и метки разметчиков не менялись: изменились только класс единиц и состав основных утверждений "
             "в разметке, поэтому пересчёт выполнен без обращений к моделям и без переразметки.", "",
             "## Что решил инженер", "",
             f"Утверждений в разметке — {sum(review.get('decisions', {}).values())}: "
             + ", ".join(f"«{k}» — {v}" for k, v in (review.get("decisions") or {}).items()) + ". "
             f"Отрицательных примеров подтверждено {review.get('negative_examples_confirmed')} из {len(markup['negative_examples'])}; "
             f"расхождений с прежним аудитом — {review.get('audit_differences_confirmed')}, во всех верным признано чтение по листу.", "",
             "| Что изменено | Где | Было | Стало |", "|---|---|---|---|"]
    for ch in review.get("changes", []):
        if "was" in ch:
            was = "да" if ch["was"] is True else "нет" if ch["was"] is False else ch["was"]
            now = "да" if ch["now"] is True else "нет" if ch["now"] is False else ch["now"]
            lines.append(f"| {ch['what']} | {ch['id']} | {was} | {now} |")
        else:
            lines.append(f"| {ch['what']} | {ch['id']} | — | уточнён текст: {', '.join('«было»' if s == 'old' else '«стало»' for s in ch['sides'])} |")
    lines += ["", "Предложенные инженером новые утверждения (в счёт не входят: ответы моделей по ним не размечались):", ""]
    for item in markup.get("proposed_by_engineer_not_scored", []):
        lines.append(f"- {item['id']} ({item['class']}): {item['what']}")
    lines += ["", "## Поиск, отдельная серия: единиц найдено полностью", "",
              f"| Модель | По предварительной разметке, из {n0} | По эталону, из {n1} |", "|---|---|---|"]
    out = {"units_before": n0, "units_after": n1, "core_before": c0, "core_after": c1, "miner": {}, "e2e": {}, "consolidator": {}}
    for v in ORDER:
        if v in m0:
            a = [m0[v][r]["full"] for r in sorted(m0[v])]
            b = [m1[v][r]["full"] for r in sorted(m1[v])]
            out["miner"][v] = {"before": a, "after": b}
            lines.append(f"| {NAMES[v]} | {med(a)} | {med(b)} |")
    lines += ["", "## Полные прогоны ЭОМ: единиц найдено и в отчёте", "",
              f"| Модель | Найдено: предварительная, из {n0} | Найдено: эталон, из {n1} | В отчёте: предварительная | В отчёте: эталон | "
              "Ложных утверждений в отчёте (не изменилось) | Потеряно при сведении: эталон |", "|---|---|---|---|---|---|---|"]
    for v in ORDER:
        if v in e0:
            labels = sorted(e0[v])
            row = {k: ([e0[v][x][k] for x in labels], [e1[v][x][k] for x in labels]) for k in ("found", "report", "false_report", "lost_consolidation")}
            out["e2e"][v] = {k: {"before": a, "after": b} for k, (a, b) in row.items()}
            lines.append(f"| {NAMES[v]} | {med(row['found'][0])} | {med(row['found'][1])} | {med(row['report'][0])} | {med(row['report'][1])} | "
                         f"{med(row['false_report'][1])} | {med(row['lost_consolidation'][1])} |")
        elif v == "haiku55":
            lines.append(f"| {NAMES[v]} | прогоны не дошли до отчёта | — | — | — | — | — |")
    lines += ["", "## Сведение, отдельная серия: единиц в отчёте", "",
              "| Модель | По предварительной разметке | По эталону |", "|---|---|---|"]
    for v in ORDER:
        labels = sorted(x for x in k0 if k0[x]["profile"] == v)
        if labels:
            a = [k0[x].get("units_full_published") for x in labels]
            b = [k1[x].get("units_full_published") for x in labels]
            out["consolidator"][v] = {"before": a, "after": b}
            lines.append(f"| {NAMES[v]} | {med(a)} | {med(b)} |")
    lines += ["", "Серия проверки от разметки изменений не зависит: её задания оцениваются по отдельной истинности "
              "(`inputs/verifier/VERIFIER_TRUTH.json`). Четыре чтения листа, на которых построена часть этих заданий "
              "(21,74 кВт; 51,84 / 51,84 кВт; 51 / 39,95 кВт; кабель 5×16), инженер подтвердил; сам набор заданий он не проверял."]
    common.write_json(kit / "gold_v1_comparison.json", out)
    (kit / "GOLD_V1_COMPARISON.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps({"units": [n0, n1], "core": [c0, c1]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
