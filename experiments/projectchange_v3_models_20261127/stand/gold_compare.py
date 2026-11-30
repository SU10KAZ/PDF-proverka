"""Что изменил эталон инженера: показатели по трём состояниям расчёта.

  preliminary_0/  — предварительная разметка (снимок перед приёмкой эталона);
  revision_3/     — эталон инженера, метки ответов прежние (снимок редакции 3 от 30.11.2026);
  текущие итоги   — эталон инженера и перенос его решений в метки (единые решения H7–H9, редакция 4).

Ничего не оценивает сам: читает готовые итоги счёта. Пишет GOLD_V1_COMPARISON.md и gold_v1_comparison.json в корень
комплекта. Если снимка revision_3/ нет, средняя колонка не показывается.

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


def miner(summary: dict) -> dict:
    """Сводка серии поиска (miner/MINER_G1.json): единицы и основные утверждения класса «ИЗМЕНЕНИЕ», ложные утверждения."""
    out = {}
    for answer in summary["answers"]:
        if answer.get("status") != "ANSWERED":
            continue
        out.setdefault(answer["profile"], {})[answer["repeat"]] = {
            "full": answer.get("units_full"), "core": answer.get("core_claims_tp"),
            "false": (answer.get("labels") or {}).get("FP_SEMANTIC")}
    return out


def e2e(paths: dict) -> dict:
    out = {}
    for run in paths["runs"]:
        if "units_full" not in run:
            continue
        out.setdefault(run["variant"], {})[run["label"]] = {
            "found": run["units_full"]["found"], "report": run["units_full"]["published"],
            "core_report": run["core_claims"]["published"], "false_report": run["false_claims"]["published"],
            "false_found": run["false_claims"]["found"],
            "lost_search": run["places"]["SEARCH_MISSED"] + run["places"]["SEARCH_HINT_ONLY"] + run["places"]["MAPPING"],
            "lost_verification": run["places"]["LOST_VERIFICATION"], "lost_consolidation": run["places"]["LOST_CONSOLIDATION"]}
    return out


def main() -> None:
    kit = common.kit()
    before_dir = kit / "preliminary_0"
    mid_dir = kit / "revision_3"
    has_mid = (mid_dir / "miner" / "MINER_G1.json").exists()
    markup = common.read_json(common.markup_path())
    before_markup = common.read_json(kit / "scoring" / "gold" / "markup_preliminary.json")
    units = lambda m: sum(1 for c in m["candidates"] if c["class"] == MAIN)
    n0, n1 = units(before_markup), units(markup)
    c0, c1 = len(common.main_core_claims(before_markup)), len(common.main_core_claims(markup))
    stages = [("предварительная разметка", before_dir)] + ([("эталон, метки прежние (ред. 3)", mid_dir)] if has_mid else []) + \
             [("эталон, решения инженера перенесены в метки (ред. 4)" if has_mid else "эталон", kit)]
    m = [miner(common.read_json(d / "miner" / "MINER_G1.json")) for _, d in stages]
    e = [e2e(common.read_json(d / "e2e" / "E2E_UNIT_PATHS.json")) for _, d in stages]
    k = [{r["label"]: r for r in common.read_json(d / "scoring" / "consolidator_scores.json")["runs"]} for _, d in stages]
    names = [name for name, _ in stages]
    review = markup.get("engineer_review") or {}
    lines = ["# Пересчёт по эталону инженера: что изменилось", "",
             f"Действующая разметка: {markup.get('status')}.", "",
             f"Единиц класса «{MAIN}»: было {n0}, стало {n1}. Основных утверждений: было {c0}, стало {c1}.", "",
             "Расчёт показан по состояниям: " + "; ".join(names) + ". Модели при пересчётах не вызывались. "
             "В редакции 3 изменились только класс единиц и состав основных утверждений, метки ответов остались прежними. "
             "Внешняя проверка от 30.11.2026 показала, что этого недостаточно: инженер изменил и то, какие выводы засчитываются. "
             "В редакции 4 его решения перенесены в метки по единым решениям H7–H9 (`scoring/RULES.md`; правки — "
             "`scoring/harmonization_*.json`, повторная разметка вслепую — `scoring/blind/engineer_v1_transfer/`).", "",
             "## Что решил инженер", "",
             f"Утверждений в разметке — {sum(review.get('decisions', {}).values())}: "
             + ", ".join(f"«{key}» — {v}" for key, v in (review.get("decisions") or {}).items()) + ". "
             f"Отрицательных примеров подтверждено {review.get('negative_examples_confirmed')} из {len(markup['negative_examples'])}; "
             f"расхождений с прежним аудитом — {review.get('audit_differences_confirmed')}, во всех верным признано чтение по листу.", "",
             "| Что изменено | Где | Было | Стало |", "|---|---|---|---|"]
    for ch in review.get("changes", []):
        if "was" in ch:
            was = "да" if ch["was"] is True else "нет" if ch["was"] is False else ch["was"]
            now = "да" if ch["now"] is True else "нет" if ch["now"] is False else ch["now"]
            lines.append(f"| {ch['what']} | {ch['id']} | {was} | {now} |")
        else:
            lines.append(f"| {ch['what']} | {ch['id']} | — | уточнён текст: {', '.join('«было»' if x == 'old' else '«стало»' for x in ch['sides'])} |")
    lines += ["", "Указания инженера, что засчитывать и что нет (`markup_v1.json` → `rules_from_engineer`):", ""]
    lines += [f"- {rule}" for rule in markup.get("rules_from_engineer", [])]
    lines += ["", "Предложенные инженером новые утверждения (в счёт не входят: ответы моделей по ним не размечались):", ""]
    for item in markup.get("proposed_by_engineer_not_scored", []):
        lines.append(f"- {item['id']} ({item['class']}{', основное' if item.get('core') else ''}): {item['what']}")
    out = {"units_before": n0, "units_after": n1, "core_before": c0, "core_after": c1, "stages": names, "miner": {}, "e2e": {}, "consolidator": {}}
    head = " | ".join(names)
    sep = "|---|" + "---|" * len(names)

    def table(title: str, source: list[dict], key: str, target: dict, group: str) -> None:
        lines.extend(["", title, "", f"| Модель | {head} |", sep])
        for v in ORDER:
            if v not in source[0]:
                if v == "haiku55" and group == "e2e":
                    lines.append(f"| {NAMES[v]} |" + " прогоны не дошли до отчёта |" * len(names))
                continue
            order = sorted(source[0][v])
            cols = [[stage[v][x][key] for x in order] for stage in source]
            target.setdefault(v, {})[key] = cols
            lines.append(f"| {NAMES[v]} | " + " | ".join(med(c) for c in cols) + " |")

    table(f"## Поиск, отдельная серия: единиц найдено полностью (из {n0} по предварительной разметке, из {n1} по эталону)", m, "full", out["miner"], "miner")
    table(f"## Поиск, отдельная серия: основных утверждений (из {c0} по предварительной разметке, из {c1} по эталону)", m, "core", out["miner"], "miner")
    table("## Поиск, отдельная серия: ложных утверждений", m, "false", out["miner"], "miner")
    table("## Полные прогоны ЭОМ: единиц найдено полностью", e, "found", out["e2e"], "e2e")
    table("## Полные прогоны ЭОМ: единиц в отчёте", e, "report", out["e2e"], "e2e")
    table("## Полные прогоны ЭОМ: ложных утверждений среди найденного", e, "false_found", out["e2e"], "e2e")
    table("## Полные прогоны ЭОМ: ложных утверждений в отчёте", e, "false_report", out["e2e"], "e2e")
    table("## Полные прогоны ЭОМ: потеряно единиц при сведении", e, "lost_consolidation", out["e2e"], "e2e")
    lines += ["", "## Сведение, отдельная серия: единиц в отчёте", "", f"| Модель | {head} |", sep]
    for v in ORDER:
        labels = sorted(x for x in k[0] if k[0][x]["profile"] == v)
        if labels:
            cols = [[stage[x].get("units_full_published") for x in labels] for stage in k]
            out["consolidator"][v] = cols
            lines.append(f"| {NAMES[v]} | " + " | ".join(med(c) for c in cols) + " |")
    lines += ["", "Серия проверки от разметки изменений не зависит: её задания оцениваются по отдельной истинности "
              "(`inputs/verifier/VERIFIER_TRUTH.json`). Четыре чтения листа, на которых построена часть этих заданий "
              "(21,74 кВт; 51,84 / 51,84 кВт; 51 / 39,95 кВт; кабель 5×16), инженер подтвердил; сам набор заданий он не проверял."]
    common.write_json(kit / "gold_v1_comparison.json", out)
    (kit / "GOLD_V1_COMPARISON.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps({"units": [n0, n1], "core": [c0, c1], "stages": names}, ensure_ascii=False))


if __name__ == "__main__":
    main()
