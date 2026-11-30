"""Путь каждой единицы разметки по стадиям сквозного прогона ЭОМ и место потери (0 обращений к моделям).

Вход: scoring/series/e2e_eom_final (карточки области разметки после слияния и проверки, с состоянием проверки и местом
в итоговом представлении), метки scoring/adjudication_e2e_eom_final.json, разметка (gold/markup_preliminary.json или
PCV3_MARKUP), e2e/E2E_FACTS.json.

Три среза одних и тех же размеченных карточек:
  найдено     — все карточки области в результате прогона (после слияния дублей и применения вердиктов проверки);
  допущено    — карточки, которые стадия проверки допустила к публикации (VERIFIED, VERIFIED_WITH_CORRECTIONS,
                PARTIALLY_VERIFIED);
  в отчёте    — карточки, чей элемент итогового представления стоит в канале отчёта и допущен проверкой.
Исход единицы в срезе считается как в scoring/score.py: FULL — все основные утверждения единицы раскрыты (TP либо
повтор DUP), PARTIAL — часть, иначе не раскрыта. Место потери — первый срез, где единица перестала быть раскрытой
полностью: поиск (нет в карточках), проверка (карточка задержана), сведение (элемент ушёл на ручную проверку).

Ограничение: карточки размечены в том виде, в каком они стоят в результате прогона, то есть ПОСЛЕ применения вердиктов
проверки. Потеря «на поиске» включает и случаи, когда верное значение Miner испорчено исправлением проверки; отделить
одно от другого по этим меткам нельзя (ответы Miner до проверки не размечались).

Запуск: python .../stand/unit_paths.py   → e2e/E2E_UNIT_PATHS.md, e2e/E2E_UNIT_PATHS.json
"""
from __future__ import annotations

import json
import os
import statistics
from pathlib import Path

import common
from to_series import is_published, is_verified

RANK = {"MISSED": 0, "UNSUPPORTED_ONLY": 1, "PARTIAL": 2, "FULL": 3}
MAIN = "ИЗМЕНЕНИЕ"
NAMES = {"opus55": "Opus 5.5", "sonnet55": "Sonnet 5.5", "haiku55": "Haiku 5.5", "sol61": "Sol 6.1 (базовая)",
         "sol62": "Sol 6.2", "astra62": "Astra 6.2", "mixed": "Смешанная"}
ORDER = ["opus55", "sonnet55", "haiku55", "sol61", "sol62", "astra62", "mixed"]
SIGN = {"REPORT_FULL": "П", "REPORT_PARTIAL": "ч", "LOST_VERIFICATION": "В", "LOST_CONSOLIDATION": "С",
        "SEARCH_HINT_ONLY": "н", "SEARCH_MISSED": "·", "MAPPING": "М", "RUN_FAILED": "×"}


def outcome(core: list[str], state: dict[str, str]) -> str:
    states = [state.get(c) for c in core]
    if all(s == "TP" for s in states):
        return "FULL"
    if any(s == "TP" for s in states):
        return "PARTIAL"
    if any(s == "UNSUPPORTED" for s in states):
        return "UNSUPPORTED_ONLY"
    return "MISSED"


def claim_state(cards: list[dict], labels: dict) -> tuple[dict[str, str], dict[str, int], list[str]]:
    state: dict[str, str] = {}
    counts = {"TP": 0, "UNSUPPORTED": 0, "FP_SEMANTIC": 0, "DUP": 0, "OUT_OF_GOLD_PENDING": 0, "NEUTRAL": 0}
    violations: list[str] = []
    for card in cards:
        verdicts = labels["cards"][card["projectchange_id"]]
        for v in verdicts["claims"]:
            counts[v["label"]] += 1
            for claim_id in v.get("gold") or []:
                if v["label"] in ("TP", "DUP"):
                    state[claim_id] = "TP"
                elif v["label"] == "UNSUPPORTED":
                    state.setdefault(claim_id, "UNSUPPORTED")
        violations += verdicts.get("negative_violations") or []
    return state, counts, sorted(set(violations))


def med(values: list) -> str:
    values = [v for v in values if v is not None]
    if not values:
        return "—"
    m = statistics.median(values)
    m = int(m) if float(m).is_integer() else round(m, 1)
    return f"{m} ({', '.join(str(v) for v in values)})"


def main() -> None:
    kit = common.kit()
    scoring = kit / "scoring"
    markup_path = common.markup_path()
    markup = common.read_json(markup_path)
    core: dict[str, list[str]] = {}
    titles: dict[str, str] = {}
    for cand in markup["candidates"]:
        if cand["class"] != MAIN:
            continue
        titles[cand["id"]] = cand["title"]
        core[cand["id"]] = [c["claim_id"] for c in cand["claims"] if c["core"]]
    adjudication = common.read_json(scoring / "adjudication_e2e_eom_final.json")
    facts = {r["label"]: r for r in common.read_json(kit / "e2e" / "E2E_FACTS.json")["runs"] if r.get("set") == "eom"}
    runs = []
    series = scoring / "series" / "e2e_eom_final"
    done = set()
    for call in sorted(p for p in series.iterdir() if p.is_dir() and (p / "meta.json").exists()):
        meta = common.read_json(call / "meta.json")
        label = meta["label"]
        done.add(label)
        fact = facts.get(label) or {}
        row = {"call": call.name, "label": label, "variant": meta["variant"], "repeat": meta["repeat"],
               "run_status": fact.get("status"), "reason_code": fact.get("reason_code")}
        if meta.get("status") != "ANSWERED":
            row["units"] = {u: {"place": "RUN_FAILED"} for u in core}
            runs.append(row)
            continue
        response = common.read_json(call / "response_attempt_1.json")
        labels = adjudication["calls"][call.name]
        cards = response["projectchanges"]
        slices = {"found": cards, "verified": [c for c in cards if is_verified(c)], "published": [c for c in cards if is_published(c)]}
        states, counts, violations = {}, {}, {}
        for name, subset in slices.items():
            states[name], counts[name], violations[name] = claim_state(subset, labels)
        hinted = {u for h in labels["hints"].values() for u in h.get("gold_candidates") or []}
        mapped = (fact.get("mapper") or {}).get("ref_region_mapped")
        units = {}
        for unit, claims in core.items():
            o = {name: outcome(claims, states[name]) for name in slices}
            if o["published"] == "FULL":
                place = "REPORT_FULL"
            elif RANK[o["found"]] < RANK["FULL"]:
                if o["published"] == "PARTIAL":
                    place = "REPORT_PARTIAL"
                elif RANK[o["found"]] >= RANK["PARTIAL"]:
                    place = "LOST_VERIFICATION" if RANK[o["verified"]] < RANK["PARTIAL"] else "LOST_CONSOLIDATION"
                elif mapped is False:
                    place = "MAPPING"
                else:
                    place = "SEARCH_HINT_ONLY" if unit in hinted else "SEARCH_MISSED"
            elif RANK[o["verified"]] < RANK["FULL"]:
                place = "LOST_VERIFICATION"
            else:
                place = "LOST_CONSOLIDATION"
            units[unit] = {**o, "hint": unit in hinted, "place": place,
                           "found_partial_only": o["found"] == "PARTIAL",
                           # единица перестала быть раскрытой полностью, но часть её утверждений в отчёте осталась
                           "lost_but_partial_in_report": place in ("LOST_VERIFICATION", "LOST_CONSOLIDATION") and o["published"] == "PARTIAL"}
        held = [c for c in cards if not is_verified(c)]
        review = [c for c in cards if is_verified(c) and not is_published(c)]
        # Карточки, допущенные проверкой и не попавшие в отчёт на сведении: сколько из них «составные» и что в них было.
        review_cards = []
        for c in review:
            verdicts = labels["cards"][c["projectchange_id"]]["claims"]
            positive = sorted({g for v in verdicts if v["label"] in ("TP", "DUP") for g in v.get("gold") or []})
            review_cards.append({
                "card": c["projectchange_id"],
                "composite": "COMPOSITE_CARD" in (((c.get("e2e") or {}).get("consolidation") or {}).get("flags") or []),
                "positive_claims": positive, "positive_claims_main": [g for g in positive if g.split(".")[0] in core],
                "false_claims": [{"gold": v.get("gold") or [], "text": v.get("text", "")} for v in verdicts if v["label"] == "FP_SEMANTIC"]})
        composite_ids = {rc["card"] for rc in review_cards if rc["composite"]}
        with_composite, _, _ = claim_state(slices["published"] + [c for c in review if c["projectchange_id"] in composite_ids], labels)
        full_if_composite = sum(1 for claims in core.values() if outcome(claims, with_composite) == "FULL")
        row.update({
            "cards_found": len(cards), "cards_verified": len(slices["verified"]), "cards_published": len(slices["published"]),
            "cards_held_by_verification": len(held), "cards_sent_to_review_by_consolidation": len(review),
            "units_full": {name: sum(1 for u in units.values() if u[name] == "FULL") for name in slices},
            "units_partial": {name: sum(1 for u in units.values() if u[name] == "PARTIAL") for name in slices},
            "core_claims": {name: sum(1 for u, cl in core.items() for c in cl if states[name].get(c) == "TP") for name in slices},
            "false_claims": {name: counts[name]["FP_SEMANTIC"] for name in slices},
            "unsupported_claims": {name: counts[name]["UNSUPPORTED"] for name in slices},
            "out_of_markup_claims": {name: counts[name]["OUT_OF_GOLD_PENDING"] for name in slices},
            "negative_violations": violations,
            "places": {p: sum(1 for u in units.values() if u["place"] == p) for p in SIGN},
            "lost_but_partial_in_report": sum(1 for u in units.values() if u["lost_but_partial_in_report"]),
            "review_cards": review_cards, "units_full_if_composite_published": full_if_composite,
            "ref_region_mapped": mapped, "units": units})
        runs.append(row)
    # Прогоны ЭОМ, которых нет в серии (нет итогового результата): видимый пробел.
    for label, fact in sorted(facts.items()):
        if label not in done and fact.get("status") not in (None, "RUNNING"):
            runs.append({"call": None, "label": label, "variant": fact.get("profile"), "repeat": None, "run_status": fact.get("status"),
                         "reason_code": fact.get("reason_code"), "units": {u: {"place": "RUN_FAILED"} for u in core}})
    runs.sort(key=lambda r: (ORDER.index(r["variant"]) if r["variant"] in ORDER else 99, r["label"]))
    total_core = sum(len(v) for v in core.values())
    out = {"markup": str(markup_path.name), "markup_status": markup.get("status"), "units": len(core), "core_claims": total_core,
           "evaluator": adjudication.get("evaluator"), "blind": adjudication.get("blind"), "runs": runs}
    common.write_json(kit / "e2e" / "E2E_UNIT_PATHS.json", out)

    lines = ["# Сквозные прогоны ЭОМ: путь единиц разметки по стадиям и место потери", "",
             f"Разметка: {markup.get('status')}. Область разметки — схема 1.5ВРУ (OLD стр. 37 ↔ NEW стр. 17–19): "
             f"{len(core)} единиц класса «{MAIN}», {total_core} основных утверждения. Изменения документа вне этой области не оцениваются.", "",
             f"Оценщик: {adjudication.get('evaluator')}.", "",
             "Срезы: «найдено» — все карточки области в результате прогона; «допущено» — карточки, допущенные стадией проверки; "
             "«в отчёте» — карточки, чей элемент итогового представления стоит в канале отчёта. Карточки размечены после "
             "применения вердиктов проверки, поэтому потеря «на поиске» включает и случаи, когда значение испорчено исправлением.", "",
             "Как читать потери. «Найдено» — это состояние ПОСЛЕ слияния дублей и применения вердиктов проверки, а не ответ поиска: "
             "единица, которой здесь нет, могла быть пропущена поиском, потеряна при слиянии либо испорчена исправлением — разделить "
             "эти причины по комплекту нельзя. «Потеряно на проверке» и «на сведении» значит, что единица перестала быть раскрытой "
             "ПОЛНОСТЬЮ; часть её утверждений может остаться в отчёте (колонка «из потерянных осталось частично»).", "",
             "## По прогонам", "",
             "| Прогон | Модель | Карточек области: найдено / допущено / в отчёте | Единиц полностью: найдено / допущено / в отчёте | "
             "Основных утверждений: найдено / в отчёте | Ложных утверждений: найдено / в отчёте | Потеряно на поиске (нет / только подсказка) | "
             "Потеряно на проверке | Потеряно на сведении | В отчёте частично (не найдено полностью) | Из потерянных осталось частично | Нарушенные запреты в отчёте |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in runs:
        name = NAMES.get(r["variant"], str(r["variant"]))
        if "units_full" not in r:
            lines.append(f"| {r['label']} | {name} | прогон не дошёл до отчёта: {r.get('run_status')} / {r.get('reason_code')} |" + " — |" * 9)
            continue
        p = r["places"]
        lines.append(
            f"| {r['label']} | {name} | {r['cards_found']} / {r['cards_verified']} / {r['cards_published']} | "
            f"{r['units_full']['found']} / {r['units_full']['verified']} / {r['units_full']['published']} | "
            f"{r['core_claims']['found']} / {r['core_claims']['published']} | {r['false_claims']['found']} / {r['false_claims']['published']} | "
            f"{p['SEARCH_MISSED'] + p['MAPPING']} / {p['SEARCH_HINT_ONLY']} | {p['LOST_VERIFICATION']} | {p['LOST_CONSOLIDATION']} | "
            f"{p['REPORT_PARTIAL']} | {r['lost_but_partial_in_report']} | {', '.join(r['negative_violations']['published']) or '—'} |")
    lines += ["", f"## По моделям: медиана (в скобках — прогоны), из {len(core)} единиц", "",
              "| Модель | Прогонов с отчётом | Единиц полностью найдено | допущено проверкой | в отчёте | Основных утверждений в отчёте | "
              "Ложных утверждений в отчёте | Потеряно на поиске | на проверке | на сведении |", "|---|---|---|---|---|---|---|---|---|---|"]
    for variant in ORDER:
        rs_all = [r for r in runs if r["variant"] == variant]
        if not rs_all:
            continue
        rs = [r for r in rs_all if "units_full" in r]
        if not rs:
            lines.append(f"| {NAMES[variant]} | 0 из {len(rs_all)} |" + " — |" * 8)
            continue
        lines.append(
            f"| {NAMES[variant]} | {len(rs)} из {len(rs_all)} | {med([r['units_full']['found'] for r in rs])} | "
            f"{med([r['units_full']['verified'] for r in rs])} | {med([r['units_full']['published'] for r in rs])} | "
            f"{med([r['core_claims']['published'] for r in rs])} | {med([r['false_claims']['published'] for r in rs])} | "
            f"{med([r['places']['SEARCH_MISSED'] + r['places']['SEARCH_HINT_ONLY'] + r['places']['MAPPING'] for r in rs])} | "
            f"{med([r['places']['LOST_VERIFICATION'] for r in rs])} | {med([r['places']['LOST_CONSOLIDATION'] for r in rs])} |")
    lines += ["", "## Карточки, не дошедшие до отчёта на сведении", "",
              "Карточка допущена проверкой, но её элемент итогового представления стоит в канале ручной проверки. «Составная» — элемент "
              "с флагом COMPOSITE_CARD. «Верных утверждений» — число разных утверждений разметки с меткой TP или DUP в карточке (сумма по "
              "карточкам); «ложных» — меток FP_SEMANTIC. Последняя колонка — расчёт, а не опыт: сколько единиц было бы в отчёте, если бы "
              "составные карточки были опубликованы как есть, вместе с их ложными утверждениями.", "",
              "| Прогон | Модель | Карточек вне отчёта на сведении | из них составных | В составных: верных утверждений | из них основного класса | "
              "ложных утверждений | Единиц в отчёте | Единиц в отчёте, если опубликовать составные |", "|---|---|---|---|---|---|---|---|---|"]
    total = {"cards": 0, "composite": 0, "positive": 0, "positive_main": 0, "false": 0, "by_model": {}}
    for r in runs:
        if "review_cards" not in r:
            continue
        comp = [rc for rc in r["review_cards"] if rc["composite"]]
        row = (len(r["review_cards"]), len(comp), sum(len(rc["positive_claims"]) for rc in comp),
               sum(len(rc["positive_claims_main"]) for rc in comp), sum(len(rc["false_claims"]) for rc in comp))
        for key, value in zip(("cards", "composite", "positive", "positive_main", "false"), row):
            total[key] += value
        total["by_model"][r["variant"]] = total["by_model"].get(r["variant"], 0) + len(comp)
        lines.append(f"| {r['label']} | {NAMES.get(r['variant'], r['variant'])} | {row[0]} | {row[1]} | {row[2]} | {row[3]} | {row[4]} | "
                     f"{r['units_full']['published']} | {r['units_full_if_composite_published']} |")
    lines += ["", f"Всего: карточек вне отчёта на сведении — {total['cards']}, из них составных — {total['composite']} ("
              + ", ".join(f"{NAMES.get(v, v)} — {n}" for v, n in total["by_model"].items() if n) + f"); в составных верных утверждений — "
              f"{total['positive']} (основного класса — {total['positive_main']}), ложных — {total['false']}."]
    out["review_cards_total"] = total
    common.write_json(kit / "e2e" / "E2E_UNIT_PATHS.json", out)
    lines += ["", "## По единицам разметки", "",
              "П — в отчёте полностью; ч — в отчёте частично; В — найдена, задержана проверкой; С — найдена и допущена, ушла на ручную "
              "проверку при сведении; н — только подсказка; · — не найдена; М — область не сопоставлена; × — прогон не дошёл до отчёта. "
              "Знаки идут по прогонам модели в порядке таблицы выше.", "",
              "| Единица | Что изменилось | " + " | ".join(NAMES[v] for v in ORDER if any(r["variant"] == v for r in runs)) + " |",
              "|---|---|" + "---|" * sum(1 for v in ORDER if any(r["variant"] == v for r in runs))]
    for unit in core:
        cells = []
        for variant in ORDER:
            rs = [r for r in runs if r["variant"] == variant]
            if rs:
                cells.append(" ".join(SIGN[r["units"][unit]["place"]] for r in rs))
        lines.append(f"| {unit} | {titles[unit]} | " + " | ".join(cells) + " |")
    (kit / "e2e" / "E2E_UNIT_PATHS.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps({"runs": len(runs), "with_report": sum(1 for r in runs if "units_full" in r)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
