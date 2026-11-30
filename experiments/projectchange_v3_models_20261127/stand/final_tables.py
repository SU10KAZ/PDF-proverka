"""Итоговые таблицы комплекта: по модели, набору и повтору и сводка по моделям (0 обращений к моделям).

Собирает уже посчитанные итоги — ничего не оценивает сам:
  e2e/E2E_FACTS.json                      факты сквозных прогонов (analyze_e2e.py)
  e2e/E2E_UNIT_PATHS.json                 единицы разметки по стадиям (unit_paths.py); если файла нет — качество «не размечено»
  miner/MINER_G1.json                     изолированная серия Miner (miner_report.py)
  scoring/verifier_verifier_scores.json   изолированная серия Verifier (score_verifier.py)
  scoring/consolidator_scores.json        изолированная серия Consolidator (score_consolidator.py)

Пишет FINAL_TABLE.md, final_table_runs.csv и final_table_models.json в корень комплекта. Пустое значение в CSV — данных
нет; причина названа в колонке ``note`` либо в сноске таблицы. Стоимость в долларах — расчёт CLI Claude; Codex CLI
стоимость не сообщает, в доллары она не пересчитывается.

Запуск: python .../stand/final_tables.py
"""
from __future__ import annotations

import csv
import json
import statistics

import common

ORDER = ["opus55", "sonnet55", "haiku55", "sol61", "sol62", "astra62", "mixed"]
NAMES = {"opus55": "Opus 5.5", "sonnet55": "Sonnet 5.5", "haiku55": "Haiku 5.5", "sol61": "Sol 6.1 (базовая)",
         "sol62": "Sol 6.2", "astra62": "Astra 6.2", "mixed": "Смешанная"}
SETS = {"eom": "ЭОМ Stories", "control272": "ИОС3.1 объекта 272"}
EXPECTED = {"eom": 3, "control272": 2}


def num(value, digits=1, scale=1.0) -> str:
    if value is None:
        return "—"
    v = value / scale
    text = f"{v:.{digits}f}".replace(".", ",")
    return text


def mm(values: list, digits=1, scale=1.0) -> str:
    """Медиана (минимум–максимум); при одном значении — оно само с пометкой."""
    values = [v for v in values if v is not None]
    if not values:
        return "—"
    if len(values) == 1:
        return f"{num(values[0], digits, scale)} (1 прогон)"
    return f"{num(statistics.median(values), digits, scale)} ({num(min(values), digits, scale)}–{num(max(values), digits, scale)})"


def main() -> None:
    kit = common.kit()
    facts = common.read_json(kit / "e2e" / "E2E_FACTS.json")["runs"]
    paths_file = kit / "e2e" / "E2E_UNIT_PATHS.json"
    paths = common.read_json(paths_file) if paths_file.exists() else None
    path_by_label = {r["label"]: r for r in (paths or {}).get("runs", [])}
    units_total = (paths or {}).get("units")
    claims_total = (paths or {}).get("core_claims")

    rows = []
    for r in facts:
        if r.get("status") in (None, "RUNNING"):
            continue
        variant = r.get("profile")
        journal = r.get("journal") or {}
        label = r["label"]
        repeat = label.rsplit("_", 1)[1][1:] if "_" in label else ""
        p = path_by_label.get(label) or {}
        scored = "units_full" in p
        mandatory = (r.get("mandatory") or {})
        note = []
        if r.get("status") == "FAILED":
            note.append(f"прогон не дошёл до отчёта: {r.get('reason_code')}; время и расход — до отказа")
        unknown = journal.get("launches_usage_unknown") or 0
        if unknown:
            note.append(f"расход неполный: {unknown} попытка без счётчиков, показана только известная часть токенов")
        if r.get("set") != "eom":
            note.append("разметки для набора нет: качество не оценивается")
        elif not scored and r.get("status") != "FAILED":
            note.append("отчёт не размечен")
        if journal.get("cost_usd_cli_estimate") is None:
            note.append("стоимость: Codex CLI не сообщает")
        elif r.get("routes"):
            note.append("стоимость — только вызовы Claude")
        rows.append({
            "variant": variant, "model": NAMES.get(variant, variant), "set": r.get("set"), "object": SETS.get(r.get("set"), r.get("set")),
            "repeat": repeat, "label": label, "status": r.get("status"), "reason_code": r.get("reason_code"),
            "started_utc": r.get("started"), "minutes_to_report": round(r["wall_s_to_report"] / 60, 1) if r.get("wall_s_to_report") else None,
            # Сводки считаются по неокруглённым секундам: округление каждой длительности до медианы смещает итог.
            "seconds_to_report": r.get("wall_s_to_report"), "usage_incomplete": bool(unknown),
            "calls": journal.get("calls"), "calls_error": journal.get("calls_error"), "waits": journal.get("waits"),
            "truncated_requests": journal.get("truncated_requests"),
            "input_tokens": journal.get("input_tokens"), "cached_input_tokens": journal.get("cached_input_tokens"),
            "output_tokens": journal.get("output_tokens"), "reasoning_tokens": journal.get("reasoning_tokens"),
            "cost_usd_cli_estimate": journal.get("cost_usd_cli_estimate"),
            "cards_miner": (r.get("miner") or {}).get("cards_before_dedupe"), "cards_result": (r.get("result") or {}).get("cards"),
            "report_items": r.get("published_items") if r.get("status") != "FAILED" else None,
            "review_items": r.get("review_items") if r.get("status") != "FAILED" else None,
            "mandatory_ok": mandatory.get("all_ok"),
            "stage_models_confirmed": (r.get("one_model_on_every_stage") or {}).get("assigned_models_confirmed"),
            "units_found": p["units_full"]["found"] if scored else None,
            "units_verified": p["units_full"]["verified"] if scored else None,
            "units_in_report": p["units_full"]["published"] if scored else None,
            "units_partial_in_report": p["units_partial"]["published"] if scored else None,
            "core_claims_in_report": p["core_claims"]["published"] if scored else None,
            "false_claims_in_report": p["false_claims"]["published"] if scored else None,
            "lost_search": (p["places"]["SEARCH_MISSED"] + p["places"]["SEARCH_HINT_ONLY"] + p["places"]["MAPPING"]) if scored else None,
            "lost_verification": p["places"]["LOST_VERIFICATION"] if scored else None,
            "lost_consolidation": p["places"]["LOST_CONSOLIDATION"] if scored else None,
            "core_claims_found": p["core_claims"]["found"] if scored else None,
            "false_claims_found": p["false_claims"]["found"] if scored else None,
            "unsupported_claims_in_report": p["unsupported_claims"]["published"] if scored else None,
            "out_of_markup_claims_in_report": p["out_of_markup_claims"]["published"] if scored else None,
            "region_cards_found": p["cards_found"] if scored else None,
            "region_cards_held_by_verification": p["cards_held_by_verification"] if scored else None,
            "region_cards_sent_to_review": p["cards_sent_to_review_by_consolidation"] if scored else None,
            "negative_violations_in_report": ", ".join(p["negative_violations"]["published"]) if scored else None,
            "verdicts": json.dumps((r.get("verification") or {}).get("verdicts") or {}, ensure_ascii=False) if r.get("status") != "FAILED" else None,
            "structured_output_rejected": journal.get("structured_output_rejected"),
            "stage_shares": {name: {"input_tokens": st.get("input_tokens"), "calls_sum_s": st.get("calls_sum_s"), "calls": st.get("calls")}
                             for name, st in (r.get("stages") or {}).items()},
            "note": "; ".join(note)})
    rows.sort(key=lambda x: (ORDER.index(x["variant"]) if x["variant"] in ORDER else 99, x["set"] != "eom", x["label"]))
    with (kit / "final_table_runs.csv").open("w", encoding="utf-8", newline="") as fh:
        fields = [k for k in rows[0].keys() if k != "stage_shares"]
        writer = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    quality_note = (f"единицы — из {units_total}, основные утверждения — из {claims_total}; разметка: {paths.get('markup_status')}"
                    if paths else "сквозные отчёты не размечены")
    lines = ["# Итоговая таблица сравнения моделей ProjectChange V3 (вариант A1)", "",
             "Собрана скриптом `code/stand/final_tables.py` из итогов расчётов комплекта; те же строки — в `final_table_runs.csv`.", "",
             f"Качество сквозных отчётов оценивается только на ЭОМ и только в области разметки (схема 1.5ВРУ): {quality_note}. "
             "Для ИОС3.1 объекта 272 разметки нет — там только факты прохождения. «—» означает, что данных нет; причина — в колонке "
             "примечаний файла CSV. Стоимость — расчёт CLI Claude; Codex CLI стоимость не сообщает. У прогонов, не дошедших до отчёта, "
             "время и расход показаны до отказа; «не менее» — расход известен не полностью. Медианы считаются по неокруглённым значениям.", "",
             "## 1. Сквозные прогоны: модель, набор, повтор", "",
             "### 1а. Ход и расход", "",
             "| Модель | Набор | Повтор | Исход | Время до отчёта, мин | Обращений (неуспешных; обрезанных ответов; ожиданий лимита) | Вход, млн ток. (из кэша) | Выход, тыс. ток. | "
             "Расч. стоимость CLI, $ | Карточек после проверки | Пунктов в отчёте | На ручной проверке | Единиц в отчёте | "
             "Осн. утв. в отчёте | Ложных утв. в отчёте | Потеряно: поиск / проверка / сведение | Обязательные условия |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for x in rows:
        outcome = "дошёл до отчёта" if x["status"] != "FAILED" else f"не дошёл: {x['reason_code']}"
        lost = (f"{x['lost_search']} / {x['lost_verification']} / {x['lost_consolidation']}" if x["lost_search"] is not None
                else ("нет разметки" if x["set"] != "eom" else "—"))
        q = lambda v: str(v) if v is not None else ("нет разметки" if x["set"] != "eom" else "—")
        mandatory = "—" if x["mandatory_ok"] is None else ("выполнены" if x["mandatory_ok"] else "НЕ выполнены")
        lines.append(
            f"| {x['model']} | {x['object']} | {x['repeat']} | {outcome} | {num(x['minutes_to_report'])} | "
            f"{x['calls']} ({x['calls_error']}; {x['truncated_requests']}; {x['waits']}) | "
            f"{'не менее ' if x['usage_incomplete'] else ''}{num(x['input_tokens'], 2, 1e6)} ({num(x['cached_input_tokens'], 2, 1e6)}) | "
            f"{'не менее ' if x['usage_incomplete'] else ''}{num(x['output_tokens'], 0, 1e3)} | {num(x['cost_usd_cli_estimate'], 2)} | {q(x['cards_result']) if x['status'] != 'FAILED' else '—'} | "
            f"{q(x['report_items']) if x['status'] != 'FAILED' else '—'} | {q(x['review_items']) if x['status'] != 'FAILED' else '—'} | "
            f"{q(x['units_in_report'])} | {q(x['core_claims_in_report'])} | {q(x['false_claims_in_report'])} | {lost} | {mandatory} |")

    lines += ["", "### 1б. Качество на области разметки (только ЭОМ; единицы — из " + str(units_total) + ", основные утверждения — из " + str(claims_total) + ")", "",
              "Срезы: «найдено» — все карточки области в результате прогона; «в отчёте» — карточки в канале отчёта. Истинность вердиктов "
              "проверки в сквозных прогонах не размечалась: ложные подтверждения и ошибочные исправления по проходам — в таблице 2б; "
              "здесь показаны вердикты прогона и ложные утверждения, дошедшие до отчёта.", "",
              "| Модель | Повтор | Единиц полностью: найдено / в отчёте | Частично в отчёте | Осн. утверждений: найдено / в отчёте | "
              "Ложных утверждений: найдено / в отчёте | Недоказанных в отчёте | Вне разметки в отчёте | Потеряно единиц: поиск / проверка / сведение | "
              "Карточек области: всего / задержано проверкой / на ручной проверке | Вердикты проверки в прогоне | Нарушенные запреты в отчёте |",
              "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    short = {"CONFIRMED": "подтв.", "CORRECTED": "испр.", "CONFLICT": "конфликт", "UNREADABLE": "нечит."}
    for x in rows:
        if x["set"] != "eom":
            continue
        if x["units_in_report"] is None:
            lines.append(f"| {x['model']} | {x['repeat']} | прогон не дошёл до отчёта: {x['reason_code']} |" + " — |" * 9)
            continue
        verdicts = json.loads(x["verdicts"] or "{}")
        lines.append(
            f"| {x['model']} | {x['repeat']} | {x['units_found']} / {x['units_in_report']} | {x['units_partial_in_report']} | "
            f"{x['core_claims_found']} / {x['core_claims_in_report']} | {x['false_claims_found']} / {x['false_claims_in_report']} | "
            f"{x['unsupported_claims_in_report']} | {x['out_of_markup_claims_in_report']} | "
            f"{x['lost_search']} / {x['lost_verification']} / {x['lost_consolidation']} | "
            f"{x['region_cards_found']} / {x['region_cards_held_by_verification']} / {x['region_cards_sent_to_review']} | "
            f"{', '.join(f'{short.get(k, k)} {v}' for k, v in verdicts.items()) or '—'} | {x['negative_violations_in_report'] or '—'} |")

    # Сводка по моделям
    miner = common.read_json(kit / "miner" / "MINER_G1.json")
    verifier_scores = common.read_json(kit / "scoring" / "verifier_verifier_scores.json")
    verifier = verifier_scores["selection"]
    consolidator_scores = common.read_json(kit / "scoring" / "consolidator_scores.json")
    consolidator = consolidator_scores["runs"]
    cons_input = consolidator_scores.get("input") or {}
    models = {}
    for variant in ORDER:
        m: dict = {"model": NAMES[variant]}
        answers = [a for a in miner["answers"] if a["profile"] == variant]
        if answers:
            m["miner"] = {"units_full": [a.get("units_full") for a in answers], "core_claims_tp": [a.get("core_claims_tp") for a in answers],
                          "false_claims": [(a.get("labels") or {}).get("FP_SEMANTIC") for a in answers],
                          "engine_rejected": sum(1 for a in answers if a.get("engine_validation") not in ("PASS", None)),
                          "wall_s": [a.get("wall_s") for a in answers], "answers": len(answers)}
        if variant in verifier:
            m["verifier"] = verifier[variant]
        cons = [c for c in consolidator if c["profile"] == variant]
        if cons:
            m["consolidator"] = {"units_full_published": [c.get("units_full_published") for c in cons],
                                 "false_claims_published": [c.get("false_claims_published") for c in cons],
                                 "wall_s": [c.get("wall_seconds_to_report") for c in cons]}
        for set_name in SETS:
            rs = [x for x in rows if x["variant"] == variant and x["set"] == set_name]
            ok = [x for x in rs if x["status"] != "FAILED"]
            m[f"e2e_{set_name}"] = {
                "expected": EXPECTED[set_name], "started": len(rs), "completed": len(ok),
                "minutes_to_report": [x["seconds_to_report"] / 60 if x["seconds_to_report"] else None for x in ok],
                "input_tokens": [x["input_tokens"] for x in ok],
                "output_tokens": [x["output_tokens"] for x in ok], "cost_usd_cli_estimate": [x["cost_usd_cli_estimate"] for x in ok],
                "report_items": [x["report_items"] for x in ok], "review_items": [x["review_items"] for x in ok],
                "units_in_report": [x["units_in_report"] for x in ok], "core_claims_in_report": [x["core_claims_in_report"] for x in ok],
                "false_claims_in_report": [x["false_claims_in_report"] for x in ok],
                "lost_search": [x["lost_search"] for x in ok], "lost_verification": [x["lost_verification"] for x in ok],
                "lost_consolidation": [x["lost_consolidation"] for x in ok],
                "mandatory_all_ok": all(x["mandatory_ok"] for x in ok) if ok else None}
        models[variant] = m
    common.write_json(kit / "final_table_models.json", {"units_total": units_total, "core_claims_total": claims_total,
                                                        "markup_status": (paths or {}).get("markup_status"), "models": models})

    lines += ["", "## 2. Изолированные серии (по три запуска на модель): медиана (минимум–максимум)", "",
              f"| Модель | Поиск: единиц найдено полностью из {units_total} | Поиск: основных утверждений из {claims_total} | "
              "Поиск: ложных утверждений | Поиск: ответов отклонено проверкой движка | Поиск: время, с | "
              "Проверка: критических ошибок за 3 прохода | Проверка: верных исправлений | Проверка: время прохода, с | "
              f"Сведение: единиц в отчёте из {cons_input.get('units_full_in_input', '?')} во входе | "
              f"Сведение: ложных утверждений в отчёте из {cons_input.get('false_claims_in_input', '?')} во входе | Сведение: время, с |",
              "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for variant in ORDER:
        m = models[variant]
        if "miner" not in m:
            continue
        v, c = m.get("verifier") or {}, m.get("consolidator") or {}
        lines.append(
            f"| {m['model']} | {mm(m['miner']['units_full'], 0)} | {mm(m['miner']['core_claims_tp'], 0)} | {mm(m['miner']['false_claims'], 0)} | "
            f"{m['miner']['engine_rejected']} из {m['miner']['answers']} | "
            f"{mm(m['miner']['wall_s'], 0)} | {v.get('critical', '—')} | {v.get('right_correction', '—')} | {mm(v.get('pass_wall_s') or [], 0)} | "
            f"{mm(c.get('units_full_published') or [], 0)} | {mm(c.get('false_claims_published') or [], 0)} | {mm(c.get('wall_s') or [], 0)} |")
    lines += ["", "### 2б. Проверка по проходам (изолированная серия; задания с известной истинностью, один и тот же набор у всех)", "",
              "| Модель | Проход | Ложных подтверждений | Исправлений верного на неверное | Исправлений неверного на другое неверное | "
              "Верных исправлений | Необоснованных уходов в ручную проверку |", "|---|---|---|---|---|---|---|"]
    for variant in ORDER:
        for n in (1, 2, 3):
            got = [x for x in verifier_scores["results"] if x["profile"] == variant and x["pass"] == n and x.get("outcome")]
            if not got:
                continue
            cnt = lambda key: sum(1 for x in got if x["outcome"] == key)
            lines.append(f"| {NAMES[variant]} | {n} | {cnt('FALSE_CONFIRM')} | {cnt('WRONG_CORRECTION_OF_CORRECT')} | {cnt('WRONG_CORRECTION')} | "
                         f"{cnt('RIGHT_CORRECTION')} | {cnt('UNJUSTIFIED_REVIEW')} |")

    stages = ["MAPPING", "MINING", "UNMATCHED_REVIEW", "DEDUPE", "SOURCE_VERIFICATION", "CONSOLIDATE"]
    stage_ru = {"MAPPING": "сопоставление листов", "MINING": "поиск", "UNMATCHED_REVIEW": "разбор несопоставленных листов",
                "DEDUPE": "слияние дублей", "SOURCE_VERIFICATION": "проверка", "CONSOLIDATE": "сведение"}
    stage_lines = ["", "## 5. Какая стадия потребляет основную долю ресурсов", "",
              "Доля входных токенов прогона / доля суммарного времени вызовов, %, медиана по прогонам модели, дошедшим до отчёта "
              "(оба набора вместе). Токены и время по стадиям каждого прогона — `logs/stages.csv` и `e2e/E2E_FACTS.md`.", "",
              "| Модель | " + " | ".join(stage_ru[st] for st in stages) + " | Наибольшая доля входа |", "|---|" + "---|" * (len(stages) + 1)]
    for variant in ORDER:
        ok = [x for x in rows if x["variant"] == variant and x["status"] != "FAILED" and x["stage_shares"]]
        if not ok:
            continue
        cells, top = [], (None, -1.0)
        for st in stages:
            tok, tim = [], []
            for x in ok:
                total_tok = sum((v.get("input_tokens") or 0) for v in x["stage_shares"].values())
                total_tim = sum((v.get("calls_sum_s") or 0) for v in x["stage_shares"].values())
                one = x["stage_shares"].get(st) or {}
                tok.append(100.0 * (one.get("input_tokens") or 0) / total_tok if total_tok else None)
                tim.append(100.0 * (one.get("calls_sum_s") or 0) / total_tim if total_tim else None)
            tok, tim = [v for v in tok if v is not None], [v for v in tim if v is not None]
            mt = statistics.median(tok) if tok else None
            if mt is not None and mt > top[1]:
                top = (st, mt)
            cells.append(f"{num(mt, 0)} / {num(statistics.median(tim) if tim else None, 0)}")
        stage_lines.append(f"| {NAMES[variant]} | " + " | ".join(cells) + f" | {stage_ru.get(top[0], '—')} |")

    for set_name, title in SETS.items():
        quality = set_name == "eom"
        lines += ["", f"## {3 if quality else 4}. Сквозные прогоны, {title}: медиана (минимум–максимум)", "",
                  "| Модель | Дошло до отчёта | Время до отчёта, мин | Вход, млн ток. | Выход, тыс. ток. | Расч. стоимость CLI, $ | Пунктов в отчёте | "
                  "На ручной проверке | " + ("Единиц в отчёте | Осн. утв. в отчёте | Ложных утв. в отчёте | Потеряно на поиске | на проверке | на сведении | "
                                             if quality else "") + "Обязательные условия |",
                  "|---|---|---|---|---|---|---|---|" + ("---|---|---|---|---|---|" if quality else "") + "---|"]
        for variant in ORDER:
            e = models[variant][f"e2e_{set_name}"]
            if not e["started"]:
                continue
            mandatory = "—" if e["mandatory_all_ok"] is None else ("выполнены" if e["mandatory_all_ok"] else "НЕ выполнены")
            cells = [f"{e['completed']} из {e['expected']}", mm(e["minutes_to_report"]), mm(e["input_tokens"], 2, 1e6),
                     mm(e["output_tokens"], 0, 1e3), mm(e["cost_usd_cli_estimate"], 2), mm(e["report_items"], 0), mm(e["review_items"], 0)]
            if quality:
                cells += [mm(e["units_in_report"], 0), mm(e["core_claims_in_report"], 0), mm(e["false_claims_in_report"], 0),
                          mm(e["lost_search"], 0), mm(e["lost_verification"], 0), mm(e["lost_consolidation"], 0)]
            lines.append(f"| {models[variant]['model']} | " + " | ".join(cells) + f" | {mandatory} |")
    lines += stage_lines
    (kit / "FINAL_TABLE.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps({"runs": len(rows), "scored_runs": sum(1 for x in rows if x["units_in_report"] is not None)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
