"""Сводка серии Miner на области G1: качество по предварительной разметке + время, токены, проверка движка.

Источники (обращений к моделям нет): scoring/scores_miner_G1.json (итог score.py), logs/runs.csv, logs/attempts.jsonl,
miner/VALIDATION_DETAIL.json. Результат: miner/MINER_G1.json и miner/MINER_G1.md.

Запуск: python .../stand/miner_report.py [--series miner_G1]
"""
from __future__ import annotations

import argparse
import csv
import statistics

import common

MODELS = {"opus55": "Opus 5.5", "sonnet55": "Sonnet 5.5", "haiku55": "Haiku 5.5", "sol61": "Sol 6.1", "sol62": "Sol 6.2", "astra62": "Astra 6.2"}
MARKS = {"FULL": "П", "PARTIAL": "Ч", "HINT": "н", "UNSUPPORTED_ONLY": "б", "MISSED": "·"}


def spread(values: list) -> str:
    values = [v for v in values if v is not None]
    if not values:
        return "—"
    med = statistics.median(values)
    fmt = (lambda v: f"{v:.0f}") if all(float(v).is_integer() for v in values + [med]) else (lambda v: f"{v:.1f}")
    return f"{fmt(med)} ({fmt(min(values))}–{fmt(max(values))})"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--series", default="miner_G1")
    args = ap.parse_args()
    kit = common.kit()
    scores = common.read_json(kit / "scoring" / f"scores_{args.series}.json")
    markup = common.read_json(kit / "scoring" / "gold" / "markup_preliminary.json")
    main_units = [c["id"] for c in markup["candidates"] if c["class"] == "ИЗМЕНЕНИЕ"]
    titles = {c["id"]: c["title"] for c in markup["candidates"]}
    core = common.main_core_claims(markup)
    runs = {r["run_id"]: r for r in csv.DictReader((kit / "logs" / "runs.csv").open(encoding="utf-8")) if r["series"] == "miner"}
    detail = {r["call"]: r for r in common.read_json(kit / "miner" / "VALIDATION_DETAIL.json")["rows"]}
    rows = []
    for call in scores["calls"]:
        profile, repeat = call["variant"], call["repeat"]
        run = runs.get(f"miner_G1/{profile}/r{repeat}") or {}
        channel = "claude" if profile in ("opus55", "sonnet55", "haiku55") else "codex"
        check = detail.get(f"{channel}/{profile}_r{repeat}") or {}
        num = lambda key: (float(run[key]) if run.get(key) not in (None, "") else None)  # noqa: E731
        row = {"profile": profile, "model": MODELS[profile], "repeat": repeat, "order": call["order"], "status": call["status"],
               "wall_s": num("wall_s"), "input_tokens": num("input_tokens"), "cached_input_tokens": num("cached_input_tokens"),
               "output_tokens": num("output_tokens"), "reasoning_tokens": num("reasoning_tokens"),
               "cost_usd_cli_estimate": num("cost_usd_cli_estimate"), "requests_visible": num("requests_visible"),
               "truncated_requests": num("truncated_requests"), "structured_output_rejected": num("structured_output_rejected"),
               "engine_validation": check.get("validation_after_binding"), "cards_untraceable": check.get("cards_untraceable"),
               "evidence_untraceable": check.get("evidence_untraceable"), "evidence_items": check.get("evidence_items")}
        if call.get("outcomes") is None:
            rows.append(row)
            continue
        hinted = set(call.get("candidates_only_in_hints") or [])
        units = {u: ("HINT" if call["outcomes"][u] == "MISSED" and u in hinted else call["outcomes"][u]) for u in main_units}
        false_claims = [{"card": card["card"], "gold": claim.get("gold") or [], "text": claim.get("text", "")}
                        for card in call["card_details"] for claim in card["claims"] if claim["label"] == "FP_SEMANTIC"]
        unsupported = [{"card": card["card"], "gold": claim.get("gold") or [], "text": claim.get("text", "")}
                       for card in call["card_details"] for claim in card["claims"] if claim["label"] == "UNSUPPORTED"]
        row.update({"cards": call["cards"], "hints": call["hints"], "labels": call["claim_labels"], "units": units,
                    **{f"units_{k.lower()}": sum(1 for v in units.values() if v == k) for k in MARKS},
                    "core_claims_tp": len(common.tp_claims(call) & core), "core_claims_total": len(core),
                    "negative_violations": call["negative_violations"], "false_claims": false_claims, "unsupported_claims": unsupported})
        rows.append(row)
    by_model = []
    for profile, name in MODELS.items():
        own = [r for r in rows if r["profile"] == profile]
        scored = [r for r in own if "units" in r]
        get = lambda key, rs=scored: [r.get(key) for r in rs]  # noqa: E731
        by_model.append({"profile": profile, "model": name, "answers": len(scored), "repeats": len(own),
                         "units_full": get("units_full"), "units_partial": get("units_partial"), "units_hint": get("units_hint"),
                         "units_missed": get("units_missed"), "core_claims_tp": get("core_claims_tp"),
                         "tp": [r["labels"]["TP"] for r in scored], "fp": [r["labels"]["FP_SEMANTIC"] for r in scored],
                         "unsupported": [r["labels"]["UNSUPPORTED"] for r in scored],
                         "out_of_gold": [r["labels"]["OUT_OF_GOLD_PENDING"] for r in scored], "cards": get("cards"),
                         "wall_s": get("wall_s", own), "input_tokens": get("input_tokens", own), "output_tokens": get("output_tokens", own),
                         "engine_rejected": sum(1 for r in own if r["engine_validation"] == "FAIL"),
                         "truncated": sum(int(r["truncated_requests"] or 0) for r in own),
                         "negative_violations": sorted({v for r in scored for v in r["negative_violations"]})})
    common.write_json(kit / "miner" / "MINER_G1.json", {"gold_status": scores["gold_status"], "main_units": len(main_units),
                                                         "core_claims": len(core), "answers": rows, "by_model": by_model})
    n = len(main_units)
    lines = ["# Поиск изменений (Miner) на замороженной области G1: шесть моделей, по три ответа", "",
             f"Разметка: {scores['gold_status']}. Основной показатель — {n} единиц класса «ИЗМЕНЕНИЕ» ({len(core)} основных утверждения).",
             "Число карточек и число утверждений считаются отдельно: карточка — событие в ответе модели, утверждение — пара",
             "«было → стало», сверяемая с разметкой. Медиана и разброс (минимум–максимум) — по трём ответам; по трём",
             "повторам выводы о значимости различий не делаются.", "",
             "## По моделям", "",
             f"| Модель | Ответов | Единиц полностью из {n} | частично | только подсказкой | пропущено | Основных утверждений из {len(core)} | "
             "Ложных утверждений | Без доказательства | Вне разметки | Карточек | Время, с | Вход, тыс. ток. | Выход, тыс. ток. | "
             "Отклонено проверкой движка | Обрезанных запросов | Нарушенные запреты |",
             "|---|---:|---|---|---|---|---|---|---|---|---|---|---|---|---:|---:|---|"]
    for m in by_model:
        k = lambda values: spread([v / 1000 for v in values if v is not None])  # noqa: E731
        lines.append(f"| {m['model']} | {m['answers']} из {m['repeats']} | {spread(m['units_full'])} | {spread(m['units_partial'])} | "
                     f"{spread(m['units_hint'])} | {spread(m['units_missed'])} | {spread(m['core_claims_tp'])} | {spread(m['fp'])} | "
                     f"{spread(m['unsupported'])} | {spread(m['out_of_gold'])} | {spread(m['cards'])} | {spread(m['wall_s'])} | "
                     f"{k(m['input_tokens'])} | {k(m['output_tokens'])} | {m['engine_rejected']} из {m['repeats']} | {m['truncated']} | "
                     f"{', '.join(m['negative_violations']) or '—'} |")
    lines += ["", "## По ответам", "",
              "| Модель | Повтор | Порядок запуска | Время, с | Вход (из кэша), ток. | Выход (рассуждение), ток. | Запросов в сессии | Карточек | Подсказок | "
              f"Проверка движка | Единиц П / Ч / н / · из {n} | Осн. утв. | TP | FP | Без док. | Повтор | Вне разметки | Нейтр. | Запреты |",
              "|---|---:|---:|---:|---|---|---|---:|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---|"]
    i = lambda v: "—" if v is None else f"{v:.0f}"  # noqa: E731
    for r in sorted(rows, key=lambda r: (list(MODELS).index(r["profile"]), r["repeat"])):
        head = (f"| {r['model']} | {r['repeat']} | {r['order']} | {i(r['wall_s'])} | {i(r['input_tokens'])} ({i(r['cached_input_tokens'])}) | "
                f"{i(r['output_tokens'])} ({i(r['reasoning_tokens'])}) | {i(r['requests_visible']) if r['requests_visible'] is not None else 'не видно'} | ")
        if "units" not in r:
            lines.append(head + f"— | — | {r['engine_validation'] or '—'} | ответа нет ({r['status']}) | — | — | — | — | — | — | — | — |")
            continue
        check = r["engine_validation"] or "—"
        if check == "FAIL":
            check = f"ОТКЛОНЁН: {r['evidence_untraceable']} из {r['evidence_items']} доказательств в {r['cards_untraceable']} карточках"
        lab = r["labels"]
        lines.append(head + f"{r['cards']} | {r['hints']} | {check} | {r['units_full']} / {r['units_partial']} / {r['units_hint']} / "
                     f"{r['units_missed'] + r['units_unsupported_only']} | {r['core_claims_tp']} | {lab['TP']} | {lab['FP_SEMANTIC']} | "
                     f"{lab['UNSUPPORTED']} | {lab['DUP']} | {lab['OUT_OF_GOLD_PENDING']} | {lab['NEUTRAL']} | {', '.join(r['negative_violations']) or '—'} |")
    lines += ["", "Проверка движка — `validate_miner` после привязки доказательств: ответ отклоняется целиком, если хотя бы одно",
              "доказательство не прослеживается до блока источника. В сквозном прогоне движок один раз переспрашивает модель тем же входом;",
              "в этой серии каждый повтор — один ответ без переспроса. Качество отклонённых ответов оценено так же, как принятых,",
              "чтобы было видно, что именно теряется.", "",
              "## По единицам разметки", "",
              "П — раскрыта полностью, Ч — частично, н — только подсказкой, б — только без доказательства, · — пропущена. Три знака — три повтора.", "",
              "| Единица | Что изменилось | " + " | ".join(MODELS.values()) + " |", "|---|---|" + "---|" * len(MODELS)]
    for unit in main_units:
        cells = []
        for profile in MODELS:
            own = sorted((r for r in rows if r["profile"] == profile), key=lambda r: r["repeat"])
            cells.append(" ".join(MARKS[r["units"][unit]] if "units" in r else "?" for r in own))
        lines.append(f"| {unit} | {titles[unit]} | " + " | ".join(cells) + " |")
    lines += ["", "## Ложные утверждения и утверждения без доказательства", ""]
    for r in sorted(rows, key=lambda r: (list(MODELS).index(r["profile"]), r["repeat"])):
        for kind, items in (("ложное", r.get("false_claims") or []), ("без доказательства", r.get("unsupported_claims") or [])):
            for item in items:
                lines.append(f"- **{r['model']}, повтор {r['repeat']}** ({kind}; карточка `{item['card']}`"
                             + (f"; искажено {', '.join(item['gold'])}" if item["gold"] else "") + f"): {item['text']}")
    (kit / "miner" / "MINER_G1.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines[:9 + len(by_model)]))


if __name__ == "__main__":
    main()
