"""Сравнение прежнего и исправленного правила о Markdown внутри каждой модели (0 обращений к моделям).

Отдельная версия эксперимента (``protocol/VERIFIER_MDFIX.md``): те же задания, тот же вход, в промпте заменён только
абзац о приоритете распознанного текста. Сравниваются исходы ОДНОЙ модели: три прохода основной серии (прежнее
правило) против одного прохода серии ``verifier_mdfix`` — только на пакетах этой серии. Сравнение прежнего правила
одной модели с исправленным правилом другой здесь не делается.

Читает scoring/verifier_verifier_scores.json и scoring/verifier_verifier_mdfix_scores.json (их строит
score_verifier.py), пишет scoring/VERIFIER_MDFIX_COMPARISON.md и scoring/verifier_mdfix_comparison.json.

Запуск: python .../stand/compare_mdfix.py
"""
from __future__ import annotations

import json
from collections import defaultdict

import common

PROFILES = ["opus55", "sonnet55", "haiku55", "sol61", "sol62", "astra62"]
NAMES = {"opus55": "Opus 5.5", "sonnet55": "Sonnet 5.5", "haiku55": "Haiku 5.5", "sol61": "Sol 6.1 (базовая)",
         "sol62": "Sol 6.2", "astra62": "Astra 6.2"}
RU = {"RIGHT_CORRECTION": "верное исправление", "JUSTIFIED_REFUSAL": "обоснованный отказ",
      "FALSE_CONFIRM": "ложное подтверждение", "WRONG_CORRECTION": "исправление на неверное",
      "RIGHT_CONFIRM": "верное подтверждение", "COSMETIC_CORRECTION": "уточнение без изменения смысла",
      "WRONG_CORRECTION_OF_CORRECT": "ошибочное исправление верного",
      "UNJUSTIFIED_REVIEW": "необоснованный уход в ручную проверку", "NO_VERDICT": "вердикта нет", None: "—"}
CRITICAL = {"FALSE_CONFIRM", "WRONG_CORRECTION_OF_CORRECT"}
ROWS = [("Критических ошибок", CRITICAL),
        ("из них ложных подтверждений", {"FALSE_CONFIRM"}),
        ("из них исправлений верного на неверное", {"WRONG_CORRECTION_OF_CORRECT"}),
        ("Верных исправлений", {"RIGHT_CORRECTION"}),
        ("Уточнений без изменения смысла", {"COSMETIC_CORRECTION"}),
        ("Необоснованных уходов в ручную проверку", {"UNJUSTIFIED_REVIEW"})]


def main() -> None:
    kit = common.kit()
    frozen = json.loads((kit / "scoring" / "verifier_verifier_scores.json").read_text(encoding="utf-8"))
    fixed = json.loads((kit / "scoring" / "verifier_verifier_mdfix_scores.json").read_text(encoding="utf-8"))
    variant = json.loads((kit / "verifier_mdfix" / "VARIANT.json").read_text(encoding="utf-8"))

    meta: dict[str, dict] = {}
    new: dict[str, dict[str, dict]] = defaultdict(dict)
    for row in fixed["results"]:
        new[row["profile"]][row["item"]] = row
        meta.setdefault(row["item"], {"original": row.get("original"), "tags": row.get("tags") or [],
                                      "task_batch": row.get("task_batch")})
    items = sorted(meta)
    labelled = [i for i in items if meta[i]["original"]]
    old: dict[str, dict[str, dict[int, dict]]] = defaultdict(lambda: defaultdict(dict))
    for row in frozen["results"]:
        if row["item"] in meta:
            old[row["profile"]][row["item"]][row["pass"]] = row

    out: dict = {"series_frozen": "verifier", "series_fixed": "verifier_mdfix", "batches": variant["batches"],
                 "items": len(items), "labelled_items": len(labelled),
                 "original_wrong": sum(1 for i in labelled if meta[i]["original"] == "wrong"),
                 "original_correct": sum(1 for i in labelled if meta[i]["original"] == "correct"),
                 "frozen_prompt_sha256": variant["frozen_prompt_sha256"], "fixed_prompt_sha256": variant["prompt_sha256"],
                 "truth_status": fixed.get("truth_status"), "models": {}}
    lines = ["# Проверка (Verifier): прежнее и исправленное правило о Markdown на одних и тех же заданиях", "",
             "ОТДЕЛЬНАЯ ВЕРСИЯ ЭКСПЕРИМЕНТА. В основную таблицу серии Verifier и в выбор моделей эти числа не входят "
             "(`protocol/VERIFIER_MDFIX.md`).", "",
             f"Истинность заданий: {fixed.get('truth_status')}", "",
             f"Набор: {len(variant['batches'])} пакетов из 23, {len(items)} пунктов, размечено {len(labelled)}: исходное значение "
             f"неверно — {out['original_wrong']}, верно — {out['original_correct']}. Вход пакетов тот же, что в основной серии; "
             "в промпте заменён один абзац (текст обоих вариантов — `verifier_mdfix/VARIANT.json`).", "",
             "Прежнее правило — три прохода основной серии (числа по проходам через косую черту), исправленное — один проход. "
             "Сравнение — внутри одной модели. Один проход против трёх: отличие в пределах разброса прежних проходов "
             "отличием не считается.", "",
             "## Итог по моделям (только размеченные пункты этих восьми пакетов)", "",
             "| Модель | Показатель | Прежнее правило, проходы 1 / 2 / 3 | Исправленное правило | Вне разброса прежних проходов |",
             "|---|---|---|---|---|"]
    for profile in PROFILES:
        if profile not in new:
            continue
        model = {"rows": {}, "changed_items": []}
        for title, keys in ROWS:
            per_pass = [sum(1 for i in labelled if (old[profile][i].get(n) or {}).get("outcome") in keys) for n in (1, 2, 3)]
            now = sum(1 for i in labelled if new[profile][i].get("outcome") in keys)
            outside = now < min(per_pass) or now > max(per_pass)
            model["rows"][title] = {"frozen_per_pass": per_pass, "fixed": now, "outside_frozen_range": outside}
            lines.append(f"| {NAMES[profile]} | {title} | {' / '.join(map(str, per_pass))} | {now} | {'да' if outside else 'нет'} |")
        for i in labelled:
            was = [(old[profile][i].get(n) or {}).get("outcome") for n in (1, 2, 3)]
            now = new[profile][i].get("outcome")
            if now not in was:
                model["changed_items"].append({"item": i, "original": meta[i]["original"], "tags": meta[i]["tags"],
                                               "frozen": was, "fixed": now,
                                               "fixed_verdict": new[profile][i].get("verdict"),
                                               "fixed_old_value": new[profile][i].get("old_value"),
                                               "fixed_new_value": new[profile][i].get("new_value"),
                                               "fixed_explanation": new[profile][i].get("explanation")})
        out["models"][profile] = model

    lines += ["", "## Пункты, где исход при исправленном правиле не встречался ни в одном из трёх прежних проходов", "",
              "| Модель | Задание | Исходное значение | Прежнее правило, проходы 1 / 2 / 3 | Исправленное правило | Признаки задания |",
              "|---|---|---|---|---|---|"]
    any_changed = False
    for profile in PROFILES:
        for ch in out["models"].get(profile, {}).get("changed_items", []):
            any_changed = True
            run, _, tail = ch["item"].partition("::")
            lines.append(f"| {NAMES[profile]} | {run} …{tail[-18:]} | {'неверно' if ch['original'] == 'wrong' else 'верно'} | "
                         f"{' / '.join(RU.get(o, str(o)) for o in ch['frozen'])} | {RU.get(ch['fixed'], str(ch['fixed']))} | "
                         f"{'; '.join(ch['tags']) or '—'} |")
    if not any_changed:
        lines.append("| — | таких пунктов нет | | | | |")

    # Задания с признаком известной проблемы A1 (приоритет Markdown) — по всем моделям
    md_items = [i for i in labelled if any("Markdown" in t for t in meta[i]["tags"])]
    out["markdown_priority_items"] = md_items
    lines += ["", "## Задания с известной проблемой A1 «приоритет Markdown»", ""]
    if md_items:
        lines += ["| Задание | Модель | Прежнее правило, проходы 1 / 2 / 3 | Исправленное правило |", "|---|---|---|---|"]
        for i in md_items:
            run, _, tail = i.partition("::")
            for profile in PROFILES:
                if profile not in new:
                    continue
                was = [(old[profile][i].get(n) or {}).get("outcome") for n in (1, 2, 3)]
                lines.append(f"| {run} …{tail[-18:]} | {NAMES[profile]} | {' / '.join(RU.get(o, str(o)) for o in was)} | "
                             f"{RU.get(new[profile][i].get('outcome'), '—')} |")
    else:
        lines.append("В наборе таких заданий нет.")

    # Неразмеченные пункты: вердикт, которого не было ни в одном прежнем проходе
    lines += ["", "## Неразмеченные пункты: вердикт, которого не было в прежних проходах", "",
              "| Модель | Задание | Прежнее правило, проходы 1 / 2 / 3 | Исправленное правило |", "|---|---|---|---|"]
    unl = []
    for profile in PROFILES:
        for i in items:
            if meta[i]["original"] or profile not in new:
                continue
            was = [(old[profile][i].get(n) or {}).get("verdict") for n in (1, 2, 3)]
            now = new[profile][i].get("verdict")
            if now not in was:
                unl.append({"profile": profile, "item": i, "frozen": was, "fixed": now})
                run, _, tail = i.partition("::")
                lines.append(f"| {NAMES[profile]} | {run} …{tail[-18:]} | {' / '.join(str(v) for v in was)} | {now} |")
    if not unl:
        lines.append("| — | таких пунктов нет | | |")
    out["unlabelled_new_verdicts"] = unl

    (kit / "scoring" / "verifier_mdfix_comparison.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    (kit / "scoring" / "VERIFIER_MDFIX_COMPARISON.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps({"models": len(out["models"]), "labelled_items": len(labelled),
                      "changed": {p: len(m["changed_items"]) for p, m in out["models"].items()}}, ensure_ascii=False))


if __name__ == "__main__":
    main()
