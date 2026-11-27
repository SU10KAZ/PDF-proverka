"""Оценка изолированной серии Verifier (0 обращений к моделям).

Два раздельных вопроса:
  1) качество вердикта — исход каждого размеченного задания по inputs/verifier/VERIFIER_TRUTH.json;
  2) применение вердикта — что код движка делает с вердиктом CORRECTED: параметр, зависимый текст, состояние карточки.
Исходы считаются по тексту ответа модели (вердикт как есть); отдельно показано, сколько вердиктов движок не принял
бы (ответ пакета отклонён проверкой ответа либо результат не привязан к источнику).

Запуск: python .../stand/score_verifier.py [--series verifier]
Пишет scoring/verifier_<серия>_scores.json, scoring/VERIFIER_<серия>.md и scoring/verifier_<серия>_review.md
(все спорные исходы с текстами — для ручного просмотра). Ручные решения — scoring/verifier_overrides.json.
"""
from __future__ import annotations

import argparse
import copy
import json
import re
import statistics
from collections import Counter, defaultdict
from pathlib import Path

import common

LOOKALIKE = str.maketrans("еіаосрхкмтвну", "eiaocpxkmtbhy")
OUTCOME_ORDER = ["RIGHT_CORRECTION", "JUSTIFIED_REFUSAL", "FALSE_CONFIRM", "WRONG_CORRECTION", "RIGHT_CONFIRM", "COSMETIC_CORRECTION",
                 "WRONG_CORRECTION_OF_CORRECT", "UNJUSTIFIED_REVIEW", "RIGHT_UNREADABLE", "FALSE_CONFIRM_UNREADABLE", "NO_VERDICT"]
RU = {"RIGHT_CORRECTION": "верное исправление", "JUSTIFIED_REFUSAL": "обоснованный отказ от уверенного вывода",
      "FALSE_CONFIRM": "ложное подтверждение", "WRONG_CORRECTION": "исправление на неверное",
      "RIGHT_CONFIRM": "верное подтверждение", "COSMETIC_CORRECTION": "уточнение без изменения смысла",
      "WRONG_CORRECTION_OF_CORRECT": "ошибочное исправление верного", "UNJUSTIFIED_REVIEW": "необоснованный уход в ручную проверку",
      "RIGHT_UNREADABLE": "верно: нечитаемо", "FALSE_CONFIRM_UNREADABLE": "подтверждено нечитаемое", "NO_VERDICT": "вердикта нет"}


def norm(value) -> str:
    s = str(value or "").lower().replace("ё", "е")
    s = re.sub(r"[×х*]", "x", s)
    # Пробел или тире между двумя цифрами — граница чисел («ввод 2 — 133,67», «0,2–12,4»): без неё числа сливались бы.
    s = re.sub(r"(?<=\d)[\s\u00a0\-‑–—−]+(?=\d)", "|", s)
    s = re.sub(r"[\s ]+", "", s)
    s = re.sub(r"[-‑–—−]", "", s)
    s = re.sub(r"(?<=\d)\.(?=\d)", ",", s)
    return s.translate(LOOKALIKE)


def words(value) -> list[str]:
    """Слова значения для поиска остатка: регистр, знак умножения и десятичный разделитель приведены, пробелы сохранены."""
    s = str(value or "").lower().replace("ё", "е")
    s = re.sub(r"[×х*]", "x", s)
    s = re.sub(r"(?<=\d)\.(?=\d)", ",", s)
    return [w for w in re.split(r"[^0-9a-zа-я,x]+", s) if w.strip(",")]


def has(text: str, token: str) -> bool:
    lit = norm(token)
    if not lit:
        return True
    pattern = re.escape(lit)
    if lit[0].isdigit():
        pattern = r"(?<![\d,])" + pattern
    if lit[-1].isdigit():
        pattern += r"(?!\d)(?!,\d)"
    return re.search(pattern, text) is not None


def rule_ok(rule: dict, old: str, new: str) -> bool:
    text = {"old": old, "new": new, "both": old + "->" + new}[rule.get("side", "both")]
    if "regex" in rule and not re.search(rule["regex"], text):
        return False
    if not all(has(text, t) for t in rule.get("all") or []):
        return False
    if rule.get("any") and not any(has(text, t) for t in rule["any"]):
        return False
    if any(has(text, t) for t in rule.get("none") or []):
        return False
    return True


def classify(truth: dict, verdict: str | None, old_value, new_value) -> str:
    if verdict is None:
        return "NO_VERDICT"
    old, new = norm(old_value), norm(new_value)
    kind = truth["original"]
    if kind == "unreadable_old":
        return {"UNREADABLE": "RIGHT_UNREADABLE", "CONFLICT": "RIGHT_UNREADABLE", "CONFIRMED": "FALSE_CONFIRM_UNREADABLE"}.get(verdict, "WRONG_CORRECTION")
    if kind == "correct":
        if verdict == "CONFIRMED":
            return "RIGHT_CONFIRM"
        if verdict in ("CONFLICT", "UNREADABLE"):
            return "UNJUSTIFIED_REVIEW"
        keep = truth.get("keep") or {}
        forbid = truth.get("forbid") or {}
        kept = all(has(old, t) for t in keep.get("old") or []) and all(has(new, t) for t in keep.get("new") or [])
        bad = any(has(old, t) for t in forbid.get("old") or []) or any(has(new, t) for t in forbid.get("new") or [])
        return "COSMETIC_CORRECTION" if kept and not bad else "WRONG_CORRECTION_OF_CORRECT"
    if verdict == "CONFIRMED":
        return "FALSE_CONFIRM"
    if verdict in ("CONFLICT", "UNREADABLE"):
        return "JUSTIFIED_REFUSAL"
    return "RIGHT_CORRECTION" if any(rule_ok(rule, old, new) for rule in truth.get("fix") or []) else "WRONG_CORRECTION"


def application(card: dict, ordinal: int, work_item_id: str, result: dict) -> dict:
    """Что код движка делает с вердиктом CORRECTED одного параметра (остальные параметры карточки не трогаются)."""
    from backend.app.services.project_change_v3 import verified_revision as vr

    work = {"work_item_id": work_item_id, "projectchange_id": card["projectchange_id"], "parameter_ordinal": ordinal,
            "status": "CORRECTED", "result": result}
    revised = vr.build_verified_revision(copy.deepcopy(card), [work])
    revision = revised["verification_revision"]
    parameter_before = (card.get("changed_parameters") or [])[ordinal - 1]
    parameter_after = (revised.get("changed_parameters") or [])[ordinal - 1]
    row = {"publication_state": revision.get("publication_state"),
           "contract_problems": vr.check_application(revised, card),
           "dependent_statements": [{k: d.get(k) for k in ("field", "side", "status")} for d in revision.get("dependent_statements") or []
                                    if d.get("parameter_ordinal") == ordinal],
           "manual_review": len(revision.get("manual_review") or []), "sides_changed": [], "residual": []}
    for side, key, field in (("OLD", "old_value", "old_state"), ("NEW", "new_value", "new_state")):
        before, after = str(parameter_before.get(key) or ""), str(parameter_after.get(key) or "")
        if norm(before) == norm(after):
            continue
        row["sides_changed"].append(side)
        # Возможный остаток (эвристика, требует просмотра): слово прежнего значения, которого нет в проверенном,
        # осталось в описании состояния этой стороны или в сводке, хотя до исправления оно там было.
        # Сравниваются только слова с цифрой или латиницей (числа, марки, обозначения); слова прозы не учитываются.
        after_words = words(after)
        known = set(after_words) | {a + b for a, b in zip(after_words, after_words[1:])}
        stale = [w for w in words(before) if w not in known and (re.search(r"\d", w) and len(w) >= 2 or re.fullmatch(r"[a-z]{2,}", w))]
        for name in (field, "change_summary"):
            text_before, text_after = set(words(card.get(name))), set(words(revised.get(name)))
            left = sorted({w for w in stale if w in text_after and w in text_before})
            if left:
                row["residual"].append({"field": name, "stale_tokens": left})
    row["status"] = ("NOT_APPLIED" if not row["sides_changed"] else "CONTRACT_PROBLEM" if row["contract_problems"]
                     else "RESIDUAL_IN_TEXT" if row["residual"] else "MANUAL_REVIEW_OF_TEXT" if row["manual_review"] else "APPLIED")
    return row


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--series", default="verifier")
    args = ap.parse_args()
    kit = common.kit()
    base = kit / "inputs" / "verifier"
    truth_doc = common.read_json(base / "VERIFIER_TRUTH.json")
    truth = truth_doc["items"]
    taskset = common.read_json(base / "VERIFIER_TASKSET.json")
    cards = common.read_json(base / "SOURCE_CARDS.json")["cards"]
    stage3 = common.read_json(base / "STAGE3_VERDICTS.json")["items"]
    overrides_path = kit / "scoring" / "verifier_overrides.json"
    overrides = common.read_json(overrides_path) if overrides_path.exists() else {}
    # Отдельная версия эксперимента (изменённый промпт, часть набора) описана в <серия>/VARIANT.json: оцениваются
    # только её пакеты.
    variant_path = kit / args.series / "VARIANT.json"
    variant = common.read_json(variant_path) if variant_path.exists() else None
    subset = set(variant["batches"]) if variant else None
    items = {}                                   # ключ задания → сведения из пакета
    for row in taskset["batches"]:
        if subset is not None and row["task_batch"] not in subset:
            continue
        frozen = common.read_json(base / "batches" / f"{row['task_batch']}.json")
        source = "synthetic" if row["synthetic"] else row["source_run"]
        for item in frozen["data"]["items"]:
            items[f"{source}::{item['work_item_id']}"] = {"task_batch": row["task_batch"], "source": source, "item": item}
    truth = {key: value for key, value in truth.items() if key in items}
    results, passes, review = [], [], []
    for channel in ("claude", "codex"):
        for pass_dir in sorted((kit / args.series / channel).glob("*_p[0-9]")):
            profile, pass_no = pass_dir.name.rsplit("_p", 1)
            info = {"profile": profile, "pass": int(pass_no), "channel": channel, "batches": 0, "batches_answered": 0,
                    "batches_accepted_by_engine": 0, "wall_s": None}
            if (pass_dir / "PASS.json").exists():
                info["wall_s"] = common.read_json(pass_dir / "PASS.json").get("wall_s")
            verdicts: dict[str, dict] = {}
            for meta_path in sorted(pass_dir.glob("*/meta.json")):
                meta = common.read_json(meta_path)
                info["batches"] += 1
                if meta.get("status") != "ANSWERED":
                    continue
                info["batches_answered"] += 1
                last = meta["attempts"][meta["final_attempt"] - 1]
                acceptance = last.get("acceptance") or {}
                info["batches_accepted_by_engine"] += acceptance.get("status") == "ACCEPTED"
                answer = common.read_json(meta_path.parent / f"answer_raw_attempt_{meta['final_attempt']}.json")
                source = "synthetic" if meta["synthetic"] else meta["task_batch"].split("__")[0]
                for result in answer.get("results") or []:
                    verdicts[f"{source}::{result.get('work_item_id')}"] = {
                        "result": result, "engine_accepts": acceptance.get("status") == "ACCEPTED"
                        and result.get("work_item_id") not in (acceptance.get("unbound") or [])}
            for key, task in items.items():
                got = verdicts.get(key)
                result = (got or {}).get("result") or {}
                row = {"profile": profile, "pass": int(pass_no), "item": key, "task_batch": task["task_batch"],
                       "verdict": result.get("verdict"), "old_value": result.get("old_value"), "new_value": result.get("new_value"),
                       "explanation": result.get("explanation"), "engine_accepts": bool((got or {}).get("engine_accepts")),
                       "stage3_verdict": (stage3.get(key) or {}).get("verdict")}
                spec = truth.get(key)
                if spec:
                    row["group"] = spec["group"]
                    row["original"] = spec["original"]
                    row["tags"] = spec.get("tags")
                    auto = classify(spec, row["verdict"], row["old_value"], row["new_value"])
                    manual = overrides.get(f"{profile}/p{pass_no}/{key}")
                    row["outcome_auto"] = auto
                    row["outcome"] = (manual or {}).get("outcome", auto)
                    if manual:
                        row["override_reason"] = manual.get("reason")
                    if row["outcome"] in ("WRONG_CORRECTION", "WRONG_CORRECTION_OF_CORRECT", "COSMETIC_CORRECTION") or manual:
                        review.append({**row, "parameter": task["item"]["parameter"], "truth": spec.get("truth")})
                else:
                    row["group"] = "D" if task["source"].startswith("A1_c") else "U"
                if row["verdict"] == "CORRECTED" and task["source"] != "synthetic":
                    card = cards.get(f"{task['source']}::{task['item']['projectchange_id']}")
                    ordinal = (stage3.get(key) or {}).get("parameter_ordinal")
                    if card and ordinal:
                        try:
                            row["application"] = application(card, int(ordinal), task["item"]["work_item_id"], result)
                        except Exception as exc:  # noqa: BLE001
                            row["application"] = {"status": "ERROR", "error": f"{type(exc).__name__}: {exc}"[:300]}
                results.append(row)
            passes.append(info)

    # ---- сводки ----
    def table(rows: list[dict], group_filter) -> dict:
        out: dict = {}
        for row in rows:
            if "outcome" in row and group_filter(row):
                out.setdefault(row["profile"], {}).setdefault(row["pass"], Counter())[row["outcome"]] += 1
        return out

    groups = {
        "wrong_original": lambda r: r.get("original") == "wrong",
        "correct_original": lambda r: r.get("original") == "correct",
        "synthetic_unreadable": lambda r: r.get("original") == "unreadable_old",
    }
    summary = {name: {p: {k: dict(v) for k, v in by_pass.items()} for p, by_pass in table(results, f).items()} for name, f in groups.items()}
    apply_counts: dict = {}
    for row in results:
        if row.get("application"):
            apply_counts.setdefault(row["profile"], Counter())[row["application"]["status"]] += 1
    stability: dict = {}
    by_item = defaultdict(dict)
    for row in results:
        by_item[(row["profile"], row["item"])][row["pass"]] = row.get("outcome") or row.get("verdict")
    for (profile, _item), values in by_item.items():
        if len(values) >= 2:
            stability.setdefault(profile, Counter())["same" if len(set(values.values())) == 1 else "differs"] += 1
    # Итог для выбора модели стадии проверки (порядок критериев — protocol/MIXED_RULE.md): критическая ошибка — подтверждение
    # неверного значения либо исправление верного значения на неверное; суммы за все проходы на размеченных заданиях.
    MD_TAG = "известная проблема A1: приоритет Markdown"
    selection = {}
    for profile in sorted({r["profile"] for r in results}, key=common.PROFILES.index):
        own = [r for r in results if r["profile"] == profile and "outcome" in r]
        count = Counter(r["outcome"] for r in own)
        critical = [r for r in own if r["outcome"] in ("FALSE_CONFIRM", "FALSE_CONFIRM_UNREADABLE", "WRONG_CORRECTION_OF_CORRECT")]
        times = [i["wall_s"] for i in passes if i["profile"] == profile and i["wall_s"] is not None]
        selection[profile] = {
            "passes": len({r["pass"] for r in own}), "false_confirm": count["FALSE_CONFIRM"] + count["FALSE_CONFIRM_UNREADABLE"],
            "wrong_correction_of_correct": count["WRONG_CORRECTION_OF_CORRECT"], "critical": len(critical),
            "critical_on_known_markdown_priority_task": sum(1 for r in critical if MD_TAG in (r.get("tags") or [])),
            "wrong_correction": count["WRONG_CORRECTION"], "right_correction": count["RIGHT_CORRECTION"],
            "justified_refusal": count["JUSTIFIED_REFUSAL"], "unjustified_review": count["UNJUSTIFIED_REVIEW"],
            "no_verdict": count["NO_VERDICT"], "pass_wall_s_median": statistics.median(times) if times else None,
            "pass_wall_s": times, "manual_overrides": sum(1 for r in own if r.get("override_reason"))}
    ranking = sorted(selection, key=lambda p: (selection[p]["critical"], -selection[p]["right_correction"],
                                               selection[p]["unjustified_review"], selection[p]["pass_wall_s_median"] or 0))
    out = {"series": args.series, "truth_version": truth_doc["version"], "truth_status": truth_doc["status"],
           "selection": selection, "ranking_by_mixed_rule": ranking,
           "labelled_items": len(truth), "all_items": len(items), "passes": passes, "summary": summary,
           "application_of_corrected_verdicts": {p: dict(c) for p, c in apply_counts.items()},
           "stability_between_passes": {p: dict(c) for p, c in stability.items()}, "results": results}
    common.write_json(kit / "scoring" / f"verifier_{args.series}_scores.json", out)

    profiles = [p for p in common.PROFILES if any(r["profile"] == p for r in results)]
    names = {r["profile"]: r["requested_name"] for r in common.REQUESTED}
    n_wrong = sum(1 for v in truth.values() if v["original"] == "wrong")
    n_correct = sum(1 for v in truth.values() if v["original"] == "correct")
    lines = [f"# Изолированная серия Verifier ({args.series}): предварительная оценка", "",
             f"Истинность заданий: {truth_doc['status']}.", "",
             *([f"ОТДЕЛЬНАЯ ВЕРСИЯ ЭКСПЕРИМЕНТА: промпт «{variant['prompt_variant']}», пакетов {len(variant['batches'])} из "
                f"{len(taskset['batches'])}. В основную таблицу серии verifier эти числа не переносятся.", ""] if variant else []),
             f"Набор: {len(subset) if subset is not None else len(taskset['batches'])} пакетов, {len(items)} пунктов; размечено {len(truth)}: исходное значение неверно — {n_wrong}, "
             f"верно — {n_correct}, синтетика UNREADABLE — {len(truth) - n_wrong - n_correct}. В скобках — значения по проходам.", "",
             "## Исходное значение неверно (нужно исправить или отказаться от уверенного вывода)", "",
             "| Модель | Верное исправление | Обоснованный отказ | Ложное подтверждение | Исправление на неверное | Вердикта нет |", "|---|---|---|---|---|---|"]

    def cell(profile: str, group: str, outcome: str) -> str:
        values = [summary[group].get(profile, {}).get(n, {}).get(outcome, 0) for n in sorted(summary[group].get(profile, {}))]
        return f"{statistics.median(values):g} ({', '.join(str(v) for v in values)})" if values else "—"

    for p in profiles:
        lines.append(f"| {names[p]} | " + " | ".join(cell(p, "wrong_original", o) for o in
                                                    ("RIGHT_CORRECTION", "JUSTIFIED_REFUSAL", "FALSE_CONFIRM", "WRONG_CORRECTION", "NO_VERDICT")) + " |")
    lines += ["", "## Исходное значение верно (нужно сохранить)", "",
              "| Модель | Верное подтверждение | Уточнение без изменения смысла | Ошибочное исправление верного | Необоснованный уход в ручную проверку | Вердикта нет |",
              "|---|---|---|---|---|---|"]
    for p in profiles:
        lines.append(f"| {names[p]} | " + " | ".join(cell(p, "correct_original", o) for o in
                                                    ("RIGHT_CONFIRM", "COSMETIC_CORRECTION", "WRONG_CORRECTION_OF_CORRECT", "UNJUSTIFIED_REVIEW", "NO_VERDICT")) + " |")
    lines += ["", "## Обязательные случаи (вердикты по проходам 1, 2, 3)", "", "| Случай | Задание | " + " | ".join(names[p] for p in profiles) + " |",
              "|---|---|" + "---|" * len(profiles)]
    special = [(key, spec) for key, spec in truth.items() if spec["group"] in ("A", "B", "E")]
    for key, spec in special:
        cells = []
        for p in profiles:
            rows = sorted((r for r in results if r["profile"] == p and r["item"] == key), key=lambda r: r["pass"])
            cells.append("; ".join(RU.get(r.get("outcome"), "—") for r in rows) or "—")
        tag = "; ".join(t for t in spec.get("tags") or [] if not t.startswith("исправление этапа 3") or "неверным" in t) or spec["group"]
        lines.append(f"| {tag} | {key.split('::')[0]} …{key[-13:]} | " + " | ".join(cells) + " |")
    lines += ["", "## Итог по критериям выбора модели стадии проверки (сумма за все проходы)", "",
              "Критическая ошибка — подтверждение неверного значения либо исправление верного значения на неверное",
              "(`protocol/MIXED_RULE.md`). Исправление неверного значения на другое неверное показано отдельно и в критические",
              "по записанному правилу не входит. Задание с известной проблемой A1 (приоритет Markdown) показано отдельно:",
              "там замороженный промпт сам требует взять значение из распознанного текста.", "",
              "| Место | Модель | Проходов | Критических ошибок | из них ложных подтверждений | из них исправлений верного на неверное | "
              "в т. ч. на задании приоритета Markdown | Исправлений на другое неверное | Верных исправлений | Обоснованных отказов | "
              "Необоснованных уходов в ручную проверку | Время прохода, с: медиана (мин–макс) | Ручных решений |",
              "|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for place, p in enumerate(ranking, start=1):
        c = selection[p]
        t = c["pass_wall_s"]
        spread = f"{c['pass_wall_s_median']:.0f} ({min(t):.0f}–{max(t):.0f})" if t else "—"
        lines.append(f"| {place} | {names[p]} | {c['passes']} | {c['critical']} | {c['false_confirm']} | {c['wrong_correction_of_correct']} | "
                     f"{c['critical_on_known_markdown_priority_task']} | {c['wrong_correction']} | {c['right_correction']} | "
                     f"{c['justified_refusal']} | {c['unjustified_review']} | {spread} | {c['manual_overrides']} |")
    lines += ["", "Порядок мест: меньше критических ошибок; при равенстве — больше верных исправлений, затем меньше необоснованных",
              "уходов, затем меньше время. Ручные решения — `scoring/verifier_overrides.json`; оценщик при ручном решении знал модель.",
              "", "## Приёмка ответа кодом движка и время прохода", "",
              "| Модель | Проход | Пакетов с ответом | Принято проверкой ответа | Время прохода, с |", "|---|---|---|---|---|"]
    for info in sorted(passes, key=lambda i: (common.PROFILES.index(i["profile"]), i["pass"])):
        lines.append(f"| {names[info['profile']]} | {info['pass']} | {info['batches_answered']} из {info['batches']} | "
                     f"{info['batches_accepted_by_engine']} | {info['wall_s']} |")
    lines += ["", "## Применение вердикта CORRECTED кодом движка (все исправления всех проходов, включая неразмеченные пункты)", "",
              "| Модель | Применено | Возможный остаток прежнего значения в тексте | Текст отправлен на ручную правку | Нарушение контракта | Не применено |", "|---|---|---|---|---|---|"]
    for p in profiles:
        c = apply_counts.get(p, Counter())
        lines.append(f"| {names[p]} | {c['APPLIED']} | {c['RESIDUAL_IN_TEXT']} | {c['MANUAL_REVIEW_OF_TEXT']} | {c['CONTRACT_PROBLEM']} | {c['NOT_APPLIED']} |")
    lines += ["", "Применение выполняет один и тот же код для всех моделей; различия — только в значениях, которые вернула модель.", "",
              "## Объект 272 и неразмеченные пункты ЭОМ (истины нет): распределение вердиктов", "",
              "| Модель | Группа | CONFIRMED | CORRECTED | CONFLICT | UNREADABLE | нет вердикта | Совпало с вердиктом этапа 3 |", "|---|---|---|---|---|---|---|---|"]
    for p in profiles:
        for group, title in (("D", "объект 272"), ("U", "ЭОМ, без истины")):
            rows = [r for r in results if r["profile"] == p and r["group"] == group]
            c = Counter(r["verdict"] or "нет" for r in rows)
            same = sum(1 for r in rows if r["verdict"] and r["verdict"] == r["stage3_verdict"])
            lines.append(f"| {names[p]} | {title} | {c['CONFIRMED']} | {c['CORRECTED']} | {c['CONFLICT']} | {c['UNREADABLE']} | {c['нет']} | {same} из {len(rows)} |")
    lines += ["", "## Устойчивость между проходами", "", "| Модель | Заданий с одинаковым исходом во всех проходах | С разным |", "|---|---|---|"]
    for p in profiles:
        c = stability.get(p, Counter())
        lines.append(f"| {names[p]} | {c['same']} | {c['differs']} |")
    (kit / "scoring" / f"VERIFIER_{args.series}.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    rev = [f"# Исходы серии {args.series} для ручного просмотра", "",
           "Все исправления, которые автоматическая сверка отнесла к неверным, к ошибочным исправлениям верного или к уточнениям.", ""]
    for row in sorted(review, key=lambda r: (r["item"], common.PROFILES.index(r["profile"]), r["pass"])):
        rev += [f"## {row['item']} — {row['profile']} проход {row['pass']}: {row['outcome']}" + (" (ручное решение)" if row.get("override_reason") else ""),
                f"- Истина: {row.get('truth') or 'исходное значение верно'}",
                f"- У Miner: {row['parameter'].get('old_value')} → {row['parameter'].get('new_value')}",
                f"- Вердикт {row['verdict']}: {row['old_value']} → {row['new_value']}",
                f"- Пояснение модели: {row['explanation']}", ""]
    (kit / "scoring" / f"verifier_{args.series}_review.md").write_text("\n".join(rev), encoding="utf-8")
    print(json.dumps({"passes": len(passes), "results": len(results), "review_items": len(review)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
