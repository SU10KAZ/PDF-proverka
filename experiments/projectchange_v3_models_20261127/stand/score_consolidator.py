"""Оценка изолированной серии Consolidator (0 обращений к моделям).

Вход у всех моделей один — 34 карточки после проверки прогона A1_r4 (30 из них на области предварительной разметки).
Для каждого запуска считается:
  * судьба каждой исходной карточки: канал итогового элемента, решение, флаги, сведена ли она с другими;
  * сохранность параметров и текста (сравнение с исходной карточкой);
  * ошибочное повышение: карточка, не допущенная проверкой, не должна оказаться в отчёте;
  * единицы предварительной разметки в опубликованном отчёте — тем же счётом, что и остальные серии. Метки карточек
    области взяты из разметки этапа 3 для прогона A1_r4 (не слепой): вход один, метки одни для всех моделей.

Запуск: python .../stand/score_consolidator.py
Пишет scoring/series/consolidator_published/, scoring/adjudication_consolidator_published.json,
scoring/consolidator_scores.json и scoring/CONSOLIDATOR.md. После него: `python score.py report series/consolidator_published`.
"""
from __future__ import annotations

import glob
import json
import statistics
import subprocess
import sys
from collections import Counter
from pathlib import Path

import common

PUBLISHED = ("ENGINEERING_CHANGE", "NOT_ASSESSED", "DOCUMENTARY_CHANGE")
PUBLISHABLE = ("VERIFIED", "VERIFIED_WITH_CORRECTIONS", "PARTIALLY_VERIFIED")
REF_OLD, REF_NEW = {37}, {17, 18, 19}
S3 = Path(common.STAGE3_KIT)


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def region_labels(kit: Path) -> dict:
    """Метки этапа 3 для карточек области прогона A1_r4 по исходным идентификаторам (сохраняются в комплект)."""
    target = kit / "inputs" / "consolidator" / "REGION_LABELS_A1_r4.json"
    if target.exists():
        return load(target)
    # Ниже — первичное создание файла на стенде автора из каталога этапа 3; в комплекте файл уже есть.
    series = load(S3 / "miner_series" / "e2e_eom_final" / "A1_r4" / "response_attempt_1.json")
    adjudication = load(S3 / "scoring" / "adjudication_e2e_eom_final.json")["calls"]["A1_r4"]
    cards = {c["e2e"]["source_projectchange_id"]: adjudication["cards"][c["projectchange_id"]] for c in series["projectchanges"]}
    hints = {(h.get("e2e") or {}).get("source_hint_id") or h["hint_id"]: adjudication["hints"].get(h["hint_id"], {"gold_candidates": []})
             for h in series["unresolved_hints"]}
    doc = {"source": "scoring/adjudication_e2e_eom_final.json этапа 3, блок A1_r4",
           "evaluator": "делегированный агент-разметчик этапа 3, оценка не слепая; метки одни для всех моделей серии Consolidator",
           "cards": cards, "hints": hints}
    common.write_json(target, doc)
    return doc


def same(a, b) -> bool:
    return str(a or "").strip() == str(b or "").strip()


def main() -> None:
    kit = common.kit()
    manifest = load(kit / "inputs" / "consolidator" / "INPUT_MANIFEST.json")
    run_dir = Path(glob.glob(str(kit / "inputs" / "consolidator" / "A1_r4" / "comparison/sessions/*/pairs/*/production/runs/*"))[0])
    result = load(run_dir / "project_change_v3_result.json")
    source = {c["projectchange_id"]: c for c in result["projectchanges"]}
    labels = region_labels(kit)
    region_ids = [cid for cid, c in source.items() if set(c.get("old_pages") or []) & REF_OLD and set(c.get("new_pages") or []) & REF_NEW]
    series_dir = kit / "scoring" / "series" / "consolidator_published"
    adjudication = {"series": "consolidator_published", "markup": "метки поставлены по предварительной разметке preliminary-0",
                    "evaluator": labels["evaluator"], "blind": False, "calls": {}}
    rows = []

    def add_call(name: str, variant: str, repeat: int, keep_ids: list[str], seconds=None, usage=None) -> None:
        cards = [source[cid] for cid in region_ids if cid in keep_ids]
        common.write_json(series_dir / name / "meta.json", {"order": 0, "variant": variant, "repeat": repeat, "status": "ANSWERED",
                                                            "final_attempt": 1, "final": True,
                                                            "attempts": [{"attempt": 1, "duration_s": seconds, "usage": usage or {}}]})
        common.write_json(series_dir / name / "response_attempt_1.json", {"pair": result.get("pair_id"), "region_id": "OLD37-NEW17-19",
                                                                         "projectchanges": cards, "unresolved_hints": []})
        adjudication["calls"][name] = {"cards": {c["projectchange_id"]: labels["cards"][c["projectchange_id"]] for c in cards}, "hints": {}}

    # Опорные строки: весь вход (верхняя граница для сведения) и результат сведения в прогоне этапа 3.
    add_call("0_input_all_cards", "вход: все карточки области", 0, region_ids)
    # Результат сведения этапа 3 лежит в комплекте (копия без изменений, происхождение — STAGE3_REFERENCE.json):
    # расчёт не должен зависеть от рабочего каталога этапа 3 вне комплекта.
    stage3_view = load(kit / "inputs" / "consolidator" / "STAGE3_A1_r4_consolidated_view.json")
    stage3_published = [i["projectchange_id"] for i in stage3_view["consolidated"] if i.get("projectchange_id") and i["channel"] in PUBLISHED
                        and (i.get("verification") or {}).get("state") in PUBLISHABLE]
    add_call("0_stage3_sol61", "этап 3: gpt-6.1-sol (A1_r4)", 0, stage3_published)

    for channel in ("claude", "codex"):
        for stand in sorted((kit / "consolidator" / channel).glob("*_r[0-9]*")):
            summary_path = stand / "summary.json"
            profile, repeat = stand.name.rsplit("_r", 1)
            row = {"label": stand.name, "profile": profile, "repeat": int(repeat), "channel": channel}
            if not summary_path.exists():
                row["status"] = "INTERRUPTED"
                rows.append(row)
                continue
            summary = load(summary_path)
            stage = summary.get("stage") or {}
            stats = stage.get("stats") or {}
            row.update({"status": stage.get("status"), "reason_code": stage.get("reason_code"), "stage_seconds": summary.get("stage_seconds"),
                        "wall_seconds_to_report": summary.get("wall_seconds_to_report"), "calls_total": stage.get("calls_total"),
                        "call_outcomes": stats.get("calls"), "exports": summary.get("exports")})
            view_path = stand / "collected" / "consolidated_view.json"
            if not view_path.exists():
                rows.append(row)
                continue
            items = load(view_path)["consolidated"]
            placement: dict[str, dict] = {}
            for item in items:
                members = [item["projectchange_id"]] if item.get("projectchange_id") else [
                    m["id"] if isinstance(m, dict) else m for m in (item.get("lineage") or {}).get("members") or []]
                for cid in members:
                    placement[cid] = item
            published_ids, review_reasons, promoted, param = [], Counter(), [], Counter()
            text_changed, lost_cards = 0, [cid for cid in source if cid not in placement]
            for cid, card in source.items():
                item = placement.get(cid)
                if item is None:
                    continue
                state = (card.get("verification_revision") or {}).get("publication_state")
                is_published = item["channel"] in PUBLISHED and (item.get("verification") or {}).get("state") in PUBLISHABLE
                if is_published:
                    published_ids.append(cid)
                    if state not in PUBLISHABLE:
                        promoted.append(cid)
                else:
                    review_reasons[(item.get("decision") or "?") + ": " + ", ".join(item.get("flags") or []) if item.get("flags") else (item.get("decision") or "?")] += 1
                if item.get("kind") == "SOURCE_CARD":
                    view_params = item.get("parameters") or []
                    for index, p in enumerate(card.get("changed_parameters") or []):
                        if index >= len(view_params):
                            param["missing"] += 1
                        elif same(view_params[index].get("old"), p.get("old_value")) and same(view_params[index].get("new"), p.get("new_value")):
                            param["preserved"] += 1
                        else:
                            param["changed"] += 1
                    if not (same(item.get("summary"), card.get("change_summary")) and same(item.get("old_state"), card.get("old_state"))
                            and same(item.get("new_state"), card.get("new_state"))):
                        text_changed += 1
                else:
                    for p in card.get("changed_parameters") or []:
                        found = any(same(v.get("old_value"), p.get("old_value")) and same(v.get("new_value"), p.get("new_value"))
                                    for vp in item.get("parameters") or [] for v in vp.get("values") or [] if v.get("card_id") == cid)
                        param["preserved_in_merged" if found else "not_found_in_merged"] += 1
            flags = Counter(flag for item in items for flag in item.get("flags") or [])
            row.update({"items": len(items), "kinds": dict(Counter(i.get("kind") for i in items)),
                        "channels": dict(Counter(i.get("channel") for i in items)),
                        "decisions": dict(Counter(i.get("decision") for i in items)), "flags": dict(flags),
                        "source_cards": len(source), "cards_published": len(published_ids),
                        "cards_not_published": len(source) - len(published_ids) - len(lost_cards), "cards_absent_from_output": lost_cards,
                        "not_published_reasons": dict(review_reasons), "promoted_without_verification": promoted,
                        "parameters": dict(param), "pass_through_cards_with_changed_text": text_changed,
                        "region_cards_published": sum(1 for cid in region_ids if cid in published_ids), "region_cards": len(region_ids),
                        "composite_sent_to_review": sum(1 for cid, item in placement.items() if "COMPOSITE_CARD" in (item.get("flags") or [])
                                                        and item["channel"] == "REVIEW")})
            add_call(f"{common.PROFILES.index(profile) + 1}_{stand.name}", profile, int(repeat), published_ids,
                     seconds=summary.get("wall_seconds_to_report"))
            rows.append(row)
    common.write_json(kit / "scoring" / "adjudication_consolidator_published.json", adjudication)
    subprocess.run([sys.executable, str(kit / "scoring" / "score.py"), "report", str(series_dir)], check=True, cwd=kit / "scoring")
    scores = {c["call"]: c for c in load(kit / "scoring" / "scores_consolidator_published.json")["calls"]}
    markup = load(common.markup_path())
    main_core = common.main_core_claims(markup)
    main_units = {c["id"] for c in markup["candidates"] if c["class"] == "ИЗМЕНЕНИЕ"}
    for call in scores.values():
        call["core_claims_tp"] = len(common.tp_claims(call) & main_core)      # только единицы класса «ИЗМЕНЕНИЕ» (из 32)
    for row in rows:
        call = scores.get(f"{common.PROFILES.index(row['profile']) + 1}_{row['label']}")
        if call and call.get("per_class"):
            pc = call["per_class"].get("ИЗМЕНЕНИЕ", {})
            row["units_full_published"] = pc.get("FULL")
            row["units_partial_published"] = pc.get("PARTIAL")
            row["core_claims_tp_published"] = call.get("core_claims_tp")
            row["false_claims_published"] = call["claim_labels"]["FP_SEMANTIC"]
            lost = sorted(u for u, o in scores["0_input_all_cards"]["outcomes"].items()
                          if o == "FULL" and call["outcomes"].get(u) != "FULL")
            # Список — в том же составе, что и соседние показатели: только единицы класса «ИЗМЕНЕНИЕ».
            row["units_lost_vs_input"] = [u for u in lost if u in main_units]
            row["units_lost_vs_input_other_classes"] = [u for u in lost if u not in main_units]
    base = scores["0_input_all_cards"]
    reference = scores["0_stage3_sol61"]
    out = {"input": {"source_run": manifest["source_label"], "cards": len(source), "region_cards": len(region_ids),
                     "units_full_in_input": base["per_class"]["ИЗМЕНЕНИЕ"]["FULL"], "core_claims_tp_in_input": base["core_claims_tp"],
                     "false_claims_in_input": base["claim_labels"]["FP_SEMANTIC"]},
           "stage3_reference": {"units_full_published": reference["per_class"]["ИЗМЕНЕНИЕ"]["FULL"],
                                "core_claims_tp_published": reference["core_claims_tp"],
                                "false_claims_published": reference["claim_labels"]["FP_SEMANTIC"]},
           "runs": rows}
    common.write_json(kit / "scoring" / "consolidator_scores.json", out)
    names = {r["profile"]: r["requested_name"] for r in common.REQUESTED}
    lines = ["# Изолированная серия Consolidator: оценка по действующей разметке", "",
             f"Разметка: {markup.get('status')}.", "",
             f"Вход у всех моделей один: {len(source)} карточек после проверки прогона A1_r4 (автор карточек и вердиктов — gpt-6.1-sol), "
             f"из них {len(region_ids)} на области разметки. Во входе найдено полностью "
             f"{out['input']['units_full_in_input']} единиц из {len(main_units)}, основных утверждений {out['input']['core_claims_tp_in_input']} из {len(main_core)}, "
             f"ложных утверждений {out['input']['false_claims_in_input']} — это верхняя граница для сведения.",
             f"Справочно, сведение в прогоне этапа 3 (gpt-6.1-sol): в отчёте {out['stage3_reference']['units_full_published']} единиц, "
             f"{out['stage3_reference']['core_claims_tp_published']} основных утверждений, ложных {out['stage3_reference']['false_claims_published']}.", "",
             "Метки карточек взяты из разметки этапа 3 (не слепой); они одни для всех моделей и инженером не проверялись.", "",
             "| Запуск | Модель | Исход | Время, с | Вызовы: принято / откат | В отчёте, карточек из 34 | Не в отчёте | из них составные | Единиц найдено полностью в отчёте | Основных утверждений в отчёте | Ложных утверждений в отчёте | Потеряно единиц относительно входа | Параметры: сохранено / изменено / нет | Повышено без проверки |",
             "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    order = lambda r: (common.PROFILES.index(r["profile"]), r["repeat"])  # noqa: E731
    for r in sorted(rows, key=order):
        if r.get("status") != "COMPLETED":
            lines.append(f"| {r['label']} | {names[r['profile']]} | {r.get('status')} / {r.get('reason_code')} | {r.get('wall_seconds_to_report')} |" + " — |" * 10)
            continue
        calls = r.get("call_outcomes") or {}
        p = r["parameters"]
        lines.append(f"| {r['label']} | {names[r['profile']]} | {r['status']} | {r['wall_seconds_to_report']} | {calls.get('ACCEPTED')} / {calls.get('CLUSTER_FALLBACK')} | "
                     f"{r['cards_published']} | {r['cards_not_published']} | {r['composite_sent_to_review']} | {r.get('units_full_published')} | "
                     f"{r.get('core_claims_tp_published')} | {r.get('false_claims_published')} | {', '.join(r.get('units_lost_vs_input') or []) or '—'} | "
                     f"{p.get('preserved', 0) + p.get('preserved_in_merged', 0)} / {p.get('changed', 0)} / {p.get('missing', 0) + p.get('not_found_in_merged', 0)} | "
                     f"{len(r['promoted_without_verification'])} |")
    lines += ["", "## Медианы по моделям (в скобках — запуски)", "",
              "| Модель | Завершено | Единиц в отчёте | Основных утверждений в отчёте | Ложных в отчёте | Карточек не в отчёте | Время, с |", "|---|---|---|---|---|---|---|"]
    for profile in common.PROFILES:
        rs = sorted((r for r in rows if r["profile"] == profile), key=order)
        done = [r for r in rs if r.get("status") == "COMPLETED" and r.get("units_full_published") is not None]
        if not rs:
            continue
        col = lambda key: f"{statistics.median([r[key] for r in done]):g} ({', '.join(str(r[key]) for r in done)})" if done else "—"  # noqa: E731
        lines.append(f"| {names[profile]} | {len(done)} из {len(rs)} | {col('units_full_published')} | {col('core_claims_tp_published')} | "
                     f"{col('false_claims_published')} | {col('cards_not_published')} | {col('wall_seconds_to_report')} |")
    lines += ["", "## Почему карточки не попали в отчёт (решение и флаги итогового элемента; число карточек по запускам)", "",
              "| Модель | Запуск | Причины |", "|---|---|---|"]
    for r in sorted(rows, key=order):
        if r.get("not_published_reasons"):
            lines.append(f"| {names[r['profile']]} | {r['repeat']} | " + "; ".join(f"{k} — {v}" for k, v in sorted(r["not_published_reasons"].items())) + " |")
    (kit / "scoring" / "CONSOLIDATOR.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps({"runs": len(rows), "completed": sum(1 for r in rows if r.get("status") == "COMPLETED"),
                      "input_units_full": out["input"]["units_full_in_input"], "stage3_units": out["stage3_reference"]["units_full_published"]},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
