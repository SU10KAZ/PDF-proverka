"""Факты сквозных прогонов по сохранённым артефактам и журналам (0 обращений к моделям).

Для каждого прогона: исход; модель на каждой стадии по квитанциям; время и токены по стадиям (из журнала); карта
Mapper; карточки Miner, после слияния, после проверки; вердикты; стражи; сведение; экспорт; обязательные условия
пути «проверка → карточка → сведение → итоговое представление → Excel» (те же M1–M9, что на этапе 3).

Запуск: python .../stand/analyze_e2e.py        → e2e/E2E_FACTS.json, e2e/E2E_FACTS.md
"""
from __future__ import annotations

import argparse
import glob
import json
import statistics
from collections import Counter, defaultdict
from pathlib import Path

import common
import normalize

REF_OLD, REF_NEW = {37}, {17, 18, 19}
PUBLISHED = ("ENGINEERING_CHANGE", "NOT_ASSESSED", "DOCUMENTARY_CHANGE")
PUBLISHABLE = ("VERIFIED", "VERIFIED_WITH_CORRECTIONS", "PARTIALLY_VERIFIED")
CONFIRMED = ("CONFIRMED", "CORRECTED")
STAGE_ORDER = ["MAPPING", "MINING", "UNMATCHED_REVIEW", "DEDUPE", "SOURCE_VERIFICATION"]


def load_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None


def mandatory(stand: Path, summary: dict, run_dir: Path) -> dict:
    """Обязательные условия M1–M9 (логика check_mandatory.py этапа 3)."""
    import openpyxl

    result = load_json(run_dir / "project_change_v3_result.json") or {}
    checks = load_json(run_dir / "project_change_v3_source_checks.json") or {}
    view = load_json(stand / "collected" / "consolidated_view.json")
    xlsx = stand / "collected" / "report.xlsx"
    if not view or not xlsx.exists():
        return {"all_ok": False, "not_checked": "нет итогового представления или Excel", "conditions": {}}
    cards = {c["projectchange_id"]: c for c in result.get("projectchanges") or []}
    items = view["consolidated"]
    by_card = {i.get("projectchange_id"): i for i in items if i.get("projectchange_id")}
    excel_text = "\n".join(str(cell) for ws in openpyxl.load_workbook(xlsx).worksheets
                           for row in ws.iter_rows(values_only=True) for cell in row if cell is not None)
    cond = {}
    cond["M1 прогон завершён"] = {"ok": summary.get("reason_code") == "v3_completed", "detail": f"{summary.get('status')} / {summary.get('reason_code')}"}
    published = [i for i in items if i["channel"] in PUBLISHED]
    bad_state = [i.get("projectchange_id") or i.get("id") for i in published if (i.get("verification") or {}).get("state") not in PUBLISHABLE]
    cond["M2 опубликованы только карточки, допущенные проверкой"] = {"ok": not bad_state, "violations": bad_state}
    bad_param = [(i.get("projectchange_id") or i.get("id"), p.get("name"), p.get("verification")) for i in published
                 if (i.get("verification") or {}).get("state") in ("VERIFIED", "VERIFIED_WITH_CORRECTIONS")
                 for p in i.get("parameters") or [] if p.get("verification") not in CONFIRMED]
    cond["M3 у подтверждённой опубликованной карточки нет неподтверждённых параметров"] = {"ok": not bad_param, "violations": bad_param}
    gaps = []
    for i in published:
        ver = i.get("verification") or {}
        if ver.get("state") == "PARTIALLY_VERIFIED":
            listed = {u.get("parameter_ordinal") for u in ver.get("unconfirmed_parameters") or []}
            for ordinal, p in enumerate(i.get("parameters") or [], start=1):
                if p.get("verification") not in CONFIRMED and ordinal not in listed:
                    gaps.append((i.get("projectchange_id") or i.get("id"), ordinal))
            if not ver.get("limitations"):
                gaps.append((i.get("projectchange_id") or i.get("id"), "нет видимого ограничения"))
    cond["M4 у частично подтверждённой карточки неподтверждённые параметры названы и ограничение видно"] = {"ok": not gaps, "violations": gaps}
    no_revision = [cid for cid, c in cards.items() if not c.get("verification_revision")]
    no_view = [i.get("projectchange_id") or i.get("id") for i in items if not i.get("verification")]
    cond["M5 у каждой карточки и итогового элемента есть состояние проверки"] = {"ok": not no_revision and not no_view, "violations": no_revision + no_view}
    blocking = sorted({f["projectchange_id"] for f in checks.get("findings") or [] if f.get("blocking") and str(f.get("finding_id", "")).startswith("CG-")})
    # Карточка удержана, если она не допущена к публикации (REVIEW либо WITHDRAWN — снята проверкой) и в итоговом
    # представлении не стоит в публикуемом канале.
    state_of = {cid: (cards[cid].get("verification_revision") or {}).get("publication_state") for cid in blocking if cid in cards}
    not_held = [cid for cid, state in state_of.items()
                if state not in ("REVIEW", "WITHDRAWN") or (by_card.get(cid) or {}).get("channel") in PUBLISHED]
    cond["M6 блокирующая находка стража ведёт к ручной проверке"] = {"ok": not not_held, "violations": not_held, "blocked": blocking,
                                                                    "states": state_of}
    corrections, lost = [], []
    for cid, card in cards.items():
        for h in (card.get("verification_revision") or {}).get("history") or []:
            if h.get("reason") != "CORRECTED" or "[" not in str(h.get("field")):
                continue
            index = int(h["field"].split("[")[1].split("]")[0]) - 1
            key = "old_value" if h["field"].endswith("old_value") else "new_value"
            in_card = str(card["changed_parameters"][index].get(key)) == str(h["after"])
            item = by_card.get(cid) or {}
            params = item.get("parameters") or []
            in_view = index < len(params) and str(params[index].get("old" if key == "old_value" else "new")) == str(h["after"])
            in_excel = str(h["after"]) in excel_text
            corrections.append({"card": cid, "subject": card.get("engineering_subject"), "parameter": card["changed_parameters"][index].get("name"),
                                "side": "OLD" if key == "old_value" else "NEW", "before": h["before"], "after": h["after"],
                                "in_card": in_card, "in_consolidated_view": in_view, "in_excel": in_excel, "channel": item.get("channel"),
                                "merged_into_other_item": cid not in by_card})
            if not in_card or (cid in by_card and not (in_view and in_excel)):
                lost.append((cid, h["field"]))
    cond["M7 исправленное значение стоит в карточке, в итоговом представлении и в Excel"] = {"ok": not lost, "violations": lost}
    provenance = result.get("provenance") or {}
    legible, toc = provenance.get("legible_sources") or {}, provenance.get("toc_integrity") or {}
    cond["M8 реестр листов и читаемый источник записаны в происхождение прогона"] = {
        "ok": bool(legible) and bool(toc), "detail": {"pages_assessed": legible.get("pages_assessed"),
                                                     "lowered_pages": (legible.get("levels") or {}).get("lowered_pages"),
                                                     "register": {s: {"complete": (toc.get(s) or {}).get("complete"),
                                                                      "reasons": (toc.get(s) or {}).get("incomplete_reasons")} for s in ("OLD", "NEW")}}}
    labels = sorted({(i.get("verification") or {}).get("label") for i in items if (i.get("verification") or {}).get("label")})
    missing = [text for text in labels if text not in excel_text]
    cond["M9 статусы проверки видны в Excel"] = {"ok": not missing, "violations": missing}
    return {"all_ok": all(c["ok"] for c in cond.values()), "conditions": cond, "corrections": corrections,
            "failed": [name for name, c in cond.items() if not c["ok"]]}


def running(stand: Path, label: str) -> bool:
    """Задание очереди начато и не закончено (по журналу исполнения очередей)."""
    started = ended = False
    for path in (stand.parents[2] / "protocol").glob("EXECUTION_*.jsonl"):
        for line in path.read_text(encoding="utf-8").splitlines():
            if f'"job_id": "e2e_{label}"' in line:
                started = started or '"event": "start"' in line
                ended = ended or '"event": "end"' in line or '"event": "interrupted"' in line
    return started and not ended


def facts_of(stand: Path, journal_calls: list[dict], stage_rows: list[dict], run_row: dict | None) -> dict:
    summary = load_json(stand / "collected" / "summary.json")
    meta = load_json(stand / "run_meta.json") or {}
    label = stand.name
    base_profile = (summary or {}).get("profile") or meta.get("profile")
    routes = meta.get("routes") or {}
    # Смешанная конфигурация (модель назначена по стадиям) в таблицах идёт отдельной строкой «mixed».
    out = {"label": label, "set": (summary or {}).get("set") or meta.get("name"), "profile": "mixed" if routes else base_profile,
           "base_profile": base_profile, "routes": routes,
           "model_requested": meta.get("model_requested"), "repo_commit": meta.get("repo_commit"), "started": meta.get("started")}
    if not summary:
        if running(stand, label):
            out.update({"status": "RUNNING", "note": "прогон выполняется"})
        else:
            out.update({"status": "INTERRUPTED", "note": "итог прогона не собран: процесс прерван до завершения"})
        return out
    runs = glob.glob(str(stand / "comparison/sessions/*/pairs/*/production/runs/*"))
    run_dir = Path(runs[0]) if runs else None
    result = load_json(run_dir / "project_change_v3_result.json") if run_dir else None
    miner = load_json(run_dir / "project_change_v3_miner_results.json") if run_dir else None
    quality = load_json(run_dir / "project_change_v3_quality.json") if run_dir else None
    verification = load_json(run_dir / "project_change_v3_verification_results.json") if run_dir else None
    checks = load_json(run_dir / "project_change_v3_source_checks.json") if run_dir else None
    miner_plan = load_json(run_dir / "project_change_v3_miner_plan.json") if run_dir else None
    view = load_json(stand / "collected" / "consolidated_view.json")
    cards = (result or {}).get("projectchanges") or []
    states = Counter((c.get("verification_revision") or {}).get("publication_state") or "без состояния" for c in cards)
    pairs = [(r.get("old_pages") or [], r.get("new_pages") or []) for r in (summary.get("map") or {}).get("region_pages") or []]
    regions = (miner or {}).get("regions") or []
    region_status = Counter(str(r.get("status") or ("ANSWERED" if r.get("projectchanges") is not None else "?")) for r in regions)
    guards = [f for f in (checks or {}).get("findings") or [] if str(f.get("finding_id", "")).startswith("CG-")]
    batches = (verification or {}).get("batches") or []
    consolidation = summary.get("consolidation") or {}
    stats = consolidation.get("stats") or {}
    items = (view or {}).get("consolidated") or []
    channels = Counter(i.get("channel") for i in items)
    kinds = Counter(i.get("kind") for i in items)
    decisions = Counter(i.get("decision") for i in items)
    # модель на каждой стадии — по журналу обращений
    stage_models: dict[str, dict] = {}
    for call in journal_calls:
        row = stage_models.setdefault(call["stage"], {"requested": Counter(), "reported": Counter(), "calls": 0})
        row["calls"] += 1
        row["requested"][call.get("model_requested")] += 1
        for model in call.get("models_reported") or []:
            row["reported"][model] += 1
    requested_all = {m for row in stage_models.values() for m in row["requested"]}
    reported_all = {m for row in stage_models.values() for m in row["reported"]}
    expected = meta.get("model_requested")
    same = lambda a, b: bool(a) and bool(b) and (a == b or a.startswith(b + "-") or b.startswith(a + "-"))  # noqa: E731
    # Назначенная модель стадии: по маршруту смешанной конфигурации, иначе — модель прогона.
    assigned = {stage: (routes.get(stage) or {}).get("model") or expected for stage in stage_models}
    by_assignment = all(set(row["requested"]) == {assigned[stage]} and all(same(m, assigned[stage]) for m in row["reported"])
                        for stage, row in stage_models.items())
    out.update({
        "status": summary.get("status"), "reason_code": summary.get("reason_code"), "message": summary.get("message"),
        "engine_version": summary.get("engine_version"),
        "wall_s_to_report": summary.get("wall_seconds_to_report") or summary.get("wall_seconds_total"),
        "journal": run_row and {k: run_row.get(k) for k in ("t_prepare_s", "t_calls_union_s", "t_calls_sum_s", "t_local_s", "t_waits_s", "waits",
                                                           "t_export_s", "process_starts", "calls", "calls_error", "launches", "launches_failed",
                                                           "launches_usage_unknown", "requests_visible", "structured_output_rejected",
                                                           "truncated_requests", "launches_completed_without_answer", "peak_inflight_calls",
                                                           "input_tokens", "cached_input_tokens", "cache_write_tokens", "output_tokens",
                                                           "reasoning_tokens", "failed_calls_input_tokens", "failed_calls_output_tokens",
                                                           "cost_usd_cli_estimate")},
        "stages": {row["stage"]: {k: row.get(k) for k in ("calls", "calls_error", "launches", "span_s", "calls_union_s", "calls_sum_s",
                                                         "max_inflight_calls", "input_tokens", "cached_input_tokens", "output_tokens",
                                                         "reasoning_tokens", "cost_usd_cli_estimate")} for row in stage_rows},
        "one_model_on_every_stage": {"requested_models": sorted(m for m in requested_all if m), "reported_models": sorted(reported_all),
                                     "ok": requested_all == {expected} and all(same(m, expected) for m in reported_all),
                                     "mixed": bool(routes), "assigned_by_stage": assigned, "assigned_models_confirmed": by_assignment,
                                     "disclosed": bool(reported_all),
                                     "disclosed_stages": sorted(s for s, row in stage_models.items() if row["reported"]),
                                     "by_stage": {s: {"calls": row["calls"], "requested": dict(row["requested"]), "reported": dict(row["reported"])}
                                                  for s, row in stage_models.items()}},
        "mapper": {"regions": (summary.get("map") or {}).get("regions"),
                   "ref_region_mapped": any(set(o) & REF_OLD and set(n) & REF_NEW for o, n in pairs) if out["set"] == "eom" else None,
                   "regions_with_ref_new_page_17": [(o, n) for o, n in pairs if 17 in n] if out["set"] == "eom" else None,
                   "unmatched_old": (summary.get("map") or {}).get("unmatched_old"), "unmatched_new": (summary.get("map") or {}).get("unmatched_new")},
        "miner": {"calls_planned": len((miner_plan or {}).get("calls") or (miner_plan or {}).get("regions") or []) or None,
                  "regions": len(regions), "region_status": dict(region_status),
                  "cards_before_dedupe": summary["miner"]["cards_before_dedupe"], "hints": summary["miner"]["hints"]},
        "result": {"cards": len(cards), "hints": len((result or {}).get("unresolved_hints") or []), "publication_states": dict(states),
                   "cards_in_ref_region": sum(1 for c in cards if set(c.get("old_pages") or []) & REF_OLD and set(c.get("new_pages") or []) & REF_NEW)
                   if out["set"] == "eom" else None},
        "verification": {"work_items": len((quality or {}).get("verification_work_items") or []),
                         "verdicts": summary.get("verification_verdicts"),
                         "batches": len(batches), "batches_accepted": sum(1 for b in batches if b.get("status") == "ACCEPTED"),
                         "batch_errors": Counter(str(b.get("error_code")) for b in batches if b.get("status") != "ACCEPTED")},
        "guards": {"findings": len(guards), "blocking_cards": sorted({f["projectchange_id"] for f in guards if f.get("blocking")}),
                   "rules": dict(Counter(str(f.get("rule") or f.get("check") or f.get("kind")) for f in guards))},
        "consolidation": {"status": consolidation.get("status"), "reason_code": consolidation.get("reason_code"), "model": consolidation.get("model"),
                          "calls_total": consolidation.get("calls_total"), "calls_done": consolidation.get("calls_done"),
                          "call_outcomes": stats.get("calls"), "items": len(items), "channels": dict(channels), "kinds": dict(kinds),
                          "decisions": dict(decisions), "consolidated_cards": stats.get("consolidated_cards"),
                          "cards_absorbed": stats.get("cards_absorbed"), "verification_gate": stats.get("verification_gate")},
        "published_items": sum(1 for i in items if i.get("channel") in PUBLISHED),
        "review_items": channels.get("REVIEW", 0),
        "exports": summary.get("exports"),
    })
    if run_dir and view:
        try:
            out["mandatory"] = mandatory(stand, summary, run_dir)
        except Exception as exc:  # noqa: BLE001
            out["mandatory"] = {"all_ok": False, "error": f"{type(exc).__name__}: {exc}"[:400]}
    else:
        out["mandatory"] = {"all_ok": False, "not_checked": "нет итогового представления"}
    return out


def med(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def fmt(value, digits=0):
    if value is None:
        return "—"
    if isinstance(value, float) and digits:
        return f"{value:.{digits}f}".replace(".", ",")
    return f"{round(value):,}".replace(",", " ") if isinstance(value, (int, float)) else str(value)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.parse_args()
    kit = common.kit()
    data = normalize.build(kit)
    calls_by_run = defaultdict(list)
    for call in data["calls"]:
        if call["series"] == "e2e":
            calls_by_run[call["run_id"]].append(call)
    stages_by_run = defaultdict(list)
    for row in data["stages"]:
        if row["series"] == "e2e":
            stages_by_run[row["run_id"]].append(row)
    runs_by_id = {row["run_id"]: row for row in data["runs"] if row["series"] == "e2e"}
    rows = [facts_of(stand, calls_by_run[stand.name], stages_by_run[stand.name], runs_by_id.get(stand.name))
            for stand in sorted((kit / "e2e" / "runs").glob("*")) if stand.is_dir()]
    common.write_json(kit / "e2e" / "E2E_FACTS.json", {"runs": rows})
    names = {r["profile"]: r["requested_name"] for r in common.REQUESTED}
    profiles = list(common.PROFILES)
    mixed_rows = [r for r in rows if r.get("profile") == "mixed"]
    if mixed_rows:
        first = mixed_rows[0]
        parts = [f"поиск — {names.get(first['base_profile'], first['base_profile'])}"]
        parts += [f"{stage} — {names.get(route['profile'], route['profile'])}" for stage, route in sorted(first["routes"].items())]
        names["mixed"] = "Смешанная (" + ", ".join(parts) + ")"
        profiles.append("mixed")
    lines = ["# Сквозные прогоны: факты по артефактам и журналам", ""]
    for set_name, title in (("eom", "ЭОМ Stories (OLD 48 стр. → NEW 19 стр.)"), ("control272", "ИОС3.1 объекта 272 (OLD 26 стр. → NEW 29 стр.)")):
        subset = sorted((r for r in rows if r.get("set") == set_name), key=lambda r: (common.PROFILES.index(r["profile"]) if r["profile"] in common.PROFILES else 9, r["label"]))
        if not subset:
            continue
        lines += [f"## {title}", "",
                  "| Прогон | Модель | Исход | Время до отчёта, мин | Обращений / запусков CLI | Неуспешных обращений | Вход, млн ток. | из них кэш | Выход, тыс. ток. | Расч. стоимость CLI, $ | Карточек Miner | После слияния и проверки | В отчёте | На ручной проверке | Подсказок | Сведение | Обязательные условия | Одна модель на всех стадиях |",
                  "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
        for r in subset:
            if r.get("status") in ("INTERRUPTED", "RUNNING"):
                state = "прерван" if r["status"] == "INTERRUPTED" else "выполняется"
                lines.append(f"| {r['label']} | {names.get(r['profile'], r['profile'])} | {state} | " + "— | " * 15)
                continue
            j = r.get("journal") or {}
            man = r.get("mandatory") or {}
            one = r["one_model_on_every_stage"]
            lines.append(
                f"| {r['label']} | {names.get(r['profile'], r['profile'])} | {r['status']} / {r['reason_code']} | "
                f"{fmt((r['wall_s_to_report'] or 0) / 60, 1)} | {j.get('calls')} / {j.get('launches')} | {j.get('calls_error')} | "
                f"{fmt((j.get('input_tokens') or 0) / 1e6, 2)} | {fmt((j.get('cached_input_tokens') or 0) / 1e6, 2)} | {fmt((j.get('output_tokens') or 0) / 1e3)} | "
                f"{fmt(j.get('cost_usd_cli_estimate'), 2) if j.get('cost_usd_cli_estimate') is not None else '—'} | {r['miner']['cards_before_dedupe']} | {r['result']['cards']} | "
                f"{r['published_items']} | {r['review_items']} | {r['result']['hints']} | {r['consolidation']['status']} | "
                f"{'выполнены' if man.get('all_ok') else 'НЕТ: ' + '; '.join(man.get('failed') or [man.get('not_checked') or man.get('error') or '?'])} | "
                + (f"смешанная; назначенные модели стадий: {'подтверждены' if one['assigned_models_confirmed'] else 'НЕТ'}"
                   f" (имя модели в ответе видно на стадиях: {', '.join(one['disclosed_stages']) or 'ни на одной'}) |" if one.get("mixed") else
                   f"{'да' if one['ok'] else 'НЕТ'}{'' if one['disclosed'] else ' (по параметру запуска)'} |"))
        lines += ["", "### Медианы по моделям (в скобках — прогоны)", "",
                  "| Модель | Завершено | Время до отчёта, мин | Вход, млн ток. | Выход, тыс. ток. | В отчёте | На ручной проверке |", "|---|---|---|---|---|---|---|"]
        for profile in profiles:
            rs = [r for r in subset if r["profile"] == profile and r.get("status") not in ("INTERRUPTED", "RUNNING")]
            if not rs:
                continue
            done = [r for r in rs if r.get("reason_code") == "v3_completed"]
            col = lambda f, d=0, scale=1: (f"{fmt(med([f(r) for r in done]) / scale if med([f(r) for r in done]) is not None else None, d)} "  # noqa: E731
                                           f"({', '.join(fmt(f(r) / scale if f(r) is not None else None, d) for r in done)})") if done else "—"
            lines.append(f"| {names[profile]} | {len(done)} из {len([r for r in subset if r['profile'] == profile])} | "
                         f"{col(lambda r: r['wall_s_to_report'], 1, 60)} | {col(lambda r: (r.get('journal') or {}).get('input_tokens'), 2, 1e6)} | "
                         f"{col(lambda r: (r.get('journal') or {}).get('output_tokens'), 0, 1e3)} | {col(lambda r: r['published_items'])} | {col(lambda r: r['review_items'])} |")
        lines += ["", "### Время и токены по стадиям (медиана завершённых прогонов модели)", "",
                  "| Модель | Стадия | Обращений | Время стадии, мин | Сумма длительностей вызовов, мин | Вход, тыс. ток. | Выход, тыс. ток. | Доля входа прогона, % |", "|---|---|---|---|---|---|---|---|"]
        for profile in profiles:
            done = [r for r in subset if r["profile"] == profile and r.get("reason_code") == "v3_completed"]
            if not done:
                continue
            stage_names = [s for s in STAGE_ORDER if any(s in r["stages"] for r in done)] + sorted({s for r in done for s in r["stages"]} - set(STAGE_ORDER))
            total_in = med([(r.get("journal") or {}).get("input_tokens") for r in done]) or 0
            for stage in stage_names:
                g = lambda key: med([(r["stages"].get(stage) or {}).get(key) for r in done])  # noqa: E731
                share = (g("input_tokens") or 0) / total_in * 100 if total_in else None
                lines.append(f"| {names[profile]} | {stage} | {fmt(g('calls'))} | {fmt((g('span_s') or 0) / 60, 1)} | {fmt((g('calls_sum_s') or 0) / 60, 1)} | "
                             f"{fmt((g('input_tokens') or 0) / 1e3)} | {fmt((g('output_tokens') or 0) / 1e3)} | {fmt(share, 1)} |")
        lines.append("")
    (kit / "e2e" / "E2E_FACTS.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps({"runs": len(rows), "completed": sum(1 for r in rows if r.get("reason_code") == "v3_completed"),
                      "interrupted": sum(1 for r in rows if r.get("status") == "INTERRUPTED")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
