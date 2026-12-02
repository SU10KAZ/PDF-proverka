"""Ответы прогонов в формате серии для единого счёта (scoring/score.py этапа 3) — без обращений к моделям.

  miner         изолированная серия Miner на G1            → scoring/series/miner_G1/
  e2e           карточки сквозных прогонов ЭОМ по области разметки (OLD 37 ↔ NEW 17–19) после слияния и проверки
                                                           → scoring/series/e2e_eom_final/
  published     те же карточки, допущенные к публикации    → scoring/series/e2e_eom_published/ (метки берутся из
                                                             adjudication_e2e_eom_final.json)
Вариант серии = профиль модели; идентификаторы карточек внутри серии — исходные.
"""
from __future__ import annotations

import argparse
import glob
import json
import re
from pathlib import Path

import common

REF_OLD, REF_NEW = {37}, {17, 18, 19}
PUBLISHABLE = ("VERIFIED", "VERIFIED_WITH_CORRECTIONS", "PARTIALLY_VERIFIED")
PUBLISHED = ("ENGINEERING_CHANGE", "NOT_ASSESSED", "DOCUMENTARY_CHANGE")
ORDER = {profile: index for index, profile in enumerate(common.PROFILES)}


def write(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=1), encoding="utf-8")


def miner(kit: Path) -> None:
    out = kit / "scoring" / "series" / "miner_G1"
    for channel in ("claude", "codex"):
        for meta_path in sorted((kit / "miner" / channel).glob("*_r*/meta.json")):
            meta = common.read_json(meta_path)
            if not meta.get("final"):
                continue
            call = out / f"{ORDER[meta['profile']] + 1}_{meta['profile']}_r{meta['repeat']}"
            last = meta["attempts"][-1]
            row = {"order": meta["order"], "variant": meta["profile"], "repeat": meta["repeat"], "status": meta.get("status"),
                   "final_attempt": 1, "final": True, "channel": channel, "source": str(meta_path.parent.relative_to(kit)),
                   "attempts_total": len(meta["attempts"]),
                   "attempts": [{"attempt": 1, "duration_s": last.get("duration_s"), "usage": last.get("usage"),
                                 "cost_usd_reported_by_cli": last.get("cost_usd_reported_by_cli")}]}
            write(call / "meta.json", row)
            if meta.get("status") == "ANSWERED":
                attempt = meta["final_attempt"]
                write(call / "response_attempt_1.json", common.read_json(meta_path.parent / f"response_raw_attempt_{attempt}.json"))
                validation_path = meta_path.parent / f"validation_attempt_{attempt}.json"
                validation = common.read_json(validation_path) if validation_path.exists() else {}
                write(call / "validation_attempt_1.json", {
                    "engine_validate_miner": (validation.get("after_binding") or {}).get("status"),
                    "as_is": (validation.get("as_is") or {}).get("status"),
                    "after_binding": (validation.get("after_binding") or {}).get("status"),
                    "rebound_items": validation.get("rebound_items"), "structural_violations": validation.get("structural_violations")})
            print(call.name, meta.get("status"))


def in_ref(item: dict) -> bool:
    return bool(set(item.get("old_pages") or []) & REF_OLD) and bool(set(item.get("new_pages") or []) & REF_NEW)


def e2e(kit: Path) -> None:
    out = kit / "scoring" / "series" / "e2e_eom_final"
    for stand in sorted((kit / "e2e" / "runs").glob("*")):
        summary_path = stand / "collected" / "summary.json"
        if not summary_path.exists():
            continue
        summary = common.read_json(summary_path)
        if summary.get("set") != "eom":
            continue
        label = summary["label"]
        run_meta = common.read_json(stand / "run_meta.json") if (stand / "run_meta.json").exists() else {}
        # Смешанная конфигурация (модель назначена по стадиям) — отдельный вариант серии.
        variant = "mixed" if run_meta.get("routes") else summary["profile"]
        runs = glob.glob(str(stand / "comparison/sessions/*/pairs/*/production/runs/*"))
        result_path = Path(runs[0]) / "project_change_v3_result.json" if runs else None
        call = out / f"{ORDER.get(variant, len(ORDER)) + 1}_{label}"
        found = re.search(r"_e(\d+)", label)   # sol62_e1, sol62_a2_e1b, sol62_a2r_e3
        repeat = int(found.group(1)) if found else 0
        usage = summary.get("usage_total_by_engine") or {}
        meta = {"order": 0, "variant": variant, "repeat": repeat, "label": label, "final_attempt": 1, "final": True,
                "source": f"e2e/runs/{label}", "run_status": summary.get("status"),
                "attempts": [{"attempt": 1, "duration_s": summary.get("wall_seconds_to_report"),
                              "usage": {"input_tokens": usage.get("input_tokens"), "cached_input_tokens": usage.get("cached_input_tokens"),
                                        "output_tokens": usage.get("output_tokens")}}]}
        if not result_path or not result_path.exists():
            meta["status"] = "NO_RESULT"
            write(call / "meta.json", meta)
            print(label, "результата нет:", summary.get("status"), summary.get("reason_code"))
            continue
        result = json.loads(result_path.read_text(encoding="utf-8"))
        channels = {}
        view_path = stand / "collected" / "consolidated_view.json"
        if view_path.exists():
            # Карточка стоит в итоговом представлении либо сама (SOURCE_CARD), либо в составе сведённой карточки
            # (CONSOLIDATED, lineage.members): канал и состояние проверки берутся у элемента представления.
            for item in json.loads(view_path.read_text(encoding="utf-8")).get("consolidated") or []:
                members = [item["projectchange_id"]] if item.get("projectchange_id") else [
                    m["id"] if isinstance(m, dict) else m for m in (item.get("lineage") or {}).get("members") or []]
                for member in members:
                    channels[member] = {"channel": item.get("channel"), "decision": item.get("decision"),
                                        "flags": item.get("flags"), "kind": item.get("kind"),
                                        "item_verification_state": (item.get("verification") or {}).get("state"),
                                        "consolidated_id": item.get("consolidated_id")}
        cards, hints = [], []
        for card in result.get("projectchanges") or []:
            if in_ref(card):
                revision = card.get("verification_revision") or {}
                copy = dict(card)
                copy["e2e"] = {"publication_state": revision.get("publication_state"),
                               "consolidation": channels.get(card["projectchange_id"]),
                               "in_final_view": card["projectchange_id"] in channels}
                cards.append(copy)
        for hint in result.get("unresolved_hints") or []:
            old_pages, new_pages = set(hint.get("old_pages") or []), set(hint.get("new_pages") or [])
            if old_pages & REF_OLD or (not old_pages and new_pages & REF_NEW):
                hints.append(dict(hint))
        meta["status"] = "ANSWERED"
        write(call / "meta.json", meta)
        write(call / "response_attempt_1.json", {"pair": result.get("pair_id"), "region_id": "OLD37-NEW17-19",
                                                "projectchanges": cards, "unresolved_hints": hints})
        states: dict[str, int] = {}
        for card in cards:
            states[str(card["e2e"]["publication_state"])] = states.get(str(card["e2e"]["publication_state"]), 0) + 1
        print(label, "карточек области:", len(cards), states, "| подсказок области:", len(hints))


def is_verified(card: dict) -> bool:
    """Допущено проверкой: состояние карточки после стадии проверки позволяет публикацию."""
    return ((card.get("e2e") or {}).get("publication_state")) in PUBLISHABLE


def is_published(card: dict) -> bool:
    """Опубликовано = элемент итогового представления, в который входит карточка, стоит в канале отчёта и допущен проверкой.

    То же определение, что в серии Consolidator (score_consolidator.py). Карточка, которой нет в итоговом представлении,
    опубликованной не считается.
    """
    place = (card.get("e2e") or {}).get("consolidation") or {}
    return place.get("channel") in PUBLISHED and place.get("item_verification_state") in PUBLISHABLE


def published(kit: Path) -> None:
    source = kit / "scoring" / "series" / "e2e_eom_final"
    out = kit / "scoring" / "series" / "e2e_eom_published"
    adjudication = common.read_json(kit / "scoring" / "adjudication_e2e_eom_final.json")
    filtered = {**adjudication, "series": "e2e_eom_published", "calls": {}}
    for call in sorted(p for p in source.iterdir() if p.is_dir()):
        meta = common.read_json(call / "meta.json")
        write(out / call.name / "meta.json", meta)
        if meta.get("status") != "ANSWERED":
            continue
        response = common.read_json(call / "response_attempt_1.json")
        keep = [c for c in response["projectchanges"] if is_published(c)]
        write(out / call.name / "response_attempt_1.json", {**response, "projectchanges": keep})
        labels = adjudication["calls"][call.name]
        filtered["calls"][call.name] = {"cards": {c["projectchange_id"]: labels["cards"][c["projectchange_id"]] for c in keep},
                                        "hints": labels["hints"]}
        print(call.name, "опубликовано по области:", len(keep), "из", len(response["projectchanges"]))
    write(kit / "scoring" / "adjudication_e2e_eom_published.json", filtered)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=("miner", "e2e", "published"))
    args = ap.parse_args()
    {"miner": miner, "e2e": e2e, "published": published}[args.cmd](common.kit())


if __name__ == "__main__":
    main()
