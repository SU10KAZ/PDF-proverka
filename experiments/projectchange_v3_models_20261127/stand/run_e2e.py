"""Сквозной прогон ProjectChange V3 (+ сведение + экспорт) одной моделью на изолированном стенде, без портала.

Точка входа — та же, что у портала: ``production_orchestrator.run_production_comparison`` (V3 → этап «Сведение
дублей»). Mapper работает сам по полному комплекту OLD/NEW, готовая карта не подставляется. Выбранная модель
задаётся профилем прогона и работает на всех модельных стадиях; это проверяется по журналу (``check_models``).

Замороженный вход — ``<комплект>/inputs/e2e/<набор>/`` (копия входа этапа 3, сверена по контрольным суммам).
Стенд прогона — ``<комплект>/e2e/runs/<метка>/``; журнал измерений — ``journal/``; итоги — ``collected/``.

Запуск из корня рабочей копии:
  PYTHONPATH=. <venv>/python .../stand/run_e2e.py run --name eom --label opus55_e1 --profile opus55 \
      --parallelism 10 --env-file <комплект>/protocol/env_A1_models.env
Прерванный прогон не перезапускается под той же меткой: повтор получает новую метку и отметку в журнале очереди.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import shutil
import sys
import time
from pathlib import Path

import common
from journal import Journal

OBJECT_ID = "s3stand"          # те же идентификаторы стенда, что на этапе 3: они входят в имена вызовов
PAIR_ID = "ps3stand01"


def read_env_file(path: str) -> dict[str, str]:
    out = {}
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, _, value = line.partition("=")
            out[key.strip()] = value.strip()
    return out


def build_stand(stand: Path, frozen: Path) -> dict:
    manifest = common.read_json(frozen / "INPUT_MANIFEST.json")
    root = stand / "projects_v2" / "objects" / OBJECT_ID / "comparison"
    for stage in ("stage_1", "stage_2"):
        if not (root / stage).exists():
            shutil.copytree(frozen / stage, root / stage)
    from backend.app.services.stage_comparison import paths as paths_mod
    from backend.app.services.stage_comparison import store

    session, _warnings = store.create_session(str(root / "stage_1"), str(root / "stage_2"))
    session_id = session["id"]
    left, right = session["documents"]["stage_1"][0], session["documents"]["stage_2"][0]
    pair = {"id": PAIR_ID, "kind": "selected_pdf_pair", "schema_version": 1, "created_at": common.now(),
            "left": left, "right": right}
    pair_path = paths_mod.pair_json_path(session_id, PAIR_ID)
    pair_path.parent.mkdir(parents=True, exist_ok=True)
    pair_path.write_text(json.dumps(pair, ensure_ascii=False), encoding="utf-8")
    meta_path = paths_mod.session_json_path(session_id)
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    meta["pair_order"] = [*meta.get("pair_order", []), PAIR_ID]
    meta_path.write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
    return {"session_id": session_id, "stage_1": str((root / "stage_1").resolve()),
            "stage_2": str((root / "stage_2").resolve()), "input_manifest": manifest}


def collect(stand: Path, session_id: str, state: dict, wall_s: float, meta: dict, journal: Journal | None) -> dict:
    """Итоги всех стадий в одном месте; сами артефакты прогона остаются в comparison/ и перечислены в summary."""
    from backend.app.services.project_change_v3 import run_storage
    from backend.app.services.stage_comparison import paths as paths_mod

    out = stand / "collected"
    out.mkdir(exist_ok=True)
    run_id = str(state.get("run_id") or "")
    run_dir = run_storage.run_dir(session_id, PAIR_ID, run_id) if run_id else None

    def load(name: str):
        if run_dir is None:
            return None
        path = run_dir / f"{name}.json"
        return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None

    result = load("project_change_v3_result") or {}
    miner = load("project_change_v3_miner_results") or {}
    quality = load("project_change_v3_quality") or {}
    semantic_map = load("project_change_v3_semantic_map") or {}
    production = paths_mod.production_dir(session_id, PAIR_ID)
    stage_path = production / "projectchange_consolidation_stage.json"
    consolidation = json.loads(stage_path.read_text(encoding="utf-8")) if stage_path.is_file() else None
    provenance = result.get("provenance") or state.get("provenance") or {}
    summary = {
        "label": meta["label"], "set": meta["name"], "profile": meta["profile"],
        "status": state.get("status"), "reason_code": state.get("reason_code"), "message": state.get("message"),
        "run_id": run_id, "session_id": session_id, "pair_id": PAIR_ID,
        "engine_version": state.get("engine_version"), "wall_seconds_total": round(wall_s, 1),
        "v3_started_at": state.get("started_at"), "v3_completed_at": state.get("completed_at"),
        "model_calls": state.get("model_calls"), "usage_total_by_engine": provenance.get("usage_total"),
        "calls_by_stage_by_engine": {},
        "v3_run_dir": str(run_dir.relative_to(stand)) if run_dir else None,
        "map": {"regions": len(semantic_map.get("regions") or []),
                "region_pages": [{"region_id": r.get("region_id"), "old_pages": r.get("old_pages"),
                                  "new_pages": r.get("new_pages"), "confidence": r.get("confidence")}
                                 for r in semantic_map.get("regions") or []],
                "unmatched_old": semantic_map.get("unmatched_old"), "unmatched_new": semantic_map.get("unmatched_new")},
        "miner": {"regions": len(miner.get("regions") or []),
                  "cards_before_dedupe": sum(len(r.get("projectchanges") or []) for r in miner.get("regions") or []),
                  "hints": sum(len(r.get("unresolved_hints") or []) for r in miner.get("regions") or [])},
        "result": {"projectchanges": len(result.get("projectchanges") or []),
                   "unresolved_hints": len(result.get("unresolved_hints") or []),
                   "quality": result.get("quality"), "source_verification": result.get("source_verification"),
                   "source_checks": result.get("source_checks"),
                   "verification_application": result.get("verification_application")},
        "verification_verdicts": {},
        "consolidation": consolidation and {k: consolidation.get(k) for k in (
            "status", "reason_code", "message", "consolidator_run_id", "model", "calls_total", "calls_done", "stats",
            "started_at", "updated_at")},
    }
    for call in provenance.get("transport_calls") or []:
        stage = str(call.get("stage"))
        row = summary["calls_by_stage_by_engine"].setdefault(stage, {"calls": 0, "input_tokens": 0, "cached_input_tokens": 0,
                                                                     "output_tokens": 0, "reasoning_output_tokens": 0})
        row["calls"] += 1
        for key in ("input_tokens", "cached_input_tokens", "output_tokens", "reasoning_output_tokens"):
            row[key] += int((call.get("usage") or {}).get(key) or 0)
    for work in quality.get("verification_work_items") or []:
        key = str(work.get("status"))
        summary["verification_verdicts"][key] = summary["verification_verdicts"].get(key, 0) + 1
    exports = {}
    if consolidation and consolidation.get("status") == "COMPLETED" and consolidation.get("consolidator_run_id"):
        t0 = time.monotonic()
        if journal:
            journal.event("export_start")
        try:
            from backend.app.services.project_change_consolidator import report_xlsx, view

            data = view.consolidated_view(session_id, PAIR_ID, run_id, consolidation["consolidator_run_id"],
                                          object_id=OBJECT_ID)
            (out / "consolidated_view.json").write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
            body = report_xlsx.build_report(data, document_code=meta["document_code"], object_label="стенд сравнения моделей",
                                            analysis=None)
            (out / "report.xlsx").write_bytes(body)
            exports = {"consolidated_view": "collected/consolidated_view.json", "report_xlsx": "collected/report.xlsx",
                       "view_items": len(data.get("consolidated") or []), "export_seconds": round(time.monotonic() - t0, 2)}
        except Exception as exc:  # noqa: BLE001 — сбой экспорта фиксируется как факт, прогон не теряется
            exports = {"error": f"{type(exc).__name__}: {exc}"[:500]}
        if journal:
            journal.event("export_end", **exports)
    summary["exports"] = exports
    (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")
    return summary


def run(args) -> None:
    kit = common.kit()
    stand = kit / "e2e" / "runs" / args.label
    if stand.exists() and any(stand.iterdir()):
        print(f"папка прогона {args.label} уже существует: повтор получает новую метку", file=sys.stderr)
        raise SystemExit(3)
    stand.mkdir(parents=True, exist_ok=True)
    env = {
        "COMPARISON_ROOT": str(stand / "comparison"), "AUDIT_DATA_DIR": str(stand / "data"),
        "AUDIT_PROJECTS_V2_DIR": str(stand / "projects_v2"), "AUDIT_APP_DATA_DIR": str(stand / "appdata"),
        "AUDIT_ACTION_LOG_DIR": str(stand / "action_log"), "AUDIT_DISABLE_DOTENV": "1",
        "PROJECT_COMPARISON_ENGINE": "v3", "PAID_API_ENABLED": "false", "AUDIT_OPENROUTER_ENABLED": "false",
        "STAGE_COMPARISON_AI_CODEX_BIN": common.CODEX_BIN, "PROJECT_COMPARISON_V3_CLAUDE_BIN": common.CLAUDE_BIN,
    }
    env.update(read_env_file(args.env_file))
    os.environ.update(env)
    for key in ("AUDIT_DATA_DIR", "AUDIT_APP_DATA_DIR", "AUDIT_ACTION_LOG_DIR"):
        Path(env[key]).mkdir(parents=True, exist_ok=True)

    from backend.app.services.project_change_v3 import contracts, scope
    from backend.app.services.stage_comparison import paths as paths_mod

    if paths_mod.comparison_root_path() != (stand / "comparison").resolve():
        raise SystemExit("стенд не изолирован: корень сравнения указывает не в папку стенда")
    profile = contracts.MODEL_PROFILES[args.profile]
    routes = dict(item.split("=", 1) for item in args.routes.split(",") if item.strip())
    unknown = [key for key in routes.values() if key not in contracts.MODEL_PROFILES]
    if unknown:
        raise SystemExit(f"неизвестные профили в --routes: {unknown}")
    # Стадия, назначенная той же модели, что и поиск, маршрутом не является.
    routes = {stage: key for stage, key in routes.items() if key != args.profile}
    if routes:
        common.install_routes(routes)
    repo = common.repo_state()
    journal = Journal(stand, experiment_id=common.EXPERIMENT_ID, config_id=f"e2e/{args.name}/{'mixed' if routes else args.profile}",
                      run_id=args.label, series="e2e", blobs=kit / "blobs",
                      context={"repo": repo, "engine_version": contracts.ENGINE_VERSION, "profile": args.profile,
                               "routes": routes, "mixed": bool(routes),
                               "model_requested": profile.model, "reasoning": contracts.REASONING,
                               "parallelism": args.parallelism, "comparison_mode": args.comparison_mode, "set": args.name, "env_file": str(args.env_file),
                               "env": {k: v for k, v in sorted(env.items())}}).start(reason="e2e_run")
    t_run = time.monotonic()
    journal.event("run_start", label=args.label)
    built = build_stand(stand, kit / "inputs" / "e2e" / args.name)
    scope._object_stage_paths = lambda: {OBJECT_ID: (built["stage_1"], built["stage_2"])}
    meta = {"label": args.label, "name": args.name, "started": common.now(), "repo_commit": repo["commit"],
            "repo_branch": repo["branch"], "repo_worktree": repo["worktree"], "repo_tracked_changes": repo["tracked_changes"],
            "engine_version": contracts.ENGINE_VERSION, "profile": args.profile, "model_requested": profile.model,
            "routes": {stage: {"profile": key, "model": contracts.MODEL_PROFILES[key].model} for stage, key in routes.items()},
            "mixed": bool(routes),
            "parallelism": args.parallelism, "env": {k: v for k, v in sorted(env.items())},
            "session_id": built["session_id"], "pair_id": PAIR_ID,
            "document_code": built["input_manifest"]["stage_2"]["document_code"],
            "input_files": built["input_manifest"]["files"],
            "prompt_set": contracts.PROMPT_SET,
            "prompts_sha256": {"MAPPER": contracts.MAPPER_PROMPT_SHA256, "MINER": contracts.MINER_PROMPT_SHA256,
                               "DEDUPE": contracts.DEDUPE_PROMPT_SHA256, "UNMATCHED": contracts.UNMATCHED_PROMPT_SHA256,
                               "VERIFY": contracts.VERIFY_PROMPT_SHA256}}
    common.write_json(stand / "run_meta.json", meta)
    journal.event("stand_ready", session_id=built["session_id"], seconds=round(time.monotonic() - t_run, 2))

    from backend.app.services.stage_comparison.production_orchestrator import run_production_comparison

    state, crash = {}, None
    try:
        state = run_production_comparison(built["session_id"], PAIR_ID, input_mode="DOCUMENT",
                                          model_profile=args.profile, parallelism=args.parallelism,
                                          comparison_mode=args.comparison_mode)
    except BaseException as exc:  # noqa: BLE001 — сбой прогона остаётся видимым результатом ячейки
        crash = f"{type(exc).__name__}: {exc}"[:1500]
        state = {"status": "HARNESS_CRASH", "reason_code": type(exc).__name__, "message": crash}
    journal.event("pipeline_returned", status=state.get("status"), reason_code=state.get("reason_code"),
                  seconds_from_run_start=round(time.monotonic() - t_run, 2), crash=crash)
    meta.update({"finished": common.now(), "status": state.get("status"), "reason_code": state.get("reason_code")})
    common.write_json(stand / "run_meta.json", meta)
    summary = collect(stand, built["session_id"], state, time.monotonic() - t_run, meta, journal)
    summary["wall_seconds_to_report"] = round(time.monotonic() - t_run, 1)
    common.write_json(stand / "collected" / "summary.json", summary)
    journal.event("run_end", status=state.get("status"), wall_seconds_to_report=summary["wall_seconds_to_report"])
    journal.stop(status=state.get("status"))
    print(json.dumps({k: summary.get(k) for k in ("label", "profile", "status", "reason_code", "message", "wall_seconds_to_report",
                                                   "model_calls", "usage_total_by_engine", "miner", "consolidation", "exports")},
                     ensure_ascii=False, indent=1)[:4000])
    if crash or state.get("status") not in ("v3_completed", "COMPLETED", "completed"):
        raise SystemExit(4 if crash else 0)


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--name", required=True)
    r.add_argument("--label", required=True)
    r.add_argument("--profile", required=True)
    r.add_argument("--parallelism", type=int, default=10)
    r.add_argument("--comparison-mode", default="standard", choices=["standard", "subjects", "hybrid"])
    r.add_argument("--env-file", required=True)
    r.add_argument("--routes", default="", help="смешанная конфигурация: СТАДИЯ=профиль через запятую, например "
                                                 "SOURCE_VERIFICATION=sol62,CONSOLIDATE=opus55")
    args = ap.parse_args()
    run(args)


if __name__ == "__main__":
    main()
