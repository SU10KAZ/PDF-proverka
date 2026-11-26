"""Изолированная серия Consolidator: один набор карточек после проверки (прогон A1_r4 этапа 3), все модели.

  freeze — один раз: копия хранилища прогона A1_r4 без изображений, без прежних результатов сведения и без
           статуса этапа (чтобы ни один прежний ответ не мог быть использован повторно);
  one    — один запуск этапа «Сведение дублей» заданной моделью на свежей копии + экспорт (JSON и Excel);
  series — все запуски канала по расписанию, каждый отдельным процессом.

Модель получает те же карточки, статусы проверки, зависимости и источники, что этап сведения в прогоне A1_r4:
вход каждого вызова готовит код движка (``engine.prepare``) до первого обращения; промпт сведения один для всех.
Составные карточки и ограничения проверки сохранены; желательное решение не подсказывается.

Запуск из корня рабочей копии:
  PYTHONPATH=. <venv>/python .../stand/run_consolidator.py freeze
  PYTHONPATH=. <venv>/python .../stand/run_consolidator.py series --channel codex
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import common
from run_e2e import OBJECT_ID, PAIR_ID, read_env_file

SOURCE_LABEL = "A1_r4"
SOURCE_STAND = Path(common.STAGE3_KIT) / "e2e" / "runs" / SOURCE_LABEL
CHANNELS = {"claude": ["opus55", "sonnet55", "haiku55"], "codex": ["sol61", "sol62", "astra62"]}
SKIP_DIRS = {"projectchange_consolidator_shadow"}
SKIP_FILES = {"projectchange_consolidation_stage.json", ".pair.lock"}


def freeze() -> None:
    kit = common.kit()
    target = kit / "inputs" / "consolidator" / SOURCE_LABEL
    if target.exists():
        print("вход сведения уже заморожен:", target)
        return
    files = {}
    for path in sorted((SOURCE_STAND / "comparison").rglob("*")):
        rel = path.relative_to(SOURCE_STAND)
        if path.is_dir() or path.suffix.lower() == ".png" or path.name in SKIP_FILES or SKIP_DIRS & set(rel.parts):
            continue
        out = target / rel
        out.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, out)
        files[str(rel)] = hashlib.sha256(out.read_bytes()).hexdigest()
    meta = common.read_json(SOURCE_STAND / "run_meta.json")
    summary = common.read_json(SOURCE_STAND / "collected" / "summary.json")
    manifest = {"frozen_at": common.now(), "source_stand": str(SOURCE_STAND), "source_label": SOURCE_LABEL,
                "source_model": "gpt-6.1-sol (автор карточек и вердиктов проверки)", "source_repo_commit": meta["repo_commit"],
                "session_id": meta["session_id"], "pair_id": PAIR_ID, "run_id": summary["run_id"],
                "excluded": "изображения источников (*.png), прежние результаты сведения, статус этапа сведения",
                "documents": "ссылки на PDF и Markdown стенда этапа 3 остаются абсолютными путями",
                "source_consolidation_in_stage3": summary.get("consolidation"), "files": files}
    common.write_json(kit / "inputs" / "consolidator" / "INPUT_MANIFEST.json", manifest)
    print(json.dumps({"files": len(files), "session_id": manifest["session_id"], "run_id": manifest["run_id"]}, ensure_ascii=False))


def one(args) -> None:
    kit = common.kit()
    manifest = common.read_json(kit / "inputs" / "consolidator" / "INPUT_MANIFEST.json")
    stand = kit / "consolidator" / args.channel / f"{args.profile}_r{args.repeat}"
    if stand.exists() and any(stand.iterdir()):
        print(f"запуск {stand.name} уже существует", file=sys.stderr)
        raise SystemExit(3)
    stand.mkdir(parents=True, exist_ok=True)
    shutil.copytree(kit / "inputs" / "consolidator" / SOURCE_LABEL / "comparison", stand / "comparison")
    env = {
        "COMPARISON_ROOT": str(stand / "comparison"), "AUDIT_DATA_DIR": str(stand / "data"),
        "AUDIT_PROJECTS_V2_DIR": str(SOURCE_STAND / "projects_v2"), "AUDIT_APP_DATA_DIR": str(stand / "appdata"),
        "AUDIT_ACTION_LOG_DIR": str(stand / "action_log"), "AUDIT_DISABLE_DOTENV": "1",
        "PROJECT_COMPARISON_ENGINE": "v3", "PAID_API_ENABLED": "false", "AUDIT_OPENROUTER_ENABLED": "false",
        "STAGE_COMPARISON_AI_CODEX_BIN": common.CODEX_BIN, "PROJECT_COMPARISON_V3_CLAUDE_BIN": common.CLAUDE_BIN,
    }
    env.update(read_env_file(args.env_file))
    os.environ.update(env)
    for key in ("AUDIT_DATA_DIR", "AUDIT_APP_DATA_DIR", "AUDIT_ACTION_LOG_DIR"):
        Path(env[key]).mkdir(parents=True, exist_ok=True)

    from journal import Journal

    from backend.app.services.project_change_consolidator import contracts as consolidator_contracts
    from backend.app.services.project_change_consolidator import stage
    from backend.app.services.project_change_v3 import contracts, scope
    from backend.app.services.stage_comparison import paths as paths_mod

    if paths_mod.comparison_root_path() != (stand / "comparison").resolve():
        raise SystemExit("стенд не изолирован: корень сравнения указывает не в папку стенда")
    session_id = manifest["session_id"]
    production = paths_mod.production_dir(session_id, PAIR_ID)
    state = json.loads((production / "state.json").read_text(encoding="utf-8"))
    if not stage.source_completed(state):
        raise SystemExit("исходный прогон V3 не завершён")
    if (production / "projectchange_consolidator_shadow").exists() or (production / stage.STATUS_FILE).exists():
        raise SystemExit("в копии есть прежние результаты сведения")
    root = SOURCE_STAND / "projects_v2" / "objects" / OBJECT_ID / "comparison"
    scope._object_stage_paths = lambda: {OBJECT_ID: (str((root / "stage_1").resolve()), str((root / "stage_2").resolve()))}
    profile = contracts.MODEL_PROFILES[args.profile]
    provider, _profile, _binary = common.make_provider(args.profile)
    prompt_path = Path(consolidator_contracts.__file__).resolve().parent / "prompts" / "CONSOLIDATOR_PROMPT.txt"
    journal = Journal(stand, experiment_id=common.EXPERIMENT_ID, config_id=f"consolidator/{args.profile}",
                      run_id=f"consolidator/{args.profile}/r{args.repeat}", series="consolidator", blobs=kit / "blobs",
                      context={"repo": common.repo_state(), "engine_version": contracts.ENGINE_VERSION, "profile": args.profile,
                               "model_requested": profile.model, "reasoning": contracts.REASONING, "source_run": SOURCE_LABEL,
                               "source_run_id": manifest["run_id"],
                               "consolidator_prompt_sha256": hashlib.sha256(prompt_path.read_bytes()).hexdigest(),
                               "env": {k: v for k, v in sorted(env.items())}}).start(reason="consolidator_run")
    t0 = time.monotonic()
    journal.event("run_start", label=stand.name)
    with contracts.use_profile(profile):                 # тот же профиль планирования, что у прогона этой модели
        outcome = stage.run(session_id, PAIR_ID, state, provider=provider)
    stage_seconds = round(time.monotonic() - t0, 1)
    journal.event("pipeline_returned", status=(outcome or {}).get("status"), reason_code=(outcome or {}).get("reason_code"),
                  seconds_from_run_start=stage_seconds)
    summary = {"label": stand.name, "profile": args.profile, "repeat": args.repeat, "model_requested": profile.model,
               "source_run": SOURCE_LABEL, "stage": outcome, "stage_seconds": stage_seconds, "exports": {}}
    if outcome and outcome.get("status") == "COMPLETED" and outcome.get("consolidator_run_id"):
        t1 = time.monotonic()
        journal.event("export_start")
        try:
            from backend.app.services.project_change_consolidator import report_xlsx, view

            data = view.consolidated_view(session_id, PAIR_ID, manifest["run_id"], outcome["consolidator_run_id"], object_id=OBJECT_ID)
            out = stand / "collected"
            out.mkdir(exist_ok=True)
            (out / "consolidated_view.json").write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
            body = report_xlsx.build_report(data, document_code="012._5.1.1_MP-1586-00-П-ЭОМ", object_label="стенд сравнения моделей",
                                            analysis=None)
            (out / "report.xlsx").write_bytes(body)
            summary["exports"] = {"consolidated_view": "collected/consolidated_view.json", "report_xlsx": "collected/report.xlsx",
                                  "view_items": len(data.get("consolidated") or []), "export_seconds": round(time.monotonic() - t1, 2)}
        except Exception as exc:  # noqa: BLE001
            summary["exports"] = {"error": f"{type(exc).__name__}: {exc}"[:500]}
        journal.event("export_end", **summary["exports"])
    summary["wall_seconds_to_report"] = round(time.monotonic() - t0, 1)
    common.write_json(stand / "summary.json", summary)
    journal.event("run_end", status=(outcome or {}).get("status"), wall_seconds_to_report=summary["wall_seconds_to_report"])
    journal.stop(status=(outcome or {}).get("status"))
    print(json.dumps({"label": stand.name, "status": (outcome or {}).get("status"), "reason": (outcome or {}).get("reason_code"),
                      "s": summary["wall_seconds_to_report"], "calls": (outcome or {}).get("calls_done"),
                      "stats": {k: v for k, v in ((outcome or {}).get("stats") or {}).items()
                                if k in ("output_items", "engineering_changes", "review_items", "documentary_changes", "calls")},
                      "exports": summary["exports"]}, ensure_ascii=False), flush=True)


def series(args) -> None:
    kit = common.kit()
    schedule = common.read_json(kit / "protocol" / "SCHEDULE.json")["consolidator"][args.channel]
    wanted = set(args.profiles.split(",")) if args.profiles else set(CHANNELS[args.channel])
    for row in schedule:
        if row["profile"] not in wanted:
            continue
        stand = kit / "consolidator" / args.channel / f"{row['profile']}_r{row['repeat']}"
        if (stand / "summary.json").exists():
            continue
        if stand.exists() and any(stand.iterdir()):
            print(json.dumps({"label": stand.name, "skipped": "папка прерванного запуска существует; повтор — под новой меткой"},
                             ensure_ascii=False), flush=True)
            continue
        code = subprocess.call([sys.executable, str(Path(__file__).resolve()), "one", "--channel", args.channel,
                                "--profile", row["profile"], "--repeat", str(row["repeat"]), "--env-file", args.env_file],
                               env={**os.environ, "PYTHONPATH": ".", "PYTHONDONTWRITEBYTECODE": "1"})
        print(json.dumps({"order": row["order"], "label": stand.name, "exit_code": code}, ensure_ascii=False), flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("freeze")
    default_env = str(common.kit() / "protocol" / "env_A1_models.env")
    for name in ("one", "series"):
        p = sub.add_parser(name)
        p.add_argument("--channel", required=True, choices=sorted(CHANNELS))
        p.add_argument("--env-file", default=default_env)
        if name == "one":
            p.add_argument("--profile", required=True)
            p.add_argument("--repeat", type=int, required=True)
        else:
            p.add_argument("--profiles", default="")
    args = ap.parse_args()
    {"freeze": lambda: freeze(), "one": lambda: one(args), "series": lambda: series(args)}[args.cmd]()


if __name__ == "__main__":
    main()
