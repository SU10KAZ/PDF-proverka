"""Сверка остатков гибридного метода по результатам текстового и графического проходов.

  python residual_pass_run.py --name eom --run-dir <прогон с изображениями> --text-pass <dir> --graphic-pass <dir> \
      --label eom_opus_r1 --out <results> [--dry-run]
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from backend.app.services.project_change_v3 import hybrid_residual_pass as hrp  # noqa: E402
from backend.app.services.project_change_v3.contracts import MODEL_PROFILES  # noqa: E402
from backend.app.services.project_change_v3.provider import (  # noqa: E402
    ClaudeOpusProvider, CodexProvider, claude_binary_for)


def answers(directory):
    return [json.loads(f.read_text(encoding="utf-8"))["answer"] for f in sorted(Path(directory).glob("*.json"))
            if f.name[0] in "OG" and not f.name.endswith(".error.json") and f.name != "run_meta.json"]


def collect(text_dir, graphic_dir):
    text, graphic = answers(text_dir), answers(graphic_dir)
    verdicts = {c["finding_id"]: c for a in graphic for c in a["confirmations"]}
    hints, changes = [], []
    for a in [*text, *graphic]:
        for h in a["unresolved_hints"]:
            row = dict(h)
            if h["hint_id"] in verdicts:
                v = verdicts[h["hint_id"]]
                row["graphic_verdict"] = {"verdict": v["verdict"], "explanation": v["explanation"]}
            hints.append(row)
        for c in a["projectchanges"]:
            row = {k: c[k] for k in ("projectchange_id", "engineering_subject", "change_summary", "old_state",
                                      "new_state")}
            row["evidence_items"] = [{k: e[k] for k in ("side", "physical_page", "block_id")}
                                     for e in c["evidence_items"]]
            if c["projectchange_id"] in verdicts:
                row["graphic_verdict"] = verdicts[c["projectchange_id"]]["verdict"]
            changes.append(row)
    return hints, changes


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--text-pass", required=True)
    ap.add_argument("--graphic-pass", required=True)
    ap.add_argument("--label", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--profile", default="opus55")
    ap.add_argument("--parallel", type=int, default=2)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    source = Path(args.run_dir) / "project_change_v3" / "source"
    hints, changes = collect(args.text_pass, args.graphic_pass)
    graphic_meta = json.loads((Path(args.graphic_pass) / "run_meta.json").read_text(encoding="utf-8"))
    groups = hrp.plan(args.name, hints, changes, graphic_meta["groups"])
    profile = MODEL_PROFILES[args.profile]
    out = Path(args.out) / "residual_pass" / args.label
    out.mkdir(parents=True, exist_ok=True)
    total = 0
    for g in groups:
        m = hrp.measure(g, source, profile.selection)
        total += m["estimated_input_tokens"]
        print(f"{g.name}: подсказок {len(g.hints)}, карточек {len(g.changes)}, страниц {len(g.pages)}, "
              f"полнота по {len(g.sweep)} стр., "
              f"изображений {m['image_count']}, оценка {m['estimated_input_tokens']}, помещается {m['fits']} {m['errors']}")
    print(f"групп {len(groups)}, подсказок {len(hints)}, оценка входа {total}")
    (out / "run_meta.json").write_text(json.dumps({
        "version": hrp.VERSION, "prompt_sha256": hrp.PROMPT_SHA256, "pair": args.name, "run_dir": args.run_dir,
        "text_pass": args.text_pass, "graphic_pass": args.graphic_pass, "profile": profile.key,
        "groups": [{"group": g.name, "hints": [h["hint_id"] for h in g.hints], "pages": g.pages, "sweep": g.sweep}
                   for g in groups]},
        ensure_ascii=False, indent=1), encoding="utf-8")
    if args.dry_run:
        return

    def run(g):
        target = out / f"{g.name}.json"
        if target.exists():
            return g.name, "уже есть"
        provider = (ClaudeOpusProvider(model=profile.model, binary=claude_binary_for(profile))
                    if profile.selection == "claude" else CodexProvider(model=profile.model))
        data, images = g.payload(source)
        started = time.time()
        try:
            answer = provider.complete(stage="MINING", call_id=f"{args.label}-{g.name}", pair_id=args.name,
                                       prompt=hrp.PROMPT, data=data, schema=hrp.SCHEMA, images=images)
        except Exception as exc:
            (out / f"{g.name}.error.json").write_text(json.dumps({
                "error": f"{type(exc).__name__}: {exc}", "transport": provider.last_transport,
                "response": provider.last_response}, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
            return g.name, f"ошибка {exc}"
        errors = hrp.check_answer(answer, g, source)
        target.write_text(json.dumps({"group": g.name, "answer": answer, "check_errors": errors,
                                      "usage": (provider.last_transport or {}).get("usage"),
                                      "seconds": round(time.time() - started, 1)},
                                     ensure_ascii=False, indent=1), encoding="utf-8")
        return g.name, (f"ok: изменений {len(answer['projectchanges'])}, новых подсказок {len(answer['unresolved_hints'])}, "
                        f"решений {len(answer['dispositions'])}, предметов полноты {len(answer['coverage'])}, "
                        f"ошибок {len(errors)}, {round(time.time() - started)} с")

    with ThreadPoolExecutor(max_workers=max(1, args.parallel)) as pool:
        for name, status in pool.map(run, groups):
            print(name, status, flush=True)


if __name__ == "__main__":
    if not os.environ.get("PROJECT_COMPARISON_V3_CLAUDE_BIN"):
        os.environ["PROJECT_COMPARISON_V3_CLAUDE_BIN"] = "/home/coder/auditmanager/tools/claude-code/2.1.327/claude"
    main()
