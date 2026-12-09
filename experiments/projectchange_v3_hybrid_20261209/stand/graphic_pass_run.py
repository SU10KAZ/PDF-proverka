"""Графический проход гибридного метода по карте текстового прохода.

  python graphic_pass_run.py --name eom --run-dir <прогон с изображениями> --text-pass <results>/text_pass/<label> \
      --label eom_opus_g1 --out <results> --dry-run
Ответ группы — <out>/graphic_pass/<label>/<Gnnn>.json; уже принятые не запрашиваются повторно.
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

from backend.app.services.project_change_v3 import hybrid_graphic_pass as hgp  # noqa: E402
from backend.app.services.project_change_v3.contracts import MODEL_PROFILES  # noqa: E402
from backend.app.services.project_change_v3.provider import (  # noqa: E402
    ClaudeOpusProvider, CodexProvider, claude_binary_for)


def check(answer, group, source):
    blocks = set()
    for side, pages in (("OLD", group.old_pages), ("NEW", group.new_pages)):
        for n in pages:
            for b in hgp.load_record(source, side, n)["blocks"]:
                blocks.add((side, n, b["block_id"]))
    errors = []
    items = [*answer["projectchanges"], *answer["unresolved_hints"], *answer["confirmations"]]
    for card in items:
        for ev in card.get("evidence_items") or []:
            if (ev["side"], ev["physical_page"], ev["block_id"]) not in blocks:
                errors.append(f"{card.get('projectchange_id') or card.get('hint_id') or card.get('finding_id')}: "
                              f"{ev['side']} p{ev['physical_page']} {ev['block_id']} не из группы")
    known = {f["finding_id"] for f in group.findings}
    errors += [f"подтверждение неизвестной находки {c['finding_id']}" for c in answer["confirmations"]
               if c["finding_id"] not in known]
    return errors


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--text-pass", required=True)
    ap.add_argument("--label", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--profile", default="opus55")
    ap.add_argument("--cap", type=int, default=300_000)
    ap.add_argument("--parallel", type=int, default=2)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    source = Path(args.run_dir) / "project_change_v3" / "source"
    answers = [json.loads(f.read_text(encoding="utf-8"))["answer"]
               for f in sorted(Path(args.text_pass).glob("O*N*.json")) if not f.name.endswith(".error.json")]
    links = [l for a in answers for l in a["page_links"]]
    findings = hgp.text_findings(answers)
    profile = MODEL_PROFILES[args.profile]
    groups = hgp.plan_groups(args.name, source, links, findings, profile.selection, args.cap)
    out = Path(args.out) / "graphic_pass" / args.label
    out.mkdir(parents=True, exist_ok=True)
    total = 0
    for g in groups:
        m = hgp.measure(g, source, profile.selection)
        total += m["estimated_input_tokens"]
        print(f"{g.name}: NEW {g.new_pages} ← OLD {g.old_pages}, изображений {m['image_count']}, "
              f"находок текста {len(g.findings)}, оценка {m['estimated_input_tokens']}")
    print(f"групп {len(groups)}, оценка входа {total}")
    (out / "run_meta.json").write_text(json.dumps({
        "version": hgp.VERSION, "prompt_sha256": hgp.PROMPT_SHA256, "pair": args.name, "run_dir": args.run_dir,
        "text_pass": args.text_pass, "profile": profile.key, "model": profile.model, "cap": args.cap,
        "groups": [{"group": g.name, "new": g.new_pages, "old": g.old_pages,
                    "findings": [f["finding_id"] for f in g.findings]} for g in groups]},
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
                                       prompt=hgp.PROMPT, data=data, schema=hgp.SCHEMA, images=images)
        except Exception as exc:
            (out / f"{g.name}.error.json").write_text(json.dumps({
                "error": f"{type(exc).__name__}: {exc}", "transport": provider.last_transport,
                "response": provider.last_response, "seconds": round(time.time() - started, 1)},
                ensure_ascii=False, indent=1, default=str), encoding="utf-8")
            return g.name, f"ошибка {exc}"
        errors = check(answer, g, source)
        target.write_text(json.dumps({"group": g.name, "new_pages": g.new_pages, "old_pages": g.old_pages,
                                      "answer": answer, "check_errors": errors,
                                      "usage": (provider.last_transport or {}).get("usage"),
                                      "seconds": round(time.time() - started, 1)},
                                     ensure_ascii=False, indent=1), encoding="utf-8")
        return g.name, (f"ok: изменений {len(answer['projectchanges'])}, подсказок {len(answer['unresolved_hints'])}, "
                        f"подтверждений {len(answer['confirmations'])}, ошибок ссылок {len(errors)}, "
                        f"{round(time.time() - started)} с")

    with ThreadPoolExecutor(max_workers=max(1, args.parallel)) as pool:
        for name, status in pool.map(run, groups):
            print(name, status, flush=True)


if __name__ == "__main__":
    if not os.environ.get("PROJECT_COMPARISON_V3_CLAUDE_BIN"):
        os.environ["PROJECT_COMPARISON_V3_CLAUDE_BIN"] = "/home/coder/auditmanager/tools/claude-code/2.1.327/claude"
    main()
