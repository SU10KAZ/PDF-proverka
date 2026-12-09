"""Текстовый проход гибридного метода на исходниках готового прогона V3.

  python text_pass_run.py --name eom --run-dir <прогон> --label eom_opus_t1 --out <results> --dry-run
  python text_pass_run.py ... --profile opus55 --parallel 2          # живые вызовы (по разрешению)

Ответ каждой пары порций — <out>/text_pass/<label>/<OiNj>.json (ответ, расход, проверки).
Уже принятые ответы не запрашиваются повторно. Ошибка вызова пишется в <OiNj>.error.json.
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

from backend.app.services.project_change_v3 import hybrid_text_pass as htp, text_stream as ts, transport  # noqa: E402
from backend.app.services.project_change_v3.contracts import MODEL_PROFILES  # noqa: E402
from backend.app.services.project_change_v3.provider import (  # noqa: E402
    ClaudeOpusProvider, CodexProvider, build_codex_payload, claude_binary_for)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--label", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--budget", type=int, default=80_000)
    ap.add_argument("--profile", default="opus55")
    ap.add_argument("--parallel", type=int, default=2)
    ap.add_argument("--only", default="", help="через запятую: O1N1,O2N1")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    source = Path(args.run_dir) / "project_change_v3" / "source"
    old, new = ts.load_side(source, "OLD"), ts.load_side(source, "NEW")
    all_jobs = htp.jobs(args.name, old, new, args.budget)
    if args.only:
        wanted = set(args.only.split(","))
        all_jobs = [j for j in all_jobs if j.portion_pair in wanted]
    profile = MODEL_PROFILES[args.profile]
    out = Path(args.out) / "text_pass" / args.label
    out.mkdir(parents=True, exist_ok=True)
    (out / "run_meta.json").write_text(json.dumps({
        "version": htp.VERSION, "prompt_sha256": htp.PROMPT_SHA256, "pair": args.name, "run_dir": args.run_dir,
        "budget": args.budget, "profile": profile.key, "model": profile.model, "jobs": len(all_jobs),
        "stream_version": ts.VERSION}, ensure_ascii=False, indent=1), encoding="utf-8")

    est_total = 0
    for job in all_jobs:
        payload, _, _ = build_codex_payload(htp.PROMPT, job.data(), [])
        m = transport.measure_request(payload, [], htp.SCHEMA, selection=profile.selection, stage="Miner")
        est_total += m["estimated_input_tokens"]
        print(f"{job.portion_pair}: OLD стр. {job.old.page_numbers[0]}–{job.old.page_numbers[-1]}, "
              f"NEW стр. {job.new.page_numbers[0]}–{job.new.page_numbers[-1]}, оценка {m['estimated_input_tokens']}")
    print(f"запросов {len(all_jobs)}, оценка входа {est_total}")
    if args.dry_run:
        return

    def run(job):
        target = out / f"{job.portion_pair}.json"
        if target.exists():
            return job.portion_pair, "уже есть"
        if profile.selection == "claude":
            provider = ClaudeOpusProvider(model=profile.model, binary=claude_binary_for(profile))
        else:
            provider = CodexProvider(model=profile.model)
        started = time.time()
        try:
            answer = provider.complete(stage="MINING", call_id=f"{args.label}-{job.portion_pair}",
                                       pair_id=args.name, prompt=htp.PROMPT, data=job.data(),
                                       schema=htp.SCHEMA, images=[])
        except Exception as exc:  # записываем и идём дальше; повтор — повторным запуском
            (out / f"{job.portion_pair}.error.json").write_text(json.dumps({
                "error": f"{type(exc).__name__}: {exc}", "transport": provider.last_transport,
                "response": provider.last_response, "seconds": round(time.time() - started, 1)},
                ensure_ascii=False, indent=1, default=str), encoding="utf-8")
            return job.portion_pair, f"ошибка {exc}"
        checks = htp.check_answer(answer, job)
        target.write_text(json.dumps({
            "portion_pair": job.portion_pair, "old_pages": job.old.page_numbers, "new_pages": job.new.page_numbers,
            "answer": answer, "check_errors": checks, "usage": (provider.last_transport or {}).get("usage"),
            "seconds": round(time.time() - started, 1)}, ensure_ascii=False, indent=1), encoding="utf-8")
        return job.portion_pair, f"ok: изменений {len(answer['projectchanges'])}, подсказок " \
                                 f"{len(answer['unresolved_hints'])}, связей {len(answer['page_links'])}, " \
                                 f"ошибок ссылок {len(checks)}, {round(time.time() - started)} с"

    with ThreadPoolExecutor(max_workers=max(1, args.parallel)) as pool:
        for pair, status in pool.map(run, all_jobs):
            print(pair, status, flush=True)


if __name__ == "__main__":
    if not os.environ.get("PROJECT_COMPARISON_V3_CLAUDE_BIN"):
        os.environ["PROJECT_COMPARISON_V3_CLAUDE_BIN"] = "/home/coder/auditmanager/tools/claude-code/2.1.327/claude"
    main()
