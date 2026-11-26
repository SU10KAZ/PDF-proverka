"""Автоматическая сверка журналов комплекта (без обращений к моделям).

Проверяется:
  A  у каждого обращения движка есть внешний запуск CLI либо записана причина отказа до запуска;
  B  у каждого запуска есть обращение-владелец (call_seq);
  C  у каждого завершённого запуска есть сырой поток и счётчик расхода либо причина его отсутствия;
  D  расход обращения по журналу запусков равен расходу, который записал движок в квитанции обращения;
  E  для сквозного прогона: сумма по обращениям V3 равна итогу движка (provenance.usage_total); попытки,
     которых в итоге движка нет, и их расход выводятся отдельным числом;
  F  Claude: сумма запросов внутри сессии CLI равна итогу сессии;
  G  расход неуспешных обращений и число запусков с неизвестным расходом — отдельными числами.

Запуск: python .../stand/reconcile.py [--kit <комплект>] [--logs logs]
Код возврата 1, если есть расхождения, которые нельзя объяснить структурой счётчиков.
"""
from __future__ import annotations

import argparse
import json
from collections import defaultdict
from pathlib import Path

import common
import normalize

KEYS = ("input_tokens", "cached_input_tokens", "output_tokens")


def check(kit: Path, data: dict) -> dict:
    calls, attempts = data["calls"], data["attempts"]
    by_call = defaultdict(list)
    orphans = []
    for attempt in attempts:
        if attempt["call_seq"] is None:
            orphans.append(attempt["attempt_id"])
        journal = attempt["attempt_id"].split("#")[0]
        by_call[(journal, attempt["run_id"], attempt["call_seq"])].append(attempt)
    report = {"calls": len(calls), "attempts": len(attempts),
              "A_calls_without_launch": [], "B_launches_without_call": orphans,
              "C_launches_without_stream": [], "C_launches_usage_unknown": [],
              "D_call_usage_mismatch": [], "E_runs": [], "F_claude_request_sum_mismatch": [],
              "G_failed_calls": 0, "G_failed_call_tokens": {"input_tokens": 0, "output_tokens": 0},
              "G_launches_usage_unknown": 0, "problems": []}
    for call in calls:
        journal = call["call_uid"].split("#")[0]
        own = by_call.get((journal, call["run_id"], call["call_seq"]), [])
        if not own:
            row = {"call": call["call_uid"], "stage": call["stage"], "status": call["status"], "error_code": call["error_code"]}
            report["A_calls_without_launch"].append(row)
            if call["status"] == "OK":
                report["problems"].append(f"A: принятое обращение {call['call_uid']} без запуска CLI")
        if call["status"] != "OK":
            report["G_failed_calls"] += 1
            for key in ("input_tokens", "output_tokens"):
                report["G_failed_call_tokens"][key] += call.get(key) or 0
        engine = call.get("usage_by_engine") or None
        if engine and own and all(a["input_tokens"] is not None for a in own):
            # движок записывает расход последнего запуска обращения; одно обращение — один запуск
            last = own[-1]
            diff = {key: (last.get(key) or 0) - int(engine.get(key) or 0) for key in KEYS}
            if any(diff.values()):
                report["D_call_usage_mismatch"].append({"call": call["call_uid"], "launches": len(own), "diff_journal_minus_engine": diff})
                report["problems"].append(f"D: расход обращения {call['call_uid']} расходится с квитанцией движка: {diff}")
    for attempt in attempts:
        if attempt["transport"] != "codex_app_server" and not attempt.get("stdout_file"):
            report["C_launches_without_stream"].append(attempt["attempt_id"])
            report["problems"].append(f"C: у запуска {attempt['attempt_id']} нет сохранённого потока")
        elif attempt.get("stdout_file") and not (kit / attempt["stdout_file"]).exists():
            report["C_launches_without_stream"].append(attempt["attempt_id"])
            report["problems"].append(f"C: файл потока запуска {attempt['attempt_id']} отсутствует")
        if attempt["input_tokens"] is None:
            report["G_launches_usage_unknown"] += 1
            report["C_launches_usage_unknown"].append({"attempt": attempt["attempt_id"], "reason": attempt.get("usage_missing_reason"),
                                                       "failed": attempt["failed"]})
            if not attempt.get("usage_missing_reason"):
                report["problems"].append(f"C: у запуска {attempt['attempt_id']} нет ни счётчика, ни причины")
        if attempt["transport"] == "claude_cli_stream_json" and attempt["input_tokens"] is not None and attempt.get("requests"):
            known = [r for r in attempt["requests"] if r.get("context_tokens") is not None]
            if len(known) != len(attempt["requests"]):
                continue            # счётчики ранних запросов CLI не сообщает — сверять нечего, см. earlier_requests_total
            total = sum(r["context_tokens"] for r in known)
            out = sum(int(r.get("output_tokens") or 0) for r in known)
            if total != attempt["input_tokens"] or out != attempt["output_tokens"]:
                report["F_claude_request_sum_mismatch"].append({
                    "attempt": attempt["attempt_id"], "requests": len(attempt["requests"]),
                    "sum_requests_input": total, "session_input": attempt["input_tokens"],
                    "sum_requests_output": out, "session_output": attempt["output_tokens"]})
    # E: сквозные прогоны — итог движка против журнала
    for run in data["runs"]:
        if run["series"] != "e2e":
            continue
        summary_path = kit / Path(run["journal"]).parent / "collected" / "summary.json"
        if not summary_path.exists():
            report["E_runs"].append({"run_id": run["run_id"], "note": "итог прогона не собран (прогон не завершён или прерван)"})
            continue
        summary = common.read_json(summary_path)
        engine_total = summary.get("usage_total_by_engine") or {}
        run_calls = [c for c in calls if c["series"] == "e2e" and c["run_id"] == run["run_id"]]
        consolidation = [c for c in run_calls if "CONSOLIDAT" in str(c["stage"]).upper()]
        v3 = [c for c in run_calls if c not in consolidation]
        ok_v3 = [c for c in v3 if c["status"] == "OK"]
        sums = {scope: {key: sum(c.get(key) or 0 for c in rows) for key in KEYS + ("reasoning_tokens",)}
                for scope, rows in (("v3_all_calls", v3), ("v3_accepted_calls", ok_v3), ("consolidation_calls", consolidation))}
        row = {"run_id": run["run_id"], "engine_calls": engine_total.get("calls"), "journal_v3_calls": len(v3),
               "journal_v3_calls_accepted": len(ok_v3), "journal_consolidation_calls": len(consolidation),
               "engine_usage_total": {k: engine_total.get(k) for k in KEYS}, **sums,
               "calls_not_in_engine_total": len(v3) - int(engine_total.get("calls") or 0),
               "diff_v3_all_minus_engine": {k: sums["v3_all_calls"][k] - int(engine_total.get(k) or 0) for k in KEYS}}
        report["E_runs"].append(row)
    report["ok"] = not report["problems"]
    return report


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--kit", default="")
    ap.add_argument("--logs", default="logs")
    args = ap.parse_args()
    kit = Path(args.kit).resolve() if args.kit else common.kit()
    data = normalize.build(kit)
    report = check(kit, data)
    (kit / args.logs).mkdir(exist_ok=True)
    common.write_json(kit / args.logs / "RECONCILIATION.json", report)
    print(json.dumps({k: (v if not isinstance(v, list) else len(v)) for k, v in report.items() if k != "E_runs"}, ensure_ascii=False))
    raise SystemExit(0 if report["ok"] else 1)


if __name__ == "__main__":
    main()
