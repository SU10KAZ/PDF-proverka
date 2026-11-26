"""Нормализованные журналы комплекта: runs.csv, stages.csv, calls.jsonl, attempts.jsonl, usage_raw.jsonl,
artifacts_manifest.json. Строятся только из сохранённых журналов (``*/journal/``), без обращений к моделям.

Правила счёта токенов (подробно — logs/FIELDS.md):
  * единица учёта расхода — ВНЕШНИЙ ЗАПУСК CLI (attempt): и Claude, и Codex сообщают итог сессии CLI;
  * Claude: итог сессии = result.usage; вход = input_tokens + cache_creation_input_tokens + cache_read_input_tokens,
    чтение кэша и запись кэша показаны отдельно и входят во вход; рассуждение (thinkingTokens из modelUsage)
    входит в output_tokens и второй раз не прибавляется; запросы внутри сессии (scope=request) — справочно,
    с итогом сессии НЕ складываются;
  * Codex: последнее событие turn.completed — нарастающий итог сессии; cached_input_tokens входит в input_tokens,
    reasoning_output_tokens входит в output_tokens; отдельные запросы внутри сессии транспорт не показывает;
  * запуск без счётчика (отказ до ответа, таймаут) получает null и попадает в число «расход неизвестен».

Запуск: python .../stand/normalize.py [--kit <комплект>]
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
from collections import defaultdict
from pathlib import Path

import gzip

import common
from journal import parse_claude_stream, parse_codex_stream

TOKEN_KEYS = ("input_tokens", "cached_input_tokens", "cache_write_tokens", "output_tokens", "reasoning_tokens")


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    rows = []
    with path.open("r", encoding="utf-8") as fh:
        for n, line in enumerate(fh, start=1):
            line = line.strip()
            if line:
                row = json.loads(line)
                row["_line"] = n
                rows.append(row)
    return rows


def launch_usage(launch: dict) -> dict:
    """Расход одного внешнего запуска CLI в единой форме; None — транспорт счётчик не дал."""
    stream = launch.get("stream") or {}
    transport = stream.get("transport")
    empty = {key: None for key in TOKEN_KEYS}
    if transport == "claude_cli_stream_json":
        result = stream.get("result") or {}
        usage = result.get("usage") or {}
        if not usage:
            return {**empty, "usage_scope": None, "usage_missing_reason": "сессия CLI не вернула итог (result)",
                    "cost_usd_cli_estimate": None}
        thinking = sum(int((row or {}).get("thinkingTokens") or 0) for row in (result.get("modelUsage") or {}).values())
        fresh, write, read = (int(usage.get(k) or 0) for k in ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"))
        return {"input_tokens": fresh + write + read, "cached_input_tokens": read, "cache_write_tokens": write,
                "output_tokens": int(usage.get("output_tokens") or 0), "reasoning_tokens": thinking,
                "usage_scope": "cli_session_total", "usage_missing_reason": None,
                "cost_usd_cli_estimate": result.get("total_cost_usd")}
    if transport == "codex_exec_json":
        turns = [u for u in stream.get("turn_completed_usage") or [] if u]
        if not turns:
            return {**empty, "usage_scope": None, "usage_missing_reason": "в потоке нет события turn.completed",
                    "cost_usd_cli_estimate": None}
        last = turns[-1]
        return {"input_tokens": int(last.get("input_tokens") or 0), "cached_input_tokens": int(last.get("cached_input_tokens") or 0),
                "cache_write_tokens": int(last.get("cache_write_input_tokens") or 0),
                "output_tokens": int(last.get("output_tokens") or 0),
                "reasoning_tokens": int(last.get("reasoning_output_tokens") or 0),
                "usage_scope": "cli_session_cumulative_last_turn", "usage_missing_reason": None,
                "cost_usd_cli_estimate": None}
    if transport == "codex_app_server":
        return {**empty, "usage_scope": None,
                "usage_missing_reason": "app-server: шлюз возвращает счётчик последнего запроса, а не итог сессии — см. usage_raw",
                "cost_usd_cli_estimate": None}
    return {**empty, "usage_scope": None, "usage_missing_reason": "неизвестный транспорт", "cost_usd_cli_estimate": None}


def add_tokens(total: dict, usage: dict) -> None:
    for key in TOKEN_KEYS:
        if usage.get(key) is not None:
            total[key] = (total.get(key) or 0) + usage[key]


def interval_union_s(intervals: list[tuple[str, str]]) -> float:
    import datetime as dt

    spans = sorted((dt.datetime.fromisoformat(a), dt.datetime.fromisoformat(b)) for a, b in intervals if a and b)
    total, current_start, current_end = 0.0, None, None
    for start, end in spans:
        if current_end is None or start > current_end:
            if current_end is not None:
                total += (current_end - current_start).total_seconds()
            current_start, current_end = start, end
        else:
            current_end = max(current_end, end)
    if current_end is not None:
        total += (current_end - current_start).total_seconds()
    return round(total, 1)


def seconds_between(a: str | None, b: str | None) -> float | None:
    import datetime as dt

    if not a or not b:
        return None
    return round((dt.datetime.fromisoformat(b) - dt.datetime.fromisoformat(a)).total_seconds(), 1)


def collect_journal(journal_dir: Path, kit: Path) -> dict:
    rel = str(journal_dir.relative_to(kit))
    calls = read_jsonl(journal_dir / "calls.jsonl")
    launches = read_jsonl(journal_dir / "launches.jsonl")
    events = read_jsonl(journal_dir / "events.jsonl")
    usage_raw = read_jsonl(journal_dir / "usage_raw.jsonl")
    for collection, name in ((calls, "calls.jsonl"), (launches, "launches.jsonl"), (events, "events.jsonl"), (usage_raw, "usage_raw.jsonl")):
        for row in collection:
            row["_source"] = f"{rel}/{name}:{row.pop('_line')}"
    return {"dir": rel, "calls": calls, "launches": launches, "events": events, "usage_raw": usage_raw}


def build(kit: Path) -> dict:
    journals = [collect_journal(path, kit) for path in sorted(kit.glob("**/journal")) if path.is_dir() and "blobs" not in path.parts]
    out_calls, out_attempts, out_usage = [], [], []
    runs: dict[tuple, dict] = {}
    stages: dict[tuple, dict] = {}

    for journal in journals:
        launches_by_call = defaultdict(list)
        for launch in journal["launches"]:
            launches_by_call[(launch.get("run_id"), launch.get("call_seq"))].append(launch)
        context = next((e.get("context") for e in journal["events"] if e.get("event") == "process_start"), {}) or {}
        repo = context.get("repo") or {}
        process_starts = defaultdict(int)
        for event in journal["events"]:
            if event.get("event") == "process_start":
                process_starts[journal["dir"]] += 1
        for launch in journal["launches"]:
            # Сырой поток разбирается заново текущим разборщиком: уточнения разбора действуют и на прежние запуски.
            raw_path = kit / journal["dir"] / launch["stdout_file"] if launch.get("stdout_file") else None
            if raw_path is not None and raw_path.exists() and (launch.get("stream") or {}).get("transport") in ("claude_cli_stream_json", "codex_exec_json"):
                with gzip.open(raw_path, "rt", encoding="utf-8") as fh:
                    text = fh.read()
                launch["stream"] = (parse_claude_stream if launch["stream"]["transport"] == "claude_cli_stream_json" else parse_codex_stream)(text)
            usage = launch_usage(launch)
            stream = launch.get("stream") or {}
            # Отказ запуска: таймаут/отмена, ненулевой код возврата, нет итога сессии; элементы потока Codex типа
            # error — уведомления CLI (отключённый Code Mode), отказом не считаются.
            if stream.get("transport") == "claude_cli_stream_json":
                no_result = not stream.get("result") or bool((stream.get("result") or {}).get("is_error"))
            elif stream.get("transport") == "codex_exec_json":
                no_result = not [u for u in stream.get("turn_completed_usage") or [] if u]
            else:
                no_result = stream.get("ok") is False
            failed = bool(launch.get("failure")) or (launch.get("exit_code") not in (0, None)) or no_result
            # Сессия завершена и расход списан, но итогового сообщения модели нет (Codex): ответ пуст или обрезан.
            completed_without_answer = (stream.get("transport") == "codex_exec_json" and not no_result
                                        and not (stream.get("items_completed") or {}).get("agent_message"))
            row = {"experiment_id": launch["experiment_id"], "series": launch["series"], "config_id": launch["config_id"],
                   "run_id": launch["run_id"], "call_seq": launch.get("call_seq"), "launch_seq": launch["launch_seq"],
                   "attempt_id": f"{journal['dir']}#L{launch['launch_seq']}",
                   "process_start_id": launch.get("process_start_id"),
                   "transport": stream.get("transport"), "cli_version": launch.get("cli_version"),
                   "model_requested": launch.get("model_arg"), "models_reported": stream.get("models_named_in_stream"),
                   "model_disclosed_by_transport": stream.get("model_disclosed_by_transport"),
                   "effort_requested": launch.get("effort_arg"),
                   "started_utc": launch.get("started_utc"), "finished_utc": launch.get("finished_utc"),
                   "duration_s": launch.get("duration_s"), "first_token_s": None,
                   "exit_code": launch.get("exit_code"), "failure": launch.get("failure"), "failed": failed,
                   "error_events": stream.get("error_events") or None,
                   "requests_visible": stream.get("requests_visible"),
                   "structured_output_calls": stream.get("structured_output_calls"),
                   "structured_output_rejected": stream.get("structured_output_rejected"),
                   "truncated_requests": stream.get("truncated_requests"),
                   "output_limit_hits": stream.get("output_limit_hits"),
                   "subscription_seven_day_utilization": next((e.get("utilization") for e in reversed(stream.get("rate_limit_events") or [])
                                                               if e.get("rateLimitType") == "seven_day"), None),
                   "subscription_rate_limit_status": next((e.get("status") for e in reversed(stream.get("rate_limit_events") or [])), None),
                   "completed_without_answer": completed_without_answer,
                   "stop_reason": (stream.get("result") or {}).get("stop_reason"),
                   "context_compactions": stream.get("context_compactions"),
                   "sent_text_sha256": (launch.get("sent") or {}).get("text_sha256"),
                   "sent_images": (launch.get("sent") or {}).get("images"),
                   "sent_image_sha256": (launch.get("sent") or {}).get("image_sha256"),
                   "stdout_file": f"{journal['dir']}/{launch['stdout_file']}" if launch.get("stdout_file") else None,
                   "stderr_file": f"{journal['dir']}/{launch['stderr_file']}" if launch.get("stderr_file") else None,
                   **usage, "source": launch["_source"]}
            if stream.get("transport") == "claude_cli_stream_json":
                # Запросы внутри сессии. Итоговый счётчик каждого запроса CLI отдаёт в result.usage.iterations; счётчик в
                # событии assistant — снимок на начало ответа (выход в нём занижен), он берётся, только если iterations нет.
                context = lambda u: (sum(int((u or {}).get(k) or 0) for k in (  # noqa: E731
                    "input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens")) if u else None)
                messages = stream.get("requests") or []
                iterations = [it for it in ((stream.get("result") or {}).get("usage") or {}).get("iterations") or []
                              if isinstance(it, dict) and it.get("type", "message") == "message"]
                if iterations and len(iterations) == len(messages):
                    row["requests"] = [{"request_index": i, "message_id": messages[i - 1].get("message_id"), "model": messages[i - 1].get("model"),
                                        "usage_raw": it, "usage_source": "result.usage.iterations", "context_tokens": context(it),
                                        "output_tokens": int(it.get("output_tokens") or 0)}
                                       for i, it in enumerate(iterations, start=1)]
                elif iterations and usage["input_tokens"] is not None:
                    # CLI отдаёт итоговый счётчик только ПОСЛЕДНЕГО запроса сессии. Для сессии из двух запросов первый
                    # получается вычитанием из итога сессии; при трёх и более — счётчики ранних запросов неизвестны.
                    last = iterations[-1]
                    earlier = len(messages) - 1
                    rest_in, rest_out = usage["input_tokens"] - context(last), usage["output_tokens"] - int(last.get("output_tokens") or 0)
                    row["requests"] = [{"request_index": i + 1, "message_id": m.get("message_id"), "model": m.get("model"), "usage_raw": None,
                                        "usage_source": "итог сессии минус последний запрос" if earlier == 1 else "неизвестно: CLI сообщает только последний запрос",
                                        "context_tokens": rest_in if earlier == 1 else None, "output_tokens": rest_out if earlier == 1 else None}
                                       for i, m in enumerate(messages[:-1])]
                    row["requests"].append({"request_index": len(messages), "message_id": messages[-1].get("message_id") if messages else None,
                                            "model": messages[-1].get("model") if messages else None, "usage_raw": last,
                                            "usage_source": "result.usage.iterations", "context_tokens": context(last),
                                            "output_tokens": int(last.get("output_tokens") or 0)})
                    row["earlier_requests_total"] = {"requests": earlier, "input_tokens": rest_in, "output_tokens": rest_out}
                else:
                    row["requests"] = [{"request_index": i, "message_id": r.get("message_id"), "model": r.get("model"),
                                        "stop_reason": r.get("stop_reason"), "usage_raw": r.get("usage"),
                                        "usage_source": "assistant.message.usage", "context_tokens": context(r.get("usage")),
                                        "output_tokens": int((r.get("usage") or {}).get("output_tokens") or 0) if r.get("usage") else None}
                                       for i, r in enumerate(messages, start=1)]
                row["requests_visible"] = len(row["requests"]) or stream.get("requests_visible")
            out_attempts.append(row)
        for raw in journal["usage_raw"]:
            out_usage.append({k: v for k, v in raw.items() if not k.startswith("_")} | {"journal": journal["dir"], "source_line": raw["_source"]})
        attempts_by_call = defaultdict(list)
        for row in out_attempts:
            if row["attempt_id"].startswith(journal["dir"] + "#"):
                attempts_by_call[(row["run_id"], row["call_seq"])].append(row)
        for call in journal["calls"]:
            attempts = attempts_by_call.get((call["run_id"], call["call_seq"]), [])
            tokens: dict = {}
            unknown = 0
            for attempt in attempts:
                if attempt["input_tokens"] is None:
                    unknown += 1
                add_tokens(tokens, attempt)
            cost_values = [a["cost_usd_cli_estimate"] for a in attempts if a.get("cost_usd_cli_estimate") is not None]
            row = {"experiment_id": call["experiment_id"], "series": call["series"], "config_id": call["config_id"],
                   "run_id": call["run_id"], "call_seq": call["call_seq"], "call_id": call["call_id"],
                   "call_uid": f"{journal['dir']}#C{call['call_seq']}", "stage": call["stage"], "pair_id": call.get("pair_id"),
                   "process_start_id": call.get("process_start_id"),
                   "provider": call.get("provider"), "model_requested": call.get("model_requested"),
                   "models_reported": call.get("models_reported"), "reasoning_requested": call.get("reasoning_requested"),
                   "started_utc": call["started_utc"], "finished_utc": call["finished_utc"], "duration_s": call["duration_s"],
                   "first_token_s": None, "inflight_calls_at_start": call.get("inflight_calls_at_start"),
                   "status": call["status"], "error_code": (call.get("error") or {}).get("code"),
                   "error_message": ((call.get("error") or {}).get("message") or "")[:500] or None,
                   "prompt_sha256": call.get("prompt_sha256"), "schema_sha256": call.get("schema_sha256"),
                   "data_sha256": call.get("data_sha256"), "payload_sha256": call.get("payload_sha256"),
                   "payload_chars": call.get("payload_chars"), "images": call.get("images"),
                   "image_sha256": [r.get("sha256") for r in call.get("image_rows") or []],
                   "launches": len(attempts), "launches_usage_unknown": unknown,
                   **{key: tokens.get(key) for key in TOKEN_KEYS},
                   "usage_by_engine": call.get("usage_normalized_by_engine"),
                   "cost_usd_cli_estimate": round(sum(cost_values), 6) if cost_values else None,
                   "response_file": f"{journal['dir']}/{call['response_file']}" if call.get("response_file") else None,
                   "response_sha256": call.get("response_sha256"), "source": call["_source"],
                   "repo_commit": repo.get("commit"), "backend_tree": repo.get("backend_tree")}
            out_calls.append(row)
            key = (call["series"], call["config_id"], call["run_id"])
            run = runs.setdefault(key, {"experiment_id": call["experiment_id"], "series": call["series"], "config_id": call["config_id"],
                                        "run_id": call["run_id"], "journal": journal["dir"], "model_requested": call.get("model_requested"),
                                        "models_reported": set(), "reasoning": call.get("reasoning_requested"),
                                        "repo_commit": repo.get("commit"), "backend_tree": repo.get("backend_tree"),
                                        "calls": 0, "calls_error": 0, "launches": 0, "launches_failed": 0, "launches_usage_unknown": 0,
                                        "requests_visible": 0, "requests_unknown_launches": 0, "structured_output_rejected": 0,
                                        "truncated_requests": 0, "launches_completed_without_answer": 0, "intervals": [], "sum_call_duration_s": 0.0, "peak_inflight_calls": 0,
                                        "failed_call_tokens": {}, "tokens": {}, "cost": [], "cli_versions": set(),
                                        "process_start_ids": set()})
            run["calls"] += 1
            run["calls_error"] += call["status"] != "OK"
            run["models_reported"].update(call.get("models_reported") or [])
            run["intervals"].append((call["started_utc"], call["finished_utc"]))
            run["sum_call_duration_s"] += call["duration_s"]
            run["peak_inflight_calls"] = max(run["peak_inflight_calls"], call.get("inflight_calls_at_start") or 0)
            run["process_start_ids"].add(call.get("process_start_id"))
            add_tokens(run["tokens"], row)
            if call["status"] != "OK":
                add_tokens(run["failed_call_tokens"], row)
            if row["cost_usd_cli_estimate"] is not None:
                run["cost"].append(row["cost_usd_cli_estimate"])
            stage = stages.setdefault(key + (call["stage"],), {"calls": 0, "calls_error": 0, "launches": 0, "intervals": [],
                                                              "sum_call_duration_s": 0.0, "tokens": {}, "max_inflight": 0, "cost": []})
            stage["calls"] += 1
            stage["calls_error"] += call["status"] != "OK"
            stage["launches"] += len(attempts)
            stage["intervals"].append((call["started_utc"], call["finished_utc"]))
            stage["sum_call_duration_s"] += call["duration_s"]
            stage["max_inflight"] = max(stage["max_inflight"], call.get("inflight_calls_at_start") or 0)
            add_tokens(stage["tokens"], row)
            if row["cost_usd_cli_estimate"] is not None:
                stage["cost"].append(row["cost_usd_cli_estimate"])
            for attempt in attempts:
                run["launches"] += 1
                run["launches_failed"] += bool(attempt["failed"])
                run["launches_usage_unknown"] += attempt["input_tokens"] is None
                run["cli_versions"].add(attempt.get("cli_version"))
                if attempt["requests_visible"] is None:
                    run["requests_unknown_launches"] += 1
                else:
                    run["requests_visible"] += attempt["requests_visible"]
                run["structured_output_rejected"] += attempt.get("structured_output_rejected") or 0
                run["truncated_requests"] += attempt.get("truncated_requests") or 0
                if attempt.get("subscription_seven_day_utilization") is not None:
                    run.setdefault("utilization", []).append(attempt["subscription_seven_day_utilization"])
                run["launches_completed_without_answer"] += bool(attempt.get("completed_without_answer"))
        # события прогона: ожидания, старты процесса, отметки стенда
        for event in journal["events"]:
            key = (event["series"], event["config_id"], event["run_id"])
            if key not in runs:
                continue
            run = runs[key]
            kind = event.get("event")
            if kind in ("retry_wait", "limit_wait", "technical_retry"):
                run.setdefault("waits", []).append({"kind": kind, "seconds": event.get("waited_s") or (event.get("minutes") or 0) * 60
                                                    or event.get("wait_s") or 0})
            if kind in ("run_start", "run_end", "stand_ready", "pipeline_returned", "export_start", "export_end"):
                run.setdefault("marks", {})[kind] = event
        # прогон с отметками стенда: число стартов процесса
        for key, run in runs.items():
            if run["journal"] == journal["dir"]:
                run["process_starts_in_journal"] = process_starts[journal["dir"]]

    run_rows, stage_rows = [], []
    for key, run in sorted(runs.items()):
        marks = run.get("marks") or {}
        first = min((a for a, _ in run["intervals"]), default=None)
        last = max((b for _, b in run["intervals"]), default=None)
        waits = run.get("waits") or []
        wall = (marks.get("run_end") or {}).get("wall_seconds_to_report")
        row = {"experiment_id": run["experiment_id"], "series": run["series"], "config_id": run["config_id"], "run_id": run["run_id"],
               "journal": run["journal"], "model_requested": run["model_requested"],
               "models_reported": ";".join(sorted(run["models_reported"])) or None,
               "reasoning": run["reasoning"], "cli_version": ";".join(sorted(v for v in run["cli_versions"] if v)) or None,
               "repo_commit": run["repo_commit"], "backend_tree": run["backend_tree"],
               "started_utc": (marks.get("run_start") or {}).get("at_utc") or first,
               "finished_utc": (marks.get("run_end") or {}).get("at_utc") or last,
               "wall_s": wall if wall is not None else seconds_between(first, last),
               "wall_scope": "от старта прогона до готового отчёта" if wall is not None else "от первого вызова до конца последнего",
               "status": (marks.get("run_end") or {}).get("status"),
               "t_prepare_s": seconds_between((marks.get("run_start") or {}).get("at_utc"), first) if marks.get("run_start") else None,
               "t_calls_union_s": interval_union_s(run["intervals"]),
               "t_calls_sum_s": round(run["sum_call_duration_s"], 1),
               "t_waits_s": round(sum(w["seconds"] for w in waits), 1), "waits": len(waits),
               "t_export_s": (marks.get("export_end") or {}).get("export_seconds"),
               "process_starts": len([p for p in run["process_start_ids"] if p]),
               "calls": run["calls"], "calls_error": run["calls_error"], "launches": run["launches"],
               "launches_failed": run["launches_failed"], "launches_usage_unknown": run["launches_usage_unknown"],
               "requests_visible": run["requests_visible"] if not run["requests_unknown_launches"] else None,
               "requests_unknown_launches": run["requests_unknown_launches"],
               "structured_output_rejected": run["structured_output_rejected"], "truncated_requests": run["truncated_requests"],
               "launches_completed_without_answer": run["launches_completed_without_answer"],
               "claude_seven_day_utilization_min": min(run["utilization"]) if run.get("utilization") else None,
               "claude_seven_day_utilization_max": max(run["utilization"]) if run.get("utilization") else None,
               "peak_inflight_calls": run["peak_inflight_calls"],
               **{key2: run["tokens"].get(key2) for key2 in TOKEN_KEYS},
               **{f"failed_calls_{key2}": run["failed_call_tokens"].get(key2) for key2 in ("input_tokens", "output_tokens")},
               "cost_usd_cli_estimate": round(sum(run["cost"]), 4) if run["cost"] else None}
        if row["wall_s"] is not None and wall is not None:
            row["t_local_s"] = round(row["wall_s"] - row["t_calls_union_s"], 1)
        else:
            row["t_local_s"] = None
        run_rows.append(row)
    for key, stage in sorted(stages.items()):
        first = min((a for a, _ in stage["intervals"]), default=None)
        last = max((b for _, b in stage["intervals"]), default=None)
        stage_rows.append({"series": key[0], "config_id": key[1], "run_id": key[2], "stage": key[3], "calls": stage["calls"],
                           "calls_error": stage["calls_error"], "launches": stage["launches"], "first_start_utc": first,
                           "last_end_utc": last, "span_s": seconds_between(first, last),
                           "calls_union_s": interval_union_s(stage["intervals"]),
                           "calls_sum_s": round(stage["sum_call_duration_s"], 1), "max_inflight_calls": stage["max_inflight"],
                           **{key2: stage["tokens"].get(key2) for key2 in TOKEN_KEYS},
                           "cost_usd_cli_estimate": round(sum(stage["cost"]), 4) if stage["cost"] else None})
    return {"runs": run_rows, "stages": stage_rows, "calls": out_calls, "attempts": out_attempts, "usage_raw": out_usage,
            "journals": [j["dir"] for j in journals]}


def write_csv(path: Path, rows: list[dict]) -> None:
    fields: list[str] = []
    for row in rows:
        for key in row:
            if key not in fields:
                fields.append(key)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("" if v is None else v) for k, v in row.items()})


def write_jsonl(path: Path, rows: list[dict]) -> None:
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--kit", default="")
    ap.add_argument("--out", default="logs")
    args = ap.parse_args()
    kit = Path(args.kit).resolve() if args.kit else common.kit()
    data = build(kit)
    out = kit / args.out
    out.mkdir(exist_ok=True)
    write_csv(out / "runs.csv", data["runs"])
    write_csv(out / "stages.csv", data["stages"])
    write_jsonl(out / "calls.jsonl", data["calls"])
    write_jsonl(out / "attempts.jsonl", data["attempts"])
    write_jsonl(out / "usage_raw.jsonl", data["usage_raw"])
    manifest = []
    for journal in data["journals"]:
        for path in sorted((kit / journal).rglob("*")):
            if path.is_file():
                manifest.append({"path": str(path.relative_to(kit)), "bytes": path.stat().st_size,
                                 "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
    common.write_json(out / "artifacts_manifest.json", {"journals": data["journals"], "files": manifest})
    print(json.dumps({"journals": len(data["journals"]), "runs": len(data["runs"]), "stages": len(data["stages"]),
                      "calls": len(data["calls"]), "attempts": len(data["attempts"]), "usage_raw": len(data["usage_raw"]),
                      "files": len(manifest)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
