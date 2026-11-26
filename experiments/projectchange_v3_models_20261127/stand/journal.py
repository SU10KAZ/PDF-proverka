"""Журнал измерений стенда сравнения моделей ProjectChange V3 (27.11.2026).

Журнал не меняет ни вход модели, ни её ответ, ни решения движка. Он оборачивает две точки:

* ``provider.complete`` обоих провайдеров V3 (Claude CLI и Codex CLI) — одно ЛОГИЧЕСКОЕ обращение движка
  к модели: стадия, идентификатор вызова, хеши промпта, схемы, данных и изображений, квитанция транспорта,
  ответ, ошибка;
* ``gateway._run_process`` и ``gateway.call_codex_app_server`` — один ВНЕШНИЙ ЗАПУСК CLI: команда, время,
  код возврата, сырой поток событий, stderr, сырые счётчики токенов, обращения к модели внутри запуска.

Связь: эксперимент → конфигурация → прогон → стадия → обращение движка (call_seq) → запуск CLI (launch_seq)
→ запросы к модели внутри запуска (request_index) → итог обращения.

Файлы журнала в ``<папка прогона>/journal/``:
  events.jsonl      хронология прогона: старты процесса (в т. ч. возобновления), стадии, ожидания, снимки подписки
  calls.jsonl       обращения движка к модели (одна строка на вызов provider.complete)
  launches.jsonl    внешние запуски CLI (одна строка на процесс)
  usage_raw.jsonl   сырые счётчики провайдера с указанием области действия (scope)
  load.jsonl        выборка нагрузки машины и фактического параллелизма раз в 30 с
  raw/              сырой stdout/stderr каждого запуска, ответы обращений
Общие для всех прогонов хранилища по содержимому (``blobs``): текст входа модели, изображения, схемы.

Чего журнал НЕ знает и не выдумывает (значение null и причина — в FIELDS.md):
  время первого токена — поток CLI читается целиком после завершения процесса, меток времени в событиях нет;
  фактическая модель Codex — поток ``codex exec --json`` её не называет;
  токены изображений отдельно — ни один из двух транспортов их не раскрывает.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import gzip
import hashlib
import json
import os
import shutil
import subprocess
import threading
import time
import uuid
from copy import deepcopy
from pathlib import Path
from typing import Any

SCHEMA = "pcv3_models_journal/1"
_ACTIVE: "Journal | None" = None
_PATCHED = False
_tls = threading.local()
_file_cache: dict[tuple[str, int, int], dict[str, Any]] = {}
_cli_versions: dict[str, str] = {}


def utc() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds")


def sha_text(text: str) -> str:
    return hashlib.sha256((text or "").encode("utf-8")).hexdigest()


def canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def cli_version(binary: str) -> str:
    if binary not in _cli_versions:
        try:
            _cli_versions[binary] = subprocess.run([binary, "--version"], capture_output=True, text=True,
                                                   timeout=30).stdout.strip()
        except Exception as exc:  # noqa: BLE001
            _cli_versions[binary] = f"недоступно: {type(exc).__name__}"
    return _cli_versions[binary]


def image_info(path: str) -> dict[str, Any]:
    """Хеш, размер в байтах и пикселях файла изображения (с кэшем по пути, размеру и времени изменения)."""
    stat = os.stat(path)
    key = (str(path), stat.st_size, stat.st_mtime_ns)
    if key not in _file_cache:
        data = Path(path).read_bytes()
        px = None
        try:
            from PIL import Image

            with Image.open(path) as image:
                px = [int(image.size[0]), int(image.size[1])]
        except Exception:  # noqa: BLE001 — размер в пикселях справочный
            px = None
        _file_cache[key] = {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data), "px": px}
    return dict(_file_cache[key])


def parse_codex_stream(stdout: str) -> dict[str, Any]:
    """Что сообщает поток ``codex exec --json``. Счётчик turn.completed — нарастающий итог сессии CLI."""
    turns, items, errors, notices, thread_id, compactions = [], {}, [], [], None, 0
    for line in (stdout or "").splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue
        kind = str(event.get("type") or "")
        if kind == "thread.started":
            thread_id = event.get("thread_id")
        if kind == "turn.completed":
            turns.append(event.get("usage"))
        if kind in ("turn.failed", "error"):
            errors.append(json.dumps(event, ensure_ascii=False)[:1000])
        item = event.get("item")
        if kind == "item.completed" and isinstance(item, dict):
            name = str(item.get("type"))
            items[name] = items.get(name, 0) + 1
            if name == "error":
                # Элемент потока типа error — уведомление CLI (например, об отключённом Code Mode), а не отказ хода.
                notices.append(str(item.get("message"))[:1000])
            if name in ("context_compaction", "contextCompaction"):
                compactions += 1
    return {"transport": "codex_exec_json", "thread_id": thread_id, "turn_completed_usage": turns,
            "items_completed": items, "error_events": errors, "notice_items": notices, "context_compactions": compactions,
            "models_named_in_stream": [], "model_disclosed_by_transport": False,
            "requests_visible": None,
            "requests_note": "поток codex exec не показывает отдельные запросы к модели; виден только итог сессии"}


def parse_claude_stream(stdout: str) -> dict[str, Any]:
    """Что сообщает поток ``claude -p --output-format stream-json``: запросы к модели, выдачи ответа, итог."""
    init, result = {}, {}
    requests: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    so_calls, so_rejected, tool_errors, synthetic = 0, 0, [], []
    limit_hits, rate_events = 0, []
    for line in (stdout or "").splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue
        kind = event.get("type")
        if kind == "system" and event.get("subtype") == "init":
            init = event
        elif kind == "result":
            result = event
        elif kind == "assistant":
            message = event.get("message") or {}
            model = str(message.get("model") or "")
            blocks = message.get("content") if isinstance(message.get("content"), list) else []
            if model == "<synthetic>":
                synthetic += [str(b.get("text") or "")[:300] for b in blocks if isinstance(b, dict)]
                continue
            mid = str(message.get("id") or f"noid-{len(order)}")
            if mid not in requests:
                requests[mid] = {"message_id": mid, "model": model, "content_types": {}, "stop_reason": None, "usage": None}
                order.append(mid)
            row = requests[mid]
            row["usage"] = message.get("usage") or row["usage"]          # последнее событие сообщения — полное
            row["stop_reason"] = message.get("stop_reason") or row["stop_reason"]
            for block in blocks:
                if isinstance(block, dict):
                    name = str(block.get("type") or "unknown")
                    row["content_types"][name] = row["content_types"].get(name, 0) + 1
                    if name == "tool_use" and block.get("name") == "StructuredOutput":
                        so_calls += 1
        elif kind == "rate_limit_event":
            # Снимок лимита подписки, который CLI получает от провайдера вместе с ответом.
            info = event.get("rate_limit_info") or {}
            row = {k: info.get(k) for k in ("status", "rateLimitType", "utilization", "resetsAt", "overageStatus", "isUsingOverage")}
            if not rate_events or rate_events[-1] != row:
                rate_events.append(row)
        elif kind == "user":
            message = event.get("message") or {}
            for block in message.get("content") if isinstance(message.get("content"), list) else []:
                if isinstance(block, dict) and block.get("type") == "text" and str(block.get("text") or "").startswith("Output token limit hit"):
                    # Ответ упёрся в предел выхода; CLI сам просит модель продолжить новым запросом.
                    limit_hits += 1
                if isinstance(block, dict) and block.get("type") == "tool_result" and block.get("is_error"):
                    so_rejected += 1
                    content = block.get("content")
                    tool_errors.append((content if isinstance(content, str) else json.dumps(content, ensure_ascii=False))[:600])
    rows = [requests[mid] for mid in order]
    return {"transport": "claude_cli_stream_json", "cli_version": init.get("claude_code_version"),
            "init_model": init.get("model"), "tools": list(init.get("tools") or []),
            "requests": rows, "requests_visible": len(rows),
            "models_named_in_stream": sorted({r["model"] for r in rows if r["model"]}),
            "model_disclosed_by_transport": True,
            "structured_output_calls": so_calls, "structured_output_rejected": so_rejected,
            "tool_error_excerpts": tool_errors[:5], "synthetic_messages": synthetic[:5],
            "truncated_requests": max(sum(1 for r in rows if r["stop_reason"] == "max_tokens"), limit_hits),
            "output_limit_hits": limit_hits, "rate_limit_events": rate_events,
            "result": {k: result.get(k) for k in ("subtype", "is_error", "stop_reason", "num_turns", "duration_ms",
                                                   "duration_api_ms", "total_cost_usd", "usage", "modelUsage",
                                                   "permission_denials", "session_id")} if result else None}


class Journal:
    """Журнал одного прогона (или одной серии изолированных вызовов)."""

    def __init__(self, root: Path | str, *, experiment_id: str, config_id: str, run_id: str, series: str,
                 blobs: Path | str, context: dict[str, Any] | None = None, sample_load_s: float = 30.0):
        self.root = Path(root)
        self.dir = self.root / "journal"
        self.raw = self.dir / "raw"
        self.raw.mkdir(parents=True, exist_ok=True)
        self.blobs = Path(blobs)
        for name in ("payload", "images", "schema"):
            (self.blobs / name).mkdir(parents=True, exist_ok=True)
        self.ids = {"experiment_id": experiment_id, "config_id": config_id, "run_id": run_id, "series": series}
        self.context = dict(context or {})
        self.process_start_id = uuid.uuid4().hex[:12]
        self._lock = threading.Lock()
        self._seq = {"call": self._count("calls.jsonl"), "launch": self._count("launches.jsonl")}
        self.resumed = bool(self._seq["call"] or self._seq["launch"] or (self.dir / "events.jsonl").exists())
        self._inflight_calls = 0
        self._inflight_launches = 0
        self._peak_calls = 0
        self._stop = threading.Event()
        self._sampler: threading.Thread | None = None
        self._sample_load_s = sample_load_s
        self.stage_marker: str | None = None      # необязательная отметка стенда: какая стадия идёт

    # ---- запись --------------------------------------------------------------------------------------------
    def _count(self, name: str) -> int:
        path = self.dir / name
        if not path.exists():
            return 0
        with path.open("r", encoding="utf-8") as fh:
            return sum(1 for line in fh if line.strip())

    def _append(self, name: str, row: dict[str, Any]) -> None:
        with self._lock:
            with (self.dir / name).open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")

    def _next(self, kind: str) -> int:
        with self._lock:
            self._seq[kind] += 1
            return self._seq[kind]

    def current_ids(self) -> dict[str, Any]:
        return {**self.ids, **(getattr(_tls, "ids", None) or {})}

    @contextlib.contextmanager
    def scoped(self, **ids: Any):
        """Идентификаторы конфигурации и прогона для вызовов текущего потока (изолированные серии)."""
        previous = getattr(_tls, "ids", None)
        _tls.ids = {**(previous or {}), **ids}
        try:
            yield
        finally:
            _tls.ids = previous

    def event(self, kind: str, **row: Any) -> None:
        self._append("events.jsonl", {"schema": SCHEMA, **self.current_ids(), "process_start_id": self.process_start_id,
                                      "at_utc": utc(), "monotonic_s": round(time.monotonic(), 3), "event": kind, **row})

    def blob_text(self, kind: str, text: str, suffix: str = ".txt") -> str:
        digest = sha_text(text)
        path = self.blobs / kind / f"{digest}{suffix}.gz"
        if not path.exists():
            tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
            with gzip.open(tmp, "wb") as fh:
                fh.write(text.encode("utf-8"))
            os.replace(tmp, path)
        return digest

    def blob_image(self, path: str, digest: str) -> None:
        suffix = Path(path).suffix.lower() or ".bin"
        target = self.blobs / "images" / f"{digest}{suffix}"
        if target.exists():
            return
        tmp = target.with_name(f"{target.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        try:
            os.link(path, tmp)                       # та же файловая система — без копии
        except OSError:
            shutil.copyfile(path, tmp)
        os.replace(tmp, target)

    # ---- установка -----------------------------------------------------------------------------------------
    def start(self, *, reason: str = "run") -> "Journal":
        global _ACTIVE
        _patch()
        _ACTIVE = self
        self.event("process_start", reason=reason, pid=os.getpid(), resumed=self.resumed,
                   calls_before=self._seq["call"], launches_before=self._seq["launch"], context=self.context,
                   subscription=subscription_snapshot(), load=load_snapshot())
        if self._sample_load_s > 0:
            self._sampler = threading.Thread(target=self._sample, name="journal-load", daemon=True)
            self._sampler.start()
        return self

    def stop(self, **row: Any) -> None:
        global _ACTIVE
        self._stop.set()
        self.event("process_end", peak_inflight_calls=self._peak_calls, subscription=subscription_snapshot(),
                   load=load_snapshot(), **row)
        if _ACTIVE is self:
            _ACTIVE = None

    def _sample(self) -> None:
        while not self._stop.wait(self._sample_load_s):
            self._append("load.jsonl", {"at_utc": utc(), **self.ids, "inflight_calls": self._inflight_calls,
                                        "inflight_launches": self._inflight_launches, **load_snapshot()})


def subscription_snapshot() -> dict[str, Any]:
    """Последний снимок расхода подписки Claude, который хранит сам CLI (может быть несвежим — см. fetched_at)."""
    try:
        data = json.loads((Path.home() / ".claude.json").read_text(encoding="utf-8"))
        cached = data.get("cachedUsageUtilization") or {}
        week = ((cached.get("utilization") or {}).get("seven_day") or {})
        five = ((cached.get("utilization") or {}).get("five_hour") or {})
        fetched = cached.get("fetchedAtMs")
        return {"claude_seven_day_percent": week.get("utilization"), "claude_seven_day_resets_at": week.get("resets_at"),
                "claude_five_hour_percent": (five or {}).get("utilization"),
                "claude_snapshot_fetched_at": (dt.datetime.fromtimestamp(fetched / 1000, dt.timezone.utc).isoformat(timespec="seconds")
                                               if fetched else None),
                "codex_quota": None, "codex_quota_reason": "Codex CLI в режиме exec расход подписки не сообщает"}
    except Exception as exc:  # noqa: BLE001
        return {"error": f"{type(exc).__name__}: {exc}"[:200]}


def load_snapshot() -> dict[str, Any]:
    """Нагрузка машины: средняя загрузка, память и число процессов codex/claude на всей машине."""
    out: dict[str, Any] = {}
    try:
        out["loadavg"] = [round(x, 2) for x in os.getloadavg()]
    except OSError:
        out["loadavg"] = None
    counts = {"codex": 0, "claude": 0}
    try:
        for entry in os.scandir("/proc"):
            if entry.name.isdigit():
                try:
                    name = Path(entry.path, "comm").read_text(encoding="utf-8").strip()
                except OSError:
                    continue
                if name in counts:
                    counts[name] += 1
        out["processes_on_machine"] = counts
    except OSError:
        out["processes_on_machine"] = None
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemAvailable:"):
                out["mem_available_gb"] = round(int(line.split()[1]) / 1048576, 1)
    except OSError:
        pass
    return out


# ---- обёртки ------------------------------------------------------------------------------------------------
def _patch() -> None:
    """Один раз на процесс: обёртки смотрят на активный журнал и без него ничего не делают."""
    global _PATCHED
    if _PATCHED:
        return
    from backend.app.services.project_change_v3 import parallel_calls
    from backend.app.services.project_change_v3 import provider as provider_mod
    from backend.app.services.stage_comparison.ai import gateway

    for cls in (provider_mod.ClaudeOpusProvider, provider_mod.CodexProvider):
        cls.complete = _wrap_complete(cls.complete)
    gateway._run_process = _wrap_run_process(gateway._run_process)
    gateway.call_codex_app_server = _wrap_app_server(gateway.call_codex_app_server)
    parallel_calls._wait = _wrap_wait(parallel_calls._wait)
    _PATCHED = True


def _wrap_wait(original):
    def wait(delay_s, cancelled):
        journal = _ACTIVE
        started, m0 = utc(), time.monotonic()
        ok = original(delay_s, cancelled)
        if journal is not None:
            journal.event("retry_wait", requested_delay_s=delay_s, started_utc=started,
                          waited_s=round(time.monotonic() - m0, 3), completed=bool(ok))
        return ok

    return wait


def _wrap_complete(original):
    def complete(self, *, stage, call_id, pair_id, prompt, data, schema, images):
        journal = _ACTIVE
        if journal is None:
            return original(self, stage=stage, call_id=call_id, pair_id=pair_id, prompt=prompt, data=data,
                            schema=schema, images=images)
        seq = journal._next("call")
        with journal._lock:
            journal._inflight_calls += 1
            inflight = journal._inflight_calls
            journal._peak_calls = max(journal._peak_calls, inflight)
        _tls.call_seq = seq
        started, m0 = utc(), time.monotonic()
        status, error, parsed = "OK", None, None
        try:
            parsed = original(self, stage=stage, call_id=call_id, pair_id=pair_id, prompt=prompt, data=data,
                              schema=schema, images=images)
            return parsed
        except BaseException as exc:  # noqa: BLE001 — журнал фиксирует и пробрасывает дальше
            status = "ERROR"
            error = {"type": type(exc).__name__, "code": getattr(exc, "code", None),
                     "message": str(getattr(exc, "message", exc))[:4000]}
            raise
        finally:
            m1, finished = time.monotonic(), utc()
            _tls.call_seq = None
            with journal._lock:
                journal._inflight_calls -= 1
            try:
                _record_call(journal, self, seq, stage, call_id, pair_id, prompt, data, schema, images,
                             started, finished, m1 - m0, inflight, status, error, parsed)
            except Exception as exc:  # noqa: BLE001 — сбой журнала не должен менять исход вызова
                journal.event("journal_error", where="call", call_seq=seq, error=f"{type(exc).__name__}: {exc}"[:500])

    return complete


def _record_call(journal, provider, seq, stage, call_id, pair_id, prompt, data, schema, images,
                 started, finished, duration, inflight, status, error, parsed) -> None:
    j0 = time.monotonic()
    receipt = deepcopy(getattr(provider, "last_transport", None))
    response = parsed if parsed is not None else getattr(provider, "last_response", None)
    image_rows = []
    for row in images or []:
        path = str(row.get("path") or "")
        info = image_info(path) if path and os.path.exists(path) else {"sha256": None, "bytes": None, "px": None}
        if info["sha256"]:
            journal.blob_image(path, info["sha256"])
        image_rows.append({**info, "label": row.get("label")})
    schema_text = canonical(schema)
    schema_sha = journal.blob_text("schema", schema_text, ".json")
    payload_sha, payload_chars, payload_note = None, None, None
    try:
        from backend.app.services.project_change_v3.provider import build_codex_payload

        payload, _paths, _labels = build_codex_payload(prompt, data, images)
        payload_sha, payload_chars = journal.blob_text("payload", payload), len(payload)
        planned = (receipt or {}).get("model_visible_payload_sha256")
        if planned and planned != payload_sha:
            payload_note = f"хеш в квитанции {planned} отличается от пересобранного входа"
    except Exception as exc:  # noqa: BLE001
        payload_note = f"вход не пересобран: {type(exc).__name__}: {exc}"[:300]
    response_file, response_sha = None, None
    if response is not None:
        text = json.dumps(response, ensure_ascii=False, indent=1)
        response_file = f"raw/call_{seq:05d}.response.json"
        (journal.dir / response_file).write_text(text, encoding="utf-8")
        response_sha = sha_text(canonical(response))
    usage = (receipt or {}).get("usage")
    journal._append("calls.jsonl", {
        "schema": SCHEMA, **journal.current_ids(), "process_start_id": journal.process_start_id,
        "call_seq": seq, "call_id": call_id, "stage": stage, "stage_marker": journal.stage_marker, "pair_id": pair_id,
        "provider_class": type(provider).__name__, "provider": getattr(provider, "provider", None),
        "model_requested": getattr(provider, "model", None), "reasoning_requested": getattr(provider, "reasoning", None),
        "timeout_s": getattr(provider, "timeout_s", None),
        "started_utc": started, "finished_utc": finished, "duration_s": round(duration, 3),
        "first_token_s": None, "inflight_calls_at_start": inflight,
        "status": status, "error": error,
        "answer_accepted_by_provider": status == "OK",
        "prompt_sha256": sha_text(prompt), "prompt_chars": len(prompt or ""),
        "schema_sha256": schema_sha, "data_sha256": sha_text(canonical(data)),
        "payload_sha256": payload_sha, "payload_chars": payload_chars, "payload_note": payload_note,
        "images": len(image_rows), "image_rows": image_rows,
        "models_reported": (receipt or {}).get("assistant_models"),
        "usage_normalized_by_engine": usage, "receipt": receipt,
        "response_file": response_file, "response_sha256": response_sha,
        "journal_overhead_s": round(time.monotonic() - j0, 3),
    })


def _command_record(journal: Journal, command) -> dict[str, Any]:
    args = [str(a) for a in command]
    out, skip = [], False
    schema_sha = None
    for index, arg in enumerate(args):
        if skip:
            skip = False
            continue
        if arg == "--json-schema" and index + 1 < len(args):
            schema_sha = journal.blob_text("schema", canonical(json.loads(args[index + 1])), ".json")
            out += [arg, f"<schema sha256={schema_sha}>"]
            skip = True
        else:
            out.append(arg)
    flag = lambda *names: next((args[i + 1] for i, a in enumerate(args[:-1]) if a in names), None)  # noqa: E731
    effort = flag("--effort")
    if effort is None:
        effort = next((a.split("=", 1)[1].strip('"') for a in args if a.startswith("model_reasoning_effort=")), None)
    images = []
    if "-i" in args:
        start = args.index("-i") + 1
        images = [a for a in args[start:] if a != "-"]
    return {"command": out, "binary": args[0], "cli_version": cli_version(args[0]),
            "model_arg": flag("-m", "--model"), "effort_arg": effort, "schema_sha256": schema_sha,
            "image_args": len(images), "image_arg_sha256": [image_info(p)["sha256"] for p in images if os.path.exists(p)]}


def _wrap_run_process(original):
    def run_process(command, *, cwd, env, timeout_s, stdin_text, cancel, run_id=""):
        journal = _ACTIVE
        if journal is None:
            return original(command, cwd=cwd, env=env, timeout_s=timeout_s, stdin_text=stdin_text, cancel=cancel,
                            run_id=run_id)
        seq = journal._next("launch")
        call_seq = getattr(_tls, "call_seq", None)
        with journal._lock:
            journal._inflight_launches += 1
            inflight = journal._inflight_launches
        started, m0 = utc(), time.monotonic()
        code, stdout, stderr, failure = None, "", "", "EXCEPTION"
        try:
            code, stdout, stderr, failure = original(command, cwd=cwd, env=env, timeout_s=timeout_s,
                                                     stdin_text=stdin_text, cancel=cancel, run_id=run_id)
            return code, stdout, stderr, failure
        finally:
            m1, finished = time.monotonic(), utc()
            with journal._lock:
                journal._inflight_launches -= 1
            try:
                _record_launch(journal, seq, call_seq, command, run_id, timeout_s, stdin_text, env, started, finished,
                               m1 - m0, inflight, code, stdout, stderr, failure)
            except Exception as exc:  # noqa: BLE001
                journal.event("journal_error", where="launch", launch_seq=seq, error=f"{type(exc).__name__}: {exc}"[:500])

    return run_process


def _record_launch(journal, seq, call_seq, command, run_id, timeout_s, stdin_text, env, started, finished,
                   duration, inflight, code, stdout, stderr, failure) -> None:
    record = _command_record(journal, command)
    is_claude = "--output-format" in record["command"]
    stdout_file = f"raw/launch_{seq:05d}.stdout.jsonl.gz"
    with gzip.open(journal.dir / stdout_file, "wb") as fh:
        fh.write((stdout or "").encode("utf-8"))
    stderr_file = None
    if stderr:
        stderr_file = f"raw/launch_{seq:05d}.stderr.txt"
        (journal.dir / stderr_file).write_text(stderr, encoding="utf-8")
    parsed = parse_claude_stream(stdout) if is_claude else parse_codex_stream(stdout)
    stdin_sha = sha_text(stdin_text or "")
    sent = {"stdin_sha256": stdin_sha, "stdin_bytes": len((stdin_text or "").encode("utf-8"))}
    if is_claude:
        # Текст и изображения, которые ушли модели, — внутри строки stream-json; сверяем по содержимому.
        try:
            content = json.loads(stdin_text)["message"]["content"]
            last = content[-1].get("text") if content and content[-1].get("type") == "text" else None
            images = [b for b in content if b.get("type") == "image"]
            import base64

            sent.update({"text_sha256": sha_text(last) if last is not None else None,
                         "text_chars": len(last) if last is not None else None, "images": len(images),
                         "image_sha256": [hashlib.sha256(base64.b64decode(b["source"]["data"])).hexdigest() for b in images]})
        except Exception as exc:  # noqa: BLE001
            sent["parse_error"] = f"{type(exc).__name__}: {exc}"[:200]
    else:
        sent.update({"text_sha256": stdin_sha, "text_chars": len(stdin_text or ""), "images": record["image_args"],
                     "image_sha256": record["image_arg_sha256"]})
    row = {"schema": SCHEMA, **journal.current_ids(), "process_start_id": journal.process_start_id,
           "launch_seq": seq, "call_seq": call_seq, "gateway_run_id": run_id,
           **{k: record[k] for k in ("binary", "cli_version", "model_arg", "effort_arg", "command")},
           "timeout_s": timeout_s, "env_names": sorted(env or {}),
           "env_cli": {k: v for k, v in (env or {}).items() if k in ("DISABLE_AUTO_COMPACT", "CLAUDE_CODE_MAX_OUTPUT_TOKENS",
                                                                      "CLAUDE_CODE_DISABLE_TERMINAL_TITLE", "DISABLE_AUTOUPDATER")},
           "started_utc": started, "finished_utc": finished, "duration_s": round(duration, 3), "first_token_s": None,
           "inflight_launches_at_start": inflight, "exit_code": code, "failure": failure or None,
           "sent": sent, "stdout_file": stdout_file, "stdout_bytes": len((stdout or "").encode("utf-8")),
           "stderr_file": stderr_file, "stream": parsed}
    journal._append("launches.jsonl", row)
    base = {**journal.current_ids(), "call_seq": call_seq, "launch_seq": seq}
    if is_claude:
        for index, request in enumerate(parsed["requests"], start=1):
            journal._append("usage_raw.jsonl", {**base, "source": "claude.assistant.message.usage", "scope": "request",
                                                "request_index": index, "message_id": request["message_id"],
                                                "model": request["model"], "raw": request["usage"]})
        result = parsed.get("result") or {}
        if result:
            journal._append("usage_raw.jsonl", {**base, "source": "claude.result.usage", "scope": "cli_session_total",
                                                "raw": result.get("usage")})
            journal._append("usage_raw.jsonl", {**base, "source": "claude.result.modelUsage", "scope": "cli_session_total_by_model",
                                                "raw": result.get("modelUsage"), "total_cost_usd": result.get("total_cost_usd")})
    else:
        for index, usage in enumerate(parsed["turn_completed_usage"], start=1):
            journal._append("usage_raw.jsonl", {**base, "source": "codex.turn.completed.usage",
                                                "scope": "cli_session_cumulative", "turn_index": index, "raw": usage})


def _wrap_app_server(original):
    def call_app_server(history, final_text, **kwargs):
        journal = _ACTIVE
        if journal is None:
            return original(history, final_text, **kwargs)
        seq = journal._next("launch")
        call_seq = getattr(_tls, "call_seq", None)
        started, m0 = utc(), time.monotonic()
        result, wire, error = None, None, None
        try:
            result, wire = original(history, final_text, **kwargs)
            return result, wire
        except BaseException as exc:  # noqa: BLE001
            error = f"{type(exc).__name__}: {exc}"[:1000]
            raise
        finally:
            usage = getattr(result, "usage", None)
            row = {"schema": SCHEMA, **journal.current_ids(), "process_start_id": journal.process_start_id,
                   "launch_seq": seq, "call_seq": call_seq, "gateway_run_id": kwargs.get("run_id"),
                   "binary": None, "cli_version": None, "model_arg": kwargs.get("model"),
                   "effort_arg": kwargs.get("reasoning_level"), "command": ["codex", "app-server", "--stdio"],
                   "timeout_s": kwargs.get("timeout_s"), "started_utc": started, "finished_utc": utc(),
                   "duration_s": round(time.monotonic() - m0, 3), "first_token_s": None,
                   "exit_code": getattr(result, "exit_code", None), "failure": error,
                   "sent": {"text_sha256": kwargs.get("expected_text_sha256"), "history_chunks": len(history or []),
                            "images": len(list(kwargs.get("images") or []))},
                   "stdout_file": None, "stdout_note": "поток app-server читает сам шлюз и не возвращает; сохранена квитанция провода",
                   "stream": {"transport": "codex_app_server", "wire": wire, "ok": getattr(result, "ok", None),
                              "error_kind": getattr(result, "error_kind", None),
                              "model_disclosed_by_transport": False, "requests_visible": None}}
            try:
                journal._append("launches.jsonl", row)
                if usage:
                    journal._append("usage_raw.jsonl", {**journal.current_ids(), "call_seq": call_seq, "launch_seq": seq,
                                                        "source": "codex.app_server.tokenUsage.last",
                                                        "scope": "last_request_of_thread", "raw": usage})
            except Exception as exc:  # noqa: BLE001
                journal.event("journal_error", where="app_server", launch_seq=seq, error=f"{type(exc).__name__}: {exc}"[:500])

    return call_app_server
