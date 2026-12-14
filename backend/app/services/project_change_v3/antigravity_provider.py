"""Antigravity CLI (``agy -p``) as a V3 provider: Gemini models of a Google AI subscription.

Stand only (09.12.2026): the profiles are not in the production menu unless an installation lists them.

What differs from the Claude/Codex transports, measured on agy 1.5.27:
* stream input accepts only text blocks — images cannot travel inside the request.  Every image of
  the call is copied into an empty per-call folder and the model reads it with its ``read_file`` tool;
* the payload, the image labels and the output schema are the same as for every other provider
  (``build_codex_payload``), the request is planned with the Claude limits (conservative here);
* after the call the receipt is checked: every image file was read, no other tool was used and no file
  outside the call folder was touched.  A call that skipped an image is not an answer of this method.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import time
from typing import Any

from .provider import ProviderError, build_codex_payload

PROVIDER = "antigravity_cli_subscription"
TRANSPORT_VERSION = "projectchange_v3_antigravity_transport/2"
# agy 1.5.27 cuts a user message above ~190 KB (the model sees «<truncated N bytes>»), and read_file
# serves a file in windows of 800 lines.  The request text therefore travels as files of at most
# DATA_LINES lines of DATA_LINE_CHARS characters: each file fits one read window.
DATA_LINE_CHARS = 400
DATA_LINES = 600
ALLOWED_TOOLS = {"read_file", "view_file", "finish"}
BIN_ENV = "PROJECT_COMPARISON_V3_AGY_BIN"
WORK_ENV = "PROJECT_COMPARISON_V3_AGY_WORKDIR"
DEFAULT_BIN = str(Path.home() / ".gemini" / "bin" / "agy")


def binary() -> str:
    return os.environ.get(BIN_ENV, "").strip() or DEFAULT_BIN


def readiness() -> tuple[bool, str]:
    """Offline check only: the CLI exists and is executable.  Never calls a model."""
    path = binary()
    if not (os.path.isfile(path) and os.access(path, os.X_OK)):
        return False, f"agy_binary_missing:{path}"
    return True, "ok"


def wrap(text: str) -> list[tuple[str, bool]]:
    """Lines of the text cut into pieces of DATA_LINE_CHARS; True = the piece ends an original line."""
    pieces: list[tuple[str, bool]] = []
    for line in text.split("\n"):
        chunks = [line[i:i + DATA_LINE_CHARS] for i in range(0, len(line), DATA_LINE_CHARS)] or [""]
        pieces += [(c, i == len(chunks) - 1) for i, c in enumerate(chunks)]
    return pieces


def split_text(text: str) -> list[str]:
    """The exact request text as file contents: pieces of DATA_LINE_CHARS, files of DATA_LINES lines.

    A long line continues on the next file line; the pieces join back to the text byte for byte.
    """
    pieces = wrap(text)
    rebuilt = "".join(c + ("\n" if end else "") for c, end in pieces)[:-1]
    if rebuilt != text:
        raise ProviderError("transport_integrity", "request text does not survive the split into files")
    lines = [c for c, _ in pieces]
    return ["\n".join(lines[i:i + DATA_LINES]) + "\n" for i in range(0, len(lines), DATA_LINES)]


def instruction(data_files: int, images: int) -> str:
    text = (
        f"ЗАДАНИЕ И ДАННЫЕ лежат в текущей папке в {data_files} текстовых файлах data_001.txt … "
        f"data_{data_files:03d}.txt. Это один текст, разрезанный по порядку на файлы; строки длиннее "
        f"{DATA_LINE_CHARS} символов перенесены на следующую строку файла только для чтения (такой перенос "
        "не является частью текста). Открой КАЖДЫЙ файл data_*.txt инструментом read_file целиком, "
        "по порядку, и выполни задание из этого текста.\n")
    if images:
        text += (f"ИЗОБРАЖЕНИЯ ЗАПРОСА: {images} файлов img_001.png … img_{images:03d}.png; номер файла = поле "
                 "image в списке IMAGES из текста. Перед ответом открой КАЖДЫЙ из них инструментом read_file.\n")
    return text + ("Других инструментов не используй и других файлов не открывай. "
                   "Ответ — только JSON по заданной схеме.\n")


def normalized_usage(usage: dict[str, Any] | None) -> dict[str, int] | None:
    """agy reports fresh input and cache reads separately; the engine counts both as input."""
    if not usage:
        return None
    cached = int(usage.get("cache_read_tokens") or 0)
    return {"input_tokens": int(usage.get("input_tokens") or 0) + cached, "cached_input_tokens": cached,
            "output_tokens": int(usage.get("output_tokens") or 0),
            "reasoning_output_tokens": int(usage.get("thinking_tokens") or 0)}


def audit_steps(events: list[dict[str, Any]], folder: Path, expected: list[str],
                lines: dict[str, int] | None = None) -> dict[str, Any]:
    """Which tools ran and which files were read; problems make the call unusable.

    ``lines``: text files that must be read completely; read windows (StartLine/EndLine, 800 lines
    when EndLine is absent) must cover every line of each.
    """
    lines = lines or {}
    covered: dict[str, set[int]] = {name: set() for name in lines}
    tools, read, problems = [], set(), []
    root = folder.resolve()
    for event in events:
        step = event.get("step_update") or {}
        if step.get("step_type") != "tool" or step.get("state") != "DONE":
            continue
        name = str(step.get("tool_name") or "")
        tools.append(name)
        if name not in ALLOWED_TOOLS:
            problems.append(f"tool {name!r} is not allowed")
            continue
        params = (step.get("tool_info") or {}).get("parameters") or {}
        raw = params.get("Path") or params.get("path") or params.get("AbsolutePath") or ""
        if not raw:
            continue
        path = Path(str(raw))
        path = (root / path) if not path.is_absolute() else path
        try:
            rel = path.resolve().relative_to(root)
        except ValueError:
            problems.append(f"file outside the call folder was opened: {raw}")
            continue
        read.add(str(rel))
        if str(rel) in covered:
            start = int(params.get("StartLine") or 1)
            end = int(params.get("EndLine") or start + 799)
            covered[str(rel)].update(range(start, end + 1))
    missing = [name for name in expected if name not in read]
    missing += [name for name, n in lines.items() if not set(range(1, n + 1)) <= covered[name]]
    return {"tools": tools, "images_expected": len(expected), "images_read": len(set(expected) & read),
            "problems": problems, "missing": missing}


@dataclass
class AntigravityProvider:
    """Every V3 model stage on one Gemini model through ``agy -p`` (one model, no fallback)."""
    provider: str = PROVIDER
    model: str = "gemini-4-neon-xhigh"
    reasoning: str = "xhigh"  # = contracts.REASONING; the real effort is part of the model id
    timeout_s: int = 3600
    call_count: int = 0
    last_transport: dict[str, Any] | None = None
    cancel_token: Any = None
    last_response: Any = None

    def complete(self, *, stage: str, call_id: str, pair_id: str, prompt: str, data: Any,
                 schema: dict[str, Any], images: list[dict[str, Any]]) -> dict[str, Any]:
        from . import transport

        self.last_transport = None
        self.last_response = None
        try:
            import jsonschema
        except ImportError as exc:
            raise ProviderError("schema_validator_unavailable",
                                "jsonschema is not installed in this runtime; no model call was made") from exc
        compaction: dict[str, Any] = {}
        payload, image_paths, _labels = build_codex_payload(prompt, data, images, compaction_receipt=compaction)
        try:
            plan = transport.plan_antigravity(payload, image_paths, schema)
        except transport.TransportIntegrityError as exc:
            raise ProviderError("transport_integrity", str(exc)) from exc
        parts = split_text(payload)
        text = instruction(len(parts), len(image_paths))
        self.last_transport = {**plan.receipt(image_paths), "provider": self.provider, "model": self.model,
                               "reasoning": self.reasoning, "antigravity_transport": TRANSPORT_VERSION,
                               "sent_text_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
                               "data_files": len(parts),
                               "data_files_sha256": [hashlib.sha256(x.encode("utf-8")).hexdigest() for x in parts],
                               **({"source_compaction": compaction} if compaction else {})}
        base = os.environ.get(WORK_ENV, "").strip() or None
        if base:
            Path(base).mkdir(parents=True, exist_ok=True)
        folder = Path(tempfile.mkdtemp(prefix=f"agy_{stage.lower()}_", dir=base))
        try:
            return self._call(folder, text, parts, image_paths, plan, schema, call_id, jsonschema)
        finally:
            shutil.rmtree(folder, ignore_errors=True)

    def _call(self, folder: Path, text: str, parts: list[str], image_paths: list[str], plan, schema, call_id,
              jsonschema):
        data_lines = {}
        for index, part in enumerate(parts, 1):
            name = f"data_{index:03d}.txt"
            (folder / name).write_text(part, encoding="utf-8")
            data_lines[name] = part.count("\n")
        names = []
        for index, (path, row) in enumerate(zip(image_paths, plan.images), 1):
            name = f"img_{index:03d}.png"
            data = Path(path).read_bytes()
            if hashlib.sha256(data).hexdigest() != row["sha256"]:
                raise ProviderError("transport_integrity", f"image {index} changed after planning")
            (folder / name).write_bytes(data)
            names.append(name)
        schema_path = folder / "schema.json"
        schema_path.write_text(json.dumps(schema, ensure_ascii=False), encoding="utf-8")
        message = json.dumps({"event": "user", "message": {"role": "user", "content": text}}, ensure_ascii=False)
        cmd = [binary(), "--model", self.model, "--sandbox", "--input-format", "stream-json",
               "--output-format", "stream-json", "--json-schema", str(schema_path), "--print="]
        self.last_transport["command"] = [Path(cmd[0]).name, *cmd[1:]]
        started = time.monotonic()
        proc = subprocess.Popen(cmd, cwd=folder, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True, encoding="utf-8")
        out: list[str] = []
        err: list[str] = []
        readers = [threading.Thread(target=lambda: out.append(proc.stdout.read()), daemon=True),
                   threading.Thread(target=lambda: err.append(proc.stderr.read()), daemon=True)]
        for t in readers:
            t.start()
        try:
            proc.stdin.write(message + "\n")
            proc.stdin.close()
        except BrokenPipeError:
            pass
        while proc.poll() is None:
            if self.cancel_token is not None and getattr(self.cancel_token, "cancelled", False):
                proc.kill()
                raise ProviderError("provider_cancelled", "agy call cancelled by the run")
            if time.monotonic() - started > self.timeout_s:
                proc.kill()
                raise ProviderError("provider_timeout", f"agy call exceeded {self.timeout_s} s")
            time.sleep(0.5)
        for t in readers:
            t.join(timeout=30)
        events = []
        for line in "".join(out).splitlines():
            line = line.strip()
            if line.startswith("{"):
                try:
                    events.append(json.loads(line))
                except ValueError:
                    continue
        result = next((e.get("result") for e in reversed(events) if e.get("event") == "result"), None) or {}
        init = next((e.get("init") for e in events if e.get("event") == "init"), None) or {}
        self.call_count += 1
        audit = audit_steps(events, folder, names, data_lines)
        self.last_transport.update({
            "seconds": round(time.monotonic() - started, 1), "exit_code": proc.returncode,
            "reported_model": init.get("model"), "status": result.get("status"),
            "finished_reason": result.get("finished_reason"), "num_turns": result.get("num_turns"),
            "conversation_id": result.get("conversation_id"), "usage": normalized_usage(result.get("usage")),
            "tools": audit["tools"], "images_read": audit["images_read"], "images_expected": audit["images_expected"],
        })
        if init.get("model") and init["model"] != self.model:
            raise ProviderError("provider_model_mismatch", f"agy ran {init['model']!r}, not {self.model!r}")
        if result.get("status") != "SUCCESS":
            detail = result.get("error") or "".join(err)[-500:] or f"exit code {proc.returncode}"
            raise ProviderError("provider_gateway_error", f"agy: {detail}")
        parsed = result.get("structured_output")
        self.last_response = parsed
        if audit["problems"]:
            raise ProviderError("provider_isolation_breach", "; ".join(audit["problems"]))
        if audit["missing"]:
            # The answer rests on part of the evidence: asked again like an invalid answer.
            raise ProviderError("provider_images_not_read", f"{len(audit['missing'])} files of the request "
                                f"were not read completely: {audit['missing'][:10]}")
        if not isinstance(parsed, dict):
            raise ProviderError("provider_no_structured_output", "agy returned no structured output")
        try:
            jsonschema.validate(parsed, schema)
        except Exception as exc:
            raise ProviderError("schema_invalid", str(exc)) from exc
        return parsed
