"""Standalone Antigravity CLI (`agy -p`) runner for AuditManager.

Runs strictly inside the Antigravity subscription (`agy`):
- Minimal clean environment (avoids desktop DBus/keyring and IDE session var conflicts).
- Drop-in async signature matching `run_claude_json_messages` / `run_codex_json_messages`.
- Sync helper (`run_agy_json_sync`) for synchronous stages such as `absence_guard`.
- Handles inline prompts (<=120 KB) and lossless file-chunked prompts (>120 KB) + PNG images
  via `read_file` in an isolated `--sandbox` temp directory with strict `audit_steps` verification.
- Automatic cleanup of one-off `agy` conversation SQLite/brain artifacts to preserve disk space.
- Live auth/quota checker (`check_agy_auth_status`, `read_agy_quota`) with fast-fail on auth errors.
"""
from __future__ import annotations

import asyncio
import io
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import weakref
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional, Sequence

from backend.app.models.usage import LLMResult
from backend.app.services.llm.llm_runner import _try_parse_json_content

CLI_DATA_DIR = Path.home() / ".gemini" / "antigravity-cli"
_AGY_SPAWN_MIN_INTERVAL_S = 0.4
_AGY_AUTH_RETRY_DELAYS: tuple[float, ...] = (2.0, 5.0)
_AGY_AUTH_STATUS_RETRY_DELAY_S = 1.5
_SPAWN_STATE_LOCK = threading.Lock()
_LAST_SPAWN_MONOTONIC = 0.0
_ASYNC_SPAWN_LOCKS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
    weakref.WeakKeyDictionary()
)
LOGIN_COMMAND = (
    'env -i HOME="$HOME" USER="$USER" '
    'PATH="$HOME/.gemini/bin:/usr/local/bin:/usr/bin:/bin" '
    "TERM=xterm-256color LANG=C.UTF-8 agy"
)

INLINE_TEXT_LIMIT_BYTES = 120_000
DATA_LINE_CHARS = 400
DATA_LINES = 600
ALLOWED_TOOLS = {"read_file", "view_file", "finish"}

MAX_IMAGE_EDGE = 8000
MAX_IMAGE_EDGE_MANY = 2000
MANY_IMAGES_THRESHOLD = 20
MAX_IMAGE_BYTES = 5 * 1024 * 1024
_ALLOWED_IMAGE_SUFFIXES = {".png", ".jpg", ".jpeg", ".webp", ".gif"}
_CONVERSATION_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,128}$")

VALID_AGY_MODELS = {
    "gemini-4-neon-low",
    "gemini-4-neon-medium",
    "gemini-4-neon-high",
    "gemini-4-neon-xhigh",
    "gemini-4-carbon-low",
    "gemini-4-carbon-medium",
    "gemini-4-carbon-high",
    "gemini-helium-low",
    "gemini-helium-medium",
    "gemini-helium-high",
    "gemini-helium-xhigh",
    "gemini-4-hydrogen-low",
    "gemini-4-hydrogen-medium",
    "gemini-4-hydrogen-high",
    "gemini-4-hydrogen-xhigh",
    "gemini-pro-orchestrator-neon",
    "gemini-pro-orchestrator",
    "claude-opus-5-5-low",
    "claude-opus-5-5-medium",
    "claude-opus-5-5-high",
    "claude-sonnet-5-5-low",
    "claude-sonnet-5-5-medium",
    "claude-sonnet-5-5-high",
}

SHORT_ALIASES = {
    "neon": "gemini-4-neon",
    "carbon": "gemini-4-carbon",
    "helium": "gemini-helium",
    "hydrogen": "gemini-4-hydrogen",
    "agy_opus": "claude-opus-5-5",
    "agy_sonnet": "claude-sonnet-5-5",
    "claude-opus-5-5": "claude-opus-5-5",
    "claude-sonnet-5-5": "claude-sonnet-5-5",
}

_AUTH_ERROR_MARKERS = (
    "please sign in",
    "authentication failed",
    "not authenticated",
    "login required",
    "unauthorized",
)
_QUOTA_ERROR_MARKERS = (
    "quota",
    "rate limit",
    "usage limit",
    "exhausted",
    "429",
)


class QuotaGuardStop(RuntimeError):
    """Raised when Antigravity 5h or weekly quota falls below safety threshold."""


class AgyAuthRequiredError(RuntimeError):
    """Raised when standalone `agy` CLI is not authenticated."""


def find_agy_cli() -> str | None:
    """Locate standalone `agy` binary."""
    env_cli = os.environ.get("AUDIT_AGY_CLI", "").strip()
    if env_cli and Path(env_cli).is_file():
        return env_cli
    on_path = shutil.which("agy")
    if on_path:
        return on_path
    default = Path.home() / ".gemini" / "bin" / "agy"
    if default.is_file():
        return str(default)
    return None


def clean_agy_env() -> dict[str, str]:
    """Minimal clean environment so `agy` reads standalone OAuth token without DBus/IDE interference."""
    home = str(Path.home())
    return {
        "HOME": home,
        "USER": os.environ.get("USER", "coder"),
        "PATH": f"{home}/.gemini/bin:/usr/local/bin:/usr/bin:/bin",
        "TERM": "xterm-256color",
        "LANG": "C.UTF-8",
    }


def _clear_keyring_unavailable_marker() -> bool:
    """Remove `agy` negative-cache keyring timeout marker so the next spawn retries keyring."""
    marker = CLI_DATA_DIR / "cache" / "antigravity-keyring-unavailable"
    try:
        if marker.exists() or marker.is_symlink():
            marker.unlink(missing_ok=True)
            return True
    except OSError:
        pass
    return False


def _get_async_spawn_lock() -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    lock = _ASYNC_SPAWN_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _ASYNC_SPAWN_LOCKS[loop] = lock
    return lock


async def _pace_agy_spawn_async() -> None:
    """Clear stale keyring marker and stagger `agy` spawns so gnome-keyring isn't stampeded."""
    global _LAST_SPAWN_MONOTONIC
    _clear_keyring_unavailable_marker()
    if _AGY_SPAWN_MIN_INTERVAL_S <= 0:
        return
    async with _get_async_spawn_lock():
        _clear_keyring_unavailable_marker()
        with _SPAWN_STATE_LOCK:
            now = time.monotonic()
            wait_s = (_LAST_SPAWN_MONOTONIC + _AGY_SPAWN_MIN_INTERVAL_S) - now
            target = now + wait_s if wait_s > 0 else now
            _LAST_SPAWN_MONOTONIC = target
        if wait_s > 0:
            await asyncio.sleep(wait_s)


def _pace_agy_spawn_sync() -> None:
    """Sync variant of `_pace_agy_spawn_async` for subprocess callers."""
    global _LAST_SPAWN_MONOTONIC
    _clear_keyring_unavailable_marker()
    if _AGY_SPAWN_MIN_INTERVAL_S <= 0:
        return
    with _SPAWN_STATE_LOCK:
        now = time.monotonic()
        wait_s = (_LAST_SPAWN_MONOTONIC + _AGY_SPAWN_MIN_INTERVAL_S) - now
        target = now + wait_s if wait_s > 0 else now
        _LAST_SPAWN_MONOTONIC = target
    if wait_s > 0:
        time.sleep(wait_s)


def is_auth_error(text: str) -> bool:
    low = (text or "").lower()
    return any(m in low for m in _AUTH_ERROR_MARKERS)


def is_quota_error(text: str) -> bool:
    low = (text or "").lower()
    return any(m in low for m in _QUOTA_ERROR_MARKERS)


def _parse_usage_buckets(stdout: str) -> dict[str, dict[str, Any]]:
    report = json.loads(stdout)
    groups = ((report.get("command") or {}).get("data") or {}).get("groups") or []
    out: dict[str, dict[str, Any]] = {}
    for g in groups:
        for b in g.get("buckets") or []:
            bid = b.get("id")
            if bid:
                out[bid] = {
                    "group": g.get("name"),
                    "window": b.get("window"),
                    "remaining_fraction": float(b.get("remaining_fraction", 0.0)),
                    "reset_time": b.get("reset_time"),
                }
    return out


def read_agy_quota(timeout: int = 30) -> dict[str, dict[str, Any]]:
    """Return exact floating-point remaining fractions from `agy usage --json`."""
    cli = find_agy_cli()
    if not cli:
        raise FileNotFoundError("agy CLI binary not found")
    last_exc: Exception | None = None
    for attempt in (1, 2, 3):
        _clear_keyring_unavailable_marker()
        try:
            proc = subprocess.run(
                [cli, "usage", "--json"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=timeout,
                env=clean_agy_env(),
                cwd=str(Path.home()),
                check=False,
            )
            if proc.returncode != 0:
                detail = (proc.stderr or proc.stdout or "").strip()[:300]
                if is_auth_error(detail):
                    _clear_keyring_unavailable_marker()
                    if attempt < 3:
                        time.sleep(2 * attempt)
                        continue
                    raise AgyAuthRequiredError(
                        f"agy_auth_required: требуется вход в agy CLI ({detail})"
                    )
                raise RuntimeError(f"agy usage failed (rc={proc.returncode}): {detail}")
            return _parse_usage_buckets(proc.stdout)
        except AgyAuthRequiredError:
            raise
        except Exception as exc:
            last_exc = exc
            time.sleep(2 * attempt)
    raise RuntimeError(f"agy usage failed after 3 attempts: {last_exc}")


def check_agy_auth_status(timeout: int = 15) -> dict[str, Any]:
    """Non-throwing auth & quota probe for UI banner and Stage 01 preflight."""
    cli = find_agy_cli()
    if not cli:
        return {
            "authenticated": False,
            "cli_found": False,
            "cli_path": "",
            "error": "Бинарь agy CLI не найден на сервере.",
            "login_command": LOGIN_COMMAND,
            "buckets": {},
        }
    proc: subprocess.CompletedProcess[str] | None = None
    for attempt in (1, 2):
        _clear_keyring_unavailable_marker()
        try:
            proc = subprocess.run(
                [cli, "usage", "--json"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=timeout,
                env=clean_agy_env(),
                cwd=str(Path.home()),
                check=False,
            )
        except subprocess.TimeoutExpired:
            return {
                "authenticated": False,
                "cli_found": True,
                "cli_path": cli,
                "error": f"Таймаут проверки agy usage ({timeout} с).",
                "login_command": LOGIN_COMMAND,
                "buckets": {},
            }
        except OSError as exc:
            return {
                "authenticated": False,
                "cli_found": True,
                "cli_path": cli,
                "error": f"Не удалось запустить agy CLI: {exc}",
                "login_command": LOGIN_COMMAND,
                "buckets": {},
            }
        if proc.returncode == 0:
            break
        detail = (proc.stderr or proc.stdout or f"rc={proc.returncode}").strip()[:300]
        if is_auth_error(detail) and attempt == 1:
            _clear_keyring_unavailable_marker()
            if _AGY_AUTH_STATUS_RETRY_DELAY_S > 0:
                time.sleep(_AGY_AUTH_STATUS_RETRY_DELAY_S)
            continue
        return {
            "authenticated": False,
            "cli_found": True,
            "cli_path": cli,
            "error": detail,
            "login_command": LOGIN_COMMAND,
            "buckets": {},
        }
    assert proc is not None
    try:
        buckets = _parse_usage_buckets(proc.stdout)
    except (ValueError, TypeError) as exc:
        return {
            "authenticated": False,
            "cli_found": True,
            "cli_path": cli,
            "error": f"Некорректный JSON от agy usage: {exc}",
            "login_command": LOGIN_COMMAND,
            "buckets": {},
        }
    return {
        "authenticated": True,
        "cli_found": True,
        "cli_path": cli,
        "error": "",
        "login_command": LOGIN_COMMAND,
        "buckets": buckets,
    }


def model_quota_group(model_id: str) -> str:
    bare = str(model_id or "").removeprefix("agy/")
    return "3p" if bare.startswith("claude-") else "gemini"


def resolve_agy_model(model: str | None, reasoning_effort: str | None = None) -> str:
    raw = str(model or "").strip()
    for prefix in ("agy/", "codex/agy:", "claude/agy:", "codex/", "claude/"):
        if raw.startswith(prefix):
            raw = raw[len(prefix):]
    if raw in VALID_AGY_MODELS:
        return raw
    base = SHORT_ALIASES.get(raw, raw)
    eff = str(reasoning_effort or "medium").strip().lower()
    if eff in ("none", "minimal", ""):
        eff = "low"
    candidate = f"{base}-{eff}"
    if candidate in VALID_AGY_MODELS:
        return candidate
    if eff == "xhigh" and f"{base}-high" in VALID_AGY_MODELS:
        return f"{base}-high"
    raise ValueError(
        f"Unsupported Antigravity model selector: model={model!r}, "
        f"effort={reasoning_effort!r} -> {candidate!r}"
    )


def _cleanup_conversation(conversation_id: str) -> None:
    cid = (conversation_id or "").strip()
    if not cid or not _CONVERSATION_ID_RE.match(cid):
        return
    if not CLI_DATA_DIR.is_dir():
        return
    conv_dir = CLI_DATA_DIR / "conversations"
    for suffix in (".db", ".db-wal", ".db-shm", ".pb"):
        try:
            (conv_dir / f"{cid}{suffix}").unlink(missing_ok=True)
        except OSError:
            pass
    brain_dir = CLI_DATA_DIR / "brain" / cid
    shutil.rmtree(brain_dir, ignore_errors=True)
    presence_root = CLI_DATA_DIR / "presence"
    if presence_root.is_dir():
        for entry in presence_root.iterdir():
            if entry.name == cid or entry.name.startswith(f"{cid}.") or entry.name.startswith(f"{cid}_"):
                if entry.is_dir():
                    shutil.rmtree(entry, ignore_errors=True)
                else:
                    entry.unlink(missing_ok=True)


def _encode_image_to_png(path: Path, *, max_edge: int) -> tuple[bytes, bool]:
    raw = path.read_bytes()
    from PIL import Image

    with Image.open(io.BytesIO(raw)) as image:
        width, height = image.size
        if path.suffix.lower() == ".png" and max(width, height) <= max_edge and len(raw) <= MAX_IMAGE_BYTES:
            return raw, False
        if image.mode in ("RGB", "L"):
            base = image.copy()
        else:
            rgba = image.convert("RGBA")
            base = Image.new("RGB", rgba.size, "white")
            base.paste(rgba, mask=rgba.getchannel("A"))
        edge = min(max_edge, max(width, height))
        while True:
            scale = edge / max(width, height)
            resized = base
            if scale < 1:
                resized = base.resize(
                    (max(1, round(width * scale)), max(1, round(height * scale))),
                    Image.LANCZOS,
                )
            buf = io.BytesIO()
            resized.save(buf, format="PNG", optimize=True)
            data = buf.getvalue()
            if len(data) <= MAX_IMAGE_BYTES or edge <= 512:
                return data, (scale < 1 or len(raw) > MAX_IMAGE_BYTES)
            edge = int(edge * 0.8)


def _content_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                if item.get("type") in (None, "text") and item.get("text"):
                    parts.append(str(item["text"]))
        return "\n\n".join(p for p in parts if p)
    if content is None:
        return ""
    return json.dumps(content, ensure_ascii=False)


def _split_text_lossless(text: str) -> list[str]:
    pieces: list[tuple[str, bool]] = []
    for line in text.split("\n"):
        chunks = [line[i:i + DATA_LINE_CHARS] for i in range(0, len(line), DATA_LINE_CHARS)] or [""]
        pieces += [(c, i == len(chunks) - 1) for i, c in enumerate(chunks)]
    rebuilt = "".join(c + ("\n" if end else "") for c, end in pieces)[:-1]
    if rebuilt != text:
        raise RuntimeError("transport_integrity: text split roundtrip mismatch")
    lines = [c for c, _ in pieces]
    return ["\n".join(lines[i:i + DATA_LINES]) + "\n" for i in range(0, len(lines), DATA_LINES)]


def _sanitize_schema(node: Any) -> Any:
    if isinstance(node, dict):
        return {
            k: _sanitize_schema(v)
            for k, v in node.items()
            if k not in {"$schema", "default"}
        }
    if isinstance(node, list):
        return [_sanitize_schema(v) for v in node]
    return node


def _parse_events(stdout: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for line in (stdout or "").splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                parsed = json.loads(line)
            except ValueError:
                continue
            if isinstance(parsed, dict):
                events.append(parsed)
    return events


def _extract_conversation_id(events: list[dict[str, Any]]) -> str:
    for e in reversed(events):
        if e.get("event") == "result" and isinstance(e.get("result"), dict):
            cid = e["result"].get("conversation_id")
            if cid:
                return str(cid).strip()
    for e in events:
        init_obj = e.get("init")
        cid = e.get("conversation_id") or (init_obj.get("conversation_id") if isinstance(init_obj, dict) else None)
        if cid:
            return str(cid).strip()
    return ""


def _audit_steps(
    events: list[dict[str, Any]],
    folder: Path,
    expected_images: list[str],
    expected_data_lines: dict[str, int],
) -> dict[str, Any]:
    covered: dict[str, set[int]] = {name: set() for name in expected_data_lines}
    tools: list[str] = []
    read_files: set[str] = set()
    problems: list[str] = []
    root = folder.resolve()
    for event in events:
        step = event.get("step_update") or {}
        if step.get("step_type") != "tool" or step.get("state") != "DONE":
            continue
        name = str(step.get("tool_name") or "")
        tools.append(name)
        if name not in ALLOWED_TOOLS:
            problems.append(f"disallowed_tool:{name}")
            continue
        params = (step.get("tool_info") or {}).get("parameters") or {}
        raw = params.get("Path") or params.get("path") or params.get("AbsolutePath") or ""
        if not raw:
            continue
        p = Path(str(raw))
        p = (root / p) if not p.is_absolute() else p
        try:
            rel = str(p.resolve().relative_to(root))
        except ValueError:
            problems.append(f"outside_folder_read:{raw}")
            continue
        read_files.add(rel)
        if rel in covered:
            start = int(params.get("StartLine") or 1)
            end = int(params.get("EndLine") or start + 799)
            covered[rel].update(range(start, end + 1))
    missing_imgs = [name for name in expected_images if name not in read_files]
    missing_data = [
        name for name, total_lines in expected_data_lines.items()
        if not set(range(1, total_lines + 1)) <= covered[name]
    ]
    return {
        "tools": tools,
        "images_expected": len(expected_images),
        "images_read": len(set(expected_images) & read_files),
        "problems": problems,
        "missing": missing_imgs + missing_data,
    }


def _build_payload_text(messages: list[dict], image_names: list[str]) -> str:
    parts: list[str] = []
    if image_names:
        mapping = ", ".join(f"Изображение {i} = {name}" for i, name in enumerate(image_names, 1))
        parts.append(f"<ATTACHED_IMAGES>\n{mapping}\n</ATTACHED_IMAGES>")
    for idx, msg in enumerate(messages, 1):
        role = str(msg.get("role") or "user").upper()
        txt = _content_text(msg.get("content")).strip()
        if txt:
            parts.append(f"<MESSAGE {idx} ROLE={role}>\n{txt}\n</MESSAGE {idx}>")
    return "\n\n".join(parts).strip() + "\n"


def _build_user_prompt(
    *,
    attempt: int,
    use_data_files: bool,
    data_parts_count: int,
    image_names: list[str],
    payload_text: str,
) -> str:
    header_lines: list[str] = []
    if attempt == 2:
        header_lines.append(
            "ВНИМАНИЕ (повтор после ошибки): строго прочитай ВСЕ файлы из инструкции через read_file "
            "и верни ТОЛЬКО валидный JSON без пояснений и без Markdown-обёрток."
        )
    if use_data_files:
        header_lines.append(
            f"ЗАДАНИЕ И ДАННЫЕ находятся в текущей папке в {data_parts_count} файлах "
            f"data_001.txt … data_{data_parts_count:03d}.txt (единый текст, разрезанный по порядку; "
            f"переносы строк длиннее {DATA_LINE_CHARS} символов технические). "
            "Открой КАЖДЫЙ файл data_*.txt инструментом read_file целиком по порядку."
        )
    if image_names:
        header_lines.append(
            f"ИЗОБРАЖЕНИЯ ЗАПРОСА ({len(image_names)} шт.): {image_names[0]} … {image_names[-1]} "
            "в текущей папке. Перед ответом ОБЯЗАТЕЛЬНО открой КАЖДЫЙ файл img_*.png инструментом read_file."
        )
    if image_names or use_data_files:
        header_lines.append(
            "Никаких других инструментов (кроме read_file) не вызывай и файлы вне текущей папки не открывай."
        )
    else:
        header_lines.append("Все данные приведены ниже в сообщении. Инструменты не вызывай.")
    header_lines.append("Верни строго один валидный JSON-объект по требуемой структуре.")
    if use_data_files:
        return "\n".join(header_lines) + "\n"
    return "\n".join(header_lines) + "\n\n" + payload_text


def _prepare_sandbox_command(
    *,
    cli: str,
    folder: Path,
    resolved_model: str,
    image_names: list[str],
    encoded_images: list[bytes],
    data_parts: list[str],
    output_schema: dict[str, Any] | None,
    user_prompt: str,
) -> tuple[list[str], bytes, dict[str, int]]:
    for name, data in zip(image_names, encoded_images):
        (folder / name).write_bytes(data)
    expected_data_lines: dict[str, int] = {}
    for idx, part in enumerate(data_parts, 1):
        dname = f"data_{idx:03d}.txt"
        (folder / dname).write_text(part, encoding="utf-8")
        expected_data_lines[dname] = part.count("\n")

    cmd = [
        cli,
        "--model", resolved_model,
        "--sandbox",
        "--disable-slash-commands",
        "--input-format", "stream-json",
        "--output-format", "stream-json",
    ]
    if output_schema is not None:
        schema_path = folder / "schema.json"
        schema_path.write_text(
            json.dumps(_sanitize_schema(output_schema), ensure_ascii=False),
            encoding="utf-8",
        )
        cmd += ["--json-schema", str(schema_path)]
    cmd.append("--print=")

    stdin_bytes = (
        json.dumps({"event": "user", "message": {"role": "user", "content": user_prompt}}, ensure_ascii=False)
        + "\n"
    ).encode("utf-8")
    return cmd, stdin_bytes, expected_data_lines


def _evaluate_attempt_output(
    *,
    stdout: str,
    stderr: str,
    returncode: int,
    folder: Path,
    resolved_model: str,
    image_names: list[str],
    expected_data_lines: dict[str, int],
) -> dict[str, Any]:
    events = _parse_events(stdout)
    cid = _extract_conversation_id(events)
    result_ev = next((e.get("result") for e in reversed(events) if e.get("event") == "result"), None) or {}
    init_ev = next((e.get("init") for e in events if e.get("event") == "init"), None) or {}

    usage = result_ev.get("usage") or {}
    cached = int(usage.get("cache_read_tokens") or 0)
    in_tok = int(usage.get("input_tokens") or 0) + cached
    out_tok = int(usage.get("output_tokens") or 0)
    think_tok = int(usage.get("thinking_tokens") or 0)

    out: dict[str, Any] = {
        "cid": cid,
        "in_tok": in_tok,
        "cached": cached,
        "out_tok": out_tok,
        "think_tok": think_tok,
        "ok": False,
        "fatal": False,
        "error": "",
        "json_data": None,
        "imgs_read": 0,
        "imgs_expected": len(image_names),
    }

    if init_ev.get("model") and init_ev["model"] != resolved_model:
        out["error"] = f"agy_model_mismatch:got={init_ev['model']},expected={resolved_model}"
        out["fatal"] = True
        return out

    status = result_ev.get("status")
    if status != "SUCCESS":
        detail = str(result_ev.get("error") or stderr[-600:] or f"rc={returncode}").strip()
        if is_auth_error(detail):
            out["error"] = f"agy_auth_required: требуется вход в agy CLI ({detail[:400]})"
            out["fatal"] = True
            return out
        if is_quota_error(detail):
            out["error"] = f"usage limit (agy): {detail[:500]}"
            out["fatal"] = True
            return out
        out["error"] = f"agy_status_{status}:{detail[:500]}"
        return out

    audit = _audit_steps(events, folder, image_names, expected_data_lines)
    out["imgs_read"] = audit["images_read"]
    if audit["problems"]:
        out["error"] = f"agy_isolation_breach:{';'.join(audit['problems'])}"
        out["fatal"] = True
        return out
    if audit["missing"]:
        out["error"] = f"agy_files_not_read:{audit['missing'][:8]}"
        return out

    json_data = result_ev.get("structured_output")
    resp_text = str(result_ev.get("response") or "")
    if not isinstance(json_data, (dict, list)):
        json_data = _try_parse_json_content(resp_text)
    if not isinstance(json_data, (dict, list)):
        out["error"] = "agy_json_not_found"
        return out

    out["ok"] = True
    out["json_data"] = json_data
    return out


async def run_agy_json_messages(
    messages: list[dict],
    *,
    timeout: int = 600,
    on_output: Optional[Callable[[str], Awaitable[None]]] = None,
    stage: str = "",
    project_id: str = "",
    model: str | None = None,
    image_paths: Sequence[str | Path] | None = None,
    reasoning_effort: str | None = None,
    output_schema: dict[str, Any] | None = None,
    allowed_tools: str | None = None,
    on_result_event: Optional[Callable[[dict[str, Any]], Awaitable[None]]] = None,
) -> LLMResult:
    """Execute one isolated `agy -p` JSON inference call inside the Antigravity subscription."""
    del on_output, project_id, on_result_event
    try:
        resolved_model = resolve_agy_model(model, reasoning_effort)
    except ValueError as exc:
        msg = str(exc)
        return LLMResult(text=msg, model=str(model or "agy/unknown"), is_error=True, error_message=msg)
    label = f"agy/{resolved_model}"

    cli = find_agy_cli()
    if not cli:
        msg = f"agy_cli_not_found: установите agy CLI или задайте AUDIT_AGY_CLI ({LOGIN_COMMAND})"
        return LLMResult(text=msg, model=label, is_error=True, error_message=msg)

    if allowed_tools:
        msg = f"agy_json_tools_unsupported:{allowed_tools}"
        return LLMResult(text=msg, model=label, is_error=True, error_message=msg)

    raw_paths: list[Path] = []
    for rp in image_paths or []:
        p = Path(rp).expanduser().resolve()
        if not p.is_file() or p.suffix.lower() not in _ALLOWED_IMAGE_SUFFIXES:
            msg = f"agy_image_invalid:{rp}"
            return LLMResult(text=msg, model=label, is_error=True, error_message=msg)
        raw_paths.append(p)

    max_edge = MAX_IMAGE_EDGE_MANY if len(raw_paths) > MANY_IMAGES_THRESHOLD else MAX_IMAGE_EDGE
    encoded_images: list[bytes] = []
    resized_count = 0
    try:
        for p in raw_paths:
            png_bytes, resized = _encode_image_to_png(p, max_edge=max_edge)
            encoded_images.append(png_bytes)
            resized_count += int(resized)
    except Exception as exc:
        msg = f"agy_image_encode_error:{type(exc).__name__}:{exc}"
        return LLMResult(text=msg, model=label, is_error=True, error_message=msg)

    image_names = [f"img_{i:03d}.png" for i in range(1, len(encoded_images) + 1)]
    payload_text = _build_payload_text(messages, image_names)
    use_data_files = len(payload_text.encode("utf-8")) > INLINE_TEXT_LIMIT_BYTES
    data_parts = _split_text_lossless(payload_text) if use_data_files else []

    total_in = total_out = total_cached = total_think = 0
    started_all = time.monotonic()
    last_error = ""
    content_attempt = 1
    auth_retries = 0

    while True:
        folder = Path(tempfile.mkdtemp(prefix=f"agy_{stage or 'json'}_"))
        cid = ""
        try:
            user_prompt = _build_user_prompt(
                attempt=content_attempt,
                use_data_files=use_data_files,
                data_parts_count=len(data_parts),
                image_names=image_names,
                payload_text=payload_text,
            )
            cmd, stdin_bytes, expected_data_lines = _prepare_sandbox_command(
                cli=cli,
                folder=folder,
                resolved_model=resolved_model,
                image_names=image_names,
                encoded_images=encoded_images,
                data_parts=data_parts,
                output_schema=output_schema,
                user_prompt=user_prompt,
            )
            await _pace_agy_spawn_async()
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                cwd=str(folder),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=clean_agy_env(),
            )
            try:
                out_b, err_b = await asyncio.wait_for(proc.communicate(stdin_bytes), timeout=timeout)
            except asyncio.TimeoutError:
                try:
                    proc.kill()
                    await proc.wait()
                except ProcessLookupError:
                    pass
                last_error = f"agy_timeout_after_{timeout}s"
                break

            res = _evaluate_attempt_output(
                stdout=out_b.decode("utf-8", errors="replace"),
                stderr=err_b.decode("utf-8", errors="replace"),
                returncode=proc.returncode or 0,
                folder=folder,
                resolved_model=resolved_model,
                image_names=image_names,
                expected_data_lines=expected_data_lines,
            )
            cid = res["cid"]
            total_in += res["in_tok"]
            total_cached += res["cached"]
            total_out += res["out_tok"]
            total_think += res["think_tok"]

            if res["ok"]:
                duration_ms = int((time.monotonic() - started_all) * 1000)
                return LLMResult(
                    text=json.dumps(res["json_data"], ensure_ascii=False),
                    json_data=res["json_data"],
                    model=label,
                    duration_ms=duration_ms,
                    input_tokens=total_in,
                    output_tokens=total_out,
                    cached_tokens=total_cached,
                    reasoning_tokens=total_think,
                    cost_source="subscription",
                    response_id=cid,
                    finish_reason=(
                        f"attempt={content_attempt};imgs_read={res['imgs_read']}/{res['imgs_expected']};"
                        f"resized={resized_count}"
                    ),
                )

            last_error = res["error"]
            if last_error.startswith("agy_auth_required:"):
                _clear_keyring_unavailable_marker()
                if auth_retries < len(_AGY_AUTH_RETRY_DELAYS):
                    delay = _AGY_AUTH_RETRY_DELAYS[auth_retries]
                    auth_retries += 1
                    if delay > 0:
                        await asyncio.sleep(delay)
                    continue
                break
            if res["fatal"]:
                break
            if content_attempt >= 2:
                break
            content_attempt += 1
        finally:
            if cid:
                _cleanup_conversation(cid)
            shutil.rmtree(folder, ignore_errors=True)

    duration_ms = int((time.monotonic() - started_all) * 1000)
    return LLMResult(
        text=last_error,
        json_data=None,
        model=label,
        duration_ms=duration_ms,
        input_tokens=total_in,
        output_tokens=total_out,
        cached_tokens=total_cached,
        reasoning_tokens=total_think,
        cost_source="subscription",
        is_error=True,
        error_message=last_error,
        finish_reason="error",
    )


def run_agy_json_sync(
    messages: list[dict],
    *,
    model: str | None = None,
    timeout: int = 180,
    stage: str = "",
    output_schema: dict[str, Any] | None = None,
) -> LLMResult:
    """Synchronous variant of `run_agy_json_messages` (text-only, for `absence_guard`)."""
    try:
        resolved_model = resolve_agy_model(model)
    except ValueError as exc:
        msg = str(exc)
        return LLMResult(text=msg, model=str(model or "agy/unknown"), is_error=True, error_message=msg)
    label = f"agy/{resolved_model}"
    cli = find_agy_cli()
    if not cli:
        msg = f"agy_cli_not_found: установите agy CLI или задайте AUDIT_AGY_CLI ({LOGIN_COMMAND})"
        return LLMResult(text=msg, model=label, is_error=True, error_message=msg)

    payload_text = _build_payload_text(messages, [])
    use_data_files = len(payload_text.encode("utf-8")) > INLINE_TEXT_LIMIT_BYTES
    data_parts = _split_text_lossless(payload_text) if use_data_files else []
    started = time.monotonic()
    last_error = ""
    for auth_attempt in (1, 2):
        folder = Path(tempfile.mkdtemp(prefix=f"agy_sync_{stage or 'json'}_"))
        cid = ""
        try:
            user_prompt = _build_user_prompt(
                attempt=1,
                use_data_files=use_data_files,
                data_parts_count=len(data_parts),
                image_names=[],
                payload_text=payload_text,
            )
            cmd, stdin_bytes, expected_data_lines = _prepare_sandbox_command(
                cli=cli,
                folder=folder,
                resolved_model=resolved_model,
                image_names=[],
                encoded_images=[],
                data_parts=data_parts,
                output_schema=output_schema,
                user_prompt=user_prompt,
            )
            _pace_agy_spawn_sync()
            proc = subprocess.run(
                cmd,
                cwd=str(folder),
                input=stdin_bytes,
                capture_output=True,
                timeout=timeout,
                env=clean_agy_env(),
                check=False,
            )
            res = _evaluate_attempt_output(
                stdout=(proc.stdout or b"").decode("utf-8", errors="replace"),
                stderr=(proc.stderr or b"").decode("utf-8", errors="replace"),
                returncode=proc.returncode,
                folder=folder,
                resolved_model=resolved_model,
                image_names=[],
                expected_data_lines=expected_data_lines,
            )
            cid = res["cid"]
            duration_ms = int((time.monotonic() - started) * 1000)
            if res["ok"]:
                return LLMResult(
                    text=json.dumps(res["json_data"], ensure_ascii=False),
                    json_data=res["json_data"],
                    model=label,
                    duration_ms=duration_ms,
                    input_tokens=res["in_tok"],
                    output_tokens=res["out_tok"],
                    cached_tokens=res["cached"],
                    reasoning_tokens=res["think_tok"],
                    cost_source="subscription",
                    response_id=cid,
                    finish_reason="attempt=1",
                )
            last_error = res["error"]
            if last_error.startswith("agy_auth_required:") and auth_attempt == 1:
                _clear_keyring_unavailable_marker()
                delay = _AGY_AUTH_RETRY_DELAYS[0] if _AGY_AUTH_RETRY_DELAYS else 0.0
                if delay > 0:
                    time.sleep(delay)
                continue
            return LLMResult(
                text=last_error,
                model=label,
                duration_ms=duration_ms,
                input_tokens=res["in_tok"],
                output_tokens=res["out_tok"],
                cached_tokens=res["cached"],
                reasoning_tokens=res["think_tok"],
                cost_source="subscription",
                is_error=True,
                error_message=last_error,
                finish_reason="error",
            )
        except subprocess.TimeoutExpired:
            msg = f"agy_timeout_after_{timeout}s"
            return LLMResult(
                text=msg, model=label, duration_ms=int((time.monotonic() - started) * 1000),
                cost_source="subscription", is_error=True, error_message=msg, finish_reason="error",
            )
        except OSError as exc:
            msg = f"agy_os_error:{exc}"
            return LLMResult(
                text=msg, model=label, duration_ms=int((time.monotonic() - started) * 1000),
                cost_source="subscription", is_error=True, error_message=msg, finish_reason="error",
            )
        finally:
            if cid:
                _cleanup_conversation(cid)
            shutil.rmtree(folder, ignore_errors=True)
    return LLMResult(
        text=last_error, model=label, duration_ms=int((time.monotonic() - started) * 1000),
        cost_source="subscription", is_error=True, error_message=last_error, finish_reason="error",
    )
