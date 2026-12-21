"""Versioned, lossless provider transport for V3 model payloads.

A Codex turn rejects more than ``CODEX_TURN_MAX_CHARS`` characters of user text
before inference (``input_too_large``, observed with codex-cli 0.153.0 on the
frozen A-R003 miner prompt: 1 654 794 characters).  Such a payload is NEVER
shortened: it is split into ordered exact chunks, every chunk but the last is
appended to the model-visible history of a fresh ephemeral thread
(``thread/inject_items``), and the last chunk starts the turn together with the
images.  The concatenation of the chunks is the payload, byte for byte — the
same method as the research transport that produced the frozen V3 results
(``experiments/project_change_272/ai_first_semantic_mapping_projectchange_v3_pair_a_recover.py``).

A payload within the limit keeps the ordinary ``codex exec`` transport.
Mapper and Miner additionally check the whole input context before either
transport is selected. A runtime context-compaction event rejects the answer;
lossless transmission alone does not prove the model retained all sources.

Claude Opus through the Claude Code CLI (``claude -p``, stream-json) is the
default provider; engine 3.6.0 can explicitly select Codex/Astra at startup.
The Claude transport has NO per-turn text limit: the
whole payload is one user message and the model's native context window takes
it.  What the Claude CLI does have is a media envelope, read in the CLI itself
(2.1.270), not in its documentation:

* more than ``CLAUDE_MEDIA_COUNT_MAX`` images in a request, or more than
  ``CLAUDE_MEDIA_BASE64_BYTES_MAX`` base64 bytes of images, and the CLI
  SILENTLY REMOVES the oldest images before the request leaves the machine;
* an image above ``CLAUDE_IMAGE_MAX_PX`` on a side is downscaled;
* an image above ``CLAUDE_IMAGE_PASSTHROUGH_BYTES`` is re-encoded as JPEG.

The first two would drop or shrink evidence, so ``plan_claude`` refuses such a
call before the provider is contacted (nothing is sent, nothing is trimmed).
``plan_claude`` also refuses an input whose local token estimate exceeds
``CLAUDE_INPUT_BUDGET_TOKENS`` of the context window: the API would reject it
as "Prompt is too long" only after sending (docs/project_change_v3_mapper_portions.md).
The third cannot be switched off from outside; it changes no image's content
or size in pixels, and every call receipt names the images it applies to.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Sequence

from .contracts import PROVIDER_SELECTION

CODEX_TRANSPORT_VERSION = "projectchange_v3_codex_transport/1"
# /2: a call is accepted only when no model besides the requested one took part
#     (``wire.auxiliary_models == []``); receipts say which images the CLI
#     re-encodes (``image_transport_lossy``) and never claim image byte identity
#     after that provider preprocessing.  The model-visible text is unchanged.
CLAUDE_TRANSPORT_VERSION = "projectchange_v3_claude_cli_transport/2"
ANTIGRAVITY_TRANSPORT_VERSION = "projectchange_v3_antigravity_transport/2"
# The transport of the provider production runs on (provenance of every result).
PROVIDER_TRANSPORT_VERSION = CODEX_TRANSPORT_VERSION if PROVIDER_SELECTION == "codex" else CLAUDE_TRANSPORT_VERSION


def provider_transport_version() -> str:
    """Transport of the model profile of the current run (3.9.0: chosen per run)."""
    from .contracts import active_profile
    profile = active_profile()
    if profile.provider == "antigravity_cli_subscription":
        return ANTIGRAVITY_TRANSPORT_VERSION
    return CODEX_TRANSPORT_VERSION if profile.selection == "codex" else CLAUDE_TRANSPORT_VERSION
CODEX_TURN_MAX_CHARS = 1_048_576
CHUNK_CHARS = 800_000  # research value; every chunk also fits a turn on its own
STANDARD_TRANSPORT = "codex_exec_stdin"
OVERSIZE_TRANSPORT = "codex_app_server_injected_history_plus_final_turn_chunk"
# Research parameter of the validated oversize transport (TurnStartParams,
# experimental): explicit standard treatment instead of the automatic one.
OVERSIZE_CYBER_ACCESS_PROGRAM = "standard"

# A local scheduling budget, NOT the API model's advertised context window.
# The pinned Codex runtime advertises 272k default / 95% effective context for
# Astra. Keep >62k tokens for its instructions, framing, reasoning and answer.
# Splitting text into injected history does not reduce the shared context.
CODEX_MAPPER_BUDGET_VERSION = "projectchange_v3_codex_mapper_budget/1"
CODEX_MAPPER_INPUT_TOKENS = 196_000
CODEX_MINER_BUDGET_VERSION = "projectchange_v3_codex_miner_budget/1"
CODEX_MINER_INPUT_TOKENS = 196_000  # Same local input policy; includes full-page Miner images.


CLAUDE_TRANSPORT = "claude_cli_stream_json_single_user_message"
# Media envelope of the Claude Code CLI (values read in CLI 2.1.270).
CLAUDE_MEDIA_COUNT_MAX = 100
CLAUDE_MEDIA_BASE64_BYTES_MAX = 25_165_824
CLAUDE_IMAGE_MAX_PX = 2000
CLAUDE_IMAGE_PASSTHROUGH_BYTES = 512_000
# One Messages API request; the text is sent as UTF-8, the images as base64.
CLAUDE_REQUEST_BYTES_MAX = 33_554_432
CLAUDE_CONTEXT_WINDOW_TOKENS = 1_000_000
# A local input estimate against the 1M window: above it the API answers
# "Prompt is too long" and the call is lost (14.10.2026: 14 Mapper portions of
# assemblies ИОС4.1/ОВ1/ОВ2 with OLD sent whole).  UTF-8 bytes / 2 plus
# w*h/750 + 256 per image: on 17 accepted Opus 5.5 Mapper calls it
# overestimated the real input by 9–20 %; the smallest estimate among the 14
# rejected calls was 1.20M.  The reserve covers the system prompt, the
# StructuredOutput tool schema and the looser fit of Miner inputs.
CLAUDE_CONTEXT_BUDGET_VERSION = "projectchange_v3_claude_context_budget/2"
CLAUDE_INPUT_BUDGET_TOKENS = 950_000

ANTIGRAVITY_TRANSPORT = "antigravity_cli_file_read_stream_json"
# Antigravity (agy -p) stages text in data_NNN.txt and images in img_NNN.png files read via read_file
# instead of base64 inside one HTTP JSON message, so Claude's 24 MiB base64, 32 MiB request-byte and
# 2000 px CLI-downscale rules do not apply. Image count and context token budget still bound each call.
ANTIGRAVITY_MEDIA_COUNT_MAX = 100
ANTIGRAVITY_CONTEXT_WINDOW_TOKENS = 1_000_000
ANTIGRAVITY_INPUT_BUDGET_TOKENS = 950_000
ANTIGRAVITY_CONTEXT_BUDGET_VERSION = "projectchange_v3_antigravity_context_budget/1"


class TransportIntegrityError(RuntimeError):
    """What would reach the model differs from the payload — nothing is sent."""


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class TransportPlan:
    payload_sha256: str
    payload_chars: int
    payload_bytes: int
    oversize: bool
    chunks: tuple[str, ...]

    @property
    def transport(self) -> str:
        return OVERSIZE_TRANSPORT if self.oversize else STANDARD_TRANSPORT

    def receipt(self, image_paths: Sequence[str] = ()) -> dict[str, Any]:
        return {
            "provider_transport_version": CODEX_TRANSPORT_VERSION,
            "transport": self.transport,
            "oversize_transport_used": self.oversize,
            "model_visible_payload_sha256": self.payload_sha256,
            "model_visible_payload_size": self.payload_chars,
            "model_visible_payload_bytes": self.payload_bytes,
            "codex_turn_max_chars": CODEX_TURN_MAX_CHARS,
            "chunk_chars": [len(chunk) for chunk in self.chunks],
            "chunk_sha256": [sha256_text(chunk) for chunk in self.chunks],
            "injected_history_items": len(self.chunks) - 1 if self.oversize else 0,
            "images": len(image_paths),
            "image_sha256": [hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in image_paths],
        }


def plan(payload: str, *, limit: int = CODEX_TURN_MAX_CHARS, chunk_chars: int = CHUNK_CHARS) -> TransportPlan:
    if not isinstance(payload, str) or not payload:
        raise TransportIntegrityError("empty model payload")
    if not 0 < chunk_chars <= limit:
        raise TransportIntegrityError("chunk size must fit one Codex turn")
    oversize = len(payload) > limit
    chunks = (tuple(payload[i:i + chunk_chars] for i in range(0, len(payload), chunk_chars))
              if oversize else (payload,))
    result = TransportPlan(sha256_text(payload), len(payload), len(payload.encode("utf-8")), oversize, chunks)
    verify(chunks, result)
    return result


def verify(texts: Sequence[str], expected: TransportPlan) -> None:
    """Fail closed unless the ordered texts are exactly the payload."""
    joined = "".join(texts)
    if len(joined) != expected.payload_chars or sha256_text(joined) != expected.payload_sha256:
        raise TransportIntegrityError("model-visible text differs from the payload")
    if expected.oversize and any(len(t) > CODEX_TURN_MAX_CHARS for t in texts):
        raise TransportIntegrityError("a transport chunk exceeds one Codex turn")


def _base64_len(raw_bytes: int) -> int:
    return 4 * ((raw_bytes + 2) // 3)


def image_size_px(data: bytes) -> tuple[int, int] | None:
    """Pixel size from the file header (PNG, JPEG, GIF, WebP VP8X); None when unreadable."""
    if data[:8] == b"\x89PNG\r\n\x1a\n" and len(data) >= 24:
        return int.from_bytes(data[16:20], "big"), int.from_bytes(data[20:24], "big")
    if data[:6] in (b"GIF87a", b"GIF89a") and len(data) >= 10:
        return int.from_bytes(data[6:8], "little"), int.from_bytes(data[8:10], "little")
    if data[:4] == b"RIFF" and data[8:16] == b"WEBPVP8X" and len(data) >= 30:
        return int.from_bytes(data[24:27], "little") + 1, int.from_bytes(data[27:30], "little") + 1
    if data[:3] == b"\xff\xd8\xff":
        index = 2
        while index + 9 < len(data):
            if data[index] != 0xFF:
                index += 1
                continue
            marker = data[index + 1]
            if marker in (0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF):
                return int.from_bytes(data[index + 7:index + 9], "big"), int.from_bytes(data[index + 5:index + 7], "big")
            if marker in (0xD8, 0x01) or 0xD0 <= marker <= 0xD7:
                index += 2
                continue
            index += 2 + int.from_bytes(data[index + 2:index + 4], "big")
    return None


def image_info(path: str) -> dict[str, Any]:
    data = Path(path).read_bytes()
    size = image_size_px(data)
    if size is None or min(size) <= 0:
        raise TransportIntegrityError(f"image pixel size unreadable — невозможно определить размеры: {path}")
    return {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data), "px": list(size)}


class PlanningImageCache:
    """Run-local metadata only; execution always rereads the actual files."""
    def __init__(self):
        self.rows = {}

    def __call__(self, path: str) -> dict[str, Any]:
        stat = Path(path).stat()
        stamp = (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
        previous = self.rows.get(path)
        if previous is None or previous[0] != stamp:
            self.rows[path] = (stamp, image_info(path))
        return self.rows[path][1]


def measure_request(payload: str, image_paths: Sequence[str], schema: dict[str, Any] | None = None, *,
                    selection: str, provider: str | None = None, stage: str = "Mapper",
                    read_image: Callable = image_info, codex_budget: int | None = None,
                    claude_budget: int | None = None) -> dict[str, Any]:
    """One local estimator for planning, admission and reporting. Never calls a provider.

    Paths must already be deduplicated by the shared payload builder. Token
    counts are estimates, not usage. Request bytes include a conservative
    JSON/wire framing reserve; the schema is included for ALL providers.
    """
    if selection not in {"codex", "claude"} or stage not in {"Mapper", "Miner"}:
        raise ValueError("unknown provider/stage for source measurement")
    if not isinstance(payload, str) or not payload:
        raise TransportIntegrityError("empty model payload")
    rows = [read_image(str(path)) for path in image_paths]
    payload_bytes = len(payload.encode("utf-8"))
    schema_bytes = len(json.dumps(schema, ensure_ascii=False).encode("utf-8")) if schema is not None else 0
    text_tokens = (payload_bytes + schema_bytes + 1) // 2
    base64_bytes = sum(_base64_len(row["bytes"]) for row in rows)
    # Quotes, escapes, content block headers and request settings. ASCII JSON
    # encoding is an upper bound even when the actual wire keeps UTF-8.
    request_bytes = len(json.dumps(payload).encode("utf-8")) + base64_bytes + 4096 + 512 * len(rows)
    if schema is not None:
        request_bytes += len(json.dumps(schema).encode("utf-8"))
    errors = []
    if selection == "codex":
        image_tokens = sum((((w + 31) // 32 * ((h + 31) // 32)) * 6 + 4) // 5 + 256
                           for w, h in (row["px"] for row in rows))
        budget = CODEX_MAPPER_INPUT_TOKENS if stage == "Mapper" else CODEX_MINER_INPUT_TOKENS
        version = CODEX_MAPPER_BUDGET_VERSION if stage == "Mapper" else CODEX_MINER_BUDGET_VERSION
        if codex_budget is not None:
            budget = codex_budget
            version += f"/{budget}"
        image_estimator = "original_32px_patches_times_1.2_plus_256"
        if text_tokens + image_tokens > budget:
            errors.append(f"вход {stage} превышает бюджет контекста Codex: оценка {text_tokens + image_tokens} "
                          f"токенов (текст и схема {text_tokens}, изображения {image_tokens}), бюджет {budget}")
    elif provider == "antigravity_cli_subscription":
        image_tokens = sum((row["px"][0] * row["px"][1] + 749) // 750 + 256 for row in rows)
        budget, version = ANTIGRAVITY_INPUT_BUDGET_TOKENS, ANTIGRAVITY_CONTEXT_BUDGET_VERSION
        image_estimator = "w_times_h_div_750_plus_256"
        if len(rows) > ANTIGRAVITY_MEDIA_COUNT_MAX:
            errors.append(f"{len(rows)} images in one call: above Antigravity limit {ANTIGRAVITY_MEDIA_COUNT_MAX}")
        if text_tokens + image_tokens > budget:
            errors.append(f"input estimate {text_tokens + image_tokens} tokens (text {text_tokens}, "
                          f"images {image_tokens}) exceeds the Antigravity input budget {budget} "
                          f"of the {ANTIGRAVITY_CONTEXT_WINDOW_TOKENS}-token context window")
    else:
        image_tokens = sum((row["px"][0] * row["px"][1] + 749) // 750 + 256 for row in rows)
        budget, version = CLAUDE_INPUT_BUDGET_TOKENS, CLAUDE_CONTEXT_BUDGET_VERSION
        if claude_budget is not None:
            # A tighter local cap (claude_pack.py); the CLI envelope below is unchanged.
            budget = min(claude_budget, CLAUDE_INPUT_BUDGET_TOKENS)
            version += f"/{budget}"
        image_estimator = "w_times_h_div_750_plus_256"
        for index, row in enumerate(rows, 1):
            if max(row["px"]) > CLAUDE_IMAGE_MAX_PX:
                errors.append(f"image {index} is {row['px'][0]}x{row['px'][1]} px: above {CLAUDE_IMAGE_MAX_PX} px "
                              "the provider CLI downscales the evidence")
        if len(rows) > CLAUDE_MEDIA_COUNT_MAX:
            errors.append(f"{len(rows)} images in one call: above {CLAUDE_MEDIA_COUNT_MAX} "
                          "the provider CLI silently removes the oldest images")
        if base64_bytes > CLAUDE_MEDIA_BASE64_BYTES_MAX:
            errors.append(f"{base64_bytes} base64 bytes of images in one call: above "
                          f"{CLAUDE_MEDIA_BASE64_BYTES_MAX} the provider CLI silently removes the oldest images")
        if request_bytes > CLAUDE_REQUEST_BYTES_MAX:
            errors.append(f"request of {request_bytes} bytes exceeds one provider request ({CLAUDE_REQUEST_BYTES_MAX})")
        if text_tokens + image_tokens > budget:
            errors.append(f"input estimate {text_tokens + image_tokens} tokens (text {text_tokens}, "
                          f"images {image_tokens}) exceeds the Claude input budget {budget} "
                          f"of the {CLAUDE_CONTEXT_WINDOW_TOKENS}-token context window")
    return {"version": version, "text_estimator": "utf8_bytes_div_2_including_schema",
            "image_estimator": image_estimator, "estimated_text_tokens": text_tokens,
            "estimated_image_tokens": image_tokens, "estimated_input_tokens": text_tokens + image_tokens,
            "input_budget_tokens": budget, "payload_bytes": payload_bytes, "schema_bytes": schema_bytes,
            "image_count": len(rows), "media_base64_bytes": base64_bytes,
            "estimated_request_bytes": request_bytes, "image_rows": rows, "fits": not errors, "errors": errors}


def plan_codex_mapper(payload: str, image_paths: Sequence[str], schema: dict[str, Any]) -> dict[str, Any]:
    return _plan_codex_context(payload, image_paths, schema, stage="Mapper")


def plan_codex_miner(payload: str, image_paths: Sequence[str], schema: dict[str, Any]) -> dict[str, Any]:
    return _plan_codex_context(payload, image_paths, schema, stage="Miner")


def _plan_codex_context(payload: str, image_paths: Sequence[str], schema: dict[str, Any], *,
                        stage: str) -> dict[str, Any]:
    """Estimate the whole input locally, including schema and images.

    UTF-8 bytes / 2 is a deliberately cautious heuristic for our OCR/JSON,
    not a tokenizer or a guarantee. Images use original 32px patch counts
    with the Astra 1.2 multiplier plus framing reserve; assuming high-detail
    resizing would underestimate CLI auto/original inputs. Never resize or
    trim evidence here. See docs/project_change_v3_mapper_portions.md.
    """
    measured = measure_request(payload, image_paths, schema, selection="codex", stage=stage)
    if not measured["fits"]:
        raise TransportIntegrityError("; ".join(measured["errors"]))
    return {k: measured[k] for k in ("version", "text_estimator", "image_estimator", "estimated_text_tokens",
                                    "estimated_image_tokens", "estimated_input_tokens", "input_budget_tokens")}


@dataclass(frozen=True)
class ClaudeTransportPlan:
    payload_sha256: str
    payload_chars: int
    payload_bytes: int
    images: tuple[dict[str, Any], ...]
    schema_bytes: int = 0
    estimated_request_bytes: int = 0

    transport = CLAUDE_TRANSPORT
    oversize = False  # no per-turn text limit: one user message, native context

    @property
    def media_base64_bytes(self) -> int:
        return sum(_base64_len(row["bytes"]) for row in self.images)

    @property
    def estimated_text_tokens(self) -> int:
        return (self.payload_bytes + self.schema_bytes + 1) // 2

    @property
    def estimated_image_tokens(self) -> int:
        return sum((row["px"][0] * row["px"][1] + 749) // 750 + 256 for row in self.images)

    @property
    def estimated_input_tokens(self) -> int:
        return self.estimated_text_tokens + self.estimated_image_tokens

    def receipt(self, image_paths: Sequence[str] = ()) -> dict[str, Any]:
        recompressed = [row["sha256"] for row in self.images if row["bytes"] > CLAUDE_IMAGE_PASSTHROUGH_BYTES]
        return {
            "provider_transport_version": CLAUDE_TRANSPORT_VERSION,
            "transport": self.transport,
            "oversize_transport_used": False,
            "oversize_strategy": "native_context_single_user_message",
            "model_visible_payload_sha256": self.payload_sha256,
            "model_visible_payload_size": self.payload_chars,
            "model_visible_payload_bytes": self.payload_bytes,
            "chunk_chars": [self.payload_chars],
            "chunk_sha256": [self.payload_sha256],
            "injected_history_items": 0,
            "images": len(self.images),
            "image_sha256": [row["sha256"] for row in self.images],
            "image_bytes": [row["bytes"] for row in self.images],
            "image_px": [row["px"] for row in self.images],
            "media_base64_bytes": self.media_base64_bytes,
            "schema_bytes": self.schema_bytes,
            "estimated_request_bytes": self.estimated_request_bytes,
            "media_envelope": {
                "count_max": CLAUDE_MEDIA_COUNT_MAX,
                "base64_bytes_max": CLAUDE_MEDIA_BASE64_BYTES_MAX,
                "image_max_px": CLAUDE_IMAGE_MAX_PX,
                "image_passthrough_bytes": CLAUDE_IMAGE_PASSTHROUGH_BYTES,
                "request_bytes_max": CLAUDE_REQUEST_BYTES_MAX,
            },
            "context_budget": {
                "version": CLAUDE_CONTEXT_BUDGET_VERSION,
                "text_estimator": "utf8_bytes_div_2_including_schema",
                "image_estimator": "w_times_h_div_750_plus_256",
                "estimated_text_tokens": self.estimated_text_tokens,
                "estimated_image_tokens": self.estimated_image_tokens,
                "estimated_input_tokens": self.estimated_input_tokens,
                "input_budget_tokens": CLAUDE_INPUT_BUDGET_TOKENS,
                "context_window_tokens": CLAUDE_CONTEXT_WINDOW_TOKENS,
            },
            # Not dropped and not resized: the provider CLI re-encodes these as JPEG.
            "images_reencoded_by_provider_cli": len(recompressed),
            "images_reencoded_by_provider_cli_sha256": recompressed,
            # The hashes above are of the ORIGINAL files we send.  After the CLI
            # re-encodes an image the model sees other bytes (same pixels size,
            # lossy JPEG), so byte identity is claimed only for the text and for
            # the images the CLI passes through.
            "image_transport_lossy": bool(recompressed),
            "image_byte_identity_after_provider": (
                "not_claimed_for_reencoded_images" if recompressed else "passthrough_expected"),
            "text_byte_identity_after_provider": "exact",
            "evidence_dropped": 0,
            "evidence_truncated": 0,
        }


def plan_claude(payload: str, image_paths: Sequence[str] = (),
                schema: dict[str, Any] | None = None) -> ClaudeTransportPlan:
    """Fail closed using the same measurement as the offline planner."""
    measured = measure_request(payload, image_paths, schema, selection="claude")
    if not measured["fits"]:
        raise TransportIntegrityError("; ".join(measured["errors"]))
    return ClaudeTransportPlan(sha256_text(payload), len(payload), measured["payload_bytes"],
                               tuple(measured["image_rows"]), measured["schema_bytes"],
                               measured["estimated_request_bytes"])


@dataclass(frozen=True)
class AntigravityTransportPlan(ClaudeTransportPlan):
    """Lossless file-backed transport plan for Antigravity CLI (``agy -p``)."""

    transport = ANTIGRAVITY_TRANSPORT
    oversize = False

    def receipt(self, image_paths: Sequence[str] = ()) -> dict[str, Any]:
        base = super().receipt(image_paths)
        return {
            **base,
            "provider_transport_version": ANTIGRAVITY_TRANSPORT_VERSION,
            "oversize_strategy": "file_backed_data_and_images_read_file",
            "media_envelope": {
                "count_max": ANTIGRAVITY_MEDIA_COUNT_MAX,
                "base64_bytes_max": None,
                "image_max_px": None,
                "request_bytes_max": None,
            },
            "context_budget": {
                **base["context_budget"],
                "version": ANTIGRAVITY_CONTEXT_BUDGET_VERSION,
                "input_budget_tokens": ANTIGRAVITY_INPUT_BUDGET_TOKENS,
                "context_window_tokens": ANTIGRAVITY_CONTEXT_WINDOW_TOKENS,
            },
            "images_reencoded_by_provider_cli": 0,
            "images_reencoded_by_provider_cli_sha256": [],
            "image_transport_lossy": False,
            "image_byte_identity_after_provider": "exact_local_file",
            "text_byte_identity_after_provider": "exact",
            "evidence_dropped": 0,
            "evidence_truncated": 0,
        }


def plan_antigravity(payload: str, image_paths: Sequence[str] = (),
                     schema: dict[str, Any] | None = None) -> AntigravityTransportPlan:
    """Fail closed against Antigravity limits (no Claude 24 MiB HTTP media envelope)."""
    measured = measure_request(payload, image_paths, schema, selection="claude",
                               provider="antigravity_cli_subscription")
    if not measured["fits"]:
        raise TransportIntegrityError("; ".join(measured["errors"]))
    return AntigravityTransportPlan(sha256_text(payload), len(payload), measured["payload_bytes"],
                                    tuple(measured["image_rows"]), measured["schema_bytes"],
                                    measured["estimated_request_bytes"])
