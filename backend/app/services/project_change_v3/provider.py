"""Production provider adapter for ProjectChange V3."""
from __future__ import annotations

import os

import hashlib
import json
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Protocol

from .contracts import PROVIDER_SELECTION

_lock = threading.Lock()
_test_provider = None


class ProviderError(RuntimeError):
    def __init__(self, code: str, message: str = ""):
        super().__init__(message or code)
        self.code = code
        self.message = message or code


class V3Provider(Protocol):
    def complete(
        self,
        *,
        stage: str,
        call_id: str,
        pair_id: str,
        prompt: str,
        data: Any,
        schema: dict[str, Any],
        images: list[dict[str, Any]],
    ) -> dict[str, Any]:
        ...


def build_codex_payload(
    prompt: str,
    data: Any,
    images: list[dict[str, Any]],
    *,
    compaction_receipt: dict[str, Any] | None = None,
    image_digest=None,
) -> tuple[str, list[str], list[dict[str, Any]]]:
    """Exact model-visible payload, shared by admission and provider execution.

    Images are identified by CONTENT (SHA256), not by path: two crops with
    identical bytes are one model image, as in the frozen experiment.  Labels
    are numbered in first-seen order. Large repeated source strings use a
    readable dictionary after a verified lossless local round trip.
    """
    labels: list[dict[str, Any]] = []
    image_paths: list[str] = []
    image_numbers: dict[str, int] = {}
    for row in images:
        path = str(row.get("path") or "")
        if not path:
            raise ProviderError("image_path_missing", "V3 image row has no path")
        digest = image_digest(path) if image_digest else hashlib.sha256(Path(path).read_bytes()).hexdigest()
        if digest not in image_numbers:
            image_paths.append(path)
            image_numbers[digest] = len(image_paths)
        # One bitmap can belong to several pages/blocks (including both sides).
        # Deduplicate the bytes, never the source bindings.
        labels.append({**dict(row.get("label") or {}), "image": image_numbers[digest]})
    from .source_compaction import compact

    source, receipt = compact(data)
    if compaction_receipt is not None:
        compaction_receipt.update(receipt)
    payload = (
        prompt
        + "\nIMAGES:\n"
        + json.dumps(labels, ensure_ascii=False)
        + "\nSOURCE DATA:\n"
        + json.dumps(source, ensure_ascii=False)
    )
    return payload, image_paths, labels


_USAGE_KEYS = {
    "input_tokens": ("input_tokens", "inputTokens"),
    "cached_input_tokens": ("cached_input_tokens", "cachedInputTokens"),
    "output_tokens": ("output_tokens", "outputTokens"),
    "reasoning_output_tokens": ("reasoning_output_tokens", "reasoningOutputTokens"),
}


def normalized_usage(usage: dict[str, Any] | None) -> dict[str, int] | None:
    """Token usage of one call in one shape for both transports (None: not reported)."""
    if not usage:
        return None
    return {
        key: int(next((usage[a] for a in aliases if usage.get(a) is not None), 0) or 0)
        for key, aliases in _USAGE_KEYS.items()
    }


@dataclass
class FakeProvider:
    handlers: dict[str, Callable[..., dict[str, Any]]] = field(default_factory=dict)
    calls: list[dict[str, Any]] = field(default_factory=list)

    def complete(
        self,
        *,
        stage: str,
        call_id: str,
        pair_id: str,
        prompt: str,
        data: Any,
        schema: dict[str, Any],
        images: list[dict[str, Any]],
    ) -> dict[str, Any]:
        self.calls.append(
            {
                "stage": stage,
                "call_id": call_id,
                "pair_id": pair_id,
                "images": len(images),
                "prompt_chars": len(prompt),
            }
        )
        handler = self.handlers.get(stage)
        if handler is None:
            raise ProviderError("fake_handler_missing", f"No fake handler for stage={stage}")
        return handler(
            call_id=call_id,
            pair_id=pair_id,
            data=data,
            schema=schema,
            images=images,
        )


def normalized_claude_usage(usage: dict[str, Any] | None, wire: dict[str, Any] | None = None) -> dict[str, int] | None:
    """Claude usage in the receipt shape of the engine (None: not reported).

    ``input_tokens`` is everything the model read (fresh + cache writes + cache
    reads, summed over the requests the CLI made for this call); thinking is
    billed inside ``output_tokens`` and reported separately only when the CLI
    says how much of it there was.
    """
    if not usage:
        return None
    details = usage.get("output_tokens_details") if isinstance(usage.get("output_tokens_details"), dict) else {}
    return {
        "input_tokens": sum(int(usage.get(key) or 0) for key in (
            "input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens")),
        "cached_input_tokens": int(usage.get("cache_read_input_tokens") or 0),
        "output_tokens": int(usage.get("output_tokens") or 0),
        "reasoning_output_tokens": int(details.get("thinking_tokens") or 0),
    }


# Provider codes the engine reports for a Claude call the gateway rejected.
_CLAUDE_FAILURE_CODES = {
    "CANCELLED": "provider_cancelled",
    "TIMEOUT": "provider_timeout",
    "MODEL_MISMATCH": "provider_model_mismatch",
    "ISOLATION_BREACH": "provider_isolation_breach",
    "AUXILIARY_MODEL_USED": "provider_auxiliary_model_used",
    "EFFORT_IGNORED": "provider_effort_ignored",
    "NO_STRUCTURED_OUTPUT": "provider_no_structured_output",
}


@dataclass
class ClaudeOpusProvider:
    """Every V3 model stage on Claude Opus through the Claude Code CLI.

    One model, one effort level, no fallback model: a call answered by any
    other model is rejected by the gateway, never accepted under this name.
    """
    provider: str = "claude_code_cli_subscription"
    model: str = "claude-opus-5"
    reasoning: str = "xhigh"
    timeout_s: int = 3600
    # Pinned CLI of this provider; None = the shared STAGE_COMPARISON_AI_CLAUDE_BIN.
    binary: str | None = None
    call_count: int = 0
    # Receipt of the latest call, set BEFORE the provider is contacted, so a
    # refused or failed call is receipted too.
    last_transport: dict[str, Any] | None = None
    # Run control of the pair (gateway CancelToken): a user cancel kills the
    # CLI session of the call in flight.  Never part of what the model sees.
    cancel_token: Any = None
    # What the provider answered in the latest call, even when the answer was
    # then rejected (schema, auxiliary model): the engine keeps paid answers.
    last_response: Any = None

    def complete(
        self,
        *,
        stage: str,
        call_id: str,
        pair_id: str,
        prompt: str,
        data: Any,
        schema: dict[str, Any],
        images: list[dict[str, Any]],
    ) -> dict[str, Any]:
        from backend.app.services.stage_comparison.ai.gateway import (
            GatewayCancelled,
            GatewayError,
            call_claude_multimodal,
        )

        from . import transport

        self.last_transport = None
        self.last_response = None
        try:
            import jsonschema
        except ImportError as exc:
            # The answer could not be validated: refuse before any model call.
            raise ProviderError(
                "schema_validator_unavailable",
                "jsonschema is not installed in this runtime; no model call was made",
            ) from exc
        # Share the exact same serialization with Codex and admission planning.
        compaction = {}
        payload, image_paths, _labels = build_codex_payload(prompt, data, images, compaction_receipt=compaction)
        try:
            plan = transport.plan_claude(payload, image_paths, schema)
        except transport.TransportIntegrityError as exc:
            raise ProviderError("transport_integrity", str(exc)) from exc
        self.last_transport = {
            **plan.receipt(image_paths),
            "provider": self.provider,
            "model": self.model,
            "reasoning": self.reasoning,
            **({"source_compaction": compaction} if compaction else {}),
        }
        from . import claude_pack
        if claude_pack.is_miner_packet(stage, data):
            # A packet of Miner regions (claude_pack.py) is capped below the call budget.
            measured = transport.measure_request(payload, image_paths, schema, selection="claude",
                                                 provider=self.provider, stage="Miner",
                                                 claude_budget=claude_pack.MINER_BUDGET)
            self.last_transport["packet_budget"] = {k: v for k, v in measured.items() if k != "image_rows"}
            if not measured["fits"]:
                raise ProviderError("claude_pack_budget_exceeded",
                                    "Пакет Miner превышает бюджет пакета Claude: " + "; ".join(measured["errors"]))
        try:
            result, wire = call_claude_multimodal(
                payload,
                model=self.model,
                schema=schema,
                reasoning_level=self.reasoning,
                images=image_paths,
                timeout_s=self.timeout_s,
                run_id=call_id,
                cancel=self.cancel_token,
                binary=self.binary,
            )
        except GatewayCancelled as exc:
            raise ProviderError("provider_cancelled", str(exc)) from exc
        except GatewayError as exc:
            raise ProviderError("provider_gateway_error", str(exc)) from exc
        except Exception as exc:
            raise ProviderError("provider_exception", f"{type(exc).__name__}: {exc}") from exc

        self.call_count += 1
        sent = dict(wire.get("sent") or {})
        delivered = (sent.get("text_sha256") == plan.payload_sha256
                     and list(sent.get("image_sha256") or []) == [row["sha256"] for row in plan.images])
        # The per-image lists are already in the plan receipt, hash for hash.
        self.last_transport["wire"] = {**wire, "sent": {k: v for k, v in sent.items()
                                                       if k not in ("image_sha256", "image_bytes")}}
        self.last_response = result.parsed
        self.last_transport["usage"] = normalized_claude_usage(result.usage, wire)
        self.last_transport["provider_ok"] = bool(result.ok)
        self.last_transport["sent_equals_planned"] = delivered
        self.last_transport["text_payload_sha256_verified"] = sent.get("text_sha256") == plan.payload_sha256
        self.last_transport["assistant_models"] = list(wire.get("assistant_models") or [])
        self.last_transport["auxiliary_models"] = list(wire.get("auxiliary_models") or [])
        if not delivered:
            raise ProviderError("transport_integrity", "what was sent differs from the planned payload or images")
        if not result.ok or not isinstance(result.parsed, dict):
            kind = result.error_kind or "provider_failed"
            raise ProviderError(
                _CLAUDE_FAILURE_CODES.get(kind, kind),
                result.error or "empty_or_invalid_provider_response",
            )
        if self.last_transport["auxiliary_models"]:
            # The gateway already refuses such a call; this line keeps the rule
            # even for a gateway that forgot it: evidence goes to one model only.
            raise ProviderError(
                "provider_auxiliary_model_used",
                f"models besides {self.model} took part in the call: {self.last_transport['auxiliary_models']}",
            )
        try:
            jsonschema.validate(result.parsed, schema)
        except Exception as exc:
            raise ProviderError("schema_invalid", str(exc)) from exc
        return result.parsed


@dataclass
class CodexProvider:
    """The gpt-6-astra transport, selected explicitly at process startup."""
    provider: str = "codex_cli_subscription"
    model: str = "gpt-6-astra"
    reasoning: str = "xhigh"
    timeout_s: int = 3600
    call_count: int = 0
    # Receipt of the latest call (set before the provider is contacted, so a
    # failed call is receipted too): transport version, lossless-split hashes.
    last_transport: dict[str, Any] | None = None
    # Run control of the pair (gateway CancelToken): a user cancel kills the
    # CLI session of the call in flight.  Never part of what the model sees.
    cancel_token: Any = None
    # Completed answers also belong in the run-scoped Miner attempt store.
    last_response: Any = None

    def complete(
        self,
        *,
        stage: str,
        call_id: str,
        pair_id: str,
        prompt: str,
        data: Any,
        schema: dict[str, Any],
        images: list[dict[str, Any]],
    ) -> dict[str, Any]:
        from backend.app.services.stage_comparison.ai.gateway import (
            GatewayCancelled,
            GatewayError,
            call_codex,
            call_codex_app_server,
        )

        from . import transport

        self.last_transport = None
        self.last_response = None
        try:
            import jsonschema
        except ImportError as exc:
            # The answer could not be validated: refuse before any model call.
            raise ProviderError(
                "schema_validator_unavailable",
                "jsonschema is not installed in this runtime; no model call was made",
            ) from exc
        compaction = {}
        payload, image_paths, _labels = build_codex_payload(prompt, data, images, compaction_receipt=compaction)
        try:
            plan = transport.plan(payload)
        except transport.TransportIntegrityError as exc:
            raise ProviderError("transport_integrity", str(exc)) from exc
        from .contracts import active_profile
        from . import mixed
        route = mixed.routes(active_profile().key)
        model = route.get(stage, self.model)
        expanded = bool(route) and stage in ("MINING", "SOURCE_VERIFICATION", mixed.RECHECK)
        self.last_transport = {**plan.receipt(image_paths), "provider": self.provider,
                               "model": model, "reasoning": self.reasoning,
                               **({"source_compaction": compaction} if compaction else {})}
        if expanded:
            measured = transport.measure_request(payload, image_paths, schema, selection="codex",
                                                 stage="Miner", codex_budget=mixed.BUDGET)
            if not measured["fits"] or plan.oversize:
                raise ProviderError("mixed_budget_exceeded", "Пакет превышает бюджет Codex")
            self.last_transport["context_budget"] = {k: v for k, v in measured.items() if k != "image_rows"}
            self.last_transport["context_window"] = mixed.WINDOW
        elif stage == "MAPPING":
            try:
                self.last_transport["context_budget"] = transport.plan_codex_mapper(payload, image_paths, schema)
            except transport.TransportIntegrityError as exc:
                raise ProviderError("mapper_context_budget_exceeded", str(exc)) from exc
        elif stage == "MINING":
            try:
                self.last_transport["context_budget"] = transport.plan_codex_miner(payload, image_paths, schema)
            except transport.TransportIntegrityError as exc:
                raise ProviderError("miner_context_budget_exceeded", str(exc)) from exc
        try:
            if plan.oversize:
                # Never shortened: exact ordered chunks, see transport.py.
                result, wire = call_codex_app_server(
                    plan.chunks[:-1],
                    plan.chunks[-1],
                    model=model,
                    expected_text_sha256=plan.payload_sha256,
                    schema=schema,
                    reasoning_level=self.reasoning,
                    timeout_s=self.timeout_s,
                    images=image_paths,
                    run_id=call_id,
                    cyber_access_program=transport.OVERSIZE_CYBER_ACCESS_PROGRAM,
                    cancel=self.cancel_token,
                )
                self.last_transport["wire"] = wire
            else:
                result = call_codex(
                    payload,
                    model=model,
                    schema=schema,
                    reasoning_level=self.reasoning,
                    timeout_s=self.timeout_s,
                    images=image_paths,
                    retries=0,
                    **({"context_window": mixed.WINDOW} if expanded else {}),
                    run_id=call_id,
                    json_events=True,  # token usage for the receipt; answer only from -o
                    cancel=self.cancel_token,
                )
        except GatewayCancelled as exc:
            raise ProviderError("provider_cancelled", str(exc)) from exc
        except GatewayError as exc:
            raise ProviderError("provider_gateway_error", str(exc)) from exc
        except Exception as exc:
            raise ProviderError("provider_exception", f"{type(exc).__name__}: {exc}") from exc

        self.call_count += 1
        self.last_response = result.parsed
        self.last_transport["usage"] = normalized_usage(result.usage)
        self.last_transport["provider_ok"] = bool(result.ok)
        if not result.ok or not isinstance(result.parsed, dict):
            self.last_transport["provider_error_kind"] = result.error_kind
            raise ProviderError(
                result.error_kind or "provider_failed",
                result.error or "empty_or_invalid_provider_response",
            )
        try:
            jsonschema.validate(result.parsed, schema)
        except Exception as exc:
            raise ProviderError("schema_invalid", str(exc)) from exc
        return result.parsed


def set_test_provider(provider) -> None:
    global _test_provider
    with _lock:
        _test_provider = provider


def get_provider():
    with _lock:
        if _test_provider is not None:
            return _test_provider
    # Frozen startup configuration, no automatic fallback between models.
    # One profile per run (contracts.use_profile); no automatic fallback between models.
    from .contracts import active_profile
    profile = active_profile()
    if profile.provider == "antigravity_cli_subscription":
        from .antigravity_provider import AntigravityProvider
        return AntigravityProvider(model=profile.model, reasoning=profile.reasoning)
    if profile.selection == "codex":
        return CodexProvider(model=profile.model)
    return ClaudeOpusProvider(model=profile.model, binary=claude_binary_for(profile))


def claude_binary_for(profile) -> str | None:
    """Pinned Claude CLI of V3 (``PROJECT_COMPARISON_V3_CLAUDE_BIN``).

    claude-opus-5-5 answers 400 «requires 2.1.280» on the shared pinned 2.1.270,
    so V3 may pin its own CLI without moving every other Claude consumer.
    A profile may pin its own CLI with ``PROJECT_COMPARISON_V3_CLAUDE_BIN_<KEY>``
    (e.g. ``..._SONNET55``): claude-sonnet-5-5 is unknown to 2.1.283
    (``unrecognized_model``), while Opus 5.5 stays on the CLI it was checked on.
    """
    if profile.selection != "claude":
        return None
    own = os.environ.get(f"PROJECT_COMPARISON_V3_CLAUDE_BIN_{profile.key.upper()}", "").strip()
    return own or os.environ.get("PROJECT_COMPARISON_V3_CLAUDE_BIN", "").strip() or None


def reset_test_provider() -> None:
    set_test_provider(None)
