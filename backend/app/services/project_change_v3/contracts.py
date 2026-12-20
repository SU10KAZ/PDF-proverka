"""Versioned schemas and prompts for Project Comparison V3.

Self-contained production contracts. No Pair A/B schema limits.
No runtime imports from research trees.
"""
from __future__ import annotations

import hashlib
import os
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ENGINE_NAME = "projectchange_v3"
# 3.2.0: frozen-V3 packaging parity, semantic HM membership, fail-closed states,
# presentation adapter.  Prompts/model/reasoning unchanged.
# 3.3.0: lossless versioned provider transport for payloads above one Codex
#        turn (transport.py); per-call transport receipts in provenance.
# 3.4.0: one bounded Miner retry after an evidence-traceability rejection
#        (identical model-visible input, receipts of both attempts); per-call
#        token usage in the transport receipts (exec path: `codex exec --json`).
# 3.4.1: job state only — RUNNING names the working stage (mapping / region i
#        of n / dedupe) and a user cancel stops the run (FAILED, v3_cancelled).
#        What the model sees, and every result field, is unchanged from 3.4.0.
# 3.5.0: provider switch — EVERY model stage (Mapper, Miner, Dedupe) runs on
#        Claude Opus through the Claude Code CLI subscription transport.  The
#        prompts, schemas, source packaging, evidence selection, dedupe and
#        confidence rules are byte-for-byte those of 3.4.x; only the model and
#        the transport that carries the same payload changed.  A 3.5.x result
#        is never comparable call-for-call with a gpt-6-astra result.
# 3.5.1: technical isolation and persistence only — a call in which any model
#        besides claude-opus-5 took part is rejected (provider_auxiliary_model_used);
#        every accepted Miner region is checkpointed atomically at once, so a
#        later failure does not lose paid answers (the checkpoint is an internal
#        run artifact, never a published result; nothing resumes from it).
#        Prompts, schemas, packaging and every result field of 3.5.0 unchanged.
# 3.5.2: every completed Miner answer, accepted or rejected, is written to an
#        append-only run-scoped attempt store BEFORE validation decides anything;
#        the structural rejection is reported under separate codes
#        (MINER_PAGE_OUTSIDE_REGION / MINER_ONE_SIDED_PROJECTCHANGE) and gets the
#        same single identical retry as a provenance rejection.  The acceptance
#        rule, the prompts, the schemas and the packaging are unchanged.
# 3.6.0: explicit startup provider selection; algorithms and prompts unchanged.
# 3.7.0: provider-independent page coverage and claim-quality ledgers; bounded
#        unmatched-content review and independent source verification.  The
#        frozen Mapper, ordinary Miner and Dedupe contracts remain unchanged.
# 3.8.0: deterministic layers behind flags that are OFF by default (0 model calls):
#        lossless Dedupe merge (PROJECT_COMPARISON_V3_DEDUPE_LOSSLESS) and source checks
#        (source_checks.py: ABSENCE / NUMERIC / OPTION / DOCUMENTARY / TABLE_ROWS).
#        With every flag off the result is byte-identical to 3.7.0; prompts, schemas
#        and model calls are unchanged.
# 3.9.0: the model is chosen per run from an allowlist of profiles (``astra`` =
#        gpt-6-astra via Codex, ``opus55`` = claude-opus-5-5 via Claude Code CLI),
#        still ONE model for every stage of the run.  Without a choice the
#        startup default applies, so a run without it is identical to 3.8.0.
#        Prompts, schemas, packaging and validation are unchanged.
# 3.10.0: portioned Mapper (mapper_portions.py) — when Claude CLI cannot carry
#        the Mapper call whole (>100 images or >24 MiB of images), NEW is split
#        into portions (assembly projects, else page runs), OLD goes whole into
#        each; each answer is validated, then merged into one map of the same
#        schema.  A pair that fits one call is unchanged byte for byte.
# 3.12.0: explicit remaining-stage model handoff with donor call attribution.
# 3.13.0: Codex Mapper context budgeting and independent NEW portions; explicit
#         context-window failures, exact final portion preflight for both providers.
# 3.14.0: up to ten concurrent Miner sessions with ordered, durable results.
# 3.15.0: up to ten concurrent Mapper portions; save each answer before merging.
# 3.16.0: parallel unmatched/source review, durable answers, full review planning by default.
# 3.17.0: split oversized OLD and NEW inputs with complete page-pair coverage.
# 3.18.0: budget and split Miner inputs on Codex; reject compaction with a retained answer.
# 3.24.0: Claude calls are planned against a 1M-token context estimate (text
#         bytes/2 + w*h/750+256 per image, budget 950k): oversized Mapper portions
#         and Miner regions are split before sending instead of "Prompt is too long".
# 3.25.0: explicit model handoff after a completed Mapper and a zero-answer
#         Miner planning stop; per-run Miner budget and recoverable receipt lineage.
# 3.26.0: a completed run with failed review batches is resumable on the same model
#         (only the failed unmatched batches are called again; Dedupe and matching
#         verification answers are reused); TRANSIENT review failures retry after a pause.
# 3.27.0: offline costed Mapper/Miner planning; opt-in balanced full coverage,
#         all duplicate-image bindings, request identities and versioned recovery.
# 3.28.0: explicit experimental subject catalog/search mode with durable recovery.
# 3.28.1: stricter catalog evidence, one bounded correction and checked v1 recovery.
# 3.28.2: persist exact subject substage progress, including reused answers.
# 3.29.0: explicit subject-search model handoff; add the Sol 6.1 profile.
# 3.29.1: audited MD TEXT / TABLE evidence metadata resolution on exact sources.
# 3.30.0: layers behind flags that are OFF by default; with every flag off and the base prompt set the
#         result is that of 3.29.1 (only this version string differs):
#         * PROJECT_COMPARISON_V3_APPLY_VERIFICATION — verification verdicts reach the card, claim by claim
#           (verified_revision.py); PROJECT_COMPARISON_V3_VERIFY_ALL — every parameter and every statement
#           of a card without parameters is read independently;
#         * PROJECT_COMPARISON_V3_LEGIBLE_SOURCES — PDF text layer, legibility estimate and legible tiles
#           of large sheets for the Miner, the unmatched review and the verification, within the call
#           budget (source_legibility.py);
#         * PROJECT_COMPARISON_V3_SHEET_IDENTITY — the title of a sheet in three readings, corrected only
#           on two concordant sources (sheet_identity.py);
#         * PROJECT_COMPARISON_V3_TOC_INTEGRITY — contents of the volume as a register of sheets in every
#           Mapper call; a contents table is never cut between NEW portions (toc_register.py);
#         * PROJECT_COMPARISON_V3_CLAIM_GUARDS — limits of a conclusion (claim_guards.py);
#         * PROJECT_COMPARISON_V3_PROMPT_SET — base | r1 | a1 | a2 (prompts/<set>/).
# 3.31.0: Dedupe in batches when the cards of a pair exceed PROJECT_COMPARISON_V3_DEDUPE_BATCH_CHARS
#         (700 000 characters of compact cards by default): cards ordered by first OLD page, then first
#         NEW page, cut at an OLD page change; duplicates merge only inside a batch.  Each batch answer is
#         saved as it arrives and a same-model resume reuses it.  A pair that fits one call is unchanged.
ENGINE_VERSION = "3.31.0"
SCHEMA_VERSION = "projectchange_v3_schema/1"
# /3: MD is the complete text source; TEXT is authoritative, no raw PDF transcript.
# New prompts/source identity intentionally prevent mixing old-policy checkpoints.
SOURCE_PACKAGING_VERSION = "projectchange_v3_source_pack/3"
SOURCE_PAYLOAD_VERSION = "projectchange_v3_source_payload/2"  # every binding of a deduplicated image
# One model configuration for the whole run: no stage may use another model.
# Read once at process startup: a running analysis cannot change model halfway.
PROVIDER_SELECTION = os.environ.get("PROJECT_COMPARISON_V3_PROVIDER", "claude").strip().lower()
if PROVIDER_SELECTION not in {"claude", "codex"}:
    raise ValueError("PROJECT_COMPARISON_V3_PROVIDER must be claude or codex")
PROVIDER = "codex_cli_subscription" if PROVIDER_SELECTION == "codex" else "claude_code_cli_subscription"
MODEL = "gpt-6.2-astra" if PROVIDER_SELECTION == "codex" else "claude-opus-5"
ENGINE_VARIANT = "ProjectChange V3 / Astra 6.2" if PROVIDER_SELECTION == "codex" else "ProjectChange V3 / Opus"
REASONING = "xhigh"
THINKING = {"type": "reasoning" if PROVIDER_SELECTION == "codex" else "adaptive", "effort": REASONING}


# ---- Per-run model profile (3.9.0) --------------------------------------------
# The constants above stay the STARTUP DEFAULT.  A run may pick another profile
# from the allowlist. Mixed profiles specify a fixed model for each stage.
@dataclass(frozen=True)
class ModelProfile:
    key: str
    label: str
    selection: str  # "codex" | "claude"
    provider: str
    model: str
    engine_variant: str

    @property
    def reasoning(self) -> str:
        return profile_reasoning(self.key, self.model)

    @property
    def thinking(self) -> dict[str, str]:
        return {"type": "reasoning" if self.selection == "codex" else "adaptive", "effort": self.reasoning}

    @property
    def lane(self) -> str:
        """The subscription the run spends: queue lane of the portal (``codex`` | ``claude`` | ``gemini``).

        ``selection`` stays the planning family (Antigravity requests are planned with the Claude
        limits); the lane is the subscription, so Gemini runs never wait behind Claude runs.
        """
        return "gemini" if self.provider == "antigravity_cli_subscription" else self.selection


MODEL_PROFILES: dict[str, ModelProfile] = {
    "mixed63": ModelProfile("mixed63", "Codex · Стандартный", "codex",
                            "codex_cli_subscription", "gpt-6.3-astra", "ProjectChange V3 / Astra + Sol"),
    "mixed63_eco": ModelProfile("mixed63_eco", "Codex · Быстрый", "codex",
                                "codex_cli_subscription", "gpt-6.3-astra", "ProjectChange V3 / Astra + Sol Eco"),
    # Current choices (19.11.2026): Astra 6.2, Sol 6.2, Opus 5.5, Sonnet 5.5.
    # gpt-6.2-* are listed only by codex-cli >= 0.169; claude-sonnet-5-5 is
    # recognised by Claude Code >= 2.1.3xx (see claude_binary_for).
    "astra62": ModelProfile("astra62", "Astra 6.2 (gpt-6.2-astra)", "codex", "codex_cli_subscription",
                            "gpt-6.2-astra", "ProjectChange V3 / Astra 6.2"),
    "sol62": ModelProfile("sol62", "Sol 6.2 (gpt-6.2-sol)", "codex", "codex_cli_subscription",
                          "gpt-6.2-sol", "ProjectChange V3 / Sol 6.2"),
    "sonnet55": ModelProfile("sonnet55", "Sonnet 5.5 (claude-sonnet-5-5)", "claude", "claude_code_cli_subscription",
                             "claude-sonnet-5-5", "ProjectChange V3 / Sonnet 5.5"),
    # Earlier profiles stay registered: finished runs, resume and downstream
    # stages (consolidation, IT report) restore the model of their source run.
    "astra": ModelProfile("astra", "Astra 6 (gpt-6-astra)", "codex", "codex_cli_subscription",
                          "gpt-6-astra", "ProjectChange V3 / Astra"),
    "sol61": ModelProfile("sol61", "Sol 6.1 (gpt-6.1-sol)", "codex", "codex_cli_subscription",
                          "gpt-6.1-sol", "ProjectChange V3 / Sol 6.1"),
    "opus55": ModelProfile("opus55", "Opus 5.5 (claude-opus-5-5)", "claude", "claude_code_cli_subscription",
                           "claude-opus-5-5", "ProjectChange V3 / Opus 5.5"),
    # Model comparison of 27.11.2026 (experiments/projectchange_v3_models_20261127): a transport
    # adapter only — the same Claude CLI transport, prompts, schemas and packaging as opus55/sonnet55.
    # Not in the production menu (PROJECT_COMPARISON_V3_MODEL_CHOICES decides what a run may pick).
    "haiku55": ModelProfile("haiku55", "Haiku 5.5 (claude-haiku-5-5)", "claude", "claude_code_cli_subscription",
                            "claude-haiku-5-5", "ProjectChange V3 / Haiku 5.5"),
    # Antigravity stand of 09.12.2026 (antigravity_provider.py): Gemini 4 through ``agy -p`` of a Google AI
    # subscription, the highest effort of each model.  Requests are planned with the Claude limits
    # (selection "claude"); the provider field picks the transport and the queue lane ("gemini").
    # 10.12.2026: agy_neon and agy_neon_m may be listed in the production menu (PROJECT_COMPARISON_V3_MODEL_CHOICES).
    "agy_neon": ModelProfile("agy_neon", "Gemini 4 Neon XHigh (Antigravity)", "claude",
                             "antigravity_cli_subscription", "gemini-4-neon-xhigh", "ProjectChange V3 / Gemini 4 Neon"),
    "agy_neon_h": ModelProfile("agy_neon_h", "Gemini 4 Neon High (Antigravity)", "claude",
                               "antigravity_cli_subscription", "gemini-4-neon-high",
                               "ProjectChange V3 / Gemini 4 Neon High"),
    # 10.12.2026: the same Neon on Medium effort — comparable quality at ~4x lower quota/time.
    "agy_neon_m": ModelProfile("agy_neon_m", "Gemini 4 Neon Medium (Antigravity)", "claude",
                               "antigravity_cli_subscription", "gemini-4-neon-medium",
                               "ProjectChange V3 / Gemini 4 Neon Medium"),
    "agy_neon_l": ModelProfile("agy_neon_l", "Gemini 4 Neon Low (Antigravity)", "claude",
                               "antigravity_cli_subscription", "gemini-4-neon-low",
                               "ProjectChange V3 / Gemini 4 Neon Low"),
    "agy_carbon": ModelProfile("agy_carbon", "Gemini 4 Carbon High (Antigravity)", "claude",
                               "antigravity_cli_subscription", "gemini-4-carbon-high",
                               "ProjectChange V3 / Gemini 4 Carbon"),
    "agy_carbon_m": ModelProfile("agy_carbon_m", "Gemini 4 Carbon Medium (Antigravity)", "claude",
                                 "antigravity_cli_subscription", "gemini-4-carbon-medium",
                                 "ProjectChange V3 / Gemini 4 Carbon Medium"),
    "agy_hydrogen": ModelProfile("agy_hydrogen", "Gemini 4 Hydrogen XHigh (Antigravity)", "claude",
                                 "antigravity_cli_subscription", "gemini-4-hydrogen-xhigh",
                                 "ProjectChange V3 / Gemini 4 Hydrogen"),
    "agy_helium": ModelProfile("agy_helium", "Gemini Helium XHigh (Antigravity)", "claude",
                               "antigravity_cli_subscription", "gemini-helium-xhigh",
                               "ProjectChange V3 / Gemini Helium"),
    "agy_helium_h": ModelProfile("agy_helium_h", "Gemini Helium High (Antigravity)", "claude",
                                 "antigravity_cli_subscription", "gemini-helium-high",
                                 "ProjectChange V3 / Gemini Helium High"),
    "agy_helium_m": ModelProfile("agy_helium_m", "Gemini Helium Medium (Antigravity)", "claude",
                                 "antigravity_cli_subscription", "gemini-helium-medium",
                                 "ProjectChange V3 / Gemini Helium Medium"),
    "agy_helium_l": ModelProfile("agy_helium_l", "Gemini Helium Low (Antigravity)", "claude",
                                 "antigravity_cli_subscription", "gemini-helium-low",
                                 "ProjectChange V3 / Gemini Helium Low"),
    # The pre-3.9 Claude default; kept so PROVIDER=claude behaves exactly as before.
    "opus5": ModelProfile("opus5", "Opus 5 (claude-opus-5)", "claude", "claude_code_cli_subscription",
                          "claude-opus-5", "ProjectChange V3 / Opus"),
}

# UI grouping for profiles that share one model and differ only by thinking level.
# Kept outside ModelProfile so asdict(profile) stays byte-for-byte compatible with checkpoints.
PROFILE_THINKING_GROUPS: dict[str, tuple[str, str, str]] = {
    "agy_neon": ("agy_neon", "Gemini 4 Neon (Antigravity)", "XHigh"),
    "agy_neon_m": ("agy_neon", "Gemini 4 Neon (Antigravity)", "Medium"),
}


def profile_reasoning(key: str, model: str) -> str:
    """Thinking effort for a profile: explicit UI group, model suffix, or global REASONING."""
    group = PROFILE_THINKING_GROUPS.get(key)
    if group is not None:
        return group[2].lower()
    for suffix in ("xhigh", "high", "medium", "low"):
        if str(model or "").endswith(f"-{suffix}"):
            return suffix
    return REASONING


def _codex_choices(key: str) -> tuple[str, ...]:
    # The same environment file is used by older releases during rollback.
    if key == "sol62" and os.environ.get("PROJECT_COMPARISON_V3_CODEX_MODES", "").strip() == "1":
        return ("mixed63", "mixed63_eco")
    return (key,)


def _startup_default_key() -> str:
    """The installation default: ``PROJECT_COMPARISON_V3_DEFAULT_PROFILE`` or the provider's legacy default.

    Unknown keys fail at startup instead of silently falling back to another model.
    """
    raw = os.environ.get("PROJECT_COMPARISON_V3_DEFAULT_PROFILE", "").strip().lower()
    if not raw:
        return "astra62" if PROVIDER_SELECTION == "codex" else "opus5"
    if raw not in MODEL_PROFILES:
        raise ValueError(f"PROJECT_COMPARISON_V3_DEFAULT_PROFILE: unknown profile {raw!r}")
    return _codex_choices(raw)[0]


DEFAULT_PROFILE_KEY = _startup_default_key()


def profile_choices() -> list[ModelProfile]:
    """Profiles the UI may offer: ``PROJECT_COMPARISON_V3_MODEL_CHOICES`` (comma list).

    The startup default is always offered and listed first; unknown keys fail
    loudly instead of silently vanishing from the menu.
    """
    raw = os.environ.get("PROJECT_COMPARISON_V3_MODEL_CHOICES", "")
    keys = [key.strip().lower() for key in raw.split(",") if key.strip()]
    unknown = [key for key in keys if key not in MODEL_PROFILES]
    if unknown:
        raise ValueError(f"PROJECT_COMPARISON_V3_MODEL_CHOICES: unknown profiles {unknown}")
    ordered = dict.fromkeys([DEFAULT_PROFILE_KEY, *(choice for key in keys for choice in _codex_choices(key))])
    return [MODEL_PROFILES[key] for key in ordered]


def resolve_profile(key: str | None, *, donor: bool = False) -> ModelProfile:
    """The profile a run asked for; ``None`` is the startup default.

    ``donor=True``: the model of a source run being resumed. It stays usable after the
    installation removed it from the menu, so an unfinished run is completed on its own model.
    """
    if donor and key in MODEL_PROFILES:
        return MODEL_PROFILES[key]
    if not key:
        return MODEL_PROFILES[DEFAULT_PROFILE_KEY]
    allowed = {profile.key: profile for profile in profile_choices()}
    if key not in allowed:
        raise ValueError(f"model profile {key!r} is not allowed on this installation")
    return allowed[key]


_ACTIVE_PROFILE: ContextVar[ModelProfile | None] = ContextVar("projectchange_v3_model_profile", default=None)


def active_profile() -> ModelProfile:
    return _ACTIVE_PROFILE.get() or MODEL_PROFILES[DEFAULT_PROFILE_KEY]


@contextmanager
def use_profile(profile: ModelProfile):
    """Bind one profile to the current run (the engine runs in one thread)."""
    token = _ACTIVE_PROFILE.set(profile)
    try:
        yield profile
    finally:
        _ACTIVE_PROFILE.reset(token)

_PROMPTS_DIR = Path(__file__).resolve().parent / "prompts"


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


# 3.30.0: prompt set of the process (like the provider, read once at startup).  ``base`` is the text of
# 3.29.1 byte for byte; a set overrides only the prompts it has a file for (``prompts/<set>/<name>``):
#   r1 — the Miner prompt frozen in the A–D experiment (legible sources, no other rule changed);
#   a1 — r1 plus the limits of a conclusion (added/removed requirement, absence on one board, contents
#        of the volume), the Mapper / unmatched / verification prompts that know the same material;
#   a2 — a1 plus the verification rule on the recognised text: structured MD is a strong source, not ground
#        truth; where the image or the PDF text layer is readable they decide (tested as «mdfix», 30.11.2026).
#        A set falls back to its parent (a2 → a1 → base) for the prompts it does not override.
PROMPT_SET = os.environ.get("PROJECT_COMPARISON_V3_PROMPT_SET", "base").strip().lower() or "base"
_PROMPT_SET_PARENT = {"r1": "base", "a1": "base", "a2": "a1"}
if PROMPT_SET not in {"base", *_PROMPT_SET_PARENT}:
    raise ValueError("PROJECT_COMPARISON_V3_PROMPT_SET must be base, r1, a1 or a2")


def _load_prompt(name: str) -> str:
    current = PROMPT_SET
    while current != "base":
        override = _PROMPTS_DIR / current / name
        if override.is_file():
            return override.read_text(encoding="utf-8")
        current = _PROMPT_SET_PARENT[current]
    return (_PROMPTS_DIR / name).read_text(encoding="utf-8")


MAPPER_PROMPT = _load_prompt("MAPPER_PROMPT.txt")
MINER_PROMPT = _load_prompt("MINER_PROMPT.txt")
DEDUPE_PROMPT = _load_prompt("DEDUPE_PROMPT.txt")
UNMATCHED_PROMPT = _load_prompt("UNMATCHED_PROMPT.txt")
VERIFY_PROMPT = _load_prompt("VERIFY_PROMPT.txt")

MAPPER_PROMPT_SHA256 = _sha256_text(MAPPER_PROMPT)
MINER_PROMPT_SHA256 = _sha256_text(MINER_PROMPT)
DEDUPE_PROMPT_SHA256 = _sha256_text(DEDUPE_PROMPT)
UNMATCHED_PROMPT_SHA256 = _sha256_text(UNMATCHED_PROMPT)
VERIFY_PROMPT_SHA256 = _sha256_text(VERIFY_PROMPT)

MAPPER_PROMPT_VERSION = MAPPER_PROMPT_SHA256
MINER_PROMPT_VERSION = MINER_PROMPT_SHA256
DEDUPE_PROMPT_VERSION = DEDUPE_PROMPT_SHA256
DEDUPE_VERSION = DEDUPE_PROMPT_SHA256


def obj(**properties: Any) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": properties,
        "required": list(properties),
        "additionalProperties": False,
    }


S = {"type": "string"}
N = {"type": "number", "minimum": 0, "maximum": 1}
STRINGS = {"type": "array", "items": S}
PAGES = {"type": "array", "items": {"type": "integer", "minimum": 1}}
PAIR_ID = {"type": "string", "minLength": 1}

BLOCK_REF = obj(
    side={"type": "string", "enum": ["OLD", "NEW"]},
    physical_page={"type": "integer", "minimum": 1},
    block_id=S,
    block_type={"type": "string", "enum": ["TEXT", "TABLE", "GRAPHIC"]},
    relevance=S,
)
REGION = obj(
    region_id=S,
    old_pages=PAGES,
    new_pages=PAGES,
    engineering_domain=S,
    scope=S,
    locations=STRINGS,
    reason_for_correspondence=S,
    important_text_blocks={"type": "array", "items": BLOCK_REF},
    important_table_blocks={"type": "array", "items": BLOCK_REF},
    important_graphic_blocks={"type": "array", "items": BLOCK_REF},
    confidence=N,
)
MAP_SCHEMA = obj(
    pair=PAIR_ID,
    regions={"type": "array", "items": REGION},
    unmatched_old=PAGES,
    unmatched_new=PAGES,
    coverage_notes=STRINGS,
)
DETAIL = obj(name=S, old_value=S, new_value=S, unit=S, location=S)
EVIDENCE = obj(
    side={"type": "string", "enum": ["OLD", "NEW"]},
    source_pdf=S,
    physical_page={"type": "integer", "minimum": 1},
    block_id=S,
    block_type={"type": "string", "enum": ["TEXT", "TABLE", "GRAPHIC"]},
    bbox={"type": "array", "items": {"type": "number"}, "minItems": 4, "maxItems": 4},
    crop_ref=S,
    relevant_fragment=S,
    evidence_role=S,
)
PROJECTCHANGE = obj(
    projectchange_id=S,
    engineering_subject=S,
    scope=S,
    locations=STRINGS,
    change_summary=S,
    old_state=S,
    new_state=S,
    changed_parameters={"type": "array", "items": DETAIL},
    old_pages=PAGES,
    new_pages=PAGES,
    evidence_items={"type": "array", "items": EVIDENCE},
    modalities={
        "type": "array",
        "items": {"type": "string", "enum": ["TEXT", "TABLE", "GRAPHIC"]},
    },
    confidence=N,
    why_one_event=S,
)
HINT = obj(
    hint_id=S,
    kind={"type": "string", "enum": ["UNRESOLVED_HINT", "SOURCE_CONFLICT"]},
    engineering_subject=S,
    suspected_change=S,
    old_pages=PAGES,
    new_pages=PAGES,
    evidence_items={"type": "array", "items": EVIDENCE},
    missing_proof_or_conflict=S,
)
MINER_SCHEMA = obj(
    pair=PAIR_ID,
    region_id=S,
    projectchanges={"type": "array", "items": PROJECTCHANGE},
    unresolved_hints={"type": "array", "items": HINT},
    coverage_notes=STRINGS,
)
DEDUPE_ITEM = obj(
    decision={"type": "string", "enum": ["KEEP_SEPARATE", "MERGE_DUPLICATES"]},
    projectchange_ids=STRINGS,
    reason=S,
)
DEDUPE_SCHEMA = obj(
    pair=PAIR_ID,
    decisions={"type": "array", "items": DEDUPE_ITEM},
    notes=STRINGS,
)

PROMPT_HASHES = {
    "MAPPER_PROMPT.txt": MAPPER_PROMPT_SHA256,
    "MINER_PROMPT.txt": MINER_PROMPT_SHA256,
    "DEDUPE_PROMPT.txt": DEDUPE_PROMPT_SHA256,
    "UNMATCHED_PROMPT.txt": UNMATCHED_PROMPT_SHA256,
    "VERIFY_PROMPT.txt": VERIFY_PROMPT_SHA256,
}

VERIFICATION_RESULT = obj(
    work_item_id=S,
    verdict={"type": "string", "enum": ["CONFIRMED", "CORRECTED", "CONFLICT", "UNREADABLE"]},
    old_value=S,
    new_value=S,
    unit=S,
    explanation=S,
    evidence_refs={
        "type": "array",
        "items": obj(
            side={"type": "string", "enum": ["OLD", "NEW"]},
            physical_page={"type": "integer", "minimum": 1},
            block_id=S,
        ),
    },
)
VERIFICATION_SCHEMA = obj(
    pair=PAIR_ID,
    results={"type": "array", "items": VERIFICATION_RESULT},
)

# ---------------------------------------------------------------------------
# V3.1-B COMPACT MINER OUTPUT — research only, OFF by default
# (``PROJECT_COMPARISON_V31_COMPACT_MINER=1``; see source_ref.py).
#
# The model sees the SAME region input as V3.  It no longer echoes the source
# metadata of each evidence item (source_pdf / block_type / bbox / crop_ref)
# nor the card index (modalities / old_pages / new_pages): it cites a block by
# side + physical_page + block_id, and the expander restores the rest from the
# run's source package, fail-closed.  After expansion the answer has the V3
# MINER_SCHEMA shape and goes through the unchanged V3 validator/dedupe/result.
# Nothing above this block is changed by it.
# ---------------------------------------------------------------------------
MINER_FORMAT_V3 = "V3"
MINER_FORMAT_V31_COMPACT = "V3.1_COMPACT"
MINER_V31_SCHEMA_VERSION = "projectchange_v31_compact_miner_schema/option2"
MINER_V31_EXPANSION_VERSION = "projectchange_v31_source_ref_expansion/1"
MINER_PROMPT_V31 = _load_prompt("MINER_PROMPT_V31.txt")
MINER_PROMPT_V31_SHA256 = _sha256_text(MINER_PROMPT_V31)

EVIDENCE_REF_V31 = obj(
    side={"type": "string", "enum": ["OLD", "NEW"]},
    physical_page={"type": "integer", "minimum": 1},
    block_id=S,
    relevant_fragment=S,
    evidence_role=S,
)
PROJECTCHANGE_V31 = obj(
    projectchange_id=S,
    engineering_subject=S,
    scope=S,
    locations=STRINGS,
    change_summary=S,
    old_state=S,
    new_state=S,
    changed_parameters={"type": "array", "items": DETAIL},
    evidence_items={"type": "array", "items": EVIDENCE_REF_V31},
    confidence=N,
    why_one_event=S,
)
# Hints keep their model-declared pages: a hint may point at a page exactly
# because the proof is missing there.
HINT_V31 = obj(
    hint_id=S,
    kind={"type": "string", "enum": ["UNRESOLVED_HINT", "SOURCE_CONFLICT"]},
    engineering_subject=S,
    suspected_change=S,
    old_pages=PAGES,
    new_pages=PAGES,
    evidence_items={"type": "array", "items": EVIDENCE_REF_V31},
    missing_proof_or_conflict=S,
)
MINER_SCHEMA_V31 = obj(
    pair=PAIR_ID,
    region_id=S,
    projectchanges={"type": "array", "items": PROJECTCHANGE_V31},
    unresolved_hints={"type": "array", "items": HINT_V31},
    coverage_notes=STRINGS,
)
