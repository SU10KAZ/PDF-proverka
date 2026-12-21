"""Technical provenance for V3 production artifacts."""
from __future__ import annotations

from typing import Any

from .contracts import (
    DEDUPE_PROMPT_SHA256,
    DEDUPE_VERSION,
    ENGINE_NAME,
    ENGINE_VERSION,
    MAPPER_PROMPT_SHA256,
    MAPPER_PROMPT_VERSION,
    MINER_PROMPT_SHA256,
    MINER_PROMPT_VERSION,
    PROMPT_SET,
    REASONING,
    SCHEMA_VERSION,
    SOURCE_PACKAGING_VERSION,
    SOURCE_PAYLOAD_VERSION,
    UNMATCHED_PROMPT_SHA256,
    VERIFY_PROMPT_SHA256,
)
from .contracts import active_profile
from .mixed import routes
from .transport import provider_transport_version
from .source_compaction import VERSION as SOURCE_COMPACTION_VERSION
from .evidence_metadata import VERSION as EVIDENCE_METADATA_VERSION


def build_provenance(*, source_prep_version: str | None = None, **extra: Any) -> dict[str, Any]:
    from .comparison_mode import provenance as mode_provenance
    profile = active_profile()
    transport_version = provider_transport_version()
    out: dict[str, Any] = {
        "engine": ENGINE_NAME,
        "engine_version": ENGINE_VERSION,
        "schema_version": SCHEMA_VERSION,
        "mapper_prompt_version": MAPPER_PROMPT_VERSION,
        "miner_prompt_version": MINER_PROMPT_VERSION,
        "dedupe_version": DEDUPE_VERSION,
        "mapper_prompt_sha256": MAPPER_PROMPT_SHA256,
        "miner_prompt_sha256": MINER_PROMPT_SHA256,
        "dedupe_prompt_sha256": DEDUPE_PROMPT_SHA256,
        "unmatched_prompt_sha256": UNMATCHED_PROMPT_SHA256,
        "verification_prompt_sha256": VERIFY_PROMPT_SHA256,
        "source_packaging_version": source_prep_version or SOURCE_PACKAGING_VERSION,
        "source_payload_version": SOURCE_PAYLOAD_VERSION,
        "source_compaction_version": SOURCE_COMPACTION_VERSION,
        "source_prep_version": source_prep_version or SOURCE_PACKAGING_VERSION,
        "evidence_metadata_resolution_version": EVIDENCE_METADATA_VERSION,
        # The profile of THIS run (3.9.0): the startup default unless the run chose one.
        "engine_variant": profile.engine_variant,
        "provider": profile.provider,
        "model": profile.model,
        "model_profile": profile.key,
        **({"stage_models": routes(profile.key), "mixed_version": 1} if routes(profile.key) else {}),
        "reasoning": profile.reasoning,
        "thinking": profile.thinking,
        "provider_transport_version": transport_version,
        "transport_version": transport_version,
    }
    if PROMPT_SET != "base":  # absent for the base prompts: their provenance stays byte-identical
        out["prompt_set"] = PROMPT_SET
    out.update(extra)
    out.update(mode_provenance())
    from .claude_pack import provenance as pack_provenance
    out.update(pack_provenance(profile))  # empty unless a Claude packing flag is active
    return out


def provenance_lines(prov: dict[str, Any]) -> list[str]:
    handoff = prov.get("model_handoff") or {}
    lines = []
    if prov.get("stage_models"):
        lines.extend(f"{stage} — {model}" for stage, model in prov["stage_models"].items())
    if handoff:
        mapping_only = handoff.get("reused_stages") == ["MAPPING"]
        if handoff.get('reused_stages') == ['SUBJECT_SEARCH_PARTIAL']:
            lines.append(f"Досборка: сохранённые ответы поиска по предметам — {handoff['source_model']['model']}; "
                         f"новые запросы и последующие этапы — {handoff['remaining_model']['model']}")
        else:
            lines.append(
                f"Досборка: {'Mapper' if mapping_only else 'Mapper/Miner/unmatched'} — {handoff['source_model']['model']}; "
                f"{'Miner/unmatched/Dedupe/проверка параметров' if mapping_only else 'Dedupe/проверка параметров'} "
                f"— {handoff['remaining_model']['model']}"
            )
    return lines + [
        f"engine: {prov.get('engine')}",
        f"engine_version: {prov.get('engine_version')}",
        f"engine_variant: {prov.get('engine_variant')}",
        f"provider: {prov.get('provider')}",
        f"schema_version: {prov.get('schema_version')}",
        f"mapper_prompt_version: {prov.get('mapper_prompt_version')}",
        f"miner_prompt_version: {prov.get('miner_prompt_version')}",
        f"dedupe_version: {prov.get('dedupe_version')}",
        f"unmatched_prompt_sha256: {prov.get('unmatched_prompt_sha256')}",
        f"verification_prompt_sha256: {prov.get('verification_prompt_sha256')}",
        f"source_packaging_version: {prov.get('source_packaging_version')}",
        f"model: {prov.get('model')}",
        f"reasoning: {prov.get('reasoning')}",
        f"provider_transport_version: {prov.get('provider_transport_version')}",
        f"oversize_transport_calls: {sum(1 for c in prov.get('transport_calls') or [] if c.get('oversize_transport_used'))}",
    ]
