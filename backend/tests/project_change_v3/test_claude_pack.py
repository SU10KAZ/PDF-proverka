"""Пакеты вызовов на Claude (claude_pack.py). Без модели и сети."""
from types import SimpleNamespace

import pytest

from backend.app.services.project_change_v3 import (
    claude_pack, comparison_mode, contracts, engine, mixed, parallel_calls, provider, resume, transport,
)
from backend.app.services.project_change_v3.provenance import build_provenance
from backend.app.services.stage_comparison import production_orchestrator as orch
from backend.app.services.stage_comparison.ai import gateway
from backend.tests.project_change_v3 import generic_fixture as gf
from backend.tests.project_change_v3.test_failure_states import env  # noqa: F401

OPUS = contracts.MODEL_PROFILES["opus55"]


def _flags(monkeypatch, miner="1", verify="1"):
    monkeypatch.setenv(claude_pack.MINER_ENV, miner)
    monkeypatch.setenv(claude_pack.VERIFY_ENV, verify)


def _png(path, index, px=100):
    head = b"\x89PNG\r\n\x1a\n" + (13).to_bytes(4, "big") + b"IHDR"
    path.write_bytes(head + px.to_bytes(4, "big") + px.to_bytes(4, "big") + bytes([index % 256, index // 256]) * 8)
    return str(path)


def test_without_flags_provenance_is_unchanged(monkeypatch):
    monkeypatch.delenv(claude_pack.MINER_ENV, raising=False)
    monkeypatch.delenv(claude_pack.VERIFY_ENV, raising=False)
    with contracts.use_profile(OPUS):
        prov = build_provenance()
    assert "claude_pack" not in prov
    assert prov["verification_prompt_sha256"] == contracts.VERIFY_PROMPT_SHA256


@pytest.mark.parametrize("miner,verify", [("1", "0"), ("0", "1"), ("1", "1")])
def test_flags_are_recorded(monkeypatch, miner, verify):
    _flags(monkeypatch, miner, verify)
    with contracts.use_profile(OPUS):
        prov = build_provenance()
    pack = prov["claude_pack"]
    assert pack["version"] == claude_pack.VERSION
    assert (pack["miner"], pack["verification"]) == (miner == "1", verify == "1")
    expected = claude_pack.verify_prompt_sha256() if verify == "1" else contracts.VERIFY_PROMPT_SHA256
    assert prov["verification_prompt_sha256"] == expected
    assert claude_pack.verify_prompt_sha256() == transport.sha256_text(contracts.VERIFY_PROMPT + mixed.VERIFY_NOTE)


@pytest.mark.parametrize("key", [mixed.MAIN, mixed.ECONOMY, "sol62", "agy_neon"])
def test_flags_ignored_outside_claude_code(monkeypatch, key):
    _flags(monkeypatch)
    with contracts.use_profile(contracts.MODEL_PROFILES[key]):
        assert "claude_pack" not in build_provenance()


def test_hybrid_mode_packs_verification_only(monkeypatch):
    _flags(monkeypatch)
    monkeypatch.setenv("PROJECT_COMPARISON_V3_HYBRID_ENABLED", "1")
    with contracts.use_profile(OPUS), comparison_mode.selected(comparison_mode.HYBRID):
        assert claude_pack.verify_enabled() and not claude_pack.miner_enabled()
        prov = build_provenance()
    assert prov["claude_pack"]["verification"] is True and prov["claude_pack"]["miner"] is False
    assert prov["verification_prompt_sha256"] == claude_pack.verify_prompt_sha256()


def test_subjects_mode_is_never_packed(monkeypatch):
    _flags(monkeypatch)
    with contracts.use_profile(OPUS), comparison_mode.selected(comparison_mode.SUBJECTS):
        assert not claude_pack.verify_enabled() and not claude_pack.miner_enabled()


def test_measure_refuses_claude_image_cap_and_budget(tmp_path):
    images = [dict(path=_png(tmp_path / f"{i}.png", i), label={"block_id": str(i)})
              for i in range(transport.CLAUDE_MEDIA_COUNT_MAX + 1)]
    request = dict(prompt="p", data={"x": 1}, images=images, schema={"type": "object"})
    measured = claude_pack.measure(request, budget=claude_pack.MINER_BUDGET)
    assert not measured["fits"] and any("images in one call" in e for e in measured["errors"])
    assert measured["input_budget_tokens"] == claude_pack.MINER_BUDGET
    big = dict(request, images=images[:1], data={"text": "я" * claude_pack.MINER_BUDGET})
    assert claude_pack.measure(big)["fits"]  # under the 950k call budget
    assert not claude_pack.estimate_miner(big, transport.image_info)["fits"]  # over the 400k packet budget


def test_group_uses_claude_estimator_and_splits_when_packet_does_not_fit():
    def start(index, region):
        yield dict(call_id=str(index), prompt="p", data={"frozen_region": region}, images=[],
                   schema={"type": "object"}, stage="MINING")

    regions = list(enumerate([dict(region_id=k, old_pages=[1]) for k in "abc"]))
    seen = []

    def never(request, cache):
        seen.append(request)
        return {"fits": False}

    assert [len(m) for _, m in mixed.group_regions(iter(regions), start, lambda: False, estimator=never)] == [1, 1, 1]
    assert seen and all(r["prompt"].endswith(mixed.MINER_NOTE) for r in seen)
    fits = [len(m) for _, m in mixed.group_regions(iter(regions), start, lambda: False,
                                                   estimator=lambda r, c: {"fits": True})]
    assert fits == [3]


def test_packet_answer_must_match_regions():
    def start(index, region):
        result = yield dict(call_id=str(index), prompt="p", data={"frozen_region": region}, images=[],
                            schema={"type": "object"}, stage="MINING")
        assert result.error is not None and result.error.code == "miner_partition"

    groups = list(mixed.group_regions(enumerate([dict(region_id=k, old_pages=[1]) for k in "ab"]),
                                      start, lambda: False, estimator=lambda r, c: {"fits": True}))
    gen = mixed.mine_group(*groups[0])
    next(gen)
    with pytest.raises(StopIteration):
        gen.send(parallel_calls.CallOutcome(response={"answers": [{"region_id": "b"}, {"region_id": "a"}]},
                                            receipt={}))


def test_provider_refuses_packet_over_budget_before_the_call(monkeypatch):
    monkeypatch.setattr(gateway, "call_claude_multimodal", lambda *a, **k: pytest.fail("model called"))
    p = provider.ClaudeOpusProvider(model=OPUS.model)
    data = {"tasks": [{"text": "я" * claude_pack.MINER_BUDGET}]}
    with pytest.raises(provider.ProviderError) as err:
        p.complete(stage="MINING", call_id="pack_x", pair_id="p", prompt="p", data=data, images=[],
                   schema={"type": "object"})
    assert err.value.code == "claude_pack_budget_exceeded"
    assert p.last_transport["packet_budget"]["input_budget_tokens"] == claude_pack.MINER_BUDGET


def test_packet_receipts_pass_the_model_check():
    prov = dict(provider=OPUS.provider, model=OPUS.model, reasoning=OPUS.reasoning, model_profile=OPUS.key)
    calls = [dict(stage="MINING", call_id="pack_1", provider=OPUS.provider, model=OPUS.model,
                  reasoning=OPUS.reasoning, packet_id="pack_1", packet_regions=["a", "b"])]
    assert not resume.mismatched_calls(calls, prov)


def test_resume_refuses_other_packing():
    donor = SimpleNamespace(provenance={"claude_pack": {"version": claude_pack.VERSION, "miner": True}})
    with pytest.raises(resume.ResumeRefused, match="claude_pack"):
        resume.check_compatible(donor, provenance={}, manifest={}, structure=[], work_dir=None)


def _handlers(seen):
    base = gf.fake_handlers()
    pages_mapping = base["MAPPING"]

    def mapping(**kw):
        answer = pages_mapping(**kw)
        answer["regions"][1]["old_pages"] = [1, 2]  # shares OLD page 1 with R-001: one packet
        return answer

    def mining(**kw):
        data = kw["data"]
        seen.setdefault("MINING", []).append(data)
        if "tasks" in data:
            return {"answers": [base["MINING"](**dict(kw, data=task)) for task in data["tasks"]]}
        return base["MINING"](**kw)

    def verify(**kw):
        data = kw["data"]
        seen.setdefault("SOURCE_VERIFICATION", []).append(data)
        rows = []
        for item in data["items"]:
            refs = [data["sources"][i] for i in item["source_ids"]] if "sources" in data else item["sources"]
            rows.append(dict(work_item_id=item["work_item_id"], verdict="CONFIRMED", old_value="1000",
                             new_value="1200", unit="м3/ч", explanation="Совпадает",
                             evidence_refs=[{k: s[k] for k in ("side", "physical_page", "block_id")} for s in refs]))
        return dict(pair=gf.PAIR_ID, results=rows)

    return dict(base, MAPPING=mapping, MINING=mining, SOURCE_VERIFICATION=verify)


@pytest.mark.parametrize("packed", [False, True])
def test_standard_run_on_opus_with_and_without_packing(env, monkeypatch, packed):
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "opus55")
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "1")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_VERIFY_ALL", "1")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_APPLY_VERIFICATION", "1")
    _flags(monkeypatch, *(("1", "1") if packed else ("0", "0")))
    seen = {}
    provider.set_test_provider(provider.FakeProvider(_handlers(seen)))
    state = orch.run_production_comparison(env["session_id"], gf.PAIR_ID, input_mode="DOCUMENT",
                                           model_profile="opus55", comparison_mode="standard")
    assert state["reason_code"] == "v3_completed", state.get("message")
    prov = state["provenance"]
    mining, verification = seen["MINING"], seen["SOURCE_VERIFICATION"]
    if packed:
        assert len(mining) == 1 and [t["frozen_region"]["region_id"] for t in mining[0]["tasks"]] == ["R-001", "R-002"]
        assert all("sources" in d for d in verification)
        assert prov["claude_pack"]["miner"] and prov["claude_pack"]["verification"]
        assert prov["verification_prompt_sha256"] == claude_pack.verify_prompt_sha256()
        packets = [c for c in prov["transport_calls"] if c["stage"] == "MINING"]
        assert len(packets) <= 1  # the fake provider leaves no receipt; never one per region
    else:
        assert len(mining) == 2 and not any("tasks" in d for d in mining)
        assert not any("sources" in d for d in verification)
        assert "claude_pack" not in prov
        assert prov["verification_prompt_sha256"] == contracts.VERIFY_PROMPT_SHA256
