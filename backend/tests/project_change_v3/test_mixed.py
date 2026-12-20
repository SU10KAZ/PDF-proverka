"""Mixed comparison regression tests. No model or network calls."""
from types import SimpleNamespace

import pytest

from backend.app.services.project_change_v3 import (
    contracts, engine, mixed, parallel_calls, provider, resume, source_legibility, source_model,
)
from backend.app.services.stage_comparison import production_orchestrator as orch
from backend.app.services.stage_comparison.ai import gateway
from backend.tests.project_change_v3 import generic_fixture as gf
from backend.tests.project_change_v3.test_failure_states import env  # noqa: F401


@pytest.mark.parametrize("key", sorted(mixed.KEYS))
def test_standard_rechecks_conflict_without_pdf_text(env, monkeypatch, key):
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", key)
    monkeypatch.setenv(source_legibility.LEGIBLE_SOURCES_ENV, "1")
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "1")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_VERIFY_ALL", "1")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_APPLY_VERIFICATION", "1")
    monkeypatch.setattr(source_legibility, "text_layer", lambda *a: pytest.fail("PDF text read"))
    seen = []

    def verify(**kw):
        data = kw["data"]
        seen.append(data)
        results = []
        for item in data["items"]:
            refs = [data["sources"][i] for i in item["source_ids"]]
            results.append(dict(work_item_id=item["work_item_id"], verdict="CONFLICT",
                                old_value="1000", new_value="1200", unit="м3/ч", explanation="Разные корпуса",
                                evidence_refs=[{k: s[k] for k in ("side", "physical_page", "block_id")} for s in refs]))
        return dict(pair=gf.PAIR_ID, results=results)

    handlers = gf.fake_handlers()
    handlers.update(SOURCE_VERIFICATION=verify, SOURCE_RECHECK=verify)
    provider.set_test_provider(provider.FakeProvider(handlers))
    state = orch.run_production_comparison(env["session_id"], gf.PAIR_ID, input_mode="DOCUMENT",
                                           model_profile=key, comparison_mode="standard")
    assert state["reason_code"] == "v3_completed", state.get("message")
    assert len(seen) == 2 and seen[0] == seen[1]
    assert source_model.from_state(state).key == key
    assert state["provenance"]["stage_models"] == mixed.routes(key)


@pytest.mark.parametrize("stage,model", [("SOURCE_VERIFICATION", mixed.SOL), (mixed.RECHECK, mixed.ASTRA),
                                          ("MINING", mixed.ASTRA), ("DEDUPE", mixed.SOL)])
def test_real_adapter(monkeypatch, stage, model):
    seen = {}

    def fake_cli(payload, **kwargs):
        seen.update(kwargs)
        return SimpleNamespace(ok=True, parsed={}, usage=dict(input_tokens=100, cached_input_tokens=20, output_tokens=10))

    monkeypatch.setattr(gateway, "call_codex", fake_cli)
    with contracts.use_profile(contracts.MODEL_PROFILES[mixed.MAIN]):
        p = provider.CodexProvider(model=mixed.ASTRA)
        p.complete(stage=stage, call_id="a", pair_id="p", prompt="test", data={}, images=[], schema={"type": "object"})
        assert seen["model"] == p.last_transport["model"] == model
        if stage != "DEDUPE":
            assert seen["context_window"] == mixed.WINDOW
            assert p.last_transport["context_budget"]["input_budget_tokens"] == mixed.BUDGET
        row = dict(p.last_transport, stage=stage, call_id="a")
        prov = dict(model=mixed.ASTRA, provider=p.provider, reasoning=p.reasoning, model_profile=mixed.MAIN)
        assert not resume.mismatched_calls([row], prov)
        assert resume.mismatched_calls([dict(row, model="wrong")], prov) == ["a"]


def test_group_preserves_bindings_and_counts_one_call():
    seen = []

    def start(index, region):
        result = yield dict(call_id=str(index), prompt="test", data={"frozen_region": region}, images=[],
                            schema={"type": "object"}, stage="MINING")
        seen.append(result)

    groups = list(mixed.group_regions(enumerate([dict(region_id=k, old_pages=[1]) for k in "ab"]),
                                      start, lambda: False))
    assert len(groups) == 1
    gen = mixed.mine_group(*groups[0])
    request = next(gen)
    assert len(request["data"]["tasks"]) == 2
    with pytest.raises(StopIteration):
        gen.send(parallel_calls.CallOutcome(response={"answers": [{"region_id": "a"}, {"region_id": "b"}]},
                                            receipt={"usage": {"input_tokens": 100}}))
    assert [r.response["region_id"] for r in seen] == ["a", "b"]
    assert sum("usage" in r.receipt for r in seen) == 1


def test_shared_sources_and_failed_second_opinion():
    a = dict(side="NEW", physical_page=1, block_id="a", structured_md="AA 12/22 BB 33/44")
    b = dict(a, side="OLD")
    data = dict(items=[dict(sources=[a, b], parameter={"new_value": "AA 12/22"}), dict(sources=[a])])
    shared = mixed.share_sources(data)
    assert shared["sources"] == [a, b]
    assert [r["source_ids"] for r in shared["items"]] == [[0, 1], [0]]
    assert mixed.requires_review(data["items"][0], {"verdict": "CONFIRMED"})
    work = [dict(work_item_id="a", status="PENDING")]
    primary = [dict(work_item_id="a", verdict="CONFIRMED")]
    assert not mixed.merge_reviews(primary, {"a"}, [{"status": "FAILED"}], work)
    assert work[0]["status"] == "FAILED"


def test_billing_counts_only_uncached_input_and_total_output():
    calls = [dict(stage="MINING", model=mixed.ASTRA,
                  usage=dict(input_tokens=100000, cached_input_tokens=20000, output_tokens=1000,
                             reasoning_output_tokens=500))]
    assert mixed.usage_by_stage(calls)["MINING"]["estimated_credits"] == pytest.approx(17.2)


def test_usage_excludes_imports_and_marks_incomplete_calls():
    row = dict(stage="MINING", model=mixed.ASTRA, usage=dict(input_tokens=100, output_tokens=2))
    totals = mixed.usage_by_stage([dict(row, resumed_from_run_id="old"), dict(row, usage={"input_tokens": 10}),
                                   dict(row, model="unknown")])
    assert totals["MINING"] == {"calls": 2, "missing_usage": 2}


def test_distinct_buildings_trigger_review_even_when_confirmed():
    assert mixed.requires_review({}, dict(verdict="CONFIRMED", explanation="Корпус 4 и корпус №1"))


def test_codex_menu_replaces_sol_and_keeps_donors(monkeypatch):
    from backend.app.api.routers.stage_comparison import _v3_model_choices

    monkeypatch.setenv("PROJECT_COMPARISON_V3_CODEX_MODES", "1")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_DEFAULT_PROFILE", "sol62")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "sol62,opus55,agy_neon,agy_neon_m")
    monkeypatch.setattr(contracts, "DEFAULT_PROFILE_KEY", contracts._startup_default_key())
    menu = _v3_model_choices()
    assert menu["default"] == mixed.MAIN
    assert [p["code"] for p in menu["items"]] == [mixed.MAIN, mixed.ECONOMY, "opus55", "agy_neon", "agy_neon_m"]
    assert [p["mode_label"] for p in menu["items"] if p.get("group_label") == "Codex"] == ["Стандартный", "Быстрый"]
    assert contracts.resolve_profile("sol62", donor=True).key == "sol62"
    with pytest.raises(ValueError):
        contracts.resolve_profile("sol62")
