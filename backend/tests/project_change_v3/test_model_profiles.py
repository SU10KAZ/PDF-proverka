"""3.9.0: модель ProjectChange V3 выбирается на прогон из разрешённого списка."""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.app.services.project_change_catalog.catalog import model_display
from backend.app.services.project_change_v3 import contracts, engine, provenance, provider, provider_gate, transport


@pytest.fixture
def choices(monkeypatch):
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "astra,opus55")
    monkeypatch.setattr(contracts, "DEFAULT_PROFILE_KEY", "astra")


def test_choices_list_default_first_and_reject_unknown(choices, monkeypatch):
    assert [p.key for p in contracts.profile_choices()] == ["astra", "opus55"]
    assert contracts.resolve_profile(None).model == "gpt-6-astra"
    assert contracts.resolve_profile("opus55").model == "claude-opus-5-5"
    with pytest.raises(ValueError):
        contracts.resolve_profile("opus5")  # есть в коде, но не разрешён установкой
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "astra,gpt-7")
    with pytest.raises(ValueError):
        contracts.profile_choices()


def test_without_choices_only_the_startup_default_is_offered(monkeypatch):
    monkeypatch.delenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", raising=False)
    assert [p.key for p in contracts.profile_choices()] == [contracts.DEFAULT_PROFILE_KEY]


def test_provenance_transport_and_provider_follow_the_run_profile(choices, monkeypatch):
    monkeypatch.setenv("PROJECT_COMPARISON_V3_CLAUDE_BIN", "/pinned/2.1.283/claude")
    provider.reset_test_provider()
    with contracts.use_profile(contracts.resolve_profile("opus55")):
        prov = provenance.build_provenance()
        chosen = provider.get_provider()
        assert transport.provider_transport_version() == transport.CLAUDE_TRANSPORT_VERSION
    assert prov["model"] == "claude-opus-5-5"
    assert prov["model_profile"] == "opus55"
    assert prov["engine_variant"] == "ProjectChange V3 / Opus 5.5"
    assert prov["thinking"]["type"] == "adaptive"
    assert prov["transport_version"] == transport.CLAUDE_TRANSPORT_VERSION
    assert isinstance(chosen, provider.ClaudeOpusProvider)
    assert (chosen.model, chosen.binary) == ("claude-opus-5-5", "/pinned/2.1.283/claude")

    # Вне прогона — снова модель установки.
    outside = provenance.build_provenance()
    assert outside["model"] == "gpt-6-astra"
    assert outside["transport_version"] == transport.CODEX_TRANSPORT_VERSION
    assert isinstance(provider.get_provider(), provider.CodexProvider)


def test_readiness_check_uses_the_run_profile_and_its_cli(choices, monkeypatch):
    seen = {}
    from backend.app.services.stage_comparison.ai import gateway

    def fake_claude(*, reasoning_level=None, binary=None):
        seen["claude"] = binary
        return {"ok": True}

    monkeypatch.setattr(gateway, "validate_claude_runtime", fake_claude)
    monkeypatch.setattr(gateway, "validate_runtime", lambda **_: seen.setdefault("codex", True) and {"ok": True})
    monkeypatch.setenv("PROJECT_COMPARISON_V3_ALLOW_INFERENCE", "1")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_CLAUDE_BIN", "/pinned/claude")
    with contracts.use_profile(contracts.resolve_profile("opus55")):
        gate = provider_gate.check_provider_readiness()
    assert gate["available"] and gate["model"] == "claude-opus-5-5" and gate["model_profile"] == "opus55"
    assert seen == {"claude": "/pinned/claude"}


def test_production_entry_binds_the_profile_for_the_whole_run(choices, monkeypatch):
    captured = {}

    def fake_stored(**kwargs):
        captured["model"] = contracts.active_profile().model
        captured["kwargs"] = kwargs
        return {"status": "COMPLETED"}

    monkeypatch.setattr(engine, "_run_v3_pipeline_stored", fake_stored)
    engine.run_v3_production_comparison("s", "p", model_profile="opus55", run_id="r1")
    assert captured["model"] == "claude-opus-5-5"
    assert "model_profile" not in captured["kwargs"]
    assert contracts.active_profile().model == "gpt-6-astra"

    engine.run_v3_production_comparison("s", "p", run_id="r2")
    assert captured["model"] == "gpt-6-astra"


def test_api_offers_models_and_refuses_a_disallowed_one(choices):
    from backend.app.api.routers import stage_comparison as router_mod
    app = FastAPI()
    app.include_router(router_mod.router)
    client = TestClient(app)

    modes = client.get("/api/stage-comparison/production/ai-modes").json()
    assert modes["models"]["default"] == "astra"
    assert [m["code"] for m in modes["models"]["items"]] == ["astra", "opus55"]

    refused = client.post("/api/stage-comparison/sessions/s/pairs/p/production/run",
                          json={"input_mode": "DOCUMENT", "model_profile": "opus5"})
    assert refused.status_code == 400


def test_catalog_shows_opus_55_as_a_version():
    assert model_display("claude-opus-5-5") == "Claude Opus 5.5"
    assert model_display("claude-opus-5") == "Claude Opus 5"
    assert model_display("gpt-6-astra") == "GPT-6 Astra"
    assert model_display("gpt-6.1-sol") == "GPT-6.1 Sol"


def test_sol61_profile_uses_codex_without_changing_the_default(choices, monkeypatch):
    monkeypatch.setenv('PROJECT_COMPARISON_V3_MODEL_CHOICES', 'astra,sol61,opus55')
    with contracts.use_profile(contracts.resolve_profile('sol61')):
        prov = provenance.build_provenance()
        chosen = provider.get_provider()
        assert transport.provider_transport_version() == transport.CODEX_TRANSPORT_VERSION
    assert prov['model'] == 'gpt-6.1-sol'
    assert prov['model_profile'] == 'sol61'
    assert prov['reasoning'] == 'xhigh'
    assert isinstance(chosen, provider.CodexProvider)
    assert chosen.model == 'gpt-6.1-sol'
    assert contracts.resolve_profile(None).key == 'astra'


def test_current_menu_is_astra62_sol62_opus55_sonnet55_in_this_order(monkeypatch):
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "astra62,sol62,opus55,sonnet55")
    monkeypatch.setattr(contracts, "DEFAULT_PROFILE_KEY", "astra62")
    menu = contracts.profile_choices()
    assert [(p.key, p.model, p.selection) for p in menu] == [
        ("astra62", "gpt-6.2-astra", "codex"),
        ("sol62", "gpt-6.2-sol", "codex"),
        ("opus55", "claude-opus-5-5", "claude"),
        ("sonnet55", "claude-sonnet-5-5", "claude"),
    ]
    # Прежние профили остаются для досборки и последующих этапов старых прогонов.
    assert {"astra", "sol61", "opus5"} <= set(contracts.MODEL_PROFILES)
    with pytest.raises(ValueError):
        contracts.resolve_profile("astra")


def test_sonnet55_runs_like_opus55_with_its_own_pinned_cli(monkeypatch):
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "astra62,opus55,sonnet55")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_CLAUDE_BIN", "/pinned/2.1.283/claude")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_CLAUDE_BIN_SONNET55", "/pinned/2.1.327/claude")
    provider.reset_test_provider()
    with contracts.use_profile(contracts.resolve_profile("sonnet55")):
        prov = provenance.build_provenance()
        chosen = provider.get_provider()
    assert (prov["model"], prov["reasoning"], prov["thinking"]) == (
        "claude-sonnet-5-5", "xhigh", {"type": "adaptive", "effort": "xhigh"})
    assert isinstance(chosen, provider.ClaudeOpusProvider)
    assert (chosen.model, chosen.reasoning, chosen.binary) == ("claude-sonnet-5-5", "xhigh", "/pinned/2.1.327/claude")
    with contracts.use_profile(contracts.resolve_profile("opus55")):
        assert provider.get_provider().binary == "/pinned/2.1.283/claude"


def test_installation_default_profile_flag(monkeypatch):
    monkeypatch.setenv("PROJECT_COMPARISON_V3_DEFAULT_PROFILE", "Sol62")
    assert contracts._startup_default_key() == "sol62"
    monkeypatch.setenv("PROJECT_COMPARISON_V3_DEFAULT_PROFILE", "gpt-7")
    with pytest.raises(ValueError):
        contracts._startup_default_key()
    monkeypatch.delenv("PROJECT_COMPARISON_V3_DEFAULT_PROFILE")
    monkeypatch.setattr(contracts, "PROVIDER_SELECTION", "codex")
    assert contracts._startup_default_key() == "astra62"  # прежнее поведение без флага


def test_menu_of_two_accepted_models_with_sol_default(monkeypatch):
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "sol62,opus55")
    monkeypatch.setattr(contracts, "DEFAULT_PROFILE_KEY", "sol62")
    assert [p.key for p in contracts.profile_choices()] == ["sol62", "opus55"]
    assert contracts.resolve_profile(None).key == "sol62"
    with pytest.raises(ValueError):
        contracts.resolve_profile("astra62")  # новый прогон на снятой модели не запускается


def test_resume_keeps_the_donor_model_removed_from_the_menu(monkeypatch):
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "sol62,opus55")
    monkeypatch.setattr(contracts, "DEFAULT_PROFILE_KEY", "sol62")
    assert contracts.resolve_profile("astra62", donor=True).key == "astra62"
    assert contracts.resolve_profile(None, donor=True).key == "sol62"  # модель донора не прочитана
    seen = {}

    def fake_stored(**kwargs):
        seen["model"] = contracts.active_profile().key
        return {"status": "COMPLETED"}

    from backend.app.services.project_change_v3 import resume as resume_mod
    monkeypatch.setattr(engine, "_run_v3_pipeline_stored", fake_stored)
    monkeypatch.setattr(resume_mod, "donor_model_profile", lambda *a: "astra62")
    engine.run_v3_pipeline(session_id="s", pair_id="p", resume_from_run_id="donor")
    assert seen["model"] == "astra62"
