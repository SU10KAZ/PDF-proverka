"""Offline tests for «Только Antigravity» mode, anti-noise prompts, and Stage 01 health-gate."""
from __future__ import annotations

import json
import socket
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.app.core import config
from backend.app.models.usage import LLMResult
from backend.app.pipeline.stages.block_analysis import gemma_findings_only as gfo
from backend.app.pipeline.stages.block_analysis import runner as s01_runner
from backend.app.pipeline.stages.prepare import antinoise_prompts
from backend.app.services.audit_routing import compiler, describe, presets, registry
from backend.app.services.llm import agy_runner
from tests.test_stage01_claude_leg import finding, project

MODE = config.STAGE01_ANTIGRAVITY_ONLY_MODEL_ID


def _agy_table() -> dict[str, str]:
    return presets.reference_config(
        presets.PRESET_ANTIGRAVITY_ONLY, codex_model_id=config.CODEX_STAGE_MODEL_ID,
    )


@pytest.fixture(autouse=True)
def _block_network(monkeypatch):
    def forbidden(*_args, **_kwargs):
        raise AssertionError("real network forbidden in offline tests")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setenv("AUDIT_OPENROUTER_ENABLED", "0")


def test_agy_model_resolution_and_clean_env():
    assert agy_runner.resolve_agy_model("agy/gemini-helium-high") == "gemini-helium-high"
    assert agy_runner.resolve_agy_model("agy/gemini-4-neon-medium", "medium") == "gemini-4-neon-medium"
    assert agy_runner.resolve_agy_model("neon", "low") == "gemini-4-neon-low"
    with pytest.raises(ValueError):
        agy_runner.resolve_agy_model("agy/nonexistent-model-xyz")
    env = agy_runner.clean_agy_env()
    assert "HOME" in env and ".gemini/bin" in env["PATH"]
    assert "DBUS_SESSION_BUS_ADDRESS" not in env


def test_agy_auth_status_ok_and_unauthenticated(monkeypatch):
    monkeypatch.setattr(agy_runner, "find_agy_cli", lambda: "/usr/local/bin/agy")

    ok_payload = json.dumps({
        "command": {
            "data": {
                "groups": [
                    {
                        "name": "Gemini Models",
                        "buckets": [
                            {
                                "id": "gemini-5h",
                                "window": "5h",
                                "remaining_fraction": 0.91,
                                "reset_time": "2026-12-30T20:00:00Z",
                            },
                            {
                                "id": "gemini-weekly",
                                "window": "weekly",
                                "remaining_fraction": 0.84,
                                "reset_time": "2027-01-04T12:00:00Z",
                            },
                        ],
                    }
                ]
            }
        }
    })
    monkeypatch.setattr(
        subprocess, "run",
        lambda *_a, **_k: SimpleNamespace(returncode=0, stdout=ok_payload, stderr=""),
    )
    st_ok = agy_runner.check_agy_auth_status()
    assert st_ok["authenticated"] is True
    assert st_ok["buckets"]["gemini-weekly"]["remaining_fraction"] == pytest.approx(0.84)

    monkeypatch.setattr(
        subprocess, "run",
        lambda *_a, **_k: SimpleNamespace(
            returncode=1, stdout="",
            stderr="Error: Please sign in to view account usage.",
        ),
    )
    st_bad = agy_runner.check_agy_auth_status()
    assert st_bad["authenticated"] is False
    assert st_bad["cli_found"] is True
    assert "agy" in st_bad["login_command"]
    with pytest.raises(agy_runner.AgyAuthRequiredError):
        agy_runner.read_agy_quota()


def test_agy_audit_steps_and_auth_fast_fail(tmp_path):
    (tmp_path / "img_001.png").write_bytes(b"png")
    events_bad = [
        {
            "step_update": {
                "step_type": "tool",
                "state": "DONE",
                "tool_name": "run_command",
                "tool_info": {"parameters": {}},
            }
        }
    ]
    res_bad = agy_runner._audit_steps(events_bad, tmp_path, ["img_001.png"], {})
    assert any(p.startswith("disallowed_tool:") for p in res_bad["problems"])

    events_out = [
        {
            "step_update": {
                "step_type": "tool",
                "state": "DONE",
                "tool_name": "read_file",
                "tool_info": {"parameters": {"Path": "/etc/passwd"}},
            }
        }
    ]
    res_out = agy_runner._audit_steps(events_out, tmp_path, ["img_001.png"], {})
    assert any(p.startswith("outside_folder_read:") for p in res_out["problems"])

    ev_auth = agy_runner._evaluate_attempt_output(
        stdout="",
        stderr="Error: Please sign in to view account usage.",
        returncode=1,
        folder=tmp_path,
        resolved_model="gemini-helium-high",
        image_names=[],
        expected_data_lines={},
    )
    assert ev_auth["ok"] is False and ev_auth["fatal"] is True
    assert "agy_auth_required" in ev_auth["error"]


def test_preset_routing_validator_and_describe():
    table = _agy_table()
    assert presets.detect_preset(table, codex_model_id=config.CODEX_STAGE_MODEL_ID) == presets.PRESET_ANTIGRAVITY_ONLY
    for stage, model in table.items():
        assert config.validate_stage_model_choice(stage, model) is None, (stage, model)

    plan = compiler.compile_from_center(stage_models=table, env={"AUDIT_OPENROUTER_ENABLED": "false"})
    providers = {a.provider for st in plan.stages for a in st.actions if a.is_model}
    assert providers == {registry.PROVIDER_ANTIGRAVITY}

    desc = describe.describe_routing(table, env={"AUDIT_OPENROUTER_ENABLED": "false"})["stages"]
    acts = lambda k: {a["action_id"]: a for a in desc[k]["actions"]}
    assert acts("block_batch")["detector_antigravity_only"]["model"] == "agy/gemini-helium-high"
    assert acts("block_batch")["judge_antigravity_only"]["model"] == "agy/gemini-helium-medium"
    assert acts("text_analysis")["text_audit"]["model"] == "agy/gemini-4-neon-medium"
    assert acts("findings_merge")["merge_base"]["model"] == "agy/gemini-helium-medium"
    assert acts("findings_corrector")["absence_guard"]["provider"] == "antigravity"
    assert acts("optimization")["optimization_primary_agy"]["model"] == "agy/gemini-4-neon-medium"
    assert acts("optimization")["optimization_visual_agy"]["model"] == "agy/gemini-helium-high"


def test_antinoise_activation_defaults_and_multimodal_append(monkeypatch):
    monkeypatch.delenv("AUDIT_ANTINOISE_PROMPTS_ENABLED", raising=False)
    monkeypatch.setattr(config, "antigravity_only_mode_active", lambda: False)
    assert antinoise_prompts.antinoise_prompts_active("agy/gemini-4-neon-medium") is True
    assert antinoise_prompts.antinoise_prompts_active("claude-sonnet-5-5") is False
    assert antinoise_prompts.antinoise_prompts_active("codex/gpt-6-sol") is False

    msgs = [{"role": "user", "content": [{"type": "text", "text": "hello"}]}]
    out = antinoise_prompts.append_prompt_block(msgs, "RULE")
    assert out[0]["content"][-1] == {"type": "text", "text": "RULE"}
    assert "арифметических ошибок ведомостей" in antinoise_prompts.ANTINOISE_S03_BLOCK
    assert "НЕ объединяй разнородные дефекты" in antinoise_prompts.ANTINOISE_S03_BLOCK


def test_stage01_antigravity_is_free_subscription():
    from backend.app.pipeline.manager import _stage01_model_spends_paid_api

    assert _stage01_model_spends_paid_api(MODE) is False
    assert _stage01_model_spends_paid_api("agy/gemini-helium-high") is False


@pytest.mark.asyncio
async def test_stage01_antigravity_leg_and_judge_and_no_external_calls(monkeypatch, tmp_path):
    monkeypatch.setattr(gfo, "STAGE01_PROTECTION_TABLE_CHECK_ENABLED", False)
    monkeypatch.setattr(gfo, "STAGE01_ABORT_ON_LEG_FAILURE_ENABLED", True)
    monkeypatch.setattr(gfo, "STAGE01_LEG_FAILURE_THRESHOLD", 1)
    monkeypatch.setattr(gfo, "STAGE01_LEG_RETRY_ATTEMPTS", 0)
    monkeypatch.setattr(gfo, "provider_bridge_active", lambda: False)
    monkeypatch.setattr(gfo, "build_effective_block_context", lambda *_a, **_k: ("CTX", "raw_vector"))
    monkeypatch.setattr(
        gfo, "load_version_project_info",
        lambda *_a, **_k: {"project_id": "synthetic", "section": "VK"},
    )

    calls = []

    async def fake_agy(messages, **kwargs):
        calls.append((messages, kwargs))
        if kwargs.get("stage") == "block_analysis":
            assert "AVF1060" in messages[0]["content"]
            data = {"findings": [finding("Helium High")]}
        else:
            data = {
                "relationships": [],
                "gap_findings": [{**finding("Gap"), "finding": "Пропуск: не проверен диаметр муфты"}],
                "gap_search": {"performed": True, "status": "gaps_found"},
            }
        return LLMResult(
            text=json.dumps(data, ensure_ascii=False),
            json_data=data,
            model=kwargs.get("model"),
            input_tokens=500,
            output_tokens=60,
            duration_ms=10,
            cost_source="subscription",
        )

    async def forbidden(*_a, **_k):
        raise AssertionError("Claude/Codex must NOT be called in antigravity_only mode")

    from backend.app.services.llm import claude_json_runner, codex_runner

    monkeypatch.setattr(agy_runner, "run_agy_json_messages", fake_agy)
    monkeypatch.setattr(claude_json_runner, "run_claude_json_messages", forbidden)
    monkeypatch.setattr(codex_runner, "run_codex_json_messages", forbidden)
    monkeypatch.setattr(gfo, "call_claude_for_block", forbidden)
    monkeypatch.setattr(gfo, "call_codex_for_block", forbidden)

    result = await gfo.run_findings_only_for_project(
        tmp_path, output_dir_override=project(tmp_path), model=MODE, timeout_s=10, write_run_log=False,
    )
    assert len(calls) == 2
    assert calls[0][1]["model"] == config.STAGE01_ANTIGRAVITY_ONLY_LEG_MODEL
    assert calls[1][1]["model"] == config.STAGE01_ANTIGRAVITY_ONLY_JUDGE_MODEL
    assert result["summary"]["execution_receipt"]["stage_01_mode"] == "ANTIGRAVITY_ONLY"
    assert result["summary"]["execution_receipt"]["openrouter_calls"] == 0
    assert result["summary"]["totals"]["estimated_cost_usd_total"] == 0.0
    assert result["output_doc"]["block_analyses"][0]["dual_review"]["counts"]["gap_findings"] == 1


def _make_dummy_ctx(tmp_path: Path, logs: list[tuple[str, str]]):
    async def _log(msg: str, level: str = "info"):
        logs.append((level, msg))

    return SimpleNamespace(
        project_id="SYNTH-AGY",
        version_id="v001",
        job_id="job-1",
        project_dir=tmp_path,
        output_dir=tmp_path,
        log=_log,
        update_pipeline_log=lambda *_a, **_k: None,
        progress_sync=None,
        is_cancelled=lambda: False,
        record_block_analysis_usage=None,
    )


@pytest.mark.asyncio
async def test_stage01_runner_auth_preflight_and_completeness_gate(monkeypatch, tmp_path):
    monkeypatch.setattr(s01_runner, "get_stage_model", lambda _s: MODE)
    monkeypatch.setattr(gfo, "provider_bridge_active", lambda: False)
    monkeypatch.setattr(gfo, "check_prerequisites", lambda *_a, **_k: {
        "ok": True, "blocks_total": 2, "with_context": 2, "reasons": [],
    })
    monkeypatch.delenv("AUDIT_SKIP_AGY_AUTH_PREFLIGHT", raising=False)

    # 1. Auth preflight fails cleanly
    logs: list[tuple[str, str]] = []
    monkeypatch.setattr(agy_runner, "check_agy_auth_status", lambda: {
        "authenticated": False, "error": "Please sign in", "login_command": agy_runner.LOGIN_COMMAND,
    })
    res_auth = await s01_runner.run_block_analysis_findings_only(_make_dummy_ctx(tmp_path, logs))
    assert res_auth.success is False
    assert "не авторизован" in (res_auth.error or "")

    # 2. Auth passes, partial failure triggers completeness gate
    monkeypatch.setattr(agy_runner, "check_agy_auth_status", lambda: {"authenticated": True})

    async def fake_partial(*_a, **kwargs):
        assert kwargs["parallelism"] == config.STAGE01_ANTIGRAVITY_PARALLELISM
        assert kwargs["timeout_s"] == config.STAGE01_ANTIGRAVITY_TIMEOUT_S
        return {
            "summary": {
                "cancelled": False,
                "aborted_on_leg_failure": False,
                "blocks_total": 2,
                "blocks_ok": 1,
                "blocks_failed": 1,
                "wall_clock_s": 5.0,
                "totals": {"findings": 2, "estimated_cost_usd_total": 0.0},
            },
            "output_doc": {
                "block_analyses": [
                    {"analysis_status": "analyzed"},
                    {"analysis_status": "not_analyzed"},
                ]
            },
        }

    monkeypatch.setattr(gfo, "run_findings_only_for_project", fake_partial)
    res_inc = await s01_runner.run_block_analysis_findings_only(_make_dummy_ctx(tmp_path, []))
    assert res_inc.success is False
    assert "неполный анализ этапа 01" in (res_inc.error or "")

    # 3. All blocks analyzed succeeds
    async def fake_complete(*_a, **_k):
        return {
            "summary": {
                "cancelled": False,
                "aborted_on_leg_failure": False,
                "blocks_total": 2,
                "blocks_ok": 2,
                "blocks_failed": 0,
                "wall_clock_s": 5.0,
                "totals": {"findings": 4, "estimated_cost_usd_total": 0.0},
            },
            "output_doc": {
                "block_analyses": [
                    {"analysis_status": "analyzed"},
                    {"analysis_status": "analyzed"},
                ]
            },
        }

    monkeypatch.setattr(gfo, "run_findings_only_for_project", fake_complete)
    res_ok = await s01_runner.run_block_analysis_findings_only(_make_dummy_ctx(tmp_path, []))
    assert res_ok.success is True


@pytest.mark.asyncio
async def test_downstream_stages_dispatch_to_agy_with_antinoise(monkeypatch, tmp_path):
    from backend.app.pipeline.stages.norms import clause_binding_runner as cbr
    from backend.app.pipeline.stages.optimization import ensemble as opt_ens
    from backend.app.pipeline.stages.prepare import prompt_builder
    from backend.app.pipeline.stages.text_analysis import absence_guard
    from backend.app.services.llm import claude_runner

    recorded: list[tuple[str, str, list[dict]]] = []

    async def fake_agy(messages, **kwargs):
        stage = kwargs.get("stage", "")
        recorded.append((stage, kwargs.get("model", ""), messages))
        if stage == "text_analysis":
            data = {"text_findings": []}
        elif stage == "findings_merge":
            data = {"findings": []}
        elif stage == "clause_binding":
            data = {"bindings": []}
        else:
            data = {"items": [], "reviews": []}
        return LLMResult(
            text=json.dumps(data), json_data=data, model=kwargs.get("model"),
            input_tokens=10, output_tokens=5, duration_ms=1, cost_source="subscription",
        )

    monkeypatch.setattr(agy_runner, "run_agy_json_messages", fake_agy)
    monkeypatch.setattr(prompt_builder, "build_text_analysis_message_sets", lambda *_a, **_k: (
        [[{"role": "user", "content": "MD"}]], {"mode": "single", "chars": 2},
    ))
    monkeypatch.setattr(prompt_builder, "build_findings_merge_messages", lambda *_a, **_k: [
        {"role": "user", "content": "MERGE"},
    ])
    monkeypatch.setattr(prompt_builder, "build_optimization_messages", lambda *_a, **_k: [
        {"role": "user", "content": "OPT"},
    ])
    monkeypatch.setattr(prompt_builder, "build_optimization_critic_messages", lambda *_a, **_k: [
        {"role": "user", "content": "CRITIC"},
    ])

    table = _agy_table()
    monkeypatch.setattr(claude_runner, "get_stage_model", lambda k: table[k])
    monkeypatch.setattr(config, "get_stage_model", lambda k: table[k])

    rc_t, _, _ = await claude_runner.run_text_analysis({}, "P", output_dir=tmp_path)
    assert rc_t == 0
    assert "ПРИОРИТЕТНЫЕ АНТИШУМОВЫЕ ПРАВИЛА" in recorded[-1][2][-1]["content"]

    rc_m, _, _ = await claude_runner.run_findings_merge({}, "P", output_dir=tmp_path)
    assert rc_m == 0
    assert "ЭТАП 03 СВОД" in recorded[-1][2][-1]["content"]

    rc_o, _, _ = await claude_runner.run_optimization(
        {}, "P", output_dir=tmp_path,
        model_override="agy/gemini-4-neon-medium", include_visual_images=False,
    )
    assert rc_o == 0
    assert "ЭТАП 05 ОПТИМИЗАЦИЯ" in recorded[-1][2][-1]["content"]

    rc_c, _, _ = await claude_runner.run_optimization_critic({}, "P", output_dir=tmp_path)
    assert rc_c == 0
    assert recorded[-1][1] == "agy/gemini-4-neon-low"

    # clause_binding
    cb_text = await cbr._ask_model([{"role": "user", "content": "bind"}], "agy/gemini-4-neon-medium")
    assert cb_text == json.dumps({"bindings": []})

    # absence_guard sync
    monkeypatch.setattr(absence_guard, "_verify_via_provider_bridge", lambda *_a, **_k: None)
    monkeypatch.setattr(config, "codex_only_mode_active", lambda: False)
    monkeypatch.setattr(config, "antigravity_only_mode_active", lambda: True)
    monkeypatch.setattr(
        agy_runner, "run_agy_json_sync",
        lambda *_a, **_k: LLMResult(
            text='{"verdicts": [{"i": 0, "verdict": "present"}]}',
            json_data={"verdicts": [{"i": 0, "verdict": "present"}]},
            model="agy/gemini-helium-medium",
        ),
    )
    assert absence_guard.run_claude_verification("MD", [{"finding": "нет X"}]) == {0: "present", "0_evidence": ""}

    # optimization ensemble merge labels
    item = {"id": "OPT-001", "current": "А", "proposed": "Б", "type": "cheaper_analog"}
    merged, _rep = opt_ens.merge_optimization_documents(
        {"meta": {}, "items": [item]}, {"meta": {}, "items": []}, run_id="r",
        claude_model="agy/gemini-4-neon-medium", codex_model="agy/gemini-helium-high",
        primary_provider="antigravity", secondary_provider="antigravity",
    )
    assert merged["items"][0]["provenance"]["found_by"] == ["antigravity"]
    assert merged["meta"]["ensemble"]["mode"] == "antigravity_antigravity"


def test_clear_keyring_unavailable_marker_removes_stale_file(monkeypatch, tmp_path):
    monkeypatch.setattr(agy_runner, "CLI_DATA_DIR", tmp_path)
    marker = tmp_path / "cache" / "antigravity-keyring-unavailable"
    assert agy_runner._clear_keyring_unavailable_marker() is False

    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text("timeout", encoding="utf-8")
    assert agy_runner._clear_keyring_unavailable_marker() is True
    assert not marker.exists()
    assert agy_runner._clear_keyring_unavailable_marker() is False


def test_check_agy_auth_status_heals_transient_keyring_timeout(monkeypatch, tmp_path):
    monkeypatch.setattr(agy_runner, "CLI_DATA_DIR", tmp_path)
    monkeypatch.setattr(agy_runner, "find_agy_cli", lambda: "/usr/local/bin/agy")
    monkeypatch.setattr(agy_runner, "_AGY_AUTH_STATUS_RETRY_DELAY_S", 0.0)
    marker = tmp_path / "cache" / "antigravity-keyring-unavailable"

    ok_payload = json.dumps({
        "command": {
            "data": {
                "groups": [
                    {
                        "name": "Gemini Models",
                        "buckets": [
                            {
                                "id": "gemini-5h",
                                "window": "5h",
                                "remaining_fraction": 0.99,
                                "reset_time": "2026-12-30T23:00:00Z",
                            }
                        ],
                    }
                ]
            }
        }
    })

    calls = 0

    def fake_run_heal(*_a, **_k):
        nonlocal calls
        calls += 1
        if calls == 1:
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.write_text("timeout", encoding="utf-8")
            return SimpleNamespace(returncode=1, stdout="", stderr="Error: Please sign in to view account usage.")
        assert not marker.exists()
        return SimpleNamespace(returncode=0, stdout=ok_payload, stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run_heal)
    st = agy_runner.check_agy_auth_status()
    assert calls == 2
    assert st["authenticated"] is True
    assert not marker.exists()
    assert st["buckets"]["gemini-5h"]["remaining_fraction"] == pytest.approx(0.99)

    fail_calls = 0

    def fake_run_fail(*_a, **_k):
        nonlocal fail_calls
        fail_calls += 1
        return SimpleNamespace(returncode=1, stdout="", stderr="Error: Please sign in to view account usage.")

    monkeypatch.setattr(subprocess, "run", fake_run_fail)
    st_bad = agy_runner.check_agy_auth_status()
    assert fail_calls == 2
    assert st_bad["authenticated"] is False


@pytest.mark.asyncio
async def test_run_agy_json_messages_retries_transient_auth_after_clearing_marker(monkeypatch, tmp_path):
    import asyncio

    monkeypatch.setattr(agy_runner, "CLI_DATA_DIR", tmp_path)
    monkeypatch.setattr(agy_runner, "find_agy_cli", lambda: "/usr/local/bin/agy")
    monkeypatch.setattr(agy_runner, "_AGY_SPAWN_MIN_INTERVAL_S", 0.0)
    monkeypatch.setattr(agy_runner, "_AGY_AUTH_RETRY_DELAYS", (0.0, 0.0))
    marker = tmp_path / "cache" / "antigravity-keyring-unavailable"

    err_line = json.dumps({"event": "result", "result": {"status": "ERROR", "error": "authentication failed"}})
    ok_line = json.dumps({
        "event": "result",
        "result": {"status": "SUCCESS", "structured_output": {"ok": True, "items": []}, "usage": {}},
    })

    calls = 0

    class FakeProc:
        def __init__(self, stdout_text: str, returncode: int):
            self._stdout = stdout_text.encode("utf-8")
            self.returncode = returncode

        async def communicate(self, _stdin: bytes):
            return self._stdout, b""

        def kill(self):
            pass

        async def wait(self):
            return self.returncode

    async def fake_spawn_heal(*_a, **_k):
        nonlocal calls
        calls += 1
        if calls == 1:
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.write_text("timeout", encoding="utf-8")
            return FakeProc(err_line + "\n", 1)
        assert not marker.exists()
        return FakeProc(ok_line + "\n", 0)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_spawn_heal)
    res = await agy_runner.run_agy_json_messages(
        [{"role": "user", "content": "ping"}],
        model="agy/gemini-helium-high",
        stage="unit",
    )
    assert calls == 2
    assert res.is_error is False
    assert res.json_data == {"ok": True, "items": []}
    assert not marker.exists()

    fail_calls = 0

    async def fake_spawn_fail(*_a, **_k):
        nonlocal fail_calls
        fail_calls += 1
        return FakeProc(err_line + "\n", 1)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_spawn_fail)
    res_bad = await agy_runner.run_agy_json_messages(
        [{"role": "user", "content": "ping"}],
        model="agy/gemini-helium-high",
        stage="unit",
    )
    assert fail_calls == 3
    assert res_bad.is_error is True
    assert "agy_auth_required" in (res_bad.error_message or "")


def test_read_agy_quota_retries_transient_auth_error(monkeypatch, tmp_path):
    monkeypatch.setattr(agy_runner, "CLI_DATA_DIR", tmp_path)
    monkeypatch.setattr(agy_runner, "find_agy_cli", lambda: "/usr/local/bin/agy")
    monkeypatch.setattr("time.sleep", lambda _s: None)
    marker = tmp_path / "cache" / "antigravity-keyring-unavailable"

    ok_payload = json.dumps({
        "command": {
            "data": {
                "groups": [
                    {
                        "name": "Gemini Models",
                        "buckets": [
                            {
                                "id": "gemini-weekly",
                                "window": "weekly",
                                "remaining_fraction": 0.85,
                                "reset_time": "2027-01-04T12:00:00Z",
                            }
                        ],
                    }
                ]
            }
        }
    })

    calls = 0

    def fake_run(*_a, **_k):
        nonlocal calls
        calls += 1
        if calls == 1:
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.write_text("timeout", encoding="utf-8")
            return SimpleNamespace(returncode=1, stdout="", stderr="Error: Please sign in to view account usage.")
        assert not marker.exists()
        return SimpleNamespace(returncode=0, stdout=ok_payload, stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    buckets = agy_runner.read_agy_quota()
    assert calls == 2
    assert buckets["gemini-weekly"]["remaining_fraction"] == pytest.approx(0.85)
    assert not marker.exists()
