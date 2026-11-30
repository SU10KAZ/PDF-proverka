"""Исследовательская проверка: цикл, повторное использование, вливание, Excel."""
from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.app.pipeline.stages.investigation import integrate, runner
from backend.app.pipeline.stages.investigation.prompt import PROMPT, PROMPT_SHA256

PILOT_PROMPT_SHA256 = "61b6a6307d6c730261ce50426fb1d3cd5e341617e449f61c8c560281b691825c"


def _version(tmp_path: Path) -> tuple[Path, Path]:
    version = tmp_path / "v001"
    work = version / "02_work"
    work.mkdir(parents=True)
    (work / "document.md").write_text(
        "## Page 1\n### BLOCK #1 [TEXT]: blk_a\nСпецификация: датчик ТЕ3 — 1 шт.\n"
        "## Page 2\n### BLOCK #2 [TEXT]: blk_b\nСхема: ТЕ3 и ТЕ4 — 2 шт.\n", encoding="utf-8")
    (work / "document.pdf").write_bytes(b"%PDF-1.4 stub")
    (work / "blocks.json").write_text(json.dumps({"blocks": [
        {"block_id": "blk_a", "page_index": 0, "page_label": "1", "block_type": "text", "coords_norm": [0, 0, 1, 1]},
        {"block_id": "blk_b", "page_index": 1, "page_label": "2", "block_type": "text", "coords_norm": [0, 0, 1, 1]},
    ]}), encoding="utf-8")
    out = version / "03_analysis" / "runs" / "job1"
    out.mkdir(parents=True)
    return version, out


def _result(data=None, *, error=None):
    return SimpleNamespace(is_error=bool(error), error_message=error, text=error or "", json_data=data,
                           model="m", input_tokens=10, output_tokens=5, duration_ms=1, cost_usd=0)


def _ctx(version: Path, out: Path):
    log_calls, usage = [], []

    async def log(msg, level="info"):
        log_calls.append((level, msg))

    async def check_pause():
        return True

    pipeline = {}
    return SimpleNamespace(
        output_dir=out, project_dir=version, project_id="P", project_info={"project_id": "P"},
        log=log, check_pause=check_pause, record_cli_usage=lambda r, s: usage.append(s),
        update_pipeline_log=lambda key, status, **kw: pipeline.__setitem__(key, {"status": status, **kw}),
        _pipeline=pipeline, _usage=usage, _logs=log_calls)


@pytest.fixture
def enabled(monkeypatch):
    monkeypatch.setenv("AUDIT_INVESTIGATION_ENABLED", "1")
    from backend.app.core import config
    monkeypatch.setitem(config.STAGE_MODEL_CONFIG, "findings_merge", "claude-sonnet-5-5")
    monkeypatch.delitem(config.STAGE_MODEL_CONFIG, "investigation", raising=False)


def test_prompt_is_pilot_verbatim():
    assert hashlib.sha256(PROMPT.encode()).hexdigest() == PROMPT_SHA256 == PILOT_PROMPT_SHA256


def test_disabled_by_default_is_noop(tmp_path, monkeypatch):
    monkeypatch.delenv("AUDIT_INVESTIGATION_ENABLED", raising=False)
    version, out = _version(tmp_path)
    runner.write_request_marker(out, requested=True)
    ctx = _ctx(version, out)

    async def never(*a, **k):
        raise AssertionError("model must not be called")

    assert asyncio.run(runner.run_investigation_stage(ctx, call=never)) == {"status": "disabled"}
    assert asyncio.run(integrate.integrate_in_findings_merge(ctx)) is None
    assert ctx._pipeline == {}
    from backend.app.pipeline.manager import _investigation_extra_params
    assert _investigation_extra_params(True) is None


def test_not_requested_is_skipped(tmp_path, enabled):
    version, out = _version(tmp_path)
    runner.write_request_marker(out, requested=False)
    ctx = _ctx(version, out)
    assert asyncio.run(runner.run_investigation_stage(ctx))["status"] == "not_requested"
    assert ctx._pipeline["investigation"]["status"] == "skipped"
    assert not (out / runner.INVESTIGATION_FILENAME).exists()


def _scripted_call(script):
    calls = []

    async def call(messages, **kw):
        calls.append(kw)
        step = len(calls) - 1
        item = script(step)
        return item if isinstance(item, SimpleNamespace) else _result(item)
    return call, calls


def test_loop_collects_candidates_and_exhausts_steps(tmp_path, enabled):
    version, out = _version(tmp_path)
    runner.write_request_marker(out, requested=True)

    def script(step):
        if step == 0:
            return {"actions": [{"tool": "search", "query": "ТЕ3"}], "findings": [], "operations": [], "done": False}
        if step == 1:
            return {"actions": [], "done": False, "operations": [],
                    "findings": [{"id": "F001", "claim": "Количество ТЕ3 в спецификации меньше схемы",
                                  "source_ids": ["blk_a", "blk_b"], "evidence": "1 шт. против 2 шт.",
                                  "status": "candidate"},
                                 {"id": "F002", "claim": "непрочитанный блок", "source_ids": ["blk_zzz"],
                                  "evidence": "x", "status": "candidate"}]}
        return {"actions": [{"tool": "read", "id": "blk_a"}], "findings": [], "operations": [], "done": False}

    call, calls = _scripted_call(script)
    ctx = _ctx(version, out)
    state = asyncio.run(runner.run_investigation_stage(ctx, call=call))
    assert state["status"] == "steps_exhausted"
    assert len(calls) == runner.MAX_STEPS
    assert [f["id"] for f in state["findings"]] == ["F001"]
    assert state["rejected_candidate_records"][0]["reason"] == "Finding cites unread evidence"
    assert calls[0]["model"] == "claude-sonnet-5-5" and calls[0]["reasoning_effort"] == "medium"
    saved = runner.load_result(out)
    assert runner.usable_candidates(saved) == state["findings"]
    assert ctx._pipeline["investigation"]["status"] == "done"
    assert ctx._usage.count("investigation") == runner.MAX_STEPS


def test_failure_keeps_collected_candidates(tmp_path, enabled):
    version, out = _version(tmp_path)
    runner.write_request_marker(out, requested=True)

    def script(step):
        if step == 0:
            return {"actions": [{"tool": "search", "query": "ТЕ3"}], "findings": [], "operations": []}
        if step == 1:
            return {"actions": [], "operations": [], "findings": [
                {"id": "F001", "claim": "c", "source_ids": ["blk_a"], "evidence": "e", "status": "question"}]}
        return _result(error="model_not_found")

    call, calls = _scripted_call(script)
    state = asyncio.run(runner.run_investigation_stage(_ctx(version, out), call=call))
    assert state["status"] == "failed" and len(state["findings"]) == 1
    assert len(calls) == 3  # фатальная ошибка не повторяется
    assert runner.usable_candidates(runner.load_result(out))


def test_transient_error_retried_at_most_four_times(tmp_path, enabled):
    version, out = _version(tmp_path)
    runner.write_request_marker(out, requested=True)
    call, calls = _scripted_call(lambda step: _result(error="429 too many requests"))

    async def no_sleep(_):
        return None

    run = runner.InvestigationRun(project_id="P", source_dir=version, output_dir=out,
                                  project_label="P", model="m", call=call, sleep=no_sleep)
    state = asyncio.run(runner.run_investigation_loop(run))
    assert state["status"] == "failed" and len(calls) == runner.MAX_ATTEMPTS


def test_time_budget_stops_loop_and_keeps_status(tmp_path, enabled, monkeypatch):
    monkeypatch.setenv("AUDIT_INVESTIGATION_WALL_SECONDS", "60")
    version, out = _version(tmp_path)
    ticks = iter([0, 0, 0, 30, 30, 61, 61, 61, 61, 61])
    call, calls = _scripted_call(lambda step: {"actions": [], "findings": [], "operations": []})
    run = runner.InvestigationRun(project_id="P", source_dir=version, output_dir=out,
                                  project_label="P", model="m", call=call, clock=lambda: next(ticks, 61))
    state = asyncio.run(runner.run_investigation_loop(run))
    assert state["status"] == "time_exhausted"
    assert len(calls) < runner.MAX_STEPS


def test_resume_reuses_finished_result_of_same_request(tmp_path, enabled):
    version, out = _version(tmp_path)
    marker = runner.write_request_marker(out, requested=True)
    runner._write_json(out / runner.INVESTIGATION_FILENAME, {
        "status": "steps_exhausted", "request_id": marker["request_id"],
        "findings": [{"id": "F001", "claim": "c", "source_ids": ["blk_a"], "evidence": "e", "status": "candidate"}]})

    async def never(*a, **k):
        raise AssertionError("model must not be called on resume")

    state = asyncio.run(runner.run_investigation_stage(_ctx(version, out), call=never))
    assert state.get("reused") is True

    # Результат другого запуска (другой request_id) повторно не используется.
    runner.write_request_marker(out, requested=True)
    call, calls = _scripted_call(lambda step: {"actions": [], "findings": [], "operations": [], "done": True})
    state = asyncio.run(runner.run_investigation_stage(_ctx(version, out), call=call))
    assert state["status"] == "completed" and len(calls) == 1


def _base_findings(out: Path):
    base = {"meta": {}, "findings": [
        {"id": "F-001", "severity": "ЭКОНОМИЧЕСКОЕ", "category": "documentation",
         "problem": "Марки кабелей различаются", "description": "d1", "solution": "s", "risk": "r"},
        {"id": "F-002", "severity": "ЭКОНОМИЧЕСКОЕ", "category": "documentation",
         "problem": "Количество датчиков в спецификации", "description": "d2", "solution": "s", "risk": "r"},
    ]}
    (out / "03_findings.json").write_text(json.dumps(base, ensure_ascii=False), encoding="utf-8")
    (out / "document_graph.json").write_text(json.dumps({"pages": [
        {"page": 1, "sheet_no_normalized": "6"}, {"page": 2, "sheet_no_normalized": "7"}]}), encoding="utf-8")
    return base


def _with_candidates(out: Path, marker: dict):
    cands = [
        {"id": "F001", "claim": "дубль", "source_ids": ["blk_a"], "evidence": "e1", "status": "candidate"},
        {"id": "F002", "claim": "дополнение", "source_ids": ["blk_b"], "evidence": "e2", "status": "candidate"},
        {"id": "F003", "claim": "новое", "source_ids": ["blk_a", "blk_b"], "evidence": "e3", "status": "question"},
        {"id": "F004", "claim": "без блоков", "source_ids": ["blk_missing"], "evidence": "e4", "status": "candidate"},
    ]
    runner._write_json(out / runner.INVESTIGATION_FILENAME,
                       {"status": "steps_exhausted", "request_id": marker["request_id"], "findings": cands})


def _decision(cid, relation, target=None):
    return {"candidate_id": cid, "relation": relation, "target_id": target,
            "new_facts": "лист 7: другое количество" if relation == "supplements" else "",
            "severity": "ЭКОНОМИЧЕСКОЕ",
            "category": "quantities", "problem": f"p {cid}", "description": f"d {cid}", "solution": "s",
            "risk": "r", "norm": ""}


def test_formalize_appends_without_touching_main(tmp_path, enabled):
    version, out = _version(tmp_path)
    base = _base_findings(out)
    _with_candidates(out, runner.write_request_marker(out, requested=True))
    seen = {}

    async def call(messages, **kw):
        seen.update(kw)
        seen["payload"] = json.loads(messages[1]["content"])
        return _result({"decisions": [_decision("F001", "duplicate", "F-001"),
                                      _decision("F002", "supplements", "F-002"),
                                      _decision("F003", "new"), _decision("F004", "new")]})

    ctx = _ctx(version, out)
    report = asyncio.run(integrate.formalize_and_merge(out, version, project_id="P",
                                                       model="m", call=call, log=ctx.log))
    assert report["status"] == "done" and report["added"] == 2
    assert seen["output_schema"] is integrate.FORMALIZE_SCHEMA
    assert [r["id"] for r in seen["payload"]["MAIN"]] == ["F-001", "F-002"]
    data = json.loads((out / "03_findings.json").read_text(encoding="utf-8"))
    assert data["findings"][:2] == base["findings"]
    sup, new = data["findings"][2:]
    assert (sup["id"], new["id"]) == ("F-003", "F-004")
    assert sup["source_stage"] == new["source_stage"] == "investigation"
    assert sup["supplements_finding_id"] == "F-002" and sup["description"].startswith("Дополняет замечание F-002.")
    assert sup["evidence"] == [{"type": "text", "block_id": "blk_b", "page": 2}] and sup["sheet"] == "Лист 7"
    assert new["page"] == [1, 2] and new["sheet"] == "Лист 6, Лист 7"
    assert new["investigation"]["candidate_status"] == "question"
    ledger = {x["candidate_id"]: x["outcome"] for x in report["ledger"]}
    assert ledger == {"F001": "covered_by", "F002": "supplements", "F003": "new", "F004": "dropped_no_block_refs"}
    assert runner.load_result(out)["merge"]["status"] == "done"


def test_duplicate_without_valid_target_is_kept(tmp_path, enabled):
    version, out = _version(tmp_path)
    _base_findings(out)
    _with_candidates(out, runner.write_request_marker(out, requested=True))

    async def call(messages, **kw):
        return _result({"decisions": [_decision("F001", "duplicate", "F-999")]})

    report = asyncio.run(integrate.formalize_and_merge(out, version, project_id="P", model="m", call=call))
    outcomes = {x["candidate_id"]: x["outcome"] for x in report["ledger"]}
    # F001: «повтор» без существующей цели — сохранён; F002/F003 модель пропустила —
    # сохранены из тезиса; F004 без блоков документа — отброшен.
    assert outcomes == {"F001": "new", "F002": "new_unformalized", "F003": "new_unformalized",
                        "F004": "dropped_no_block_refs"}
    assert report["added"] == 3


def test_formalize_failure_leaves_main_list(tmp_path, enabled):
    version, out = _version(tmp_path)
    _base_findings(out)
    before = (out / "03_findings.json").read_text(encoding="utf-8")
    _with_candidates(out, runner.write_request_marker(out, requested=True))

    async def call(messages, **kw):
        return _result(error="model_not_found")

    ctx = _ctx(version, out)
    report = asyncio.run(integrate.formalize_and_merge(out, version, project_id="P", model="m",
                                                       call=call, log=ctx.log))
    assert report["status"] == "failed"
    assert (out / "03_findings.json").read_text(encoding="utf-8") == before


def test_model_follows_findings_merge_mode(enabled, monkeypatch):
    from backend.app.core import config
    assert runner.investigation_model() == "claude-sonnet-5-5"
    monkeypatch.setitem(config.STAGE_MODEL_CONFIG, "findings_merge", "codex/gpt-6-astra")
    assert runner.investigation_model() == "codex/gpt-6-astra"
    monkeypatch.setitem(config.STAGE_MODEL_CONFIG, "investigation", "claude-opus-5-5")
    assert runner.investigation_model() == "claude-opus-5-5"


def test_excel_source_column_only_with_investigation_findings():
    from backend.app.pipeline.stages.report import generate_excel_report as xr
    plain = [{"id": "F-001"}]
    assert xr.project_columns(plain) == list(xr.PROJ_COLUMNS)
    cols = [k for k, _, _ in xr.project_columns(plain + [{"id": "F-002", "source_stage": "investigation",
                                                          "supplements_finding_id": "F-001"}])]
    assert cols.index("source") == cols.index("expert_decision") - 1
    assert xr.f_source({"source_stage": "investigation", "supplements_finding_id": "F-001"}, 1) \
        == "Исследовательская проверка (дополняет F-001)"
    assert xr.f_source({}, 1) == "Основной аудит"


def test_failed_investigation_is_not_reported_as_done(tmp_path, enabled):
    version, out = _version(tmp_path)
    _base_findings(out)
    marker = runner.write_request_marker(out, requested=True)
    runner._write_json(out / runner.INVESTIGATION_FILENAME,
                       {"status": "failed", "request_id": marker["request_id"], "findings": [], "error": "x"})
    ctx = _ctx(version, out)
    report = asyncio.run(integrate.integrate_in_findings_merge(ctx))
    assert report["status"] == "investigation_failed"
    assert "investigation" not in ctx._pipeline  # ошибку этапа не затираем «выполнена»


def test_missing_sources_fail_soft(tmp_path, enabled):
    version, out = _version(tmp_path)
    (version / "02_work" / "blocks.json").unlink()
    runner.write_request_marker(out, requested=True)

    async def never(*a, **k):
        raise AssertionError("no call without sources")

    ctx = _ctx(version, out)
    state = asyncio.run(runner.run_investigation_stage(ctx, call=never))
    assert state["status"] == "failed" and "blocks.json" in state["error"]
    assert ctx._pipeline["investigation"]["status"] == "error"


def test_supplements_without_new_facts_is_duplicate():
    meta = {"blk_a": {"block_id": "blk_a", "page_index": 0, "block_type": "text"}}
    cands = [{"id": "F001", "claim": "c", "source_ids": ["blk_a"], "evidence": "e", "status": "candidate"}]
    dec = [{**_decision("F001", "supplements", "F-001"), "new_facts": "  "}]
    findings, ledger = integrate.build_findings(dec, cands, {"F-001"}, meta, {})
    assert findings == [] and ledger == [{"candidate_id": "F001", "outcome": "covered_by", "target_id": "F-001"}]
