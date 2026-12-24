"""Режим «V2 — гибридный» в движке V3. Синтетическая пара; ни одного внешнего вызова."""
from copy import deepcopy
import re

import pytest

from backend.app.services.project_change_v3 import comparison_mode, engine, run_storage
from backend.app.services.project_change_v3 import hybrid_graphic_pass as hgp
from backend.app.services.project_change_v3 import hybrid_residual_pass as hrp
from backend.app.services.project_change_v3 import hybrid_search as hs
from backend.app.services.project_change_v3 import hybrid_text_pass as htp
from backend.app.services.project_change_v3.provider import FakeProvider, ProviderError, set_test_provider
from backend.tests.project_change_v3 import generic_fixture as gf
from backend.tests.project_change_v3.test_failure_states import env  # noqa: F401

UNIT = re.compile(r"\[(OLD|NEW) p(\d+) (\S+) \|")


class HybridFake(FakeProvider):
    def complete(self, **request):
        self.calls.append(deepcopy(request))
        return self.handlers[request["stage"]](**request)


def ref(side, page, block_id, fragment, role):
    return {"side": side, "physical_page": page, "block_id": block_id,
            "relevant_fragment": fragment, "evidence_role": role}


def handlers(*, stop_graphic=False, stop_residual=False):
    def text(**request):
        assert request["prompt"] == htp.PROMPT
        data = request["data"]
        units = {(s, int(p), b) for s, p, b in UNIT.findall(data["old_portion"]["text"] + data["new_portion"]["text"])}
        assert ("OLD", 1, "o1_text") in units and ("NEW", 1, "n1_table") in units
        return {
            "pair": gf.PAIR_ID, "portion_pair": data["portion_pair"],
            "page_links": [{"old_pages": [1], "new_pages": [1], "relation": "SAME_SHEET", "reason": "Установка П1"},
                           {"old_pages": [2], "new_pages": [2], "relation": "SAME_SHEET", "reason": "Шум"}],
            "projectchanges": [{
                "projectchange_id": "T-C1", "engineering_subject": "Приточная установка П1",
                "scope": "Система П1", "locations": ["Лист 1"],
                "change_summary": "Расход П1 увеличен с 1000 до 1200 м3/ч.",
                "old_state": "1000 м3/ч", "new_state": "1200 м3/ч",
                "changed_parameters": [{"name": "Расход", "old_value": "1000", "new_value": "1200",
                                        "unit": "м3/ч", "location": "П1"}],
                "evidence_items": [ref("OLD", 1, "o1_text", "1000 м3/ч", "OLD_STATE"),
                                   ref("NEW", 1, "n1_table", "1200 м3/ч", "NEW_STATE")],
                "confidence": 0.8, "why_one_event": "Один параметр одной установки",
                "needs_image_confirmation": False}],
            "unresolved_hints": [{
                "hint_id": "T-H1", "kind": "UNRESOLVED_HINT", "engineering_subject": "Шум",
                "suspected_change": "Возможно изменён уровень шума", "old_pages": [2], "new_pages": [2],
                "evidence_items": [ref("OLD", 2, "o2_text", "45 дБА", "OLD_STATE")],
                "missing_proof_or_conflict": "Нет доказательства NEW"}],
            "coverage_notes": [],
        }

    def graphic(**request):
        assert request["prompt"] == hgp.PROMPT and request["images"]
        if stop_graphic:
            raise ProviderError("TEST_STOP", "synthetic stopped run")
        data = request["data"]
        return {
            "pair": gf.PAIR_ID, "group": data["group"],
            "projectchanges": [{
                "projectchange_id": "G-C1", "engineering_subject": "Схема установки П1",
                "scope": "Схема П1", "locations": ["Лист 1"],
                "change_summary": "На схеме П1 изменено обозначение.", "old_state": "старая схема",
                "new_state": "новая схема", "changed_parameters": [],
                # Пустой block_id — ссылка на картинку всей страницы; код привязывает её к единственному чертежу.
                "evidence_items": [ref("OLD", 1, "o1_graphic", "схема П1", "OLD_STATE"),
                                   ref("NEW", 1, "", "схема П1", "NEW_STATE")],
                "confidence": 0.7, "why_one_event": "Одна схема"}],
            "unresolved_hints": [],
            "confirmations": [{"finding_id": "T-C1", "verdict": "CONFIRMED", "explanation": "Видно на схеме",
                               "evidence_items": []}],
            "coverage_notes": [],
        }

    def residual(**request):
        assert request["prompt"] == hrp.PROMPT
        if stop_residual:
            raise ProviderError("TEST_STOP", "synthetic stopped run")
        data = request["data"]
        return {
            "pair": gf.PAIR_ID, "group": data["group"], "projectchanges": [], "unresolved_hints": [],
            "dispositions": [{"hint_id": h["hint_id"], "disposition": "UNRESOLVED", "result_ids": [],
                              "explanation": "Не доказано"} for h in data["RESIDUAL_HINTS"]],
            "coverage": [{"side": p["side"], "physical_page": p["physical_page"], "item": "Чертёж",
                          "status": "UNCHANGED", "covered_by": []} for p in data["SWEEP_PAGES"]],
            "coverage_notes": [],
        }

    return {**gf.fake_handlers(), "MAPPING": text, "MINING": graphic, "UNMATCHED_REVIEW": residual}


@pytest.fixture(autouse=True)
def _models(monkeypatch):
    # Один режим на обеих дорожках: Codex (Sol 6.2) и Claude (Opus 5.5).
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "sol62,opus55")


def run(env, **kwargs):
    kwargs.setdefault("comparison_mode", "hybrid")
    return engine.run_v3_pipeline(session_id=env["session_id"], pair_id=gf.PAIR_ID, **kwargs)


def artifact(env, state, name):
    return run_storage.read(run_storage.run_dir(env["session_id"], gf.PAIR_ID, state["run_id"]) / (name + ".json"))


@pytest.mark.parametrize("profile", ["sol62", "opus55"])
def test_hybrid_mode_runs_three_passes_on_codex_and_claude_profiles(env, monkeypatch, profile):
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "0")
    fake = HybridFake(handlers=handlers())
    set_test_provider(fake)
    state = run(env, model_profile=profile)
    assert state["reason_code"] == "v3_completed", state
    prov = state["provenance"]
    assert prov["comparison_mode"] == "hybrid"
    assert prov["model_profile"] == profile
    assert prov["hybrid_method_version"] == hs.VERSION
    assert prov["mapper_plan"]["mode"] == "hybrid"
    stages = [c["stage"] for c in fake.calls]
    # Ни стандартного Mapper, ни Miner, ни отдельного разбора страниц без пары.
    assert not any(c["prompt"] in (engine.MAPPER_PROMPT, engine.UNMATCHED_PROMPT) for c in fake.calls)
    assert stages.count("MAPPING") == 1 and stages.count("MINING") == 1
    assert stages.count("UNMATCHED_REVIEW") >= 1
    ledger = artifact(env, state, hs.ARTIFACT)
    assert {r["action"] for r in ledger["repairs"]} >= {"BOUND_TO_ONLY_DRAWING"}
    result = artifact(env, state, "project_change_v3_result")
    subjects = {c["engineering_subject"] for c in result["projectchanges"]}
    assert {"Приточная установка П1", "Схема установки П1"} <= subjects
    evidence = [e for c in result["projectchanges"] for e in c["evidence_items"]]
    assert all(e["block_id"] for e in evidence)
    assert any(e["side"] == "NEW" and e["block_id"] == "n1_graphic" for e in evidence)
    supplemental = artifact(env, state, "project_change_v3_supplemental_results")
    assert supplemental["enabled"] is False and supplemental["batches"] == []
    assert state["pipeline_stages"]["UNMATCHED_REVIEW"]["status"] == "COMPLETED"
    assert state["comparison_mode"] == "hybrid"
    run_storage.validate(env["session_id"], gf.PAIR_ID, state["run_id"])


def test_stopped_hybrid_run_resumes_without_repeating_accepted_answers(env, monkeypatch):
    from backend.app.services.project_change_v3 import resume
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "0")
    set_test_provider(HybridFake(handlers=handlers(stop_graphic=True)))
    stopped = run(env, model_profile="sol62")
    assert stopped["status"] in {"FAILED", "PAUSED"}, stopped
    assert resume.resume_available(env["session_id"], gf.PAIR_ID, stopped["run_id"])
    options = resume.resume_options(env["session_id"], gf.PAIR_ID, stopped["run_id"])
    assert options["comparison_mode"] == "hybrid" and options["can_switch_model"] is False
    assert options["saved_regions"] == 1
    fake = HybridFake(handlers=handlers())
    set_test_provider(fake)
    done = run(env, comparison_mode=None, resume_from_run_id=stopped["run_id"])
    assert done["reason_code"] == "v3_completed", done
    assert done["provenance"]["comparison_mode"] == "hybrid"
    assert done["provenance"]["resumed_from"]["saved_answers"] == 1
    assert [c["stage"] for c in fake.calls].count("MAPPING") == 0  # текстовый ответ взят из донора


def test_resume_reuses_drawing_answers_from_the_run_folder_of_the_donor(env, monkeypatch):
    # Досборка готовит источники в свою папку: пути к кропам другие, содержимое то же.
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "0")
    set_test_provider(HybridFake(handlers=handlers(stop_residual=True)))
    stopped = run(env, model_profile="opus55")
    assert stopped["status"] in {"FAILED", "PAUSED"}, stopped
    fake = HybridFake(handlers=handlers())
    set_test_provider(fake)
    done = run(env, comparison_mode=None, resume_from_run_id=stopped["run_id"])
    assert done["reason_code"] == "v3_completed", done
    assert done["provenance"]["resumed_from"]["saved_answers"] == 2
    assert {c["stage"] for c in fake.calls} & {"MAPPING", "MINING"} == set()


def test_hybrid_resume_refuses_model_switch(env, monkeypatch):
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "0")
    set_test_provider(HybridFake(handlers=handlers(stop_graphic=True)))
    stopped = run(env, model_profile="sol62")
    set_test_provider(HybridFake(handlers=handlers()))
    state = run(env, comparison_mode=None, resume_from_run_id=stopped["run_id"],
                model_profile="opus55", resume_model_policy="remaining_stages")
    assert state["reason_code"] == "resume_refused", state


def test_disabled_hybrid_mode_is_refused_everywhere(monkeypatch):
    from fastapi import HTTPException
    from backend.app.api.routers import stage_comparison as api
    monkeypatch.setenv("PROJECT_COMPARISON_V3_HYBRID_ENABLED", "1")
    assert {"code": "hybrid", "label": "V2 — гибридный", "lanes": ["claude", "gemini"]} in api._comparison_mode_choices()
    with comparison_mode.selected("hybrid"):
        assert comparison_mode.provenance()["hybrid_method_version"] == hs.VERSION
    monkeypatch.setenv("PROJECT_COMPARISON_V3_HYBRID_ENABLED", "0")
    assert all(item["code"] != "hybrid" for item in api._comparison_mode_choices())
    with pytest.raises(ValueError):
        with comparison_mode.selected("hybrid"):
            pass
    with pytest.raises(HTTPException):
        api._require_comparison_mode_enabled("hybrid")


def test_subjects_mode_is_withdrawn_from_the_portal_unless_enabled(monkeypatch):
    from fastapi import HTTPException
    from backend.app.api.routers import stage_comparison as api
    monkeypatch.delenv(comparison_mode.SUBJECTS_ENV, raising=False)
    assert [item["code"] for item in api._comparison_mode_choices() if item["code"] == "subjects"] == []
    with pytest.raises(HTTPException) as refused:
        api._require_comparison_mode_enabled("subjects", "opus55")
    assert refused.value.status_code == 400 and "снят" in refused.value.detail
    api._require_comparison_mode_enabled(None)  # досборка прежнего прогона режим не передаёт
    monkeypatch.setenv(comparison_mode.SUBJECTS_ENV, "1")
    assert any(item["code"] == "subjects" for item in api._comparison_mode_choices())
    api._require_comparison_mode_enabled("subjects")


def test_hybrid_mode_is_claude_and_gemini_only_by_default(monkeypatch):
    from fastapi import HTTPException
    from backend.app.api.routers import stage_comparison as api
    from backend.app.services.stage_comparison import production_batch
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "sol62,opus55")
    monkeypatch.delenv("PROJECT_COMPARISON_V3_HYBRID_LANES", raising=False)
    api._require_comparison_mode_enabled("hybrid", "opus55")
    with pytest.raises(HTTPException) as refused:
        api._require_comparison_mode_enabled("hybrid", "sol62")
    assert refused.value.status_code == 400
    api._require_comparison_mode_enabled("standard", "sol62")
    with pytest.raises(ValueError, match="недоступен"):
        production_batch.start("no-session", [{"left_pdf": "x", "right_pdf": "y"}], ai_mode="STANDARD",
                               model_profile="sol62", comparison_mode="hybrid")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "sol62,opus55,agy_neon,agy_neon_m")
    api._require_comparison_mode_enabled("hybrid", "agy_neon")
    api._require_comparison_mode_enabled("hybrid", "agy_neon_m")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_HYBRID_LANES", "claude,codex")
    assert hs.lanes() == ("claude", "codex")
    with pytest.raises(HTTPException):
        api._require_comparison_mode_enabled("hybrid", "agy_neon")
    with pytest.raises(HTTPException):
        api._require_comparison_mode_enabled("hybrid", "agy_neon_m")
    api._require_comparison_mode_enabled("hybrid", "sol62")
    monkeypatch.setenv("PROJECT_COMPARISON_V3_HYBRID_ENABLED", "0")
    assert hs.lanes() == ()


def test_neon_thinking_level_choices_and_source_restore(monkeypatch):
    from dataclasses import asdict
    from backend.app.api.routers import stage_comparison as api
    from backend.app.services.project_change_v3 import contracts, source_model
    monkeypatch.setenv("PROJECT_COMPARISON_V3_MODEL_CHOICES", "sol62,opus55,agy_neon,agy_neon_m")
    choices = api._v3_model_choices()
    by_code = {item["code"]: item for item in choices["items"]}
    assert by_code["agy_neon"]["group"] == "agy_neon"
    assert by_code["agy_neon"]["group_label"] == "Gemini 4 Neon (Antigravity)"
    assert by_code["agy_neon"]["thinking_level"] == "XHigh"
    assert by_code["agy_neon_m"]["group"] == "agy_neon"
    assert by_code["agy_neon_m"]["group_label"] == "Gemini 4 Neon (Antigravity)"
    assert by_code["agy_neon_m"]["thinking_level"] == "Medium"
    assert by_code["agy_neon_m"]["lane"] == "gemini"
    assert "group" not in by_code["sol62"] and "group" not in by_code["opus55"]
    restored = source_model.from_state({
        "provenance": {
            "provider": "antigravity_cli_subscription",
            "model": "gemini-4-neon-medium",
            "model_profile": "agy_neon_m",
        }
    })
    assert restored == contracts.MODEL_PROFILES["agy_neon_m"]
    assert set(asdict(contracts.MODEL_PROFILES["agy_neon"]).keys()) == {
        "key", "label", "selection", "provider", "model", "engine_variant",
    }


def test_api_and_batch_accept_hybrid_mode():
    from backend.app.api.routers.stage_comparison import ProductionBatchRequest, ProductionRunRequest
    from backend.app.services.project_change_catalog.catalog import _comparison_mode_label
    assert ProductionRunRequest(input_mode="DOCUMENT", comparison_mode="hybrid").comparison_mode == "hybrid"
    batch = ProductionBatchRequest(pairs=[{"left_pdf": "x", "right_pdf": "y"}], comparison_mode="hybrid")
    assert batch.comparison_mode == "hybrid"
    assert _comparison_mode_label("hybrid") == "V2 — гибридный"
    assert _comparison_mode_label(None) == "Стандартный"


def test_residual_fallback_packs_hints_instead_of_one_request_each(env, monkeypatch):
    # Окно вызова, в которое сверка целиком не помещается (как у Codex на больших группах):
    # не больше двух подсказок и одной страницы полноты в запросе.
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "0")
    measure = hs.HybridSearch.measure

    def small_window(self, prompt, data, schema, images):
        result = measure(self, prompt, data, schema, images)
        if prompt == hrp.PROMPT:
            result = {**result, "fits": len(data["RESIDUAL_HINTS"]) <= 2 and len(data["SWEEP_PAGES"]) <= 1}
        return result

    monkeypatch.setattr(hs.HybridSearch, "measure", small_window)
    base = handlers()

    def text(**request):
        answer = base["MAPPING"](**request)
        hint = answer["unresolved_hints"][0]
        answer["unresolved_hints"] = [{**hint, "hint_id": f"T-H{i}"} for i in range(1, 6)]
        return answer

    fake = HybridFake(handlers={**base, "MAPPING": text})
    set_test_provider(fake)
    state = run(env, model_profile="sol62")
    assert state["reason_code"] == "v3_completed", state
    ledger = artifact(env, state, hs.ARTIFACT)
    groups = ledger["plan"]["residual"]["groups"]
    hints = [h for g in groups for h in g["hints"]]
    assert sorted(hints) == [f"T-H{i}" for i in range(1, 6)]  # каждая подсказка ровно в одном запросе
    assert all(len(g["hints"]) <= 2 and len(g["sweep"]) <= 1 for g in groups)
    assert len([g for g in groups if g["hints"]]) == 3  # 5 подсказок пакетами по 2, а не 5 запросов
    assert not [g for g in ledger["gaps"] if g["kind"] in ("HINT_NOT_FITTING", "SWEEP_NOT_FITTING")]


def test_verdict_may_cite_whole_page_of_a_sheet_with_several_drawings():
    """10.12.2026, АР2.2 на Neon: REJECTED-вердикт сослался на тайл над основной надписью (block_id "")
    листа NEW с тремя чертежами — вся пара упала. Вердикту можно, карточке и подсказке — нет."""
    records = {("OLD", 22): {"blocks": [{"block_id": "o1", "modality": "GRAPHIC"}]},
               ("NEW", 22): {"blocks": [{"block_id": n, "modality": "GRAPHIC"} for n in ("n1", "n2", "n3")]}}
    group = hgp.Group("p", 5, new_pages=[22], old_pages=[22])
    page_ref = {"side": "NEW", "physical_page": 22, "block_id": ""}
    answer = {"projectchanges": [], "unresolved_hints": [],
              "confirmations": [{"finding_id": "T-1", "verdict": "REJECTED",
                                 "evidence_items": [{"side": "OLD", "physical_page": 22, "block_id": "o1"}, page_ref]}]}
    assert hs.repair_page_references(answer, records, ("confirmations",)) == []
    assert hs.check_graphic(answer, group, records) == []
    outside = {"side": "NEW", "physical_page": 23, "block_id": ""}
    answer["confirmations"][0]["evidence_items"].append(outside)
    assert hs.check_graphic(answer, group, records) == ["T-1: NEW p23  не из группы"]
    answer["confirmations"][0]["evidence_items"].pop()
    answer["unresolved_hints"] = [{"hint_id": "G-1", "evidence_items": [page_ref]}]
    answer["projectchanges"] = [{"projectchange_id": "C-1", "evidence_items": [page_ref]}]
    assert hs.check_graphic(answer, group, records) == ["C-1: NEW p22  не из группы", "G-1: NEW p22  не из группы"]


def test_drawing_pass_hint_citing_whole_sheet_is_bound_to_all_its_drawings():
    """10.12.2026: подсказка чертёжного прохода сослалась на лист с несколькими чертежами целиком."""
    records = {("OLD", 6): {"blocks": [{"block_id": "o1", "modality": "GRAPHIC"},
                                       {"block_id": "o2", "modality": "GRAPHIC"}]},
               ("NEW", 50): {"blocks": [{"block_id": "n1", "modality": "GRAPHIC"}]}}
    group = hgp.Group("p", 10, new_pages=[50], old_pages=[6])
    hint = {"hint_id": "G-G010-H002", "evidence_items": [
        {"side": "NEW", "physical_page": 50, "block_id": "n1", "relevant_fragment": "a"},
        {"side": "OLD", "physical_page": 6, "block_id": "", "relevant_fragment": "b"}]}
    answer = {"projectchanges": [], "unresolved_hints": [deepcopy(hint)], "confirmations": []}
    assert hs.repair_page_references(deepcopy(answer), records, ("unresolved_hints",)) == []  # прочие проходы — как было
    repairs = hs.repair_page_references(answer, records, ("unresolved_hints",), spread_hints=True)
    assert repairs == [{"owner": "G-G010-H002", "side": "OLD", "physical_page": 6,
                        "action": "BOUND_TO_ALL_DRAWINGS", "block_ids": ["o1", "o2"]}]
    assert [(e["block_id"], e["relevant_fragment"]) for e in answer["unresolved_hints"][0]["evidence_items"]] == [
        ("n1", "a"), ("o1", "b"), ("o2", "b")]
    assert hs.check_graphic(answer, group, records) == []


def test_drawing_pass_card_citing_whole_sheet_is_bound_to_all_its_drawings():
    """14.12.2026: карточка чертёжного прохода сослалась на лист NEW с двумя рисунками (block_id '')."""
    records = {("OLD", 42): {"blocks": [{"block_id": "o1", "modality": "GRAPHIC"}]},
               ("NEW", 101): {"blocks": [{"block_id": "n1", "modality": "GRAPHIC"},
                                         {"block_id": "n2", "modality": "GRAPHIC"}]}}
    group = hgp.Group("p", 35, new_pages=[101], old_pages=[42])
    card = {"projectchange_id": "G-G035-C002", "evidence_items": [
        {"side": "OLD", "physical_page": 42, "block_id": "o1", "relevant_fragment": "a"},
        {"side": "NEW", "physical_page": 101, "block_id": "", "relevant_fragment": "b"}]}
    answer = {"projectchanges": [deepcopy(card)], "unresolved_hints": [], "confirmations": []}
    assert hs.repair_page_references(deepcopy(answer), records, ("projectchanges",)) == []
    repairs = hs.repair_page_references(answer, records, ("projectchanges",), spread_hints=True)
    assert repairs == [{"owner": "G-G035-C002", "side": "NEW", "physical_page": 101,
                        "action": "BOUND_TO_ALL_DRAWINGS", "block_ids": ["n1", "n2"]}]
    assert [(e["block_id"], e["relevant_fragment"]) for e in answer["projectchanges"][0]["evidence_items"]] == [
        ("o1", "a"), ("n1", "b"), ("n2", "b")]
    assert hs.check_graphic(answer, group, records) == []


def test_resume_identity_ignores_tile_paths_and_accepts_checkpoints_saved_before_the_fix(monkeypatch, tmp_path):
    """10.12.2026: «Досчитать» обеих гибридных пар объекта 256 отказал — путь тайла (поле ``ref``)
    содержит id прогона, и отпечаток источников у каждого прогона был свой."""
    sha = {"tile": "a" * 64}

    def record(work_dir, side, page):
        run = work_dir.parent.name
        return {"side": side, "physical_page": page, "full_page_ref": f"/r/runs/{run}/full.png",
                "blocks": [{"block_id": "b1", "modality": "GRAPHIC", "graphic_crop_ref": f"/r/runs/{run}/b1.png"}],
                "legible_tiles": [{"ref": f"/r/runs/{run}/project_change_v3/source/t.png", "name": "t.png",
                                   "block_id": "b1", "sha256": sha["tile"]}]}

    monkeypatch.setattr(hs, "load_page_record", record)

    def search(run_id, donor=None):
        return hs.HybridSearch(
            pair_id="P", run_id=run_id, structure=[{"side": "NEW", "physical_page": 1}],
            work_dir=tmp_path / run_id / "project_change_v3", source_manifest={},
            profile=hs.contracts.MODEL_PROFILES["opus55"], provider=None, on_outcome=None, workers=1,
            save=lambda *a: None, progress=lambda *a, **k: None, donor_checkpoint=donor, settings=hs.Settings())

    assert search("RUN_A").identity == search("RUN_B").identity

    # Отпечаток донора, сохранённый прежней формулой (путь тайла внутри).
    fixed = hs._without_paths
    monkeypatch.setattr(hs, "_without_paths", lambda r: hs._legacy_without_paths(r, "-", "-"))
    legacy = search("DONOR").identity
    monkeypatch.setattr(hs, "_without_paths", fixed)
    assert legacy != search("DONOR").identity

    resumed = search("NEW", {"identity": legacy, "run_id": "DONOR", "entries": []})
    assert resumed.identity == legacy  # ключи сохранённых ответов совпадут
    current = search("NEW", {"identity": search("DONOR").identity, "run_id": "DONOR", "entries": []})
    assert current.identity == search("DONOR").identity

    sha["tile"] = "b" * 64  # другой файл тайла — уже другой источник
    with pytest.raises(hs.HybridRecoveryError):
        search("NEW", {"identity": legacy, "run_id": "DONOR", "entries": []})


def test_refused_resume_without_checkpoint_leads_to_its_donor(monkeypatch, tmp_path):
    """10.12.2026: после отказа досчёта последним прогоном пары стал отказ без контрольной точки,
    и кнопка «Досчитать» пропала, хотя ответы донора целы."""
    import json
    from backend.app.services.project_change_v3 import resume

    monkeypatch.setattr(run_storage, "run_dir", lambda s, p, r: tmp_path / r)

    def make(run_id, *, checkpoint=None, resumed_from=None):
        d = tmp_path / run_id
        d.mkdir()
        prov = {"comparison_mode": "hybrid", "model_profile": "opus55"}
        if resumed_from:
            prov["resumed_from"] = {"run_id": resumed_from, "mode": "hybrid_search", "saved_answers": 1}
        if checkpoint is not None:
            (d / (hs.CHECKPOINT + ".json")).write_text(json.dumps(checkpoint), encoding="utf-8")
            prov["hybrid_checkpoint_sha256"] = hs.digest(checkpoint)
        (d / "state.json").write_text(json.dumps({"status": "FAILED", "provenance": prov}), encoding="utf-8")
        (d / "run_manifest.json").write_text(json.dumps({"session_id": "S", "pair_id": "P", "run_id": run_id}),
                                             encoding="utf-8")

    donor_checkpoint = {"run_id": "DONOR", "identity": "x", "entries": [{"key": "k"}]}
    make("DONOR", checkpoint=donor_checkpoint)
    make("REFUSED", resumed_from="DONOR")
    make("REFUSED2", resumed_from="REFUSED")

    for run in ("REFUSED", "REFUSED2"):
        checkpoint, state = hs.load_checkpoint("S", "P", run)
        assert checkpoint == donor_checkpoint
        assert resume.resume_available("S", "P", run)
        assert resume.resume_options("S", "P", run)["saved_regions"] == 1

    # Свой файл есть, но изменён — к донору не переходим.
    make("TAMPERED", checkpoint={"run_id": "TAMPERED", "entries": []}, resumed_from="DONOR")
    (tmp_path / "TAMPERED" / (hs.CHECKPOINT + ".json")).write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError):
        hs.load_checkpoint("S", "P", "TAMPERED")

    # Петля в цепочке не зацикливается.
    make("LOOP_A", resumed_from="LOOP_B")
    make("LOOP_B", resumed_from="LOOP_A")
    with pytest.raises(ValueError):
        hs.load_checkpoint("S", "P", "LOOP_A")


def test_transient_break_of_a_drawing_answer_is_asked_again(env, monkeypatch):
    """10.12.2026: CLI Claude завершился, не дописав итоговую строку (TRANSIENT) — пара падала без повтора."""
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "0")
    base = handlers()
    calls = {"n": 0}

    def graphic(**request):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ProviderError("TRANSIENT", 'ца отметок\\"}]},{\\"finding_id\\":\\"T-1')
        return base["MINING"](**request)

    fake = HybridFake(handlers={**base, "MINING": graphic})
    set_test_provider(fake)
    state = run(env, model_profile="opus55")
    assert state["reason_code"] == "v3_completed", state
    mining = [c["call_id"] for c in fake.calls if c["stage"] == "MINING"]
    assert len(mining) == 2 and mining[1].endswith("_RETRY_1")


def test_exhausted_structured_output_retries_of_a_text_answer_is_asked_again(env, monkeypatch):
    """17.12.2026: CLI Claude исчерпал свои повторы StructuredOutput (O3N6) — пара падала без повтора."""
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "0")
    base = handlers()
    calls = {"n": 0}

    def text(**request):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ProviderError("ERROR_MAX_STRUCTURED_OUTPUT_RETRIES",
                                "root: must have required property 'portion_pair'")
        return base["MAPPING"](**request)

    fake = HybridFake(handlers={**base, "MAPPING": text})
    set_test_provider(fake)
    state = run(env, model_profile="opus55")
    assert state["reason_code"] == "v3_completed", state
    mapping = [c["call_id"] for c in fake.calls if c["stage"] == "MAPPING"]
    assert any(call_id.endswith("_RETRY_1") for call_id in mapping), mapping


def test_transient_break_twice_still_fails_the_pair(env, monkeypatch):
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "0")
    base = handlers()

    def graphic(**request):
        raise ProviderError("TRANSIENT", "stream cut")

    set_test_provider(HybridFake(handlers={**base, "MINING": graphic}))
    state = run(env, model_profile="opus55")
    assert state["reason_code"] == "hybrid_validation_failed", state


def test_second_resume_in_a_row_accepts_the_identity_adopted_from_the_first_donor(monkeypatch, tmp_path):
    """10.12.2026: досчёт из прогона, который сам был досчётом по старому отпечатку, получал отказ."""
    def record(work_dir, side, page):
        run = work_dir.parent.name
        return {"side": side, "physical_page": page, "full_page_ref": f"/r/runs/{run}/full.png",
                "blocks": [{"block_id": "b1", "modality": "GRAPHIC"}],
                "legible_tiles": [{"ref": f"/r/runs/{run}/t.png", "block_id": "b1", "sha256": "a" * 64}]}

    monkeypatch.setattr(hs, "load_page_record", record)

    def search(run_id, donor=None, lineage=()):
        return hs.HybridSearch(
            pair_id="P", run_id=run_id, structure=[{"side": "NEW", "physical_page": 1}],
            work_dir=tmp_path / run_id / "project_change_v3", source_manifest={},
            profile=hs.contracts.MODEL_PROFILES["opus55"], provider=None, on_outcome=None, workers=1,
            save=lambda *a: None, progress=lambda *a, **k: None, donor_checkpoint=donor, settings=hs.Settings(),
            donor_lineage=lineage)

    fixed = hs._without_paths
    monkeypatch.setattr(hs, "_without_paths", lambda r: hs._legacy_without_paths(r, "-", "-"))
    legacy = search("FIRST").identity  # сохранён до исправления, пути FIRST внутри
    monkeypatch.setattr(hs, "_without_paths", fixed)

    second = search("SECOND", {"identity": legacy, "run_id": "FIRST", "entries": []})
    assert second.identity == legacy  # SECOND сохранит отпечаток FIRST
    saved = {"identity": second.identity, "run_id": "SECOND", "entries": []}
    with pytest.raises(hs.HybridRecoveryError):
        search("THIRD", saved)  # без цепочки — прежний отказ
    assert search("THIRD", saved, ["SECOND", "FIRST"]).identity == legacy


def _limit_search(monkeypatch, tmp_path):
    def record(work_dir, side, page):
        run = work_dir.parent.name
        return {"side": side, "physical_page": page, "full_page_ref": f"/r/runs/{run}/full.png",
                "blocks": [{"block_id": "b1", "modality": "GRAPHIC"}],
                "legible_tiles": [{"ref": f"/r/runs/{run}/t.png", "block_id": "b1", "sha256": "a" * 64}]}

    monkeypatch.setattr(hs, "load_page_record", record)

    def search(run_id, donor=None, lineage=(), limits=(), **settings):
        return hs.HybridSearch(
            pair_id="P", run_id=run_id, structure=[{"side": "NEW", "physical_page": 1}],
            work_dir=tmp_path / run_id / "project_change_v3", source_manifest={},
            profile=hs.contracts.MODEL_PROFILES["opus55"], provider=None, on_outcome=None, workers=1,
            save=lambda *a: None, progress=lambda *a, **k: None, donor_checkpoint=donor,
            settings=hs.Settings(**settings), donor_lineage=lineage, donor_text_limits=limits)
    return search


def _identity_with_limit(search, run_id, limit, monkeypatch, legacy_paths=False):
    """Отпечаток прежней формулы (до 24.12.2026): предел запросов внутри контракта."""
    seen = []
    digest = hs.digest

    def spy(value):
        if isinstance(value, dict) and "contract" in value and "source_packaging" in value:
            contract = {**value["contract"], "hybrid_settings": {
                **value["contract"]["hybrid_settings"], "max_text_requests": limit}}
            seen.append(digest({**value, "contract": contract}))
        return digest(value)

    with monkeypatch.context() as patch:
        patch.setattr(hs, "digest", spy)
        if legacy_paths:
            patch.setattr(hs, "_without_paths", lambda r: hs._legacy_without_paths(r, "-", "-"))
        search(run_id)
    return seen[0]


def test_text_request_limit_is_not_part_of_the_identity(monkeypatch, tmp_path):
    """24.12.2026: предел подняли с 300 до 600, и «Досчитать» отказал при 188 целых ответах."""
    search = _limit_search(monkeypatch, tmp_path)
    assert search("A", max_text_requests=300).identity == search("B", max_text_requests=600).identity
    # остальные настройки меняют сами запросы и остаются в отпечатке
    base = search("A").identity
    for changed in ({"text_budget": 40_000}, {"graphic_cap": 100_000}, {"sweep": False}):
        assert search("A", **changed).identity != base
        with pytest.raises(hs.HybridRecoveryError):
            search("NEW", {"identity": base, "run_id": "A", "entries": []}, ["A"], [300], **changed)


@pytest.mark.parametrize("legacy_paths", [False, True])
def test_resume_accepts_a_checkpoint_saved_with_another_limit(monkeypatch, tmp_path, legacy_paths):
    search = _limit_search(monkeypatch, tmp_path)
    saved = _identity_with_limit(search, "FIRST", 300, monkeypatch, legacy_paths)
    assert saved != search("FIRST").identity
    donor = {"identity": saved, "run_id": "FIRST", "entries": []}
    with pytest.raises(hs.HybridRecoveryError):
        search("SECOND", donor, ["FIRST"], [], max_text_requests=600)  # предел донора неизвестен
    second = search("SECOND", donor, ["FIRST"], [300], max_text_requests=600)
    assert second.identity == saved  # ключи сохранённых ответов совпадут
    # второй досчёт подряд: SECOND записал свой предел 600, отпечаток остался от FIRST
    third = search("THIRD", {"identity": saved, "run_id": "SECOND", "entries": []},
                   ["SECOND", "FIRST"], [600, 300], max_text_requests=900)
    assert third.identity == saved
    # другие настройки по-прежнему не принимаются
    with pytest.raises(hs.HybridRecoveryError):
        search("SECOND", donor, ["FIRST"], [300], text_budget=40_000)


def test_checkpoint_text_limits_come_from_the_recorded_settings(monkeypatch, tmp_path):
    import json
    monkeypatch.setattr(run_storage, "run_dir", lambda s, p, r: tmp_path / r)
    for run, prov in (("C", {"hybrid_settings": {"max_text_requests": 600}}),
                      ("B", {"hybrid_settings": {"max_text_requests": 300}}), ("A", {})):
        (tmp_path / run).mkdir()
        (tmp_path / run / "state.json").write_text(json.dumps({"provenance": prov}), encoding="utf-8")
    assert hs.checkpoint_text_limits("S", "P", ["C", "B", "A", "GONE"]) == [600, 300]


def test_checkpoint_lineage_follows_resumed_from(monkeypatch, tmp_path):
    import json
    monkeypatch.setattr(run_storage, "run_dir", lambda s, p, r: tmp_path / r)
    for run, parent in (("C", "B"), ("B", "A"), ("A", None), ("X", "Y"), ("Y", "X")):
        (tmp_path / run).mkdir()
        prov = {"resumed_from": {"run_id": parent, "mode": "hybrid_search"}} if parent else {}
        (tmp_path / run / "state.json").write_text(json.dumps({"provenance": prov}), encoding="utf-8")
    assert hs.checkpoint_lineage("S", "P", "C") == ["C", "B", "A"]
    assert hs.checkpoint_lineage("S", "P", "X") == ["X", "Y"]
