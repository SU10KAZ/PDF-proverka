"""Движок со всеми флагами 3.30.0 на синтетической паре (FakeProvider, 0 обращений к моделям).

Проверяется, что новые слои вместе не ломают прогон и что их следы есть в результате; содержательные
правила каждого слоя проверяются в своих файлах тестов.
"""
from __future__ import annotations

import json

import pytest

from backend.app.services.project_change_v3 import (claim_guards, engine, run_storage, sheet_identity,
                                                    source_legibility, toc_register)
from backend.app.services.project_change_v3.provider import FakeProvider, set_test_provider
from backend.app.services.project_change_v3.verified_revision import VERIFY_ALL_ENV
from backend.tests.project_change_v3 import generic_fixture as gf
from backend.tests.project_change_v3.test_failure_states import env, _run, _stored  # noqa: F401

A1_FLAGS = (engine.APPLY_VERIFICATION_ENV, VERIFY_ALL_ENV, source_legibility.LEGIBLE_SOURCES_ENV,
            sheet_identity.SHEET_IDENTITY_ENV, toc_register.TOC_INTEGRITY_ENV, claim_guards.CLAIM_GUARDS_ENV)


def _handlers(seen):
    handlers = gf.fake_handlers()
    mapping, mining = handlers["MAPPING"], handlers["MINING"]

    def map_with_log(**kwargs):
        seen.setdefault("mapper_data", []).append(kwargs["data"])
        return mapping(**kwargs)

    def mine_with_log(**kwargs):
        seen.setdefault("miner_data", []).append(kwargs["data"])
        seen.setdefault("miner_images", []).append(kwargs["images"])
        return mining(**kwargs)

    def verify(**kwargs):
        seen.setdefault("verify_data", []).append(kwargs["data"])
        return {"pair": gf.PAIR_ID, "results": [
            {"work_item_id": item["work_item_id"], "verdict": "CONFIRMED", "old_value": item["parameter"]["old_value"],
             "new_value": item["parameter"]["new_value"], "unit": item["parameter"]["unit"], "explanation": "синтетика",
             "evidence_refs": [{k: s[k] for k in ("side", "physical_page", "block_id")} for s in item["sources"]]}
            for item in kwargs["data"]["items"]]}

    handlers.update(MAPPING=map_with_log, MINING=mine_with_log, SOURCE_VERIFICATION=verify)
    return handlers


def test_all_flags_off_is_the_previous_engine(env, monkeypatch):  # noqa: F811
    for name in A1_FLAGS:
        monkeypatch.delenv(name, raising=False)
    seen: dict = {}
    set_test_provider(FakeProvider(_handlers(seen)))
    state = _run(env["session_id"])
    assert state["reason_code"] == "v3_completed"
    result = _stored(env["session_id"], "project_change_v3_result")
    assert "verification_application" not in result
    for key in ("legible_sources", "toc_integrity", "prompt_set"):
        assert key not in result["provenance"]
    assert all("sheet_register" not in data for data in seen["mapper_data"] + seen["miner_data"])
    page = seen["miner_data"][0]["pages"][0]
    assert not {"legibility", "pdf_text_layer", "critical_fields"} & set(page)
    assert "verification_revision" not in result["projectchanges"][0]


def test_all_flags_on_run_completes_and_leaves_its_traces(env, monkeypatch):  # noqa: F811
    for name in A1_FLAGS:
        monkeypatch.setenv(name, "1")
    seen: dict = {}
    set_test_provider(FakeProvider(_handlers(seen)))
    state = _run(env["session_id"])
    assert state["reason_code"] == "v3_completed", state
    result = _stored(env["session_id"], "project_change_v3_result")
    provenance = result["provenance"]
    assert provenance["legible_sources"]["pages_assessed"] == 4          # обе страницы обеих сторон оценены
    assert provenance["legible_sources"]["levels"]["lowered_pages"] == []
    assert set(provenance["toc_integrity"]) >= {"OLD", "NEW", "register_supplied_to_every_mapper_call"}
    assert all("sheet_register" in data for data in seen["mapper_data"] + seen["miner_data"])
    # Проверка получила все параметры (буквальное совпадение с Markdown больше не освобождает).
    assert [item["work_item_id"] for data in seen["verify_data"] for item in data["items"]] == ["VERIFY-PC-R-001-C001-P001"]
    card = result["projectchanges"][0]
    assert card["verification_revision"]["publication_state"] == "VERIFIED"
    assert result["verification_application"]["publication_states"]["VERIFIED"] == 1
    manifest = run_storage.validate(env["session_id"], gf.PAIR_ID, state["run_id"])
    assert "project_change_v3_verified_revision" in manifest["artifacts"]
    work = run_storage.run_dir(env["session_id"], gf.PAIR_ID, state["run_id"]) / "project_change_v3"
    record = json.loads((work / "source" / "old" / "p001" / "page.json").read_text(encoding="utf-8"))
    assert record["legibility"]["needs_tiles"] is False                   # малый лист читаем и так
    assert (work / "SHEET_REGISTER.json").is_file()


@pytest.mark.parametrize("name", A1_FLAGS)
def test_each_flag_alone_does_not_break_the_run(env, monkeypatch, name):  # noqa: F811
    for other in A1_FLAGS:
        monkeypatch.delenv(other, raising=False)
    monkeypatch.setenv(name, "1")
    set_test_provider(FakeProvider(_handlers({})))
    assert _run(env["session_id"])["reason_code"] == "v3_completed"
