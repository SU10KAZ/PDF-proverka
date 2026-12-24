"""One-to-many project and working documentation. Synthetic TEXT only."""
import hashlib
import json
from copy import deepcopy

import pytest

from backend.app.services.project_change_v3 import discipline_map as dm
from backend.app.services.project_change_v3 import engine, run_storage
from backend.app.services.project_change_v3.provider import set_test_provider
from backend.tests.project_change_v3 import generic_fixture as gf
from backend.tests.project_change_v3.test_failure_states import env  # noqa: F401
from backend.tests.project_change_v3.test_prelinks_never_reach_mapper import RecordingProvider


@pytest.fixture
def eom(monkeypatch, request):
    original = gf.build_stage
    monkeypatch.setattr(gf, "build_stage", lambda root, side, _: original(root, side, f"GEN-ЭОМ-{side}"))
    monkeypatch.setenv(engine.SOURCE_VERIFICATION_ENV, "0")
    return request.getfixturevalue("env")


def run(built, fake, **kwargs):
    set_test_provider(fake)
    return engine.run_v3_pipeline(session_id=built["session_id"], pair_id=gf.PAIR_ID, **kwargs)


def page(side, n, text):
    return {"side": side, "physical_page": n, "blocks": [
        {"modality": "GRAPHIC", "structured_md": "Архитектурные решения"},
        {"modality": "TEXT", "structured_md": text}]}


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def assembly(tmp_path):
    path = tmp_path / "02_work/assembly_origin.json"
    path.parent.mkdir()
    members = [{"document_code": code, "version_id": "v002", "stage": "stage_2"}
               for code in ["ЭОМ.ИТП", "АО2", "КЖ.ЭГ", "XYZ"]]
    ref = {"manifest_sha256": "1" * 64, "assembly_id": "a", "version_id": "v003"}
    data = {"schema": "project_assembly_origin/1", "manifest_sha256": ref["manifest_sha256"],
            "sources": [dict(m, page_start=i, page_end=i) for i, m in enumerate(members, 1)],
            "pages": [{"assembly_page": i + 1, "source_index": i, "source_page": 2 if i == 1 else 1}
                      for i in range(len(members))]}
    path.write_text(json.dumps(data))
    source = {"structure_sha256": "2" * 64, "new_pdf_sha256": "3" * 64}
    (tmp_path / "manifest.json").write_text(json.dumps({
        **ref, "artifacts": {"document.pdf": {"sha256": source["new_pdf_sha256"]},
                            "assembly_origin.json": {"sha256": _sha(path.read_bytes())}}}))
    pair = {"left": {"document_code": "ИОС1.1", "discipline": "AR"},
            "right": {"assembly_ref": dict(ref, origin_path=str(path)), "assembly_members": members,
                      "document_code": "ЭОМ", "version_id": "v003"}}
    structure = [page("OLD", 1, "шапка\n" * 25 + "Силовое электрооборудование и внутреннее освещение"),
                 page("OLD", 2, "Питание ЩФО и управление освещением"),
                 page("NEW", 1, "Электрооборудование. Индивидуальный тепловой пункт"),
                 page("NEW", 2, "Архитектурное освещение фасадов"),
                 page("NEW", 3, "Закладные элементы молниезащиты"), page("NEW", 4, "Приложение")]
    return pair, structure, source, path


def test_shared_volume_and_project_specific_names(tmp_path):
    pair, structure, manifest, path = assembly(tmp_path)
    original = deepcopy(structure)
    m = dm.build(pair, structure, manifest)
    assert m["documents"]["OLD"][0]["profiles"] == ["EOM", "LIGHT"]
    assert "EOM" in m["old_topics"]["2"]
    assert [d["profiles"] for d in m["documents"]["NEW"]] == [["EOM"], ["LIGHT"], ["EOM", "KR"], []]
    assert m["documents"]["NEW"][1]["source_pages"] == [2]
    assert m["documents"]["NEW"][1]["named_electric"]
    assert original == structure and str(path) not in json.dumps(m)
    assert dm._profiles("ЭН-1", "Наружное освещение")[0] == ["LIGHT"]
    assert dm._profiles("ЭН-2", "Наружные сети электроснабжения 0,4 кВ")[0] == ["EOM"]
    assert dm._profiles("ИОС1.1", "")[:2] == ([], ["ИОС1"])


@pytest.mark.parametrize("change", ["file", "pdf", "version", "stage", "missing", "moved"])
def test_mismatched_assembly_does_not_fall_back_to_its_label(tmp_path, change):
    pair, structure, source, path = assembly(tmp_path)
    if change == "file":
        path.write_bytes(path.read_bytes() + b" ")
    elif change == "pdf":
        source["new_pdf_sha256"] = "4" * 64
    elif change == "version":
        pair["right"]["assembly_members"][2]["version_id"] = "v099"
    elif change == "stage":
        pair["right"]["assembly_members"][1]["stage"] = "stage_1"
    elif change == "missing":
        path.unlink()
    else:
        raw = json.loads(path.read_bytes())
        raw["pages"][1]["source_index"] = 0
        path.write_text(json.dumps(raw))
        f = tmp_path / "manifest.json"
        manifest = json.loads(f.read_bytes())
        manifest["artifacts"][path.name]["sha256"] = _sha(path.read_bytes())
        f.write_text(json.dumps(manifest))
    assert not dm.build(pair, structure, source)["documents"]["NEW"]


def test_frozen_cache_and_legacy_sources(tmp_path):
    pair, structure, source, origin = assembly(tmp_path)
    (tmp_path / "project_change_v3").mkdir()
    path = tmp_path / "project_change_v3/DOCUMENT_STRUCTURE.json"
    path.write_text(json.dumps(structure))
    source["structure_sha256"] = _sha(path.read_bytes())
    v = dm.for_report(pair, tmp_path, source, {})
    f = tmp_path / (dm.ARTIFACT + ".json")
    f.write_text(json.dumps(v))
    hashes = {dm.ARTIFACT: _sha(f.read_bytes())}
    assert not dm.for_report(pair, tmp_path, source, {})["documents"]["NEW"][3]["profiles"]
    origin.unlink()
    assert not dm.for_report(pair, tmp_path, source, hashes)["documents"]["NEW"]
    path.write_text("[]")
    with pytest.raises(ValueError, match="source mismatch"):
        dm.for_report(pair, tmp_path, source, {})
    f.write_text("{}")
    with pytest.raises(ValueError, match="map hash"):
        dm.for_report(pair, tmp_path, source, hashes)


def test_prepared_inventory_is_optional_frozen_and_does_not_touch_mapper(eom, monkeypatch):
    calls = []
    for value in ("off", "1"):
        monkeypatch.setenv(dm.ENV, value)
        fake = RecordingProvider()
        state = run(eom, fake)
        assert state["reason_code"] == "v3_completed", state["message"]
        calls.append([c["payload_sha256"] for c in fake.calls if c["stage"] == "MAPPING"])
        ids = (eom["session_id"], gf.PAIR_ID, state["run_id"])
        manifest = run_storage.validate(*ids)
        assert (dm.ARTIFACT in manifest["artifacts"]) == (value == "1")
    assert calls[0] and calls[0] == calls[1]
    frozen = run_storage.run_dir(*ids) / (dm.ARTIFACT + ".json")
    assert json.loads(frozen.read_bytes())["documents"]["OLD"][0]["profiles"] == ["EOM"]
    frozen.write_text("{}")
    with pytest.raises(ValueError, match="artifact hash"):
        run_storage.validate(*ids)
