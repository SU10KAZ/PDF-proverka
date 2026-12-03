"""Перенос проекта (документа projects_v2) в другой объект."""
import json
from pathlib import Path

import pytest

from backend.app.services.common import project_move_service as pms


def _w(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")


def _object(root: Path, folder: str, oid: str) -> Path:
    d = root / "objects" / folder
    _w(d / "object.json", {"object_id": oid, "display_name": folder, "folder_name": folder})
    return d


def _doc(obj_dir: Path, folder: str, oid: str, disc: str, code: str) -> Path:
    doc = obj_dir / "disciplines" / disc / "documents" / code
    _w(doc / "document.json", {
        "document_code": code, "object_id": oid, "object_folder": folder,
        "discipline": disc, "versions": [{"version_id": "v001"}], "current_version": "v001",
    })
    (doc / "current_version.txt").write_text("v001", encoding="utf-8")
    _w(doc / "versions" / "v001" / "01_input" / "project_info.json",
       {"project_id": code, "section": disc})
    _w(doc / "versions" / "v001" / "03_analysis" / "latest" / "03_findings.json", {"findings": []})
    return doc


@pytest.fixture
def env(tmp_path):
    root = tmp_path / "projects_v2"
    a = _object(root, "A_obj", "aaa")
    b = _object(root, "B_obj", "bbb")
    doc = _doc(a, "A_obj", "aaa", "EOM", "ЭОМ-1")
    _w(root / "_system" / "old_to_new_map.json", {"migrations": [
        {"document_code": "ЭОМ-1", "v2_document_dir": str(doc.resolve()),
         "v2_version_dir": str((doc / "versions" / "v001").resolve())},
    ]})
    decisions = tmp_path / "decisions_log.json"
    _w(decisions, {"entries": [
        {"id": "D1", "object_id": "aaa", "source_project": "ЭОМ-1"},
        {"id": "D2", "object_id": "aaa", "source_project": "ДРУГОЙ"},
        {"id": "D3", "object_id": "zzz", "source_project": "ЭОМ-1"},
    ]})
    groups = tmp_path / "project_groups.json"
    _w(groups, {"aaa": {"EOM": [{"name": "g", "project_ids": ["ЭОМ-1", "X"]}]}})
    return {"root": root, "a": a, "b": b, "doc": doc, "decisions": decisions, "groups": groups}


def _move(env, **kw):
    return pms.move_project_to_object(
        "ЭОМ-1", kw.pop("target", "bbb"), kw.pop("section", None),
        source_object_id="aaa", v2_root=env["root"],
        decisions_log_file=env["decisions"], project_groups_file=env["groups"],
        check_running=False, **kw,
    )


def test_moves_document_with_versions_and_rewrites_identity(env):
    res = _move(env, section="SS")
    new_doc = env["b"] / "disciplines" / "SS" / "documents" / "ЭОМ-1"
    assert res["status"] == "moved"
    assert not env["doc"].exists()
    assert (new_doc / "versions" / "v001" / "03_analysis" / "latest" / "03_findings.json").exists()
    dj = json.loads((new_doc / "document.json").read_text(encoding="utf-8"))
    assert (dj["object_id"], dj["object_folder"], dj["discipline"]) == ("bbb", "B_obj", "SS")
    assert dj["moves"][-1]["from_object_id"] == "aaa"
    pi = json.loads((new_doc / "versions/v001/01_input/project_info.json").read_text(encoding="utf-8"))
    assert pi["section"] == "SS"

    mp = json.loads((env["root"] / "_system/old_to_new_map.json").read_text(encoding="utf-8"))
    assert mp["migrations"][0]["v2_document_dir"] == str(new_doc.resolve())

    dec = {e["id"]: e["object_id"] for e in
           json.loads(env["decisions"].read_text(encoding="utf-8"))["entries"]}
    assert dec == {"D1": "bbb", "D2": "aaa", "D3": "zzz"}

    gr = json.loads(env["groups"].read_text(encoding="utf-8"))
    assert gr["aaa"]["EOM"][0]["project_ids"] == ["X"]


def test_keeps_section_when_not_given(env):
    _move(env)
    assert (env["b"] / "disciplines" / "EOM" / "documents" / "ЭОМ-1" / "document.json").exists()


def test_conflict_in_target_object_changes_nothing(env):
    _doc(env["b"], "B_obj", "bbb", "VK", "ЭОМ-1")
    with pytest.raises(pms.MoveConflictError):
        _move(env)
    assert env["doc"].exists()


def test_unknown_object_and_same_object(env):
    with pytest.raises(pms.MoveNotFoundError):
        _move(env, target="nope")
    with pytest.raises(pms.MoveError):
        _move(env, target="aaa")
    assert env["doc"].exists()
