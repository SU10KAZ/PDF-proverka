from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.app.api.routers import usage
from backend.app.services.project_change_consolidator import contracts, stage
from backend.app.services.project_change_v3 import run_storage as rs
from backend.app.services.project_change_v3.provider import FakeProvider
from backend.app.services.stage_comparison import storage_admin as admin, storage_cleanup as cleanup
from backend.tests.project_change_consolidator.test_consolidation_stage import _run_pair
from backend.tests.project_change_consolidator.test_e2e_production_boundary import consolidate, env
from backend.tests.project_change_v3 import generic_fixture as gf


@pytest.fixture
def completed(env, monkeypatch):
    _, sid, state = _run_pair(env)
    root = rs.root(sid, gf.PAIR_ID)
    current = root / "runs" / state["run_id"]
    v2 = Path(env["stage_1"]).parents[3]
    monkeypatch.setattr(admin.stage_upload, "_projects_v2_root", lambda: v2)
    rs.atomic(Path(env["stage_1"]).parents[1] / "object.json", {"object_id": gf.OBJECT_ID})
    out = stage.run(sid, gf.PAIR_ID, state, provider=FakeProvider(handlers={contracts.STAGE: consolidate}))
    assert out["status"] == "COMPLETED"
    page = current / "project_change_v3/source/old/p999"
    tile = page / "legible/tile_old_p999_r1c1.png"
    tile.parent.mkdir(parents=True)
    tile.write_bytes(b"test image")
    rs.atomic(page / "page.json", {"legible_tiles": [{"name": tile.name, "sha256": rs.sha(tile)}]})
    return sid, current, tile, out


def test_manual_preview_rechecks_and_skips_busy_pair(completed):
    sid, current, tile, _ = completed
    app = FastAPI()
    app.include_router(usage.router)
    app.dependency_overrides[usage.require_admin_dep] = lambda: None
    client = TestClient(app)
    path = "/api/usage/comparison-storage/" + gf.OBJECT_ID
    with admin.production_store.production_pair_lock(sid, gf.PAIR_ID):
        assert client.get(path).json()["busy"] == 1
    preview = client.get(path).json()
    assert preview["tiles"] and preview["tokens"] and tile.exists(), preview
    assert client.post(path + "/cleanup", json={"tokens": ["a"*64]}).json()["changed"] == 1
    assert tile.exists()
    done = client.post(path + "/cleanup", json={"tokens": preview["tokens"]}).json()
    assert done["tiles"] == preview["tiles"] and not tile.exists()
    assert client.get(path).json()["files"] == 0
    rs.validate(sid, gf.PAIR_ID, current.name)


@pytest.mark.parametrize("protected", [True, False])
def test_auto_cleanup_keeps_donors_and_removes_only_obsolete_failures(completed, protected):
    sid, current, tile, out = completed
    old = current.with_name("a"*32)
    manifest = rs.read(current / "run_manifest.json")
    rs.atomic(old / "run_manifest.json", dict(manifest, state="FAILED", frozen=False,
              run_id=old.name, started_at="2000-01-01T00:00:00+00:00"))
    rs.atomic(old / "state.json", {"status": "FAILED", "session_id": sid, "pair_id": gf.PAIR_ID, "run_id": old.name})
    for directory in (old, current):
        rs.atomic(current.parents[2] / "prelink_runs" / (directory.name + ".json"), {
            "source_identity": {s: {"pdf_sha256": manifest[s.lower()+"_pdf_sha256"]} for s in ("OLD","NEW")},
            "drafts": {"state": "NO_DRAFTS"}, "sheet_map": {"state": "FILE_MISSING"}})
    if protected:
        rs.atomic(current.parents[1] / "retry.json", {"resume_from_run_id": old.name})
    other = tile.with_name("other.png")
    other.write_bytes(b"keep")
    cleanup.after_consolidation(sid, gf.PAIR_ID, dict(out, status="FAILED"))
    assert tile.exists() and old.exists()
    cleanup.after_consolidation(sid, gf.PAIR_ID, out)
    assert not tile.exists() and other.exists()
    assert old.exists() == protected
    assert (current / "human_mapping/ui_data.json").exists()
    rs.validate(sid, gf.PAIR_ID, current.name)


def test_corrupt_result_or_replaced_tile_is_never_cleaned(completed):
    sid, current, tile, out = completed
    tile.write_bytes(b"replaced")
    cleanup.after_consolidation(sid, gf.PAIR_ID, out)
    assert tile.exists()
    tile.write_bytes(b"test image")
    (current / "project_change_v3_result.json").write_bytes(b"{}")
    cleanup.after_consolidation(sid, gf.PAIR_ID, out)
    assert tile.exists()
