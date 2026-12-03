"""Статус смысловых блоков не строит полный каталог результатов (03.12.2026: 53–76 с на открытие)."""
from __future__ import annotations

from backend.app.services.project_change_catalog import catalog
from backend.app.services.project_change_preview.service import OBJECT as SNAPSHOT_OBJECT
from backend.app.services.stage_block_mapping import service


def test_other_object_never_builds_the_catalog(monkeypatch):
    def forbidden(**kw):
        raise AssertionError("catalog built for a pair without sealed snapshots")

    monkeypatch.setattr(catalog, "cached_catalog", forbidden)
    assert service._snapshots("544b97a9", "p1") == []


def test_snapshot_object_reads_only_its_own_catalog(monkeypatch):
    seen = {}

    def scoped(**kw):
        seen.update(kw)
        return {"entries": []}

    monkeypatch.setattr(catalog, "cached_catalog", scoped)
    assert service._snapshots(SNAPSHOT_OBJECT, "p1") == []
    assert seen == {"object_id": SNAPSHOT_OBJECT}


def test_object_of_a_session_is_read_from_session_json_only(monkeypatch):
    """object_id_for_session: пути стадий из session.json, полная сессия (пары, прогоны, доска) не собирается."""
    from backend.app.services.project_change_v3 import scope
    from backend.app.services.stage_comparison import store

    monkeypatch.setattr(store, "get_session", lambda *a, **k: (_ for _ in ()).throw(AssertionError("full session built")))
    monkeypatch.setattr(store, "get_session_meta", lambda sid: {"stage_a_path": "/a/stage_1", "stage_b_path": "/a/stage_2"})
    monkeypatch.setattr(scope, "_object_version_stage_paths",
                        lambda: {"obj1": {"v1": (scope._resolved("/a/stage_1"), scope._resolved("/a/stage_2"))}})
    assert scope.object_id_for_session("s1") == "obj1"
    monkeypatch.setattr(store, "get_session_meta", lambda sid: None)
    import pytest
    with pytest.raises(scope.ScopeUnresolved):
        scope.object_id_for_session("missing")
