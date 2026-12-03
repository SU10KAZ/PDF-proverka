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
