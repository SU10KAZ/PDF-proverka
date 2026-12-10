"""Долгий кэш статики по ?v= и метка версии по всему каталогу статики."""

import os

from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.app.core.static_cache import (
    IMMUTABLE_CACHE_CONTROL,
    VersionedStaticFiles,
    static_tree_version,
)


def _client(tmp_path):
    (tmp_path / "js").mkdir()
    (tmp_path / "js" / "app.js").write_text("console.log(1)", encoding="utf-8")
    app = FastAPI()
    app.mount("/static", VersionedStaticFiles(directory=str(tmp_path)), name="static")
    return TestClient(app)


def test_versioned_request_is_cached_immutable(tmp_path):
    client = _client(tmp_path)
    resp = client.get("/static/js/app.js?v=123")
    assert resp.status_code == 200
    assert resp.headers["cache-control"] == IMMUTABLE_CACHE_CONTROL


def test_version_param_among_others(tmp_path):
    client = _client(tmp_path)
    resp = client.get("/static/js/app.js?ui=x&v=123")
    assert resp.headers["cache-control"] == IMMUTABLE_CACHE_CONTROL


def test_unversioned_request_keeps_default_revalidation(tmp_path):
    client = _client(tmp_path)
    resp = client.get("/static/js/app.js")
    assert resp.status_code == 200
    assert "cache-control" not in resp.headers
    # похожий, но другой параметр — не метка версии
    resp = client.get("/static/js/app.js?vv=1")
    assert "cache-control" not in resp.headers


def test_missing_file_not_cached(tmp_path):
    client = _client(tmp_path)
    resp = client.get("/static/js/nope.js?v=1")
    assert resp.status_code == 404
    assert resp.headers.get("cache-control") != IMMUTABLE_CACHE_CONTROL


def test_tree_version_follows_any_file(tmp_path):
    (tmp_path / "js").mkdir()
    (tmp_path / "css").mkdir()
    a = tmp_path / "js" / "app.js"
    b = tmp_path / "css" / "rare-module.css"
    a.write_text("a")
    b.write_text("b")
    os.utime(a, (1_000, 1_000))
    os.utime(b, (2_000, 2_000))
    assert static_tree_version(tmp_path) == 2_000
    os.utime(b, (5_000, 5_000))
    assert static_tree_version(tmp_path) == 5_000
    assert static_tree_version(None) == 0
