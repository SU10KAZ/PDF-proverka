"""Чтения базы знаний не останавливают цикл событий backend.

11.12.2026 `GET /api/knowledge-base/entries` («Отклонённые» по объекту) шёл
62 минуты синхронно внутри `async def` — портал не отвечал никому. Чтения
вынесены в пул потоков; пока идёт медленное чтение, другие запросы отвечают.
"""
from __future__ import annotations

import asyncio
import time

import httpx
import pytest
from fastapi import FastAPI

from backend.app.api.routers import knowledge_base as kb_router

SLOW = 1.0


def _slow(result):
    def fn(*args, **kwargs):
        time.sleep(SLOW)
        return result
    return fn


@pytest.mark.parametrize("path, attr, result", [
    ("/api/knowledge-base/entries?status=rejected&object_id=x", "get_knowledge_base",
     {"total": 0, "offset": 0, "limit": 100, "entries": []}),
    ("/api/knowledge-base/stats", "get_kb_stats", {"rejected": 0}),
    ("/api/knowledge-base/patterns", "get_patterns", []),
    ("/api/knowledge-base/expert-review/P1", "load_expert_review", None),
])
def test_slow_kb_read_does_not_block_other_requests(monkeypatch, path, attr, result):
    monkeypatch.setattr(kb_router.kb_svc, attr, _slow(result))
    app = FastAPI()
    app.include_router(kb_router.router)

    @app.get("/probe")
    async def probe():
        return {"ok": True}

    async def scenario():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            # Время — от запуска медленного запроса: если чтение блокирует цикл,
            # оно отнимет управление у этой корутины на весь SLOW.
            t0 = time.monotonic()
            slow = asyncio.create_task(client.get(path))
            await asyncio.sleep(0.1)
            fast = await client.get("/probe")
            probe_s = time.monotonic() - t0
            slow_resp = await slow
            return fast, probe_s, slow_resp

    fast, probe_s, slow_resp = asyncio.run(scenario())
    assert fast.status_code == 200
    assert slow_resp.status_code == 200
    assert probe_s < SLOW / 2, f"/probe ответил через {probe_s:.2f} с — чтение базы знаний держит цикл"
