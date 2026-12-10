"""Долгое кэширование статики портала по метке версии ``?v=``.

Раньше ``/static`` отдавался без ``Cache-Control``: после каждой выкатки, а часто
и при простом обновлении страницы браузер заново качал ~900 КБ (сжатых) JS/CSS
в 30+ файлах — на медленном канале пользователя это десятки секунд.

Теперь запрос с параметром ``v`` получает ``Cache-Control: private,
max-age=31536000, immutable``, и браузер повторно его не запрашивает. Это
безопасно, только если ``v`` меняется при правке ЛЮБОГО файла статики, поэтому
метка версии считается функцией :func:`static_tree_version` — максимальный mtime
по всему каталогу статики, а не по выборочному списку файлов. Запросы без ``v``
(vue.global.prod.js, marked.min.js, favicon) остаются как были: браузер
перепроверяет их сам по ETag/Last-Modified.

``private`` — потому что статика закрыта логином портала: общим прокси-кэшам
её хранить незачем.
"""

from __future__ import annotations

import os
from pathlib import Path

from fastapi.staticfiles import StaticFiles
from starlette.types import Scope

IMMUTABLE_CACHE_CONTROL = "private, max-age=31536000, immutable"


def _has_version_param(scope: Scope) -> bool:
    query = scope.get("query_string", b"") or b""
    return any(part.split(b"=", 1)[0] == b"v" for part in query.split(b"&"))


class VersionedStaticFiles(StaticFiles):
    """StaticFiles, который кэширует навсегда запросы с меткой версии ``?v=``."""

    async def get_response(self, path: str, scope: Scope):
        response = await super().get_response(path, scope)
        if response.status_code in (200, 304) and _has_version_param(scope):
            response.headers["Cache-Control"] = IMMUTABLE_CACHE_CONTROL
        return response


def static_tree_version(static_dir: Path | None) -> int:
    """Максимальный mtime (целые секунды) среди всех файлов каталога статики."""
    if static_dir is None:
        return 0
    newest = 0
    for root, _dirs, files in os.walk(static_dir):
        for name in files:
            try:
                mtime = int(os.stat(os.path.join(root, name)).st_mtime)
            except OSError:
                continue
            if mtime > newest:
                newest = mtime
    return newest
