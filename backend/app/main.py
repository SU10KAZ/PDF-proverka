"""
Audit Manager — точка входа FastAPI (backend).
Запуск: uvicorn backend.app.main:app --host 0.0.0.0 --port 8081 --reload
"""
import sys
import os
import re
from pathlib import Path

# Принудительно UTF-8 для stdout/stderr
if sys.stdout is not None and hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if sys.stderr is not None and hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

# Добавляем корень проекта в sys.path чтобы norms.*, backend.* работали
ROOT_DIR = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT_DIR))

# Загружаем .env из корня проекта. AUDIT_DISABLE_DOTENV=1 выключает загрузку
# так же, как в backend/app/core/config.py (воркер с белым списком окружения,
# герметичные тесты); обычный запуск центра флаг не выставляет.
_env_file = ROOT_DIR / ".env"
_dotenv_disabled = os.environ.get("AUDIT_DISABLE_DOTENV", "").strip().lower() in {
    "1", "true", "yes", "on",
}
if _env_file.exists() and not _dotenv_disabled:
    for _line in _env_file.read_text(encoding="utf-8").splitlines():
        _line = _line.strip()
        if _line and not _line.startswith("#") and "=" in _line:
            _k, _v = _line.split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip())

import asyncio

import uvicorn
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from backend.app.core.static_cache import VersionedStaticFiles, static_tree_version
from starlette.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse

from backend.app.core.config import APP_HOST, APP_PORT
from backend.app.core import portal_auth
from backend.app.core import current_object as current_object_mw
from backend.app.core import action_log as action_log_core
from backend.app.api.routers import (
    projects,
    findings,
    blocks,
    audit,
    export,
    usage,
    optimization,
    document,
    discussions,
    knowledge_base,
    objects,
    users,
    critic_v2_ui,
    critic_v2_assisted_round1,
    migrated_findings,
    external_register,
    stage_comparison,
    version_comparison,
    version_comparison_ai,
    project_change_preview,
    project_comparison_catalog,
    human_mapping,
    stage_block_mapping,
    prelink_drafts,
    auth,
    accounts_admin,
    projects_v2_shadow,
    schedule,
    reserve_calendar,
    action_log,
)
from backend.app.ws.manager import ws_manager


def default_thread_pool_size() -> int:
    """Сколько потоков отдать под asyncio.to_thread.

    THREAD_POOL_WORKERS перекрывает расчёт. По умолчанию — вчетверо больше
    ядер, но не меньше 32: работа здесь блокирующая и в основном ждёт диск
    или дочерний процесс, поэтому потоков нужно больше, чем ядер.
    """
    raw = (os.environ.get("THREAD_POOL_WORKERS") or "").strip()
    if raw:
        try:
            value = int(raw)
            if value > 0:
                return value
        except ValueError:
            pass
    return max(32, (os.cpu_count() or 4) * 4)


def anyio_thread_tokens() -> int:
    """Размер пула потоков anyio (sync-эндпоинты, run_in_threadpool).

    По умолчанию anyio даёт 40 потоков на весь процесс; рендер страниц и
    тайлов у 15 читателей плюс длинные админские задачи (production run держит
    поток на весь прогон) выбирали его целиком. ANYIO_THREAD_TOKENS
    перекрывает значение по умолчанию 64.
    """
    raw = (os.environ.get("ANYIO_THREAD_TOKENS") or "").strip()
    try:
        value = int(raw) if raw else 64
    except ValueError:
        value = 64
    return max(8, value)


def _install_anyio_thread_limiter() -> None:
    try:
        import anyio.to_thread

        tokens = anyio_thread_tokens()
        anyio.to_thread.current_default_thread_limiter().total_tokens = tokens
        print(f"[startup] пул потоков anyio: {tokens}")
    except Exception as exc:  # noqa: BLE001
        print(f"[startup] не удалось настроить пул anyio: {exc}")


def _install_default_thread_executor() -> None:
    """Заменить дефолтный executor цикла на пул нужного размера (fail-soft)."""
    try:
        import asyncio
        from concurrent.futures import ThreadPoolExecutor

        workers = default_thread_pool_size()
        asyncio.get_running_loop().set_default_executor(
            ThreadPoolExecutor(max_workers=workers, thread_name_prefix="audit")
        )
        print(f"[startup] пул потоков to_thread: {workers}")
    except Exception as exc:  # noqa: BLE001 — размер пула не повод не стартовать
        print(f"[startup] не удалось расширить пул потоков: {exc}")


async def _validate_distributed_worker_state() -> None:
    """Fail before serving traffic when shared persistent state is misprepared."""
    from backend.app.services.distributed_workers import database
    from backend.app.services.distributed_workers.settings import get_settings

    settings = get_settings()
    if settings.enabled:
        await database.run_db(database.ensure_ready, settings)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup/shutdown lifecycle."""
    # Пул потоков под asyncio.to_thread. По умолчанию Python даёт
    # min(32, ядра+4) ≈ 20 потоков, и этот пул ОБЩИЙ: в нём же сидят
    # длинные норм-задачи (run_in_executor(None, ...)) и весь блокирующий
    # sync-IO конвейера. При нескольких параллельных проектах он выедается,
    # to_thread из других стадий встаёт в очередь, event loop залипает,
    # health-проверка не отвечает — и вотчдог убивает живой аудит.
    # Расширяем заранее: потоки дешёвые, а голодание здесь стоит часов работы.
    _install_default_thread_executor()
    _install_anyio_thread_limiter()
    await _validate_distributed_worker_state()

    data_dir = Path(__file__).parent / "data"
    data_dir.mkdir(exist_ok=True)
    from backend.app.pipeline.manager import pipeline_manager
    pipeline_manager.cleanup_zombies()
    pipeline_manager._recover_stale_pipelines()
    pipeline_manager.load_persisted_queue()
    from backend.app.pipeline.stages.prepare.prepare_service import load_persisted_queue as load_prepare_queue
    load_prepare_queue()
    # Авто-возобновление прерванной батч-очереди (инцидент 03.07: после kill
    # вотчдогом очередь простаивала до ручного POST /batch/resume). Отложенный
    # фоновый таск; kill-switch BATCH_AUTO_RESUME_ENABLED=false.
    import asyncio as _asyncio
    _auto_resume_task = _asyncio.create_task(
        pipeline_manager.auto_resume_interrupted_batch()
    )
    # Счётчики объектов для переключателя в шапке: прогреваем кеш фоновым
    # потоком, иначе первое открытие списка ждёт обхода файлов всех объектов
    # (жалоба 27.08: цифры появлялись через ~5 с). Старт не задерживает —
    # поток демонический, ошибка внутри гасится в самом сервисе.
    from backend.app.services.common import object_stats
    object_stats.warm_async()
    # The reserve calendar catalog walks every object/version on a cold cache.
    # Warm it in the background during startup so the first calendar open does
    # not pay the full filesystem and knowledge-base scan.
    from backend.app.services.common import reserve_sources
    reserve_sources.warm_async()
    # Журнал действий: мост logging (WARNING+ всех модулей → журнал) и метка
    # старта сервера — по ним в анализе видны рестарты/падения.
    action_log_core.install_logging_bridge()
    action_log_core.log_event("system", event="startup")
    yield
    action_log_core.log_event("system", event="shutdown")
    # Воркеры векторных графов блоков живут дольше запроса — гасим явно,
    # чтобы после рестарта не оставались осиротевшие python-процессы.
    from backend.app.pipeline.stages.block_context.builder import shutdown_pool
    shutdown_pool()
    # Снять мост с process-global root: в проде безвредно, а в тестах
    # `with TestClient(app)` хендлер не переживает выход из контекста.
    action_log_core.uninstall_logging_bridge()


_GZIP_SKIP_PATH_RE = re.compile(
    r"^/api/(tiles/.+/blocks/(image|region-image)/|document/.+/page/"
    r"|stage-comparison/sessions/.+/page-svg"
    r"|stage-comparison/sessions/.+/page-thumb)"
)


class _ImageSafeGZipMiddleware(GZipMiddleware):
    """GZip для всего, кроме бинарных картинок.

    Starlette решает, сжимать ли ответ, ТОЛЬКО по размеру тела (>= minimum_size)
    и не смотрит на content-type. PNG/WebP уже сжаты: deflate уровня 9 на них
    даёт околонулевую экономию, но тратит CPU прямо в event loop. При открытии
    вкладки «Блоки» это десятки кропов подряд, вплоть до ~2 МБ каждый.
    """

    async def __call__(self, scope, receive, send):
        if scope.get("type") == "http" and _GZIP_SKIP_PATH_RE.match(scope.get("path") or ""):
            await self.app(scope, receive, send)
            return
        await super().__call__(scope, receive, send)


from fastapi import Depends  # noqa: E402

from backend.app.core.access_policy import enforce_route_policy  # noqa: E402

# Таблица политик маршрутов (core/access_policy.py) — глобальная зависимость:
# применяется к каждому маршруту, включённому ниже. Скрытие кнопок защитой не
# считается: viewer получает 403 на всё вне явного перечня разделов.
app = FastAPI(
    title="Audit Manager",
    description="Управление аудитом проектной документации жилых зданий",
    version="1.0.0",
    lifespan=lifespan,
    dependencies=[Depends(enforce_route_policy)],
)

from backend.app.services.llm.openrouter_gate import OpenRouterGateError


from backend.app.services.storage.projects_v2_adapter import AmbiguousDocumentError  # noqa: E402


@app.exception_handler(AmbiguousDocumentError)
async def ambiguous_document_handler(_request, exc):
    """Шифр есть в нескольких объектах, объект запроса не указан — ошибка,
    а не данные первого попавшегося объекта (план доступа, поправка 0.4)."""
    from fastapi.responses import JSONResponse
    return JSONResponse(status_code=409, content={"detail": {
        "code": "ambiguous_document",
        "message": "Документ с таким шифром есть в нескольких объектах — выберите объект.",
    }})


@app.exception_handler(OpenRouterGateError)
async def openrouter_gate_error_handler(_request, exc):
    from fastapi.responses import JSONResponse
    return JSONResponse(status_code=503, content={"code": exc.code, "message": exc.message})


# ─── Per-request «текущий объект» ───────────────────────────
# Добавлен ПЕРВЫМ → innermost: напрямую оборачивает роутер (между ним и
# обработчиком нет BaseHTTPMiddleware), поэтому ContextVar, который он ставит из
# заголовка X-Object-Id, гарантированно виден в эндпоинте. Делает выбор объекта
# per-request вместо глобального current_id (иначе переключение объекта одним
# инженером «прячет» проекты у остальных). Fail-soft, тело не трогает.
app.add_middleware(current_object_mw.CurrentObjectMiddleware)

# ─── Сжатие ответов (gzip) ──────────────────────────────────
# Фронт-бандл app.js ~920 КБ; без сжатия каждый некэшированный заход (hard
# refresh) тянет его целиком по WAN (сервер за cloudflared в KZ) → «долго
# грузится». gzip сжимает JS/HTML/JSON в ~4–6 раз. minimum_size, чтобы не
# тратить CPU на мелочь. Добавлен раньше PortalAuth → PortalAuth остаётся
# внешним, gzip сжимает финальные ответы приложения и статики.
#
# ВАЖНО: GZipMiddleware смотрит только на размер тела, НЕ на content-type, и
# жмёт уровнем 9 в event loop. Для уже сжатых PNG/WebP это нулевая экономия и
# чистая нагрузка на цикл — а кропы бывают под 2 МБ и грузятся десятками при
# открытии вкладки «Блоки». Исключаем бинарные картинки по пути.
app.add_middleware(_ImageSafeGZipMiddleware, minimum_size=1000)

# ─── Portal auth ────────────────────────────────────────────
# Простая защита портала логином/паролем. Включается через PORTAL_AUTH_ENABLED.
# При выключенном auth middleware — no-op (поведение портала не меняется).
app.add_middleware(portal_auth.PortalAuthMiddleware)

# ─── Журнал действий ────────────────────────────────────────
# Сквозной журнал: каждый HTTP-запрос (кроме шумового поллинга) пишется в
# logs/actions/actions-YYYY-MM-DD.jsonl — кто, что, когда, статус, длительность,
# ошибки с трейсбеком. Добавлен ПОСЛЕДНИМ → внешний: видит и 401 от PortalAuth
# (неавторизованные попытки — тоже действия). Fail-soft, тело запроса/ответа
# не читает (безопасен для стриминга и загрузок). Kill-switch: ACTION_LOG_ENABLED.
app.add_middleware(action_log_core.ActionLogMiddleware)

# ─── REST Routers ───────────────────────────────────────────
# migrated_findings регистрируется ДО projects.router, потому что в projects
# зарегистрирован catch-all `GET /api/projects/{project_id:path}`, который
# иначе перехватит более специфичные эндпоинты с тем же префиксом.
app.include_router(migrated_findings.router)
app.include_router(projects.router)
app.include_router(projects.groups_router)
app.include_router(findings.router)
app.include_router(blocks.router)
app.include_router(audit.router)
app.include_router(export.router)
app.include_router(usage.router)
app.include_router(optimization.router)
app.include_router(document.router)
app.include_router(discussions.router)
app.include_router(knowledge_base.router)
app.include_router(objects.router)
app.include_router(users.router)
app.include_router(schedule.router)
app.include_router(reserve_calendar.router)
app.include_router(critic_v2_ui.router)
app.include_router(critic_v2_assisted_round1.router)
app.include_router(external_register.router)
app.include_router(stage_comparison.router)
# Сравнение версий: детерминированное сравнение N версий PDF (docs/version_comparison_plan.md).
app.include_router(version_comparison.router)
# ИИ-описания изменений поверх сравнения версий (docs/version_comparison_ai_plan.md).
app.include_router(version_comparison_ai.router)
app.include_router(project_change_preview.router)
app.include_router(project_change_preview.availability_router)
app.include_router(project_comparison_catalog.router)
app.include_router(human_mapping.router)
app.include_router(human_mapping.api_router)
app.include_router(stage_block_mapping.router)
# Предварительные связи блоков до анализа (ИИ их не видит; флаг STAGE_PRELINK_DRAFTS).
app.include_router(prelink_drafts.router)
app.include_router(auth.router)
# Управление аккаунтами портала (страница «Пользователи», только admin).
app.include_router(accounts_admin.router)
# Read-only shadow API над projects_v2. Все endpoint'ы gated флагом
# AUDIT_PROJECTS_V2_SHADOW_API_ENABLED (default false → 404). При выключенном
# флаге роутер инертен, production/UI не меняется.
app.include_router(projects_v2_shadow.router)
# Чтение журнала действий (сам журнал пишет ActionLogMiddleware + хуки).
app.include_router(action_log.router)
# migrated_findings уже подключён выше — повторно не подключаем.

# ─── Распределённые audit-worker (этап 0) ───────────────────
# Роутеры регистрируются ТОЛЬКО при DISTRIBUTED_WORKERS_ENABLED=true. При
# выключенном флаге путей нет вовсе (404), SQLite-база не создаётся и фоновых
# задач не появляется — существующая платформа работает без изменений.
# Исключение: /api/workers/status отдаётся всегда, чтобы фронт мог честно
# показать «функция отключена» вместо пустого экрана.
from backend.app.services.distributed_workers.settings import (  # noqa: E402
    get_settings as _dw_settings,
)

from backend.app.api.routers import audit_workers_admin  # noqa: E402

# /api/workers/status отвечает всегда — фронт по нему понимает, что показывать.
app.include_router(audit_workers_admin.status_router)

if _dw_settings().enabled:
    from backend.app.api.routers import audit_worker_agent  # noqa: E402
    from backend.app.core import portal_auth as _portal_auth  # noqa: E402

    app.include_router(audit_worker_agent.router)

    # Операторский контур собственной аутентификации не имеет — он целиком
    # опирается на портальную. Без неё `POST /api/workers/{id}/rotate-token`
    # отдал бы живой токен воркера любому, кто дотянулся до порта. Поднимаем
    # его только при включённой портальной защите либо при ЯВНОМ признании
    # риска (локальный пилот).
    _dw_admin_ok = (
        _portal_auth.get_settings().enabled or _dw_settings().allow_insecure_admin
    )
    if _dw_admin_ok:
        app.include_router(audit_workers_admin.router)
        from backend.app.api.routers import worker_bootstrap  # noqa: E402
        app.include_router(worker_bootstrap.router)
        print("[startup] распределённые audit-worker: ВКЛЮЧЕНЫ")
    else:
        print(
            "[startup] распределённые audit-worker: контур воркеров включён, "
            "ОПЕРАТОРСКИЙ контур НЕ поднят — PORTAL_AUTH_ENABLED=false. "
            "Включите портальную авторизацию или, для локального пилота, "
            "DISTRIBUTED_WORKERS_ALLOW_INSECURE_ADMIN=true."
        )

# ─── WebSocket Endpoints ────────────────────────────────────
async def _ws_account(websocket: WebSocket):
    """(разрешено, ctx, token, exp) для WebSocket (middleware ws не перехватывает).

    Учитывает актуальные статус, роль, версию сессии, срок и обязательную
    смену пароля (режим accounts — чтение БД в потоке). viewer к WS не
    допускается: живые журналы и события всех проектов — канал администратора.
    """
    from backend.app.ws.manager import ws_allowed

    settings = portal_auth.get_settings()
    if not settings.enabled:
        return True, None, "", 0
    token = websocket.cookies.get(settings.cookie_name) or ""
    if not token:
        return False, None, "", 0
    resolved = await asyncio.to_thread(portal_auth.resolve_token_sync, token, settings)
    ctx = resolved.context
    if ctx is None:
        return False, None, token, 0
    return ws_allowed(ctx), ctx, token, resolved.exp


async def _ws_reject(websocket: WebSocket, ctx) -> None:
    from backend.app.ws.manager import CLOSE_FORBIDDEN, CLOSE_REVOKED

    await websocket.close(code=CLOSE_FORBIDDEN if ctx is not None else CLOSE_REVOKED)


@app.websocket("/ws/audit/{project_id}")
async def ws_audit(websocket: WebSocket, project_id: str):
    """WebSocket для live-лога аудита конкретного проекта."""
    allowed, ctx, token, exp = await _ws_account(websocket)
    if not allowed:
        await _ws_reject(websocket, ctx)
        return
    await ws_manager.connect_project(websocket, project_id, ctx=ctx, token=token, exp=exp)
    try:
        while True:
            await websocket.receive_text()
    except (WebSocketDisconnect, RuntimeError):
        ws_manager.disconnect_project(websocket, project_id)


@app.websocket("/ws/global")
async def ws_global(websocket: WebSocket):
    """WebSocket для глобальных событий (все проекты)."""
    allowed, ctx, token, exp = await _ws_account(websocket)
    if not allowed:
        await _ws_reject(websocket, ctx)
        return
    await ws_manager.connect_global(websocket, ctx=ctx, token=token, exp=exp)
    try:
        while True:
            await websocket.receive_text()
    except (WebSocketDisconnect, RuntimeError):
        ws_manager.disconnect_global(websocket)


def _disk_stats(path) -> dict:
    """Свободное место на ФС данных. Fail-soft: /api/info обязан отвечать всегда."""
    import shutil

    try:
        usage = shutil.disk_usage(str(path))
    except OSError:
        return {"available": False}
    return {
        "available": True,
        "total_bytes": usage.total,
        "used_bytes": usage.used,
        "free_bytes": usage.free,
        "used_percent": round(usage.used * 100 / usage.total, 1) if usage.total else None,
    }


# ─── API Info ───────────────────────────────────────────────
@app.get("/api/info")
async def api_info(request: Request):
    """Информация о сервере.

    Путь открыт без входа: его опрашивают watchdog, монитор и деплой — им
    нужен только код 200. Поэтому анониму и не-администратору отдаётся
    короткий ответ без путей сервера и CLI, полный — только администратору.

    ``data_roots`` явно раскрывает, какие РУНТАЙМ-data-роуты реально читает
    backend (а не только ``base_dir`` = worktree кода). Это нужно для
    диагностики active-root drift: ``base_dir`` может указывать на deploy
    worktree, тогда как данные (projects / app_data / comparison) редиректятся
    в MAIN через env (AUDIT_DATA_DIR / COMPARISON_ROOT). Только пути — без
    секретов, токенов и env целиком.
    """
    resolved = await portal_auth.resolve_request_account(request)
    ctx = resolved.context if resolved else None
    if not portal_auth.get_settings().enabled:
        from backend.app.core.access import DISABLED_CONTEXT
        ctx = DISABLED_CONTEXT
    if ctx is None or not ctx.is_admin:
        return {"app": "Audit Manager", "version": "1.0.0", "status": "ok"}
    from backend.app.core.config import (
        ROOT_DIR, PROJECTS_DIR, DATA_DIR, APP_DATA_DIR, get_claude_cli,
    )
    from backend.app.services.stage_comparison.paths import comparison_root_path
    try:
        comparison_root = str(comparison_root_path())
    except Exception:  # noqa: BLE001 — /api/info обязан оставаться быстрым/живым
        comparison_root = None
    return {
        "app": "Audit Manager",
        "version": "1.0.0",
        "base_dir": str(ROOT_DIR),
        "projects_dir": str(PROJECTS_DIR),
        "claude_cli": get_claude_cli(),
        "ws_connections": ws_manager.total_connections,
        # явные runtime data-роуты (для root-drift диагностики)
        "data_roots": {
            "audit_data_dir": str(DATA_DIR),
            "audit_app_data_dir": str(APP_DATA_DIR),
            "projects_dir": str(PROJECTS_DIR),
            "comparison_root": comparison_root,
        },
        # Контроля свободного места до сих пор не было нигде, хотя диск дважды
        # доводили до 100% (инцидент с обнулением stage_models.json). Отдаём
        # прямо в health-эндпоинте — дёшево (один statvfs) и всегда под рукой.
        "disk": _disk_stats(DATA_DIR),
    }


# ─── Static Files & SPA ────────────────────────────────────
# HTML-страницы берём из frontend/ (рядом с index.html).
# /static монтируем из frontend/static/ (js/ и css/ лежат там).
_frontend_dir = ROOT_DIR / "frontend"
_frontend_static_dir = _frontend_dir / "static"

_static_mount_dir = _frontend_static_dir if _frontend_static_dir.exists() else None

if _static_mount_dir is not None:
    # ?v= → кэш браузера на год (backend/app/core/static_cache.py)
    app.mount("/static", VersionedStaticFiles(directory=str(_static_mount_dir)), name="static")

_html_dir = _frontend_dir


@app.get("/favicon.ico", include_in_schema=False)
async def serve_favicon():
    favicon_path = _frontend_static_dir / "favicon.svg"
    if not favicon_path.exists():
        return HTMLResponse("", status_code=404)
    return FileResponse(favicon_path, media_type="image/svg+xml")


@app.get("/login")
async def serve_login(request: Request):
    """Отдать self-contained страницу входа.

    Когда auth выключен — вход не нужен, редирект на `/`. Если пользователь
    уже залогинен — тоже на `/`.
    """
    settings = portal_auth.get_settings()
    if not settings.enabled:
        return RedirectResponse("/", status_code=302)
    if portal_auth.request_username(request, settings):
        return RedirectResponse("/", status_code=302)
    login_path = _html_dir / "login.html"
    if login_path.exists():
        return HTMLResponse(login_path.read_text(encoding="utf-8"))
    return HTMLResponse(
        "<!doctype html><meta charset=utf-8><title>Вход</title>"
        "<p>Страница входа не найдена (login.html).</p>",
        status_code=200,
    )


def portal_caps_for(request: Request) -> dict:
    """Возможности вошедшего для интерфейса (без секретов).

    ``can_operate`` — показывать ли кнопки запуска/правки: в режиме аккаунтов
    только admin, в прежних режимах — все вошедшие (как было).
    ``is_admin`` — служебные панели (расход, пользователи, учётная запись модели).
    """
    from backend.app.core.access import DISABLED_CONTEXT, request_account

    ctx = request_account(request) or DISABLED_CONTEXT
    caps = ctx.as_public()
    caps["can_operate"] = (not ctx.enforces_roles) or ctx.is_admin
    # Окно «Изменить выбранные проекты»: смена раздела и перенос в объект
    # (политика EDIT_PROJECTS) — инженерам с просмотром результатов аудита.
    caps["can_edit_projects"] = caps["can_operate"] or ctx.can_view("audit_results")
    caps["auth_enabled"] = portal_auth.get_settings().enabled
    return caps


def _caps_json(caps: dict) -> str:
    import json

    # Безопасная вставка в <script>: «</» не закроет тег.
    return json.dumps(caps, ensure_ascii=False).replace("</", "<\\/")


@app.get("/")
async def serve_spa(request: Request):
    """Отдать SPA index.html.

    Подменяет cache-bust токены `{{css_version}}` и `{{js_version}}` на mtime
    `styles.css` / JS-модулей. Максимальный mtime всех подключаемых
    JS принудительно инвалидирует кеш браузера при правке любого из них.
    """
    index_path = _html_dir / "index.html"
    if not index_path.exists():
        return {"message": "Audit Manager API. Frontend not found. Use /docs for Swagger."}
    css_path = (_static_mount_dir / "css" / "styles.css") if _static_mount_dir else None
    js_path = (_static_mount_dir / "js" / "app.js") if _static_mount_dir else None
    vapi_path = (_static_mount_dir / "js" / "version_api.js") if _static_mount_dir else None
    pauth_path = (_static_mount_dir / "js" / "portal_auth.js") if _static_mount_dir else None
    scdiff_path = (
        (_static_mount_dir / "js" / "stage-comparison-differences.js")
        if _static_mount_dir
        else None
    )
    screview_path = (
        (_static_mount_dir / "js" / "stage-comparison-review.js")
        if _static_mount_dir
        else None
    )
    pc_css = (_static_mount_dir / 'css' / 'project-change-ui.css') if _static_mount_dir else None
    css_ver = max((int(p.stat().st_mtime) for p in (css_path, pc_css) if p and p.exists()), default=0)
    pc_js = [(_static_mount_dir / 'js' / name) for name in
             ('reserve-calendar.js', '../css/reserve-calendar.css',
              'project-change-view.js', 'project-change-ui.js', 'project-comparison-catalog.js', 'project-assemblies.js',
              'stage-comparison-versions.js',
              'human-mapping-core.js', 'prelink-core.js', 'prelink-drafts-client.js', 'stage-block-mapping.js',
              '../css/stage-block-mapping.css')] if _static_mount_dir else []
    js_mtimes = [
        int(p.stat().st_mtime)
        for p in (js_path, vapi_path, pauth_path, scdiff_path, screview_path, *pc_js)
        if p and p.exists()
    ]
    js_ver = max(js_mtimes) if js_mtimes else 0
    # Статика кэшируется по ?v= навсегда, поэтому метка обязана меняться при
    # правке ЛЮБОГО файла статики, а не только перечисленных выше.
    tree_ver = static_tree_version(_static_mount_dir)
    css_ver = max(css_ver, tree_ver)
    js_ver = max(js_ver, tree_ver)
    html = index_path.read_text(encoding="utf-8")
    html = html.replace("{{css_version}}", str(css_ver)).replace("{{js_version}}", str(js_ver))
    html = html.replace("{{portal_caps}}", _caps_json(portal_caps_for(request)))
    # Stage 2 prelinks: capability of the page (flag off → the workspace makes no prelink request at all).
    import json

    from backend.app.services.stage_comparison.prelink_drafts import drafts_enabled
    html = html.replace("{{prelink_caps}}", json.dumps({"drafts_api": drafts_enabled()}))
    from backend.app.services.project_assemblies.service import enabled as assemblies_enabled
    html = html.replace("{{assembly_caps}}", json.dumps({"enabled": assemblies_enabled()}))
    # SPA-точка входа не должна кэшироваться: иначе браузер держит старый index.html
    # со старым ?v= и не подхватывает свежий CSS/JS. Сами css/js версионируются mtime
    # и кэшируются нормально — no-cache нужен только для HTML-обёртки.
    return HTMLResponse(html, headers={"Cache-Control": "no-cache, must-revalidate"})


def _static_page(name: str, js_name: str | None = None) -> HTMLResponse:
    page = _html_dir / name
    if not page.exists():
        return HTMLResponse(f"<!doctype html><meta charset=utf-8><p>Страница {name} не найдена.</p>", status_code=404)
    html = page.read_text(encoding="utf-8")
    if js_name and _static_mount_dir is not None:
        html = html.replace("{{js_version}}", str(static_tree_version(_static_mount_dir)))
    return HTMLResponse(html, headers={"Cache-Control": "no-cache, must-revalidate"})


@app.get("/register")
async def serve_register():
    """Автономная страница заявки на доступ (без входа)."""
    if not portal_auth.registration_enabled():
        return RedirectResponse("/login", status_code=302)
    return _static_page("register.html")


@app.get("/change-password")
async def serve_change_password():
    """Смена собственного пароля (в т.ч. обязательная после сброса)."""
    return _static_page("change-password.html")


@app.get("/admin/users")
async def serve_admin_users():
    """Страница «Пользователи» — только admin (таблица политик: /admin/)."""
    return _static_page("admin-users.html", "admin-users.js")


@app.get("/audit-workers")
async def serve_audit_workers():
    """Отдать экран «Аудит-воркеры».

    Отдельная страница по образцу /model-control: так экран не требует правок
    в 19-тысячестрочном app.js и не может сломать основной SPA. Сама страница
    сначала спрашивает /api/workers/status и при выключенном флаге честно
    показывает «функция отключена».
    """
    page_path = _html_dir / "audit-workers.html"
    if not page_path.exists():
        return {"message": "Audit workers page not found"}
    css_path = (_static_mount_dir / "css" / "audit-workers.css") if _static_mount_dir else None
    js_path = (_static_mount_dir / "js" / "audit-workers.js") if _static_mount_dir else None
    css_ver = int(css_path.stat().st_mtime) if css_path and css_path.exists() else 0
    js_ver = int(js_path.stat().st_mtime) if js_path and js_path.exists() else 0
    html = page_path.read_text(encoding="utf-8")
    html = html.replace("{{css_version}}", str(css_ver)).replace("{{js_version}}", str(js_ver))
    return HTMLResponse(html, headers={"Cache-Control": "no-cache, must-revalidate"})


# ─── Запуск ─────────────────────────────────────────────────
if __name__ == "__main__":
    print(f"\n  Audit Manager запускается на http://localhost:{APP_PORT}")
    print(f"  Swagger UI: http://localhost:{APP_PORT}/docs")
    print(f"  Папка проектов: {ROOT_DIR / 'projects'}\n")

    import platform
    use_reload = platform.system() != "Windows"

    uvicorn.run(
        "backend.app.main:app",
        host=APP_HOST,
        port=APP_PORT,
        reload=use_reload,
        reload_dirs=[str(ROOT_DIR / "backend")] if use_reload else None,
    )
