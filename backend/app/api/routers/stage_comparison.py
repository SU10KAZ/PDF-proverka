"""API for source upload, sheet matching and the tiled PDF viewer."""
from __future__ import annotations

import json
import logging
from typing import Annotated, Any, Literal

from fastapi import APIRouter, File, Form, HTTPException, Query, Request, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import Response
from pydantic import BaseModel, ConfigDict, Field, model_validator

from backend.app.services.stage_comparison import comparison_versions
from backend.app.services.stage_comparison import document_groups
from backend.app.services.stage_comparison import objects as objects_mod
from backend.app.services.stage_comparison import stage_upload as stage_upload_mod
from backend.app.services.stage_comparison import store
from backend.app.services.stage_comparison import production_orchestrator as production
from backend.app.services.stage_comparison import production_store
from backend.app.services.stage_comparison import decision_registry
from backend.app.services.stage_comparison import human_contour
from backend.app.services.stage_comparison import human_presentation
from backend.app.core import portal_auth
from backend.app.services.common import user_service
from backend.app.services.project_change_v3 import expert_review as pc_expert_review


logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/stage-comparison", tags=["stage-comparison"])


class CreateSessionRequest(BaseModel):
    stage_a_path: str = Field(min_length=1)
    stage_b_path: str = Field(min_length=1)


class CreatePairRequest(BaseModel):
    left_pdf: str = Field(min_length=1)
    right_pdf: str = Field(min_length=1)
    composition_completeness: Literal["COMPLETE", "INCOMPLETE", "UNKNOWN"] = "UNKNOWN"


class DocumentGroupMembersRequest(BaseModel):
    """Документы на сторону ``side`` строки; напротив — документ другой стороны.

    Если напротив пусто (другая стадия ещё не загружена), строку задаёт
    ``group_id`` её группы или ``anchor_document_code`` — документ той же
    стороны, который поведёт новую группу.
    """

    side: Literal["left", "right"] = "right"
    left_document_code: str | None = None
    right_document_code: str | None = None
    anchor_document_code: str | None = None
    member_codes: list[str] = Field(min_length=1, max_length=32)
    new_group: bool = False
    group_id: str | None = None
    # False — только сохранить состав; сборку запускает «Собрать» (rebuild).
    build: bool = True

    @model_validator(mode="after")
    def _row_document_required(self):
        one_sided = not self.new_group and (self.group_id or (self.anchor_document_code or "").strip())
        if not (self.row_document_code or "").strip() and not one_sided:
            other = "right_document_code" if self.side == "left" else "left_document_code"
            raise ValueError(f"{other} is required for side={self.side}")
        return self

    @property
    def row_document_code(self) -> str | None:
        return self.right_document_code if self.side == "left" else self.left_document_code


class DocumentGroupOrderRequest(BaseModel):
    side: Literal["left", "right"] = "right"
    member_codes: list[str] = Field(min_length=1, max_length=32)


class DocumentGroupDuplicatesRequest(BaseModel):
    """Согласование дублей стороны: ``keep_pair_ids`` — возвращённые пары, остальные копии удаляются."""

    model_config = ConfigDict(extra="forbid")

    side: Literal["left", "right"] = "right"
    keep_pair_ids: list[str] = Field(default_factory=list, max_length=5000)
    review_version: str | None = Field(default=None, min_length=1, max_length=128)
    apply_proposed: bool = False


class ComparisonVersionSource(BaseModel):
    """Комплект стороны новой версии: уже загруженный (любой версии и стороны) или новая загрузка."""

    model_config = ConfigDict(extra="forbid")

    source: Literal["existing", "new"]
    comparison_version: str | None = Field(default=None, pattern=r"^cv\d{3}$")
    stage: Literal["stage_1", "stage_2"] | None = None

    @model_validator(mode="after")
    def _existing_requires_origin(self):
        if self.source == "existing" and (not self.comparison_version or not self.stage):
            raise ValueError("для уже загруженного комплекта нужны comparison_version и stage")
        return self


class CreateComparisonVersionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    label: str | None = Field(default=None, max_length=200)
    stage_1: ComparisonVersionSource
    stage_2: ComparisonVersionSource


class RenameComparisonVersionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    label: str = Field(min_length=1, max_length=200)


# Номер версии сравнения в query объектных маршрутов; без него — Версия 1
# (вкладки, открытые до появления версий, работают как раньше).
ComparisonVersionParam = Annotated[str | None, Query(pattern=r"^cv\d{3}$")]


class CompositionCompletenessRequest(BaseModel):
    value: Literal["COMPLETE", "INCOMPLETE", "UNKNOWN"]


class ConfirmedDocumentPairRequest(BaseModel):
    left_pdf: str = Field(min_length=1)
    right_pdf: str = Field(min_length=1)


class SaveDocumentPairingRequest(BaseModel):
    left_order: list[str | None]
    right_order: list[str | None]
    confirmed_pairs: list[ConfirmedDocumentPairRequest] = Field(default_factory=list)
    expected_revision: int | None = Field(default=None, ge=0)


class RemoveBoardDocumentsRequest(BaseModel):
    left_pdf: str | None = None
    right_pdf: str | None = None
    group_id: str | None = None
    expected_revision: int = Field(ge=0)


class SheetLinkRequest(BaseModel):
    id: str | None = None
    left_pages: list[int]
    right_pages: list[int]
    source: str = "manual"
    confidence: str = "manual"
    reason: list[str] = Field(default_factory=list)


class SaveSheetLinksRequest(BaseModel):
    links: list[SheetLinkRequest] = Field(default_factory=list)
    unlinked_left_pages: list[int] = Field(default_factory=list)


class GraphicComparisonRequest(BaseModel):
    """References to upstream-prepared blocks; no inline bbox override exists."""

    model_config = ConfigDict(extra="forbid")

    left_block_ids: list[str] = Field(default_factory=list)
    right_block_ids: list[str] = Field(default_factory=list)


class ProductionRunRequest(BaseModel):
    """Client-controlled IDs only; source paths and geometry stay server-side."""

    model_config = ConfigDict(extra="forbid")

    input_mode: Literal["PAGE", "DOCUMENT"]
    left_pages: list[int] = Field(default_factory=list)
    right_pages: list[int] = Field(default_factory=list)
    left_block_ids: list[str] = Field(default_factory=list)
    right_block_ids: list[str] = Field(default_factory=list)
    #: Глубина анализа этого прогона. Пожелание клиента; что из него
    #: действительно разрешено, решает сервер. Без значения действует
    #: настройка установки, чтобы поведение не менялось молча.
    ai_mode: Literal["FAST", "STANDARD", "DEEP"] | None = None
    #: Модель ProjectChange V3 этого прогона (``astra62`` / ``sonnet55`` …). Разрешённый
    #: список задаёт установка (PROJECT_COMPARISON_V3_MODEL_CHOICES); без значения —
    #: модель установки по умолчанию.
    model_profile: str | None = Field(default=None, max_length=32)
    comparison_mode: Literal["standard", "subjects", "hybrid"] | None = None
    parallelism: Literal[5, 10, 20] = 5
    #: Досборка V3: использовать карту и принятые ответы упавшего прогона этой пары.
    #: Частичный Miner досчитывает только недостающие участки на той же модели;
    #: полностью сохранённый Miner/unmatched позволяет продолжить с Dedupe.
    #: После остановки планирования до первого Miner разрешён явный выбор другой модели.
    resume_from_run_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    resume_model_policy: Literal["same_model", "remaining_stages"] = "same_model"
    max_new_miner_calls: int | None = Field(
        default=None, ge=1, le=256, strict=True, deprecated=True,
        description="Legacy field, accepted for compatibility; the entire Miner plan is executed.",
    )


class ProductionDecisionUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_id: str = Field(min_length=1)
    decision: Literal["PENDING_REVIEW", "APPROVED", "REJECTED"]
    # Accepted for old/new UI compatibility but always replaced by the
    # authenticated server identity before persistence.
    author: str | None = None
    comment: str | None = None
    reason_code: str | None = None


class SaveProductionDecisionsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    updates: list[ProductionDecisionUpdate] = Field(default_factory=list)
    expected_input_signature: str = Field(min_length=1)
    expected_revision: int = Field(ge=0)


class ProductionExplicitCandidate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    right_entity_ref: str | None = Field(default=None, min_length=1)
    project_entity_ref: str | None = Field(default=None, min_length=1)
    left_pages: list[int] = Field(default_factory=list)
    right_pages: list[int] = Field(default_factory=list)
    relation_type: Literal["MATCHED", "SPLIT", "MERGED"] | None = None


class ProductionTypedResolution(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dimension: Literal[
        "PRINCIPLE",
        "METHOD",
        "OPERATION",
        "STRUCTURE",
        "CONNECTION",
        "TYPE",
        "PARAMETER",
        "QUANTITY",
        "SPACE",
    ] | None = None
    subject_ref: str | None = Field(default=None, min_length=1)
    project_entity_ref: str | None = Field(default=None, min_length=1)
    facet_ref: str | None = Field(default=None, min_length=1)
    direction: Literal[
        "ADDED",
        "REMOVED",
        "REPLACED",
        "INCREASED",
        "DECREASED",
        "ALTERED",
    ] | None = None
    outcome: Literal["MATERIAL_CHANGE", "DETAIL_ONLY"] | None = None
    before_value: Any = None
    after_value: Any = None
    # ``None`` is intentional: an omitted contested selection must stay
    # omitted instead of being synthesized as an empty (and misleading)
    # typed resolution by Pydantic.
    selected_change_ids: list[str] | None = None

    @model_validator(mode="after")
    def reject_semantically_empty_resolution(self):
        values = self.model_dump(exclude_none=True)
        if not any(
            value not in ([], {})
            and (not isinstance(value, str) or value.strip())
            for value in values.values()
        ):
            raise ValueError("typed_resolution must not be semantically empty")
        return self


class ProductionReviewAnswer(BaseModel):
    model_config = ConfigDict(extra="forbid")

    question_id: str = Field(min_length=1)
    # Human Contour v1 binds authority to this stable semantic identity.
    # ``question_id`` remains only for legacy compatibility and cross-checking.
    domain_key: str | None = Field(
        default=None,
        pattern=r"^dk1_[a-z_]+_[0-9a-f]{32}$",
    )
    answer: str = Field(min_length=1)
    # See ProductionDecisionUpdate.author.
    author: str | None = None
    comment: str | None = None
    selected_refs: list[str] = Field(default_factory=list)
    explicit_candidate: ProductionExplicitCandidate | None = None
    typed_resolution: ProductionTypedResolution | None = None
    lock: bool = False


class SaveProductionAnswersRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    answers: list[ProductionReviewAnswer] = Field(default_factory=list)
    expected_input_signature: str = Field(min_length=1)
    expected_revision: int = Field(ge=0)


class HumanReviewAtomOverride(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_id: str = Field(min_length=1)
    answer: dict[str, Any]
    comment: str | None = None


class HumanReviewUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    interaction_id: str = Field(min_length=1)
    answer: dict[str, Any]
    comment: str | None = None
    overrides: list[HumanReviewAtomOverride] = Field(default_factory=list)


class SaveHumanReviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    updates: list[HumanReviewUpdate] = Field(default_factory=list)
    expected_input_signature: str = Field(min_length=1)
    expected_revision: int = Field(ge=0)


def _engineer_author(request: Request) -> str:
    """Инициатор запуска/загрузки: id сотрудника аккаунта, иначе логин.
    Тело запроса автора не выбирает; глобальный «текущий сотрудник» при
    включённой авторизации не используется."""
    from backend.app.core.attribution import actor_label

    return actor_label(request, prefer="id") or "local-engineer"


def _decision_author(request: Request) -> str:
    """Автор экспертного решения: id сотрудника вошедшего аккаунта; без связи
    аккаунта с сотрудником — 409 (план, поправка 0.2)."""
    from backend.app.core.attribution import resolve_author

    author = resolve_author(request)
    return str(author.staff_id or author.name or "local-engineer")


def _authorized_human_contour_author(request: Request) -> str:
    """Require a signed portal session mapped to an authorized employee."""
    from backend.app.core.access import request_account

    settings = portal_auth.get_settings()
    if not settings.enabled:
        raise HTTPException(503, "Human Contour требует включённой авторизации портала")
    ctx = request_account(request)
    if ctx is not None and ctx.enforces_roles:
        # Режим аккаунтов: решения принимает только admin; роль сотрудника
        # users.json прав не добавляет.
        if not ctx.is_admin:
            raise HTTPException(403, "Пользователь не уполномочен принимать решения")
        return _decision_author(request)
    username = portal_auth.request_username(request, settings)
    if not username:
        raise HTTPException(401, "Not authenticated")
    employee = user_service.get_user_by_login(username)
    if not human_contour.authorized_employee(employee):
        raise HTTPException(403, "Пользователь не уполномочен принимать решения")
    return str(employee.get("id") or employee.get("login") or username)


def _version_http_error(exc: comparison_versions.ComparisonVersionError) -> HTTPException:
    code = "unknown_comparison_version" if exc.code == "UNKNOWN_COMPARISON_VERSION" else exc.code
    return HTTPException(exc.status, {"code": code, "message": str(exc)})


def _comparison_scope(object_id: str, comparison_version: str | None) -> str:
    """Область версии для групп, сборок и загрузки: ``object_id`` или ``<object_id>@cvNNN``.

    Неизвестная версия — 404 до любой записи.
    """
    try:
        version = comparison_versions.require_version(object_id, comparison_version)
        return comparison_versions.scope_id(object_id, version)
    except comparison_versions.ComparisonVersionError as exc:
        raise _version_http_error(exc) from exc


@router.get("/objects")
async def list_comparison_objects(
    object_id: str | None = Query(default=None, min_length=1, max_length=128),
    comparison_version: ComparisonVersionParam = None,
):
    # Подсчёт PDF обходом папок всех объектов — вне event loop (этап 8).
    try:
        data = await run_in_threadpool(objects_mod.list_objects, object_id, comparison_version) if object_id \
            else await run_in_threadpool(objects_mod.list_objects)
    except comparison_versions.ComparisonVersionError as exc:
        raise _version_http_error(exc) from exc
    from backend.app.core.access import read_only_request

    if read_only_request():
        # viewer'у пути сервера не нужны: стадии он открывает по объекту.
        for item in data.get("items") or []:
            for key in ("root_path", "parent_root"):
                item.pop(key, None)
            for stage in item.get("stages") or []:
                stage.pop("path", None)
            for key in ("default_stage_a", "default_stage_b"):
                if isinstance(item.get(key), dict):
                    item[key].pop("path", None)
        data.pop("roots", None)
    return data


def _document_group_error(exc: document_groups.DocumentGroupError) -> HTTPException:
    status = {
        "ASSEMBLIES_DISABLED": 409,
        "GROUP_NOT_FOUND": 404,
        "GROUP_BUSY": 409,
        "MEMBER_IS_GROUP_ANCHOR": 409,
        "MEMBER_LAST": 409,
        "GROUPS_CORRUPT": 500,
        "ASSEMBLY_BUSY": 409,
        "NOT_AWAITING_REVIEW": 409,
        "DUPLICATES_NOT_READY": 409,
        "DUPLICATES_NOT_REVIEWED": 409,
        "DECISIONS_CORRUPT": 500,
        "SOURCE_NOT_FOUND": 404,
        "PAGE_NOT_FOUND": 404,
        "VERSION_NOT_FOUND": 404,
    }.get(exc.code, 400)
    return HTTPException(status, {"code": exc.code, "message": str(exc)})


async def _run_document_groups(func, *args, **kwargs):
    try:
        return await run_in_threadpool(func, *args, **kwargs)
    except document_groups.DocumentGroupError as exc:
        raise _document_group_error(exc) from exc
    except stage_upload_mod.StageUploadError as exc:
        raise HTTPException(404, str(exc)) from exc


@router.get("/objects/{object_id}/document-groups")
async def list_document_groups(object_id: str, comparison_version: ComparisonVersionParam = None):
    from backend.app.core.access import read_only_request

    scope = await run_in_threadpool(_comparison_scope, object_id, comparison_version)
    # viewer: только чтение — готовые сборки не прикрепляются (это запись).
    return await _run_document_groups(
        document_groups.list_groups, scope, attach=not read_only_request(),
    )


@router.post("/objects/{object_id}/document-groups")
async def add_document_group_members(
    object_id: str, request: DocumentGroupMembersRequest,
    comparison_version: ComparisonVersionParam = None,
):
    scope = await run_in_threadpool(_comparison_scope, object_id, comparison_version)
    return await _run_document_groups(
        document_groups.add_members, scope, request.row_document_code, request.member_codes,
        side=request.side, new_group=request.new_group, group_id=request.group_id,
        anchor_document_code=request.anchor_document_code, build=request.build,
    )


# Сторона обязательна по смыслу: один код может быть и в П, и в РД.
@router.delete("/objects/{object_id}/document-groups/{group_id}/members/{document_code}")
async def remove_document_group_member(
    object_id: str, group_id: str, document_code: str,
    side: Literal["left", "right"] = Query("right"),
    comparison_version: ComparisonVersionParam = None,
    build: bool = Query(True),
):
    scope = await run_in_threadpool(_comparison_scope, object_id, comparison_version)
    return await _run_document_groups(document_groups.remove_member, scope, group_id, document_code, side,
                                      build=build)


@router.put("/objects/{object_id}/document-groups/{group_id}/order")
async def reorder_document_group(
    object_id: str, group_id: str, request: DocumentGroupOrderRequest,
    comparison_version: ComparisonVersionParam = None,
):
    scope = await run_in_threadpool(_comparison_scope, object_id, comparison_version)
    return await _run_document_groups(
        document_groups.reorder_members, scope, group_id, request.member_codes, request.side,
    )


@router.post("/objects/{object_id}/document-groups/{group_id}/rebuild")
async def rebuild_document_group(
    object_id: str, group_id: str, side: Literal["left", "right"] | None = Query(None),
    comparison_version: ComparisonVersionParam = None,
):
    scope = await run_in_threadpool(_comparison_scope, object_id, comparison_version)
    return await _run_document_groups(document_groups.rebuild, scope, group_id, side)


class DocumentGroupRebuildAllRequest(BaseModel):
    """«Собрать все»: порядок групп с доски, первой — та, где нажали «Собрать»."""

    group_ids: list[str] = Field(default_factory=list, max_length=1000)


# Сборки идут по очереди: одна группа за раз, следующая — после окончания предыдущей.
@router.post("/objects/{object_id}/document-groups/rebuild-all")
async def rebuild_all_document_groups(
    object_id: str, request: DocumentGroupRebuildAllRequest,
    comparison_version: ComparisonVersionParam = None,
):
    scope = await run_in_threadpool(_comparison_scope, object_id, comparison_version)
    return await _run_document_groups(document_groups.rebuild_all, scope, request.group_ids)


def _duplicate_review_author(request: Request) -> str:
    """Кто согласовал дубли: сотрудник аккаунта, иначе логин — согласование не блокируется."""
    from backend.app.core.access import request_account
    from backend.app.core.attribution import resolve_author

    try:
        author = resolve_author(request)
        return str(author.name or author.staff_id or "")
    except HTTPException:
        ctx = request_account(request)
        return str(getattr(ctx, "login", "") or "")


@router.get("/objects/{object_id}/document-groups/{group_id}/duplicates")
async def get_document_group_duplicates(
    object_id: str, group_id: str, side: Literal["left", "right"] = Query("right"),
    comparison_version: ComparisonVersionParam = None,
):
    scope = await run_in_threadpool(_comparison_scope, object_id, comparison_version)
    return await _run_document_groups(document_groups.duplicate_review, scope, group_id, side)


@router.post("/objects/{object_id}/document-groups/{group_id}/duplicates")
async def submit_document_group_duplicates(
    request: Request, object_id: str, group_id: str, body: DocumentGroupDuplicatesRequest,
    comparison_version: ComparisonVersionParam = None,
):
    scope = await run_in_threadpool(_comparison_scope, object_id, comparison_version)
    author = _duplicate_review_author(request)
    return await _run_document_groups(
        document_groups.submit_duplicate_review, scope, group_id, body.keep_pair_ids, body.side, author=author,
        review_version=body.review_version, apply_proposed=body.apply_proposed,
    )


@router.get("/objects/{object_id}/document-groups/{group_id}/duplicates/page")
async def get_document_group_duplicate_page(
    request: Request, object_id: str, group_id: str,
    side: Literal["left", "right"] = Query("right"),
    source_index: int = Query(..., ge=0, le=1000),
    page: int = Query(..., ge=1),
    width: int = Query(1400, ge=320, le=2400),
    comparison_version: ComparisonVersionParam = None,
):
    scope = await run_in_threadpool(_comparison_scope, object_id, comparison_version)
    payload = await _run_document_groups(
        document_groups.duplicate_page, scope, group_id, side, source_index, page, width,
    )
    # Картинка зависит только от PDF проекта (sha в ETag) — кэшируем надолго.
    headers = {"Cache-Control": "private, max-age=86400", "ETag": payload["etag"]}
    if request.headers.get("if-none-match") == payload["etag"]:
        return Response(status_code=304, headers=headers)
    return Response(payload["body"], media_type=payload["media_type"], headers=headers)


# ─── Версии сравнения ──────────────────────────────────────────────────────

def _public_versions(payload: dict) -> dict:
    """viewer'у пути сервера не нужны (как в списке объектов)."""
    from backend.app.core.access import read_only_request

    if read_only_request():
        for version in payload.get("versions") or [payload]:
            for stage in (version.get("stages") or {}).values():
                stage.pop("path", None)
    return payload


async def _run_versions(func, *args, **kwargs):
    try:
        return await run_in_threadpool(func, *args, **kwargs)
    except comparison_versions.ComparisonVersionError as exc:
        raise _version_http_error(exc) from exc


@router.get("/objects/{object_id}/comparison-versions")
async def list_comparison_versions(object_id: str):
    """Версии сравнения объекта; без реестра — одна «Версия 1» (ничего не пишет)."""
    return _public_versions(await _run_versions(comparison_versions.list_versions, object_id))


@router.post("/objects/{object_id}/comparison-versions")
async def create_comparison_version(object_id: str, body: CreateComparisonVersionRequest, request: Request):
    """Новая версия: для каждой стороны — уже загруженный комплект или пустая сторона для загрузки."""
    created = await _run_versions(
        comparison_versions.create_version, object_id,
        stage_1=body.stage_1.model_dump(), stage_2=body.stage_2.model_dump(),
        label=body.label, author=_engineer_author(request),
    )
    return _public_versions(created)


@router.patch("/objects/{object_id}/comparison-versions/{comparison_version}")
async def rename_comparison_version(
    object_id: str, comparison_version: str, body: RenameComparisonVersionRequest, request: Request,
):
    renamed = await _run_versions(
        comparison_versions.rename_version, object_id, comparison_version, body.label,
        author=_engineer_author(request),
    )
    return _public_versions(renamed)


@router.post("/objects/{object_id}/stages/{stage_name}/upload")
async def upload_stage_archive(
    object_id: str, stage_name: str, file: UploadFile = File(...),
    comparison_version: ComparisonVersionParam = None,
):
    if stage_name not in stage_upload_mod.VALID_STAGES:
        raise HTTPException(400, "Разрешены только stage_1 и stage_2")
    scope = await run_in_threadpool(_comparison_scope, object_id, comparison_version)
    try:
        return await run_in_threadpool(
            stage_upload_mod.replace_stage_from_zip, scope, stage_name, file.file, file.filename,
        )
    except stage_upload_mod.StageUploadError as exc:
        raise HTTPException(400, str(exc)) from exc
    except OSError as exc:
        logger.exception("stage archive upload failed: %s/%s", object_id, stage_name)
        raise HTTPException(500, f"Не удалось сохранить архив стадии: {exc}") from exc


@router.post("/objects/{object_id}/stages/{stage_name}/upload-folder")
async def upload_stage_folder(
    object_id: str,
    stage_name: str,
    files: list[UploadFile] = File(...),
    relative_paths: str = Form("[]"),
    folder_name: str = Form(""),
    retain_backup: bool = Form(True),
    comparison_version: ComparisonVersionParam = None,
):
    if stage_name not in stage_upload_mod.VALID_STAGES:
        raise HTTPException(400, "Разрешены только stage_1 и stage_2")
    scope = await run_in_threadpool(_comparison_scope, object_id, comparison_version)
    try:
        paths = json.loads(relative_paths or "[]")
    except json.JSONDecodeError as exc:
        raise HTTPException(422, "Некорректный список путей файлов") from exc
    if not files or not isinstance(paths, list) or len(paths) != len(files):
        raise HTTPException(422, "Количество файлов и относительных путей не совпадает")
    uploads = [(upload.file, str(paths[index] or upload.filename or "")) for index, upload in enumerate(files)]
    try:
        return await run_in_threadpool(
            stage_upload_mod.replace_stage_from_folder,
            scope,
            stage_name,
            uploads,
            folder_name,
            retain_backup,
        )
    except stage_upload_mod.StageUploadError as exc:
        raise HTTPException(400, str(exc)) from exc
    except OSError as exc:
        logger.exception("stage folder upload failed: %s/%s", object_id, stage_name)
        raise HTTPException(500, f"Не удалось сохранить папку стадии: {exc}") from exc


@router.post("/sessions")
async def create_session(request: CreateSessionRequest):
    try:
        store.assert_path_in_allowlist(request.stage_a_path)
        store.assert_path_in_allowlist(request.stage_b_path)
        session, warnings = await run_in_threadpool(
            store.create_session, request.stage_a_path, request.stage_b_path,
        )
    except PermissionError as exc:
        raise HTTPException(403, str(exc)) from exc
    except OSError as exc:
        raise HTTPException(400, f"Ошибка доступа к папкам: {exc}") from exc
    return {**session, "session_id": session["id"], "warnings": warnings}


NOT_PREPARED = {"code": "not_prepared", "message": "Результат ещё не подготовлен администратором."}


async def _off_loop(coro_fn, *args, **kwargs):
    """Выполнить длинный async-этап (ИИ-ревизия, сводка, отмена ремонта связей)
    в отдельном потоке со своим циклом событий.

    Эти этапы держат общий ``store._lock`` (RLock) и делают тяжёлую
    синхронную работу (PyMuPDF, сигнатуры) прямо в корутине; в основном цикле
    это останавливало обслуживание всех остальных запросов, в том числе
    читателей. WebSocket-рассылки в этих этапах нет, привязки к основному
    циклу — тоже (план доступа, этап 8).
    """
    import asyncio as _asyncio

    return await _asyncio.to_thread(_asyncio.run, coro_fn(*args, **kwargs))


def _object_stage_paths(object_id: str, comparison_version: str | None = None) -> tuple[str, str]:
    try:
        _, legacy_dir = stage_upload_mod.resolve_object_dir(object_id, create=False)
    except stage_upload_mod.StageUploadError as exc:
        raise HTTPException(404, {"code": "unknown_object", "message": str(exc)}) from exc
    try:
        comparison_dir = comparison_versions.workspace_from_legacy(legacy_dir, comparison_version)
    except comparison_versions.ComparisonVersionError as exc:
        raise _version_http_error(exc) from exc
    return str(comparison_dir / "stage_1"), str(comparison_dir / "stage_2")


@router.get("/objects/{object_id}/session")
async def find_object_session(object_id: str, comparison_version: ComparisonVersionParam = None):
    """Сессия объекта для просмотра — ТОЛЬКО чтение (viewer).

    Пути стадий сервер берёт из объекта сам. Сессия не создаётся, работа в
    пары не переносится: при новых документах отдаётся последняя сессия тех
    же папок с ``stale: true``; если сессии нет — 404 ``not_prepared``.
    """
    stage_a, stage_b = await run_in_threadpool(_object_stage_paths, object_id, comparison_version)
    found = await run_in_threadpool(store.find_session, stage_a, stage_b)
    session = found.get("session")
    if session is None:
        raise HTTPException(404, NOT_PREPARED)
    return {**session, "session_id": session["id"], "stale": found["stale"],
            "warnings": found.get("warnings") or []}


@router.get("/objects/{object_id}/sessions/{session_id}/pair")
async def find_session_pair(object_id: str, session_id: str, left: str = Query(...), right: str = Query(...)):
    """Пара по документам — ТОЛЬКО поиск; нет пары — 404 ``not_prepared``."""
    paths = await run_in_threadpool(store.session_stage_paths, session_id)
    if paths is None:
        raise HTTPException(404, "Сессия не найдена")
    pair = await run_in_threadpool(store.find_pair, session_id, left, right)
    if pair is None:
        raise HTTPException(404, NOT_PREPARED)
    return pair


@router.get("/sessions")
async def list_sessions():
    return {"sessions": await run_in_threadpool(store.list_sessions)}


@router.get("/sessions/{session_id}")
async def get_session(session_id: str):
    session = await run_in_threadpool(store.get_session, session_id)
    if session is None:
        raise HTTPException(404, "Сессия не найдена")
    return session


@router.post("/sessions/{session_id}/pairs")
async def create_pair(session_id: str, request: CreatePairRequest):
    try:
        return await run_in_threadpool(
            store.create_pair, session_id, request.left_pdf, request.right_pdf,
            request.composition_completeness,
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.put("/sessions/{session_id}/pairs/{pair_id}/composition-completeness")
async def save_composition_completeness(session_id: str, pair_id: str, request: CompositionCompletenessRequest):
    try:
        return await run_in_threadpool(store.save_composition_completeness, session_id, pair_id, request.value)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.put("/sessions/{session_id}/document-pairing")
async def save_document_pairing(session_id: str, request: SaveDocumentPairingRequest):
    if request.expected_revision is None:
        raise HTTPException(409, "Обновите страницу: для сохранения сопоставления нужна актуальная версия списка.")
    try:
        return await run_in_threadpool(
            store.save_document_pairing,
            session_id,
            request.left_order,
            request.right_order,
            [pair.model_dump() for pair in request.confirmed_pairs],
            request.expected_revision,
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except store.board_state.BoardConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.delete("/sessions/{session_id}/board-documents")
async def remove_board_documents(session_id: str, request: RemoveBoardDocumentsRequest):
    try:
        return await run_in_threadpool(store.remove_board_documents, session_id, request.left_pdf,
                                       request.right_pdf, request.group_id, request.expected_revision)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except store.board_state.BoardConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


class WorkedPairRequest(BaseModel):
    left_pdf: str = Field(min_length=1, max_length=4096)
    right_pdf: str = Field(min_length=1, max_length=4096)


@router.post("/sessions/{session_id}/worked-pairs")
async def mark_pair_worked(session_id: str, payload: WorkedPairRequest, request: Request):
    """Отметить пару «Отработано»: подпись — сотрудник вошедшего аккаунта (ФИО), иначе логин."""
    from backend.app.core.attribution import actor_label

    by = actor_label(request, prefer="name") or "local-engineer"
    by_id = actor_label(request, prefer="id") or None
    try:
        return await run_in_threadpool(store.mark_pair_worked, session_id, payload.left_pdf, payload.right_pdf,
                                       by=by, by_id=by_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}")
async def get_pair(session_id: str, pair_id: str):
    pair = await run_in_threadpool(store.get_pair_view, session_id, pair_id)
    if pair is None:
        raise HTTPException(404, "Пара не найдена")
    return pair


# Additive NEW FLOW.  Legacy Stage 5/5.3 endpoints below remain unchanged.
@router.post("/sessions/{session_id}/pairs/{pair_id}/production/run")
async def run_production_comparison(
    session_id: str,
    pair_id: str,
    request: ProductionRunRequest,
):
    if request.resume_model_policy == "remaining_stages" and (
        not request.resume_from_run_id or not request.model_profile
    ):
        raise HTTPException(400, "Для смены модели досборки нужны исходный прогон и выбранная модель")
    _require_comparison_mode_enabled(request.comparison_mode, request.model_profile)
    if request.model_profile:
        from backend.app.services.project_change_v3.contracts import resolve_profile
        try:
            resolve_profile(request.model_profile)
        except ValueError as exc:
            raise HTTPException(400, f"Модель недоступна на этой установке: {request.model_profile}") from exc
    if request.resume_from_run_id:
        from backend.app.services.project_change_v3 import resume as v3_resume
        try:
            await run_in_threadpool(v3_resume.resume_options, session_id, pair_id, request.resume_from_run_id)
        except ValueError as exc:  # ResumeRefused, or an unsafe id
            raise HTTPException(400, f"Досборка невозможна: {exc}") from exc
    from backend.app.services.stage_comparison import v3_runner
    if v3_runner.handles_engine() and await run_in_threadpool(v3_runner.use_runner):
        # Прогон ведёт отдельный процесс исполнителя V3: ответ сразу, портал
        # следит за состоянием пары (см. get_production_state, runner_pending).
        try:
            return await run_in_threadpool(
                v3_runner.submit_pair_run, session_id, pair_id, request.model_dump(),
            )
        except production_store.ProductionConflictError as exc:
            raise HTTPException(409, str(exc)) from exc
    try:
        return await run_in_threadpool(
            production.run_production_comparison,
            session_id,
            pair_id,
            **request.model_dump(),
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (FileNotFoundError, ValueError, OSError, UnicodeDecodeError) as exc:
        raise HTTPException(
            400,
            f"Не удалось запустить production-сравнение ({type(exc).__name__})",
        ) from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("production stage comparison failed")
        raise HTTPException(500, "Ошибка production-сравнения") from exc


class ProductionBatchPair(BaseModel):
    model_config = ConfigDict(extra="forbid")

    left_pdf: str = Field(min_length=1, max_length=2000)
    right_pdf: str = Field(min_length=1, max_length=2000)
    label: str = Field(default="", max_length=200)


class ProductionBatchRequest(BaseModel):
    """Пары в очередь анализа: режим и модель — одни на эти пары (в идущей очереди у пар бывают разные)."""

    model_config = ConfigDict(extra="forbid")

    pairs: list[ProductionBatchPair] = Field(min_length=1, max_length=100)
    ai_mode: Literal["FAST", "STANDARD", "DEEP"] | None = None
    model_profile: str | None = Field(default=None, max_length=32)
    comparison_mode: Literal["standard", "subjects", "hybrid"] = "standard"
    parallelism: Literal[5, 10, 20] = 5


@router.post("/sessions/{session_id}/production/batch")
async def start_production_batch(session_id: str, request: ProductionBatchRequest, http_request: Request):
    """Поставить пары в очередь дорожки модели (Codex или Claude): по одной внутри дорожки.

    Очередь дорожки уже идёт — пары дописываются в её конец (``added`` — сколько дописано).
    """
    from backend.app.services.stage_comparison import production_batch
    _require_comparison_mode_enabled(request.comparison_mode, request.model_profile)
    if request.model_profile:
        from backend.app.services.project_change_v3.contracts import resolve_profile
        try:
            resolve_profile(request.model_profile)
        except ValueError as exc:
            raise HTTPException(400, f"Модель недоступна на этой установке: {request.model_profile}") from exc
    try:
        return await run_in_threadpool(
            production_batch.start, session_id, [p.model_dump() for p in request.pairs],
            ai_mode=request.ai_mode, model_profile=request.model_profile, parallelism=request.parallelism,
            comparison_mode=request.comparison_mode,
            requested_by=_engineer_author(http_request),
        )
    except production_batch.BatchConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.get("/sessions/{session_id}/production/batch")
async def get_production_batch(session_id: str):
    from backend.app.services.stage_comparison import production_batch
    try:
        return await run_in_threadpool(_production_batch_view, session_id)
    except ValueError as exc:
        raise HTTPException(404, "Сессия не найдена") from exc


def _production_batch_view(session_id: str) -> dict[str, Any]:
    """``batches`` — очереди обеих дорожек (Codex, Claude); ``batch`` — сводная для прежних клиентов."""
    from backend.app.services.stage_comparison import production_batch
    batches = production_batch.statuses(session_id)
    return {"batch": production_batch.status(session_id, repair=False), "batches": batches}


class ProductionBatchRemoval(BaseModel):
    model_config = ConfigDict(extra="forbid")

    batch_id: str = Field(min_length=1, max_length=64)
    revision: int = Field(ge=0)
    index: int | None = Field(..., ge=0)
    lane: Literal["codex", "claude", "gemini"]


@router.post("/sessions/{session_id}/production/batch/remove")
async def remove_production_batch(session_id: str, request: ProductionBatchRemoval):
    from backend.app.services.stage_comparison import production_batch
    try:
        await run_in_threadpool(production_batch.remove, session_id, **request.model_dump())
        return await run_in_threadpool(_production_batch_view, session_id)
    except production_batch.BatchConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(404, "Сессия не найдена") from exc


class ProductionBatchPause(BaseModel):
    model_config = ConfigDict(extra="forbid")

    batch_ids: list[str] = Field(min_length=1, max_length=3)
    paused: bool


@router.post("/sessions/{session_id}/production/batch/pause")
async def pause_production_batch(session_id: str, request: ProductionBatchPause):
    from backend.app.services.stage_comparison import production_batch
    try:
        await run_in_threadpool(production_batch.set_paused, session_id, **request.model_dump())
        return await run_in_threadpool(_production_batch_view, session_id)
    except production_batch.BatchConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(404, "Сессия не найдена") from exc


@router.post("/sessions/{session_id}/production/batch/stop")
async def stop_production_batch(session_id: str, http_request: Request, cancel_current: bool = False,
                                lane: Literal["codex", "claude", "gemini"] | None = None):
    """Не начинать следующие пары очереди ``lane`` (без него — всех); ``cancel_current`` — остановить и текущую."""
    from backend.app.services.stage_comparison import production_batch
    try:
        await run_in_threadpool(
            production_batch.stop, session_id, lane, cancel_current=cancel_current,
            requested_by=_engineer_author(http_request))
        return await run_in_threadpool(_production_batch_view, session_id)
    except ValueError as exc:
        raise HTTPException(404, "Сессия не найдена") from exc


@router.get("/production/ai-modes")
async def get_production_ai_modes():
    """Какие режимы анализа разрешает эта установка и что выбрано по умолчанию."""
    settings = production.ai_settings
    return {
        "modes": [
            {"code": "FAST", "label": "Быстро"},
            {"code": "STANDARD", "label": "Стандартно"},
            {"code": "DEEP", "label": "Глубокая проверка"},
        ],
        "allowed": list(settings.allowed_run_modes()),
        "default": settings.run_mode_label(settings.mode()),
        "controlled_v2_standard": production.ai_v2_settings.enabled(),
        # Модели ProjectChange V3, из которых инженер выбирает перед запуском.
        "models": _v3_model_choices(),
        "comparison_modes": {"default": "standard", "items": _comparison_mode_choices()},
    }


def _comparison_mode_choices() -> list[dict[str, str]]:
    from backend.app.services.project_change_v3 import comparison_mode, hybrid_search
    items = [{"code": "standard", "label": "Стандартный"}]
    if comparison_mode.subjects_enabled():
        items.append({"code": "subjects", "label": "По инженерным предметам — экспериментальный"})
    if hybrid_search.lanes():
        # lanes: очереди моделей (Codex/Claude/Gemini), для которых портал показывает кнопку.
        items.append({"code": "hybrid", "label": "V2 — гибридный", "lanes": list(hybrid_search.lanes())})
    return items


def _require_comparison_mode_enabled(mode: str | None, model_profile: str | None = None) -> None:
    from backend.app.services.project_change_v3 import comparison_mode, hybrid_search
    from backend.app.services.project_change_v3.contracts import resolve_profile
    from backend.app.services.project_change_v3 import contracts, mixed
    if mode in ("subjects", "hybrid") and (model_profile or contracts.DEFAULT_PROFILE_KEY) in mixed.KEYS:
        raise HTTPException(400, "Профиль Astra + Sol доступен только для стандартного сравнения")
    if mode == "subjects" and not comparison_mode.subjects_enabled():
        raise HTTPException(400, "Режим «По инженерным предметам» снят с портала")
    if mode != "hybrid":
        return
    if not hybrid_search.lanes():
        raise HTTPException(400, "Режим «V2 — гибридный» выключен на этой установке")
    try:
        profile = resolve_profile(model_profile)
    except ValueError:
        return  # недоступную модель отклоняет следующая проверка
    if not hybrid_search.allows(profile):
        raise HTTPException(400, f"Режим «V2 — гибридный» недоступен для модели {profile.label}")


def _v3_model_choices() -> dict[str, Any]:
    from backend.app.services.project_change_v3 import contracts as v3_contracts, mixed
    try:
        choices = v3_contracts.profile_choices()
    except ValueError:
        logger.exception("PROJECT_COMPARISON_V3_MODEL_CHOICES is invalid")
        choices = [v3_contracts.MODEL_PROFILES[v3_contracts.DEFAULT_PROFILE_KEY]]
    items = []
    for p in choices:
        item = {"code": p.key, "label": p.label, "model": p.model, "lane": p.lane}
        if p.key in mixed.KEYS:
            item.update(comparison_modes=["standard"], stage_models=mixed.routes(p.key),
                        group="codex", group_label="Codex",
                        mode_label="Стандартный" if p.key == mixed.MAIN else "Быстрый")
        meta = v3_contracts.PROFILE_THINKING_GROUPS.get(p.key)
        if meta:
            item["group"], item["group_label"], item["thinking_level"] = meta
        items.append(item)
    return {
        "default": v3_contracts.DEFAULT_PROFILE_KEY,
        "items": items,
    }


@router.post("/sessions/{session_id}/pairs/{pair_id}/production/cancel")
async def cancel_production_comparison(
    session_id: str,
    pair_id: str,
    http_request: Request,
):
    """Остановить идущий анализ этой пары.

    Замок пары намеренно не берётся: он неблокирующий и занят самим прогоном,
    поэтому попытка его захватить вернула бы 409 вместо отмены.
    """
    try:
        return await run_in_threadpool(
            production.cancel_production_comparison,
            session_id,
            pair_id,
            requested_by=_engineer_author(http_request),
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("production stage comparison cancel failed")
        raise HTTPException(500, "Не удалось остановить анализ") from exc


@router.post("/sessions/{session_id}/pairs/{pair_id}/production/consolidation")
async def start_consolidation_stage(session_id: str, pair_id: str):
    """Повторить этап «Сведение дублей» для текущего завершённого прогона V3 (в фоне)."""
    try:
        return await run_in_threadpool(production.start_consolidation_stage, session_id, pair_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, "Анализ пары уже выполняется") from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/production/state")
async def get_production_state(session_id: str, pair_id: str):
    try:
        return await run_in_threadpool(
            production.get_production_state, session_id, pair_id
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc


@router.get(
    "/sessions/{session_id}/pairs/{pair_id}/production/stages/{stage_id}/result"
)
async def get_production_stage_result(
    session_id: str,
    pair_id: str,
    stage_id: str,
    run_id: str = Query(min_length=1),
):
    """Download one stage from the explicitly requested persisted run."""
    try:
        return await run_in_threadpool(
            production.get_production_stage_result,
            session_id,
            pair_id,
            run_id,
            stage_id,
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except (KeyError, ValueError) as exc:
        raise HTTPException(404, str(exc)) from exc


@router.get(
    "/sessions/{session_id}/pairs/{pair_id}/production/text-evidence"
)
async def get_production_text_evidence(session_id: str, pair_id: str):
    try:
        return await run_in_threadpool(
            production.get_production_text_evidence, session_id, pair_id
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(
            409, f"Некорректный production TEXT evidence: {exc}"
        ) from exc


@router.post('/objects/{object_id}/project-change-expert-review')
def save_project_change_expert_review(object_id: str, body: pc_expert_review.ReviewRequest, request: Request):
    try:
        return pc_expert_review.save(object_id, body.updates, actor=_decision_author(request))
    except pc_expert_review.ReviewConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    except (LookupError, ValueError, OSError) as exc:
        raise HTTPException(404, 'Изменение или опубликованный запуск недоступны') from exc


@router.get('/sessions/{session_id}/pairs/{pair_id}/runs/{run_id}/project-changes')
def get_run_project_changes(session_id: str, pair_id: str, run_id: str):
    from backend.app.services.project_change_v3 import presentation, run_storage
    try:
        with run_storage.selected(session_id, pair_id, run_id):
            result = presentation.pair_changes(session_id, pair_id)
        if not result['available']:
            raise KeyError('run unavailable')
        return result
    except (ValueError, KeyError, OSError) as exc:
        raise HTTPException(404, 'Run unavailable') from exc


# Consolidator V1 — read-only «Исходные | Итоговые»: only COMPLETED shadow runs bound to
# their source by source_run_id + sha256; nothing is generated here (0 model calls).
@router.get('/sessions/{session_id}/pairs/{pair_id}/consolidated')
def get_pair_consolidations(session_id: str, pair_id: str):
    from backend.app.services.project_change_consolidator import view
    try:
        items = view.pair_consolidations(session_id, pair_id)
    except (ValueError, KeyError, OSError) as exc:
        raise HTTPException(404, 'Pair unavailable') from exc
    return {'schema': 'projectchange-consolidations/1', 'available': bool(items), 'consolidations': items}


def _session_object_id(session_id: str) -> str | None:
    """object_id сессии (по пути стадии): нужен доказательствам для ссылки на лист с выделением."""
    from backend.app.services.project_assemblies.service import object_id_for_stage_path

    stage_path = (store._load_session_meta(session_id) or {}).get('stage_a_path') or ''
    try:
        return object_id_for_stage_path(stage_path) if stage_path else None
    except (OSError, ValueError):
        return None


@router.get('/sessions/{session_id}/pairs/{pair_id}/consolidated/{source_run_id}/{consolidator_run_id}')
def get_consolidated_view(session_id: str, pair_id: str, source_run_id: str, consolidator_run_id: str):
    from fastapi.responses import JSONResponse
    from backend.app.services.project_change_consolidator import view
    try:
        return JSONResponse(view.consolidated_view(session_id, pair_id, source_run_id, consolidator_run_id,
                                                   object_id=_session_object_id(session_id)))
    except (view.ViewUnavailable, ValueError, KeyError, OSError) as exc:
        raise HTTPException(404, 'Consolidated result unavailable') from exc


# Excel-отчёт «Итоговые · Карточки ИТ · Краткая сводка»: «Итоговые» — из той же итоговой сводки,
# разбор по корзинам — загруженный инженером (иначе шаблон). 0 вызовов моделей.
def _consolidated_or_404(session_id: str, pair_id: str, source_run_id: str, consolidator_run_id: str,
                         *, discipline_preview: bool = False) -> dict:
    from backend.app.services.project_change_consolidator import view
    try:
        return view.consolidated_view(session_id, pair_id, source_run_id, consolidator_run_id,
                                      discipline_preview=discipline_preview)
    except (view.ViewUnavailable, ValueError, KeyError, OSError) as exc:
        raise HTTPException(404, 'Consolidated result unavailable') from exc


def _report_labels(session_id: str, pair_id: str) -> tuple[str, str]:
    """(шифр документа, название объекта) для шапки отчёта."""
    pair = store._load_pair(session_id, pair_id) or {}
    code = str((pair.get('left') or {}).get('document_code') or (pair.get('right') or {}).get('document_code') or '')
    meta = store._load_session_meta(session_id) or {}
    label = ''
    # .../objects/<папка объекта>/comparison[/versions/cvNNN]/stage_1
    info = comparison_versions.parse_stage_path(meta.get('stage_a_path') or '')
    if info is not None:
        try:
            label = json.loads((info.object_dir / 'object.json').read_text(encoding='utf-8')).get('display_name') or ''
        except (OSError, ValueError):
            label = ''
        if info.comparison_version != comparison_versions.LEGACY:
            # Отчёты разных версий сравнения различаются по шапке.
            try:
                entries = comparison_versions.entries_for_legacy_dir(info.legacy_dir)
            except comparison_versions.ComparisonVersionError:
                entries = []
            version_label = next((e['label'] for e in entries
                                  if e['comparison_version'] == info.comparison_version),
                                 comparison_versions.default_label(info.comparison_version))
            label = f'{label} · {version_label}' if label else version_label
    return code or pair_id, label or session_id


@router.get('/sessions/{session_id}/pairs/{pair_id}/consolidated/{source_run_id}/{consolidator_run_id}/report.xlsx')
def get_consolidated_report(session_id: str, pair_id: str, source_run_id: str, consolidator_run_id: str,
                            request: Request, discipline_preview: bool = False):
    from urllib.parse import quote

    from backend.app.services.project_change_consolidator import it_analysis, report_xlsx
    data = _consolidated_or_404(session_id, pair_id, source_run_id, consolidator_run_id,
                                discipline_preview=discipline_preview)
    code, label = _report_labels(session_id, pair_id)
    analysis = it_analysis.load(session_id, pair_id, data)
    body = report_xlsx.build_report(data, document_code=code, object_label=label, analysis=analysis,
                                    base_url=str(request.base_url))
    suffix = 'по_разделам' if discipline_preview else ('четыре_корзины' if analysis else 'шаблон')
    name = f"{report_xlsx.short_code(code)}_ИТ_{suffix}.xlsx"
    return Response(body, media_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                    headers={'Content-Disposition': f"attachment; filename=\"report.xlsx\"; filename*=UTF-8''{quote(name)}",
                             'Cache-Control': 'no-store'})


@router.get('/sessions/{session_id}/pairs/{pair_id}/consolidated/{source_run_id}/{consolidator_run_id}/report.zip')
def get_consolidated_report_bundle(session_id: str, pair_id: str, source_run_id: str, consolidator_run_id: str,
                                   request: Request, discipline_preview: bool = False):
    """«Классический отчёт»: архив с Excel и папками «Было»/«Стало» (каждый документ — PDF и MD)."""
    from urllib.parse import quote

    from starlette.background import BackgroundTask
    from fastapi.responses import FileResponse

    from backend.app.services.project_change_consolidator import it_analysis, report_bundle, report_xlsx
    data = _consolidated_or_404(session_id, pair_id, source_run_id, consolidator_run_id,
                                discipline_preview=discipline_preview)
    code, label = _report_labels(session_id, pair_id)
    analysis = it_analysis.load(session_id, pair_id, data)
    body = report_xlsx.build_report(data, document_code=code, object_label=label, analysis=analysis,
                                    base_url=str(request.base_url))
    short = report_xlsx.short_code(code)
    suffix = 'по_разделам' if discipline_preview else ('четыре_корзины' if analysis else 'шаблон')
    xlsx_name = f"{short}_ИТ_{suffix}.xlsx"
    pair = store._load_pair(session_id, pair_id)
    if pair is None:
        raise HTTPException(404, 'Pair unavailable')
    path = report_bundle.build_bundle(body, xlsx_name, pair)
    name = f"{short}_по_разделам.zip" if discipline_preview else f"{short}_классический_отчёт.zip"
    return FileResponse(path, media_type='application/zip',
                        headers={'Content-Disposition': f"attachment; filename=\"report.zip\"; filename*=UTF-8''{quote(name)}",
                                 'Cache-Control': 'no-store'},
                        background=BackgroundTask(path.unlink, missing_ok=True))


class DisciplineReturnRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    binding: str = Field(pattern=r"^[a-f0-9]{64}$")
    revision: int = Field(ge=0)
    card_id: str = Field(min_length=1, max_length=512)
    ordinal: int = Field(ge=0)
    restored: bool


@router.get('/sessions/{session_id}/pairs/{pair_id}/consolidated/{source_run_id}/{consolidator_run_id}/discipline-report')
def discipline_report(session_id: str, pair_id: str, source_run_id: str, consolidator_run_id: str, response: Response):
    from backend.app.services.project_change_consolidator import discipline_levels

    data = _consolidated_or_404(session_id, pair_id, source_run_id, consolidator_run_id, discipline_preview=True)
    response.headers["Cache-Control"] = "no-store"
    return discipline_levels.presentation(data)


@router.post('/sessions/{session_id}/pairs/{pair_id}/consolidated/{source_run_id}/{consolidator_run_id}/discipline-report')
def change_discipline_report(session_id: str, pair_id: str, source_run_id: str, consolidator_run_id: str,
                             body: DisciplineReturnRequest, request: Request, response: Response):
    from backend.app.services.project_change_consolidator import discipline_levels

    data = _consolidated_or_404(session_id, pair_id, source_run_id, consolidator_run_id, discipline_preview=True)
    try:
        data["discipline_returns"] = discipline_levels.change(
            data, **body.model_dump(), author=_engineer_author(request))
    except discipline_levels.Conflict as exc:
        raise HTTPException(409, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    except OSError as exc:
        raise HTTPException(503, "Не удалось сохранить решение инженера") from exc
    response.headers["Cache-Control"] = "no-store"
    return discipline_levels.presentation(data)


@router.get('/sessions/{session_id}/pairs/{pair_id}/consolidated/{source_run_id}/{consolidator_run_id}/it-analysis')
def get_it_analysis_status(session_id: str, pair_id: str, source_run_id: str, consolidator_run_id: str):
    from backend.app.services.project_change_consolidator import it_analysis
    return it_analysis.status(session_id, pair_id,
                              _consolidated_or_404(session_id, pair_id, source_run_id, consolidator_run_id))


@router.post('/sessions/{session_id}/pairs/{pair_id}/consolidated/{source_run_id}/{consolidator_run_id}/it-analysis')
async def upload_it_analysis(session_id: str, pair_id: str, source_run_id: str, consolidator_run_id: str,
                             request: Request, file: UploadFile = File(...)):
    from backend.app.services.project_change_consolidator import it_analysis
    data = await file.read(it_analysis.MAX_UPLOAD_BYTES + 1)
    author = _engineer_author(request)
    consolidated = await run_in_threadpool(_consolidated_or_404, session_id, pair_id, source_run_id, consolidator_run_id)
    try:
        return await run_in_threadpool(it_analysis.save, session_id, pair_id, consolidated, data,
                                       filename=file.filename or 'report.xlsx', author=author)
    except it_analysis.AnalysisError as exc:
        raise HTTPException(422, {'message': 'Разбор не принят', 'errors': exc.errors}) from exc


class ItModelRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    force: bool = False


# Разбор по корзинам моделью (Claude Opus 5.5 по подписке): фоновый прогон, прогресс — GET.
@router.post('/sessions/{session_id}/pairs/{pair_id}/consolidated/{source_run_id}/{consolidator_run_id}/it-analysis/model-run')
async def start_it_model_run(session_id: str, pair_id: str, source_run_id: str, consolidator_run_id: str,
                             body: ItModelRunRequest, request: Request):
    from backend.app.services.project_change_consolidator import it_analysis_llm
    author = _engineer_author(request)
    consolidated = await run_in_threadpool(_consolidated_or_404, session_id, pair_id, source_run_id, consolidator_run_id)
    code, label = _report_labels(session_id, pair_id)
    try:
        return await run_in_threadpool(lambda: it_analysis_llm.start(
            session_id, pair_id, consolidated, document_code=code, object_label=label, author=author, force=body.force))
    except it_analysis_llm.RunRefused as exc:
        raise HTTPException(503 if exc.code == 'provider_unavailable' else 409,
                            {'code': exc.code, 'message': str(exc)}) from exc


@router.get('/sessions/{session_id}/pairs/{pair_id}/consolidated/{source_run_id}/{consolidator_run_id}/it-analysis/model-run')
def get_it_model_run(session_id: str, pair_id: str, source_run_id: str, consolidator_run_id: str):
    from backend.app.services.project_change_consolidator import it_analysis_llm
    return it_analysis_llm.run_state(session_id, pair_id,
                                     _consolidated_or_404(session_id, pair_id, source_run_id, consolidator_run_id))


@router.post('/sessions/{session_id}/pairs/{pair_id}/consolidated/{source_run_id}/{consolidator_run_id}/it-analysis/model-run/cancel')
def cancel_it_model_run(session_id: str, pair_id: str, source_run_id: str, consolidator_run_id: str):
    from backend.app.services.project_change_consolidator import it_analysis_llm
    consolidated = _consolidated_or_404(session_id, pair_id, source_run_id, consolidator_run_id)
    return {'cancelled': it_analysis_llm.cancel(session_id, pair_id, consolidated)}


@router.get('/sessions/{session_id}/pairs/{pair_id}/consolidated/{source_run_id}/evidence/{evidence_id}/crop')
def get_consolidated_evidence_crop(session_id: str, pair_id: str, source_run_id: str, evidence_id: str):
    from fastapi import Response

    from backend.app.services.project_change_consolidator import view
    try:
        data = view.evidence_crop(session_id, pair_id, source_run_id, evidence_id)
    except (view.ViewUnavailable, ValueError, KeyError, OSError) as exc:
        raise HTTPException(404, 'Evidence unavailable') from exc
    return Response(data, media_type='image/png', headers={'Cache-Control': 'no-store'})


@router.get("/sessions/{session_id}/pairs/{pair_id}/production/changes")
async def get_production_changes(session_id: str, pair_id: str):
    try:
        return await run_in_threadpool(
            human_presentation.get_production_changes, session_id, pair_id
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(409, f"Некорректный production-артефакт: {exc}") from exc


@router.put(
    "/sessions/{session_id}/pairs/{pair_id}/production/decisions"
)
async def save_production_decisions(
    http_request: Request,
    session_id: str,
    pair_id: str,
    request: SaveProductionDecisionsRequest,
):
    updates = [
        update.model_dump(exclude={"author"}) for update in request.updates
    ]
    try:
        return await run_in_threadpool(
            production.update_engineer_decisions,
            session_id,
            pair_id,
            updates=updates,
            author=_decision_author(http_request),
            expected_input_signature=request.expected_input_signature,
            expected_revision=request.expected_revision,
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.get(
    "/sessions/{session_id}/pairs/{pair_id}/production/questions"
)
async def get_production_questions(session_id: str, pair_id: str):
    try:
        return await run_in_threadpool(
            human_presentation.get_review_questions, session_id, pair_id
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc


@router.get(
    "/sessions/{session_id}/pairs/{pair_id}/production/questions/{domain_key}"
)
async def get_production_question(
    session_id: str, pair_id: str, domain_key: str
):
    try:
        return await run_in_threadpool(
            production.get_review_question_by_domain_key,
            session_id,
            pair_id,
            domain_key,
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc


@router.put(
    "/sessions/{session_id}/pairs/{pair_id}/production/answers"
)
async def save_production_answers(
    http_request: Request,
    session_id: str,
    pair_id: str,
    request: SaveProductionAnswersRequest,
):
    answers = [
        answer.model_dump(exclude={"author"}, exclude_none=True)
        for answer in request.answers
    ]
    try:
        if human_contour.enabled():
            return await run_in_threadpool(
                human_presentation.update_atomic_question_answers,
                session_id,
                pair_id,
                answers=answers,
                author=_authorized_human_contour_author(http_request),
                expected_input_signature=request.expected_input_signature,
                expected_revision=request.expected_revision,
            )
        return await run_in_threadpool(
            production.update_review_answers,
            session_id,
            pair_id,
            answers=answers,
            author=_decision_author(http_request),
            expected_input_signature=request.expected_input_signature,
            expected_revision=request.expected_revision,
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except decision_registry.RegistryConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    except human_contour.HumanContourUnavailable as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/production/preliminary-report")
async def get_production_preliminary_report(session_id: str, pair_id: str):
    """Предварительный отчёт: что найдено, до проверки инженером."""
    try:
        return await run_in_threadpool(
            production.get_preliminary_report, session_id, pair_id
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/production/human-review")
async def get_production_human_review(session_id: str, pair_id: str):
    try:
        return await run_in_threadpool(
            production.get_human_review, session_id, pair_id
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc


@router.put(
    "/sessions/{session_id}/pairs/{pair_id}/production/human-review/answers"
)
async def save_production_human_review(
    http_request: Request,
    session_id: str,
    pair_id: str,
    request: SaveHumanReviewRequest,
):
    try:
        return await run_in_threadpool(
            production.update_human_review_answers,
            session_id,
            pair_id,
            updates=[value.model_dump() for value in request.updates],
            author=_decision_author(http_request),
            expected_input_signature=request.expected_input_signature,
            expected_revision=request.expected_revision,
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/production/final-report")
async def get_production_final_report(session_id: str, pair_id: str):
    try:
        return await run_in_threadpool(
            production.get_final_report, session_id, pair_id
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc


@router.get(
    "/sessions/{session_id}/pairs/{pair_id}/production/changes/{target_id}/evidence"
)
async def get_production_change_evidence(
    session_id: str,
    pair_id: str,
    target_id: str,
):
    try:
        return await run_in_threadpool(
            production.get_change_evidence, session_id, pair_id, target_id
        )
    except production_store.ProductionConflictError as exc:
        raise HTTPException(409, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (FileNotFoundError, ValueError, OSError) as exc:
        raise HTTPException(
            400, f"Не удалось открыть evidence ({type(exc).__name__})"
        ) from exc


@router.post("/sessions/{session_id}/pairs/{pair_id}/sheet-match-suggestions")
async def rebuild_sheet_match_suggestions(session_id: str, pair_id: str):
    try:
        return await run_in_threadpool(store.run_sheet_matching, session_id, pair_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(400, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except (OSError, UnicodeDecodeError) as exc:
        raise HTTPException(400, f"Не удалось прочитать HTML-оглавление: {exc}") from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/sheet-matches")
async def get_sheet_matches(session_id: str, pair_id: str):
    try:
        return await run_in_threadpool(store.get_sheet_matching_state, session_id, pair_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc


@router.put("/sessions/{session_id}/pairs/{pair_id}/sheet-links")
async def save_sheet_links(session_id: str, pair_id: str, request: SaveSheetLinksRequest):
    try:
        return await run_in_threadpool(
            store.save_sheet_links,
            session_id,
            pair_id,
            [link.model_dump() for link in request.links],
            request.unlinked_left_pages,
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/sheet-link-repairs")
async def get_sheet_link_repairs(session_id: str, pair_id: str):
    try:
        return await run_in_threadpool(store.get_sheet_link_repairs_state, session_id, pair_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc


@router.post("/sessions/{session_id}/pairs/{pair_id}/sheet-link-repairs/{repair_id}/undo")
async def undo_sheet_link_repair(session_id: str, pair_id: str, repair_id: str):
    try:
        return await _off_loop(store.undo_sheet_link_repair, session_id, pair_id, repair_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (FileNotFoundError, ValueError, OSError, UnicodeDecodeError) as exc:
        raise HTTPException(400, f"Не удалось отменить исправление связей: {exc}") from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("sheet-link repair undo failed")
        raise HTTPException(500, f"Ошибка отмены исправления связей: {exc}") from exc


@router.post("/sessions/{session_id}/pairs/{pair_id}/text-comparison")
async def rebuild_text_comparison(session_id: str, pair_id: str):
    try:
        return await run_in_threadpool(store.run_text_comparison, session_id, pair_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (FileNotFoundError, ValueError, OSError, UnicodeDecodeError) as exc:
        raise HTTPException(400, f"Не удалось сравнить текст: {exc}") from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("deterministic text comparison failed")
        raise HTTPException(500, f"Ошибка сравнения текста: {exc}") from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/text-comparison")
async def get_text_comparison(session_id: str, pair_id: str):
    try:
        payload = await run_in_threadpool(
            store.get_text_comparison_state, session_id, pair_id
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    return payload or {"version": 1, "pair_id": pair_id, "status": "not_started"}


@router.get("/sessions/{session_id}/pairs/{pair_id}/text-exclusions")
async def get_text_exclusions(session_id: str, pair_id: str):
    try:
        payload = await run_in_threadpool(
            store.get_text_exclusions_state, session_id, pair_id
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    return payload or {"version": 1, "pair_id": pair_id, "status": "not_started"}


@router.post("/sessions/{session_id}/pairs/{pair_id}/graphic-comparison")
async def rebuild_graphic_comparison(
    session_id: str, pair_id: str, request: GraphicComparisonRequest,
):
    try:
        return await run_in_threadpool(
            store.run_graphic_comparison,
            session_id,
            pair_id,
            request.left_block_ids,
            request.right_block_ids,
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (FileNotFoundError, ValueError, OSError, UnicodeDecodeError) as exc:
        raise HTTPException(400, f"Не удалось сравнить графические блоки: {exc}") from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("production graphic comparison failed")
        raise HTTPException(500, f"Ошибка сравнения графики: {exc}") from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/graphic-comparison")
async def get_graphic_comparison(session_id: str, pair_id: str):
    try:
        payload = await run_in_threadpool(
            store.get_graphic_change_ledger_state, session_id, pair_id,
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    return payload or {
        "schema_version": "graphic-change-ledger.v1",
        "status": "not_started",
        "pair_id": pair_id,
    }


@router.post("/sessions/{session_id}/pairs/{pair_id}/text-differences")
async def rebuild_text_differences(session_id: str, pair_id: str):
    try:
        return await run_in_threadpool(
            store.run_text_differences, session_id, pair_id
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (FileNotFoundError, ValueError, OSError, UnicodeDecodeError) as exc:
        raise HTTPException(400, f"Не удалось определить расхождения текста: {exc}") from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("deterministic text differences failed")
        raise HTTPException(500, f"Ошибка анализа расхождений текста: {exc}") from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/text-differences")
async def get_text_differences(session_id: str, pair_id: str):
    try:
        payload = await run_in_threadpool(
            store.get_text_differences_state, session_id, pair_id
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    return payload or {"version": 1, "pair_id": pair_id, "status": "not_started"}


@router.post("/sessions/{session_id}/pairs/{pair_id}/text-ai-review")
async def rebuild_text_ai_review(session_id: str, pair_id: str):
    try:
        return await _off_loop(store.run_text_ai_review, session_id, pair_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (FileNotFoundError, ValueError, OSError, UnicodeDecodeError) as exc:
        raise HTTPException(400, f"Не удалось выполнить ИИ-ревизию текста: {exc}") from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("AI text review failed")
        raise HTTPException(500, f"Ошибка ИИ-ревизии текста: {exc}") from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/text-ai-review")
async def get_text_ai_review(session_id: str, pair_id: str):
    try:
        payload = await run_in_threadpool(store.get_text_ai_review_state, session_id, pair_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    return payload or {"version": 1, "pair_id": pair_id, "status": "not_started"}


@router.get("/sessions/{session_id}/pairs/{pair_id}/text-final-comparison")
async def get_text_final_comparison(session_id: str, pair_id: str):
    try:
        payload = await run_in_threadpool(
            store.get_text_final_comparison_state, session_id, pair_id
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    return payload or {"version": 1, "pair_id": pair_id, "status": "not_started"}


@router.post("/sessions/{session_id}/pairs/{pair_id}/text-change-summary")
async def rebuild_text_change_summary(session_id: str, pair_id: str):
    try:
        return await _off_loop(store.run_project_change_summary, session_id, pair_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (FileNotFoundError, ValueError, OSError, UnicodeDecodeError) as exc:
        raise HTTPException(400, f"Не удалось сформировать основные изменения: {exc}") from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("project change summary failed")
        raise HTTPException(500, f"Ошибка агрегации основных изменений: {exc}") from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/text-change-summary")
async def get_text_change_summary(session_id: str, pair_id: str):
    try:
        payload = await run_in_threadpool(
            store.get_project_change_summary_state, session_id, pair_id
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    return payload or {"version": 1, "pair_id": pair_id, "status": "not_started"}


@router.post("/sessions/{session_id}/pairs/{pair_id}/high-level-project-changes")
async def rebuild_high_level_project_changes(session_id: str, pair_id: str):
    try:
        return await _off_loop(store.run_high_level_project_changes, session_id, pair_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (FileNotFoundError, ValueError, OSError, UnicodeDecodeError) as exc:
        raise HTTPException(400, f"Не удалось синтезировать основные изменения: {exc}") from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("high-level project change synthesis failed")
        raise HTTPException(500, f"Ошибка синтеза основных изменений: {exc}") from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/high-level-project-changes")
async def get_high_level_project_changes(session_id: str, pair_id: str):
    try:
        payload = await run_in_threadpool(
            store.get_high_level_project_changes_state, session_id, pair_id
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    return payload or {"version": 1, "pair_id": pair_id, "status": "not_started"}


@router.get("/sessions/{session_id}/pairs/{pair_id}/text-entities")
async def get_text_entities(session_id: str, pair_id: str):
    """Return an existing lightweight artifact; GET never starts a producer."""
    try:
        payload = await run_in_threadpool(
            store.get_text_entities_state, session_id, pair_id
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    return payload or {
        "schema_version": "text-entities.v1",
        "pair_id": pair_id,
        "status": "not_started",
    }


@router.get("/sessions/{session_id}/pairs/{pair_id}/page-thumb")
async def get_page_thumb(
    request: Request,
    session_id: str,
    pair_id: str,
    side: str = Query(..., pattern="^(left|right)$"),
    page: int = Query(1, ge=1),
    width: int = Query(160, ge=64, le=400),
):
    try:
        payload = await run_in_threadpool(
            store.page_thumbnail_payload, session_id, pair_id, side, page, width
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("page-thumb render failed")
        raise HTTPException(500, f"Ошибка миниатюры страницы: {exc}") from exc

    # Миниатюра меняется только вместе с PDF, поэтому кэшируем надолго: полоса
    # прокручивается туда-обратно, и каждый повторный проход иначе стоил бы
    # десятки перерисовок.
    headers = {"Cache-Control": "private, max-age=86400", "ETag": payload["etag"]}
    if request.headers.get("if-none-match") == payload["etag"]:
        return Response(status_code=304, headers=headers)
    return Response(payload["body"], media_type="image/png", headers=headers)


@router.get("/sessions/{session_id}/pairs/{pair_id}/page-info")
async def get_page_info(
    session_id: str,
    pair_id: str,
    side: str = Query(..., pattern="^(left|right)$"),
    page: int = Query(1, ge=1),
):
    try:
        return await run_in_threadpool(
            store.page_info_payload, session_id, pair_id, side, page
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("page-info read failed")
        raise HTTPException(500, f"Ошибка параметров страницы: {exc}") from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/text-search")
async def search_pdf_text(
    session_id: str,
    pair_id: str,
    side: str = Query(..., pattern="^(left|right)$"),
    query: str = Query(..., min_length=1, max_length=200),
):
    try:
        return await run_in_threadpool(
            store.pdf_text_search_payload, session_id, pair_id, side, query
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("PDF text search failed")
        raise HTTPException(500, f"Ошибка поиска по PDF: {exc}") from exc


@router.get("/sessions/{session_id}/pairs/{pair_id}/page-preview")
async def get_page_preview(
    request: Request,
    session_id: str,
    pair_id: str,
    side: str = Query(..., pattern="^(left|right)$"),
    page: int = Query(1, ge=1),
    width: int = Query(1400, ge=640, le=2400),
):
    try:
        payload = await run_in_threadpool(
            store.page_preview_payload, session_id, pair_id, side, page, width
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("page-preview render failed")
        raise HTTPException(500, f"Ошибка preview страницы: {exc}") from exc

    headers = {"Cache-Control": "private, max-age=86400", "ETag": payload["etag"]}
    if request.headers.get("if-none-match") == payload["etag"]:
        return Response(status_code=304, headers=headers)
    return Response(payload["body"], media_type="image/png", headers=headers)


@router.get("/sessions/{session_id}/pairs/{pair_id}/page-tile")
async def get_page_tile(
    request: Request,
    session_id: str,
    pair_id: str,
    side: str = Query(..., pattern="^(left|right)$"),
    page: int = Query(1, ge=1),
    level: int = Query(0, ge=0, le=6),
    x: int = Query(0, ge=0),
    y: int = Query(0, ge=0),
):
    try:
        payload = await run_in_threadpool(
            store.page_tile_payload, session_id, pair_id, side, page, level, x, y
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("page-tile render failed")
        raise HTTPException(500, f"Ошибка тайла страницы: {exc}") from exc

    headers = {"Cache-Control": "private, max-age=86400", "ETag": payload["etag"]}
    if request.headers.get("if-none-match") == payload["etag"]:
        return Response(status_code=304, headers=headers)
    return Response(payload["body"], media_type="image/png", headers=headers)


@router.get("/sessions/{session_id}/pairs/{pair_id}/page-svg")
async def get_page_svg(
    request: Request,
    session_id: str,
    pair_id: str,
    side: str = Query(..., pattern="^(left|right)$"),
    page: int = Query(1, ge=1),
):
    accept_gzip = "gzip" in (request.headers.get("accept-encoding") or "").lower()
    try:
        payload = await run_in_threadpool(
            store.page_svg_payload, session_id, pair_id, side, page, accept_gzip
        )
    except KeyError as exc:
        raise HTTPException(404, str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("page-svg render failed")
        raise HTTPException(500, f"Ошибка векторного рендера страницы: {exc}") from exc

    headers = {"Cache-Control": "private, max-age=3600", "ETag": payload["etag"]}
    # Просмотрщик листает страницы туда-обратно; 304 экономит мегабайты вектора.
    if request.headers.get("if-none-match") == payload["etag"]:
        return Response(status_code=304, headers=headers)
    if payload["encoding"]:
        headers["Content-Encoding"] = payload["encoding"]
        headers["Vary"] = "Accept-Encoding"
    return Response(payload["body"], media_type="image/svg+xml", headers=headers)
