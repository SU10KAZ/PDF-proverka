"""Pydantic-модели для проектов."""
from pydantic import BaseModel
from typing import Optional


class TextExtractionQuality(BaseModel):
    overall_quality: str = "UNKNOWN"  # OK / PARTIAL_OCR / CRITICAL
    direct_ok: int = 0
    ocr_fallback: int = 0
    corrupted_kept: int = 0
    corrupted_fonts: list[str] = []
    ocr_engine: Optional[str] = None


class PipelineStatus(BaseModel):
    crop_blocks: str = "pending"            # pending / running / done / error / skipped
    block_context: str = "pending"          # canonical vector graphs of graphic blocks
    gemma_enrichment: str = "pending"        # pending / running / done / error / partial / skipped / migration_required
    text_analysis: str = "pending"          # pending / running / done / error / skipped
    blocks_analysis: str = "pending"        # pending / running / done / error / partial / skipped
    block_retry: str = "pending"               # pending / running / done / error / skipped
    findings: str = "pending"               # pending / running / done / error / skipped
    findings_critic: str = "pending"        # pending / running / done / error / skipped
    findings_corrector: str = "pending"     # pending / running / done / error / skipped
    norms_verified: str = "pending"         # pending / running / done / error / partial / skipped
    optimization: str = "pending"           # pending / running / done / error / skipped
    optimization_critic: str = "pending"    # pending / running / done / error / skipped
    optimization_corrector: str = "pending" # pending / running / done / error / skipped
    debt_control: str = "pending"           # pending / running / done / error / skipped
    decision_carryover: str = "pending"     # pending / running / done / error / skipped
    # Исследовательская проверка: pending = не было записи (старые аудиты / функция
    # выключена), skipped = «не запрашивалась», done = «выполнена», error = «не состоялась».
    investigation: str = "pending"
    investigation_message: str = ""
    excel: str = "pending"                  # pending / running / done / error / skipped


class ProjectInfo(BaseModel):
    project_id: str
    name: str
    object: Optional[str] = None
    section: str = "EOM"
    description: str = ""
    pdf_file: str = "document.pdf"
    pdf_files: list[str] = []          # несколько PDF в одном проекте
    tile_config: dict = {}
    tile_quality: str = "standard"
    text_extraction_quality: Optional[TextExtractionQuality] = None
    pipeline_version: str = "legacy"


class ProjectStatus(BaseModel):
    """Полный статус проекта для Dashboard."""
    project_id: str
    name: str
    description: str = ""
    section: str = "EOM"
    object: Optional[str] = None
    has_pdf: bool = False
    pdf_size_mb: float = 0.0
    pdf_files: list[str] = []              # все PDF файлы проекта
    has_extracted_text: bool = False
    text_size_kb: float = 0.0
    # MD-файл (структурированный текст из внешнего OCR)
    has_md_file: bool = False
    md_file_name: Optional[str] = None
    md_file_size_kb: float = 0.0
    text_source: str = "none"  # "md" | "none"; extracted_text is not a valid audit fallback
    pipeline: PipelineStatus = PipelineStatus()
    findings_count: int = 0
    findings_by_severity: dict[str, int] = {}
    optimization_count: int = 0
    optimization_by_type: dict[str, int] = {}
    optimization_savings_pct: float = 0
    last_audit_date: Optional[str] = None
    # Пакетный анализ тайлов
    total_batches: int = 0
    completed_batches: int = 0
    # OCR-данные (result.json от OCR-сервера)
    has_ocr: bool = False
    block_count: int = 0
    block_errors: int = 0
    block_expected: int = 0
    # Детальное саммари конвейера из pipeline_log.json
    pipeline_summary: list[dict] = []
    # Проблемы конвейера (для индикатора на дашборде)
    pipeline_issues: list[str] = []
    pipeline_version: str = "legacy"
    # Экспертная оценка: "complete" (все решения), "partial" (частично), "" (нет)
    # expert_review_status объединяет findings + optimizations.
    # findings_review_status / optimization_review_status — независимые статусы
    # для двух галочек в карточке проекта. Пустая строка = недостаточно данных.
    expert_review_status: str = ""
    findings_review_status: str = ""
    optimization_review_status: str = ""
    # «Ждёт проверки экспертом» для счётчика «Не проверено» в сайдбаре.
    # Считается по ПОСЛЕДНЕЙ версии, у которой ЕСТЬ результаты аудита: свежая
    # версия без аудита не обнуляет и не удваивает счётчик (V1 не проверена +
    # загрузили V2 → это по-прежнему один непроверенный проект). None =
    # источник не заполнил поле, фронт падает на старую логику двух галочек.
    review_pending: Optional[bool] = None
    # Версия, по статусам которой посчитан review_pending (диагностика/тултип).
    review_status_version_id: Optional[str] = None
    # Ключ логического проекта: имя без версионного суффикса («… V2», «…_V1»).
    # Счётчики «всего проектов» считают УНИКАЛЬНЫЕ ключи, поэтому проект,
    # загруженный несколькими карточками-версиями, считается один раз.
    base_project_key: Optional[str] = None
    # ─── Версионность проекта ───────────────────────────────────
    # Для legacy-проектов без project_versions.json: v1 / 1 / "V1".
    version_id: str = "v1"
    version_no: int = 1
    version_label: str = "V1"
    latest_version_id: str = "v1"
    version_count: int = 1
    has_versions: bool = False
    is_latest_version: bool = True
    versions_summary: list[dict] = []


class ProjectCreate(BaseModel):
    """Запрос на создание проекта."""
    project_id: str
    name: str
    section: str = "EOM"
    description: str = ""
    object: Optional[str] = None
