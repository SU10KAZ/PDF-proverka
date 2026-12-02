"""
Сервис трекинга потребления токенов.

Два режима:
1. UsageTracker — трекинг вызовов через webapp (записи в usage_data.json)
2. GlobalUsageScanner — парсинг ВСЕХ JSONL сессий Claude Code (~/.claude/projects/)
   Даёт полную картину как на дашборде Anthropic.
"""

import json
import math
import os
import re
import time
import threading
from pathlib import Path
from datetime import date, datetime, timedelta, timezone
from typing import Optional
from collections import defaultdict

from backend.app.models.usage import UsageRecord, UsageCounters, GlobalUsageCounters
from backend.app.services.common import version_service
from backend.app.services.common.employee_identity import identity_for_source_directory
from backend.app.services.common.project_service import resolve_project_dir


def _usage_output_dir(project_id: str) -> Path:
    """Папка _output версии (latest или bound), fallback на корень."""
    try:
        return version_service.resolve_version_output_dir(project_id)
    except (version_service.VersionNotFoundError, FileNotFoundError):
        return resolve_project_dir(project_id) / "_output"
from backend.app.core.config import (
    APP_DATA_DIR,
    PAID_API_MONTHLY_LIMIT_USD,
    USAGE_DATA_FILE,
    USAGE_OFFSETS_FILE,
)

_DATA_DIR = APP_DATA_DIR

# Путь к JSONL-файлам сессий Claude Code
CLAUDE_SESSIONS_DIR = Path.home() / ".claude" / "projects"

# Лимиты для Max 20x ($200/мес) — input+output без cache
# Калибруются через POST /api/usage/global/limits
WINDOW_5H_TOKEN_LIMIT = 12_000_000
WEEKLY_TOKEN_LIMIT = 17_000_000

# Момент еженедельного сброса лимитов подписки Claude.
# Четверг 00:00 UTC = четверг 03:00 MSK: так отвечает сам сервер подписки
# (`resets_at` недельного лимита в кэше Claude Code, 11.10.2026 —
# 2026-10-15T00:00Z). Прежний «понедельник 00:00 MSK» был догадкой и сдвигал
# неделю на три дня. Панель «Расход подписки» берёт сброс из снимка подписки,
# а эти значения — запасной вариант, когда снимка нет.
WEEKLY_RESET_WEEKDAY = 3   # четверг UTC (0=пн … 6=вс)
WEEKLY_RESET_HOUR_UTC = 0  # 00:00 UTC чт = 03:00 MSK чт

# Москва (UTC+3, без перехода на летнее время). Столбцы панели «Расход
# подписки» считаются по календарным суткам именно в этой зоне, независимо
# от системного времени сервера.
MSK_TZ = timezone(timedelta(hours=3))

# Автоочистка записей старше N дней
MAX_RECORD_AGE_DAYS = 30

_lock = threading.Lock()

_RUN_WINDOW_S = 120


def _last_run_models(records: list[dict]) -> list[str]:
    """Модели последнего прогона этапа: записи одного прогона пишутся подряд (например,
    нога Claude этапа 01 — отдельной записью прямо перед записью ансамбля)."""
    if not records:
        return []
    last = records[-1]
    try:
        anchor = datetime.fromisoformat(str(last.get("timestamp")))
    except (TypeError, ValueError):
        return [m for m in [last.get("model", "")] if m]
    out: list[str] = []
    for rec in reversed(records):
        try:
            ts = datetime.fromisoformat(str(rec.get("timestamp")))
            if abs((anchor - ts).total_seconds()) > _RUN_WINDOW_S:
                break
        except (TypeError, ValueError):
            break
        model = rec.get("model", "")
        if model and model not in out:
            out.append(model)
    return out[::-1]


class UsageTracker:
    """Singleton-трекер потребления токенов."""

    def __init__(self):
        self._records: list[dict] = []
        self._session_reset_at: Optional[str] = None
        # project_id → timestamp очистки. Нужен, чтобы проект со сброшенным
        # usage продолжал приходить в projects-summary (с нулями), иначе
        # фронт не затирает старые цифры и в карточках этапов висит расход
        # ПРОШЛОГО прогона.
        self._cleared: dict[str, str] = {}
        self._load()

    # ── Persistence ──────────────────────────────────────────

    def _load(self):
        """Загрузить данные из файла."""
        if not USAGE_DATA_FILE.exists():
            self._records = []
            self._session_reset_at = datetime.now().isoformat()
            return
        try:
            with open(USAGE_DATA_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            self._records = data.get("records", [])
            self._session_reset_at = data.get(
                "session_reset_at", datetime.now().isoformat()
            )
            cleared = data.get("cleared_projects") or {}
            self._cleared = {
                str(k): str(v) for k, v in cleared.items()
            } if isinstance(cleared, dict) else {}
        except (json.JSONDecodeError, OSError):
            self._records = []
            self._session_reset_at = datetime.now().isoformat()
            self._cleared = {}

    def _save(self):
        """Сохранить данные в файл с автоочисткой старых записей."""
        # Очистка старых записей
        cutoff = (datetime.now() - timedelta(days=MAX_RECORD_AGE_DAYS)).isoformat()
        self._records = [r for r in self._records if r.get("timestamp", "") >= cutoff]

        _DATA_DIR.mkdir(parents=True, exist_ok=True)
        # Отметки очистки живут не дольше самих записей
        self._cleared = {
            pid: ts for pid, ts in (getattr(self, "_cleared", None) or {}).items()
            if ts >= cutoff
        }

        data = {
            "version": 1,
            "session_reset_at": self._session_reset_at,
            "records": self._records,
            "cleared_projects": self._cleared,
        }
        tmp = USAGE_DATA_FILE.with_suffix(".tmp")
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            tmp.replace(USAGE_DATA_FILE)
        except OSError:
            if tmp.exists():
                tmp.unlink(missing_ok=True)

    # ── Record ───────────────────────────────────────────────

    def clear_project_usage(self, project_id: str):
        """Удалить все записи проекта (при старте нового аудита)."""
        with _lock:
            self._records = [
                r for r in self._records
                if r.get("project_id") != project_id
            ]
            # Запомнить факт очистки: проект должен остаться в
            # projects-summary с нулями, пока не пойдут новые записи.
            if getattr(self, "_cleared", None) is None:
                self._cleared = {}
            self._cleared[project_id] = datetime.now().isoformat()
            self._save()

    def record_usage(self, record: UsageRecord):
        """Добавить запись о потреблении после Claude CLI вызова."""
        with _lock:
            self._records.append(record.model_dump())
            if getattr(self, "_cleared", None):
                self._cleared.pop(record.project_id, None)
            self._save()

    def enrich_from_jsonl(self, session_id: str, record_timestamp: str):
        """Legacy no-op. Токены теперь приходят напрямую из OpenRouter API.

        Метод сохранён для обратной совместимости (может вызываться из старого кода).
        """
        return

    def _find_jsonl(self, session_id: str) -> Optional[Path]:
        """Найти JSONL-файл сессии Claude по session_id."""
        if not CLAUDE_SESSIONS_DIR.exists():
            return None
        # Claude Code хранит JSONL в подпапках проекта
        for project_dir in CLAUDE_SESSIONS_DIR.iterdir():
            if not project_dir.is_dir():
                continue
            # Ищем файл с session_id в имени
            for f in project_dir.glob("*.jsonl"):
                if session_id in f.name:
                    return f
        return None

    # ── Counters ─────────────────────────────────────────────

    def get_counters(self) -> UsageCounters:
        """Вычислить текущие значения трёх счётчиков."""
        with _lock:
            records = list(self._records)
            session_reset = self._session_reset_at or datetime.now().isoformat()

        now = datetime.now()

        # 1. Сессионный (от последнего ручного сброса)
        session_recs = [r for r in records if r.get("timestamp", "") >= session_reset]
        s_input, s_output, s_cost, s_calls = self._sum_records(session_recs)

        # 2. 5-часовое скользящее окно
        cutoff_5h = (now - timedelta(hours=5)).isoformat()
        window_recs = [r for r in records if r.get("timestamp", "") >= cutoff_5h]
        w_input, w_output, w_cost, w_calls = self._sum_records(window_recs)
        w_total = w_input + w_output
        w_pct = min(100.0, round(w_total / WINDOW_5H_TOKEN_LIMIT * 100, 1)) if WINDOW_5H_TOKEN_LIMIT > 0 else 0
        w_remaining = max(0, WINDOW_5H_TOKEN_LIMIT - w_total)
        # Когда сбросится: timestamp самой старой записи в окне + 5ч
        w_resets = None
        if window_recs:
            oldest = min(r.get("timestamp", "") for r in window_recs)
            try:
                oldest_dt = datetime.fromisoformat(oldest)
                w_resets = (oldest_dt + timedelta(hours=5)).isoformat()
            except ValueError:
                pass

        # 3. Недельный (с момента сброса лимитов подписки — чт 03:00 MSK).
        # Записи хранят наивный local-ISO, поэтому момент сброса переводим
        # в МСК и снимаем tzinfo — сравнение строк остаётся корректным.
        week_start = _prev_weekly_reset(
            datetime.now(timezone.utc), WEEKLY_RESET_WEEKDAY, WEEKLY_RESET_HOUR_UTC
        ).astimezone(MSK_TZ).replace(tzinfo=None)
        weekly_recs = [r for r in records if r.get("timestamp", "") >= week_start.isoformat()]
        wk_input, wk_output, wk_cost, wk_calls = self._sum_records(weekly_recs)
        wk_total = wk_input + wk_output
        wk_pct = min(100.0, round(wk_total / WEEKLY_TOKEN_LIMIT * 100, 1)) if WEEKLY_TOKEN_LIMIT > 0 else 0
        wk_remaining = max(0, WEEKLY_TOKEN_LIMIT - wk_total)

        return UsageCounters(
            # Сессия
            session_cost_usd=s_cost,
            session_input_tokens=s_input,
            session_output_tokens=s_output,
            session_total_tokens=s_input + s_output,
            session_calls=s_calls,
            session_started_at=session_reset,
            # 5ч окно
            window_5h_cost_usd=w_cost,
            window_5h_input_tokens=w_input,
            window_5h_output_tokens=w_output,
            window_5h_total_tokens=w_total,
            window_5h_calls=w_calls,
            window_5h_limit_tokens=WINDOW_5H_TOKEN_LIMIT,
            window_5h_remaining_tokens=w_remaining,
            window_5h_percent_used=w_pct,
            window_5h_resets_at=w_resets,
            # Неделя
            weekly_cost_usd=wk_cost,
            weekly_input_tokens=wk_input,
            weekly_output_tokens=wk_output,
            weekly_total_tokens=wk_total,
            weekly_calls=wk_calls,
            weekly_limit_tokens=WEEKLY_TOKEN_LIMIT,
            weekly_remaining_tokens=wk_remaining,
            weekly_percent_used=wk_pct,
            weekly_started_at=week_start.isoformat(),
        )

    @staticmethod
    def _sum_records(records: list[dict]) -> tuple[int, int, float, int]:
        """Суммирование input/output/cost/calls из списка записей."""
        total_input = sum(r.get("input_tokens", 0) for r in records)
        total_output = sum(r.get("output_tokens", 0) for r in records)
        total_cost = sum(r.get("cost_usd", 0.0) for r in records)
        total_calls = sum(max(1, int(r.get("api_calls", 1) or 1)) for r in records)
        return total_input, total_output, total_cost, total_calls

    @staticmethod
    def _sum_notional(records: list[dict]) -> float:
        """Суммирование 'теоретической' стоимости CLI (сэкономлено по подписке)."""
        return sum(r.get("cost_usd_notional", 0.0) for r in records)

    @staticmethod
    def _normalize_stage_key(stage: str) -> str:
        """Привести raw usage stage к ключу stages_summary."""
        import re

        _batch_re = re.compile(r"(block_batch|tile_batch)_\d+")
        _norm_re = re.compile(r"norm_verify(_chunk_\d+|_retry_\d+)")
        _findings_critic_re = re.compile(r"findings_critic(_chunk\d+)?")
        _findings_corrector_re = re.compile(r"findings_corrector(_chunk\d+)?")
        _opt_critic_re = re.compile(r"optimization_critic(_retry_\d+)?")
        _opt_corrector_re = re.compile(r"optimization_corrector(_retry_\d+)?")
        _legacy_map = {
            "main_audit": "findings_merge",
            "main_audit_retry": "findings_merge",
            "tile_audit": "block_analysis",
            "triage": "text_analysis",
            "triage_retry": "text_analysis",
            "smart_merge": "findings_merge",
            "smart_merge_retry": "findings_merge",
        }
        _retry_re = re.compile(r"^(.+?)_retry(_\d+)?$")

        if _batch_re.match(stage):
            return "block_analysis"
        if _norm_re.match(stage):
            return "norm_verify"
        if _findings_critic_re.match(stage):
            return "findings_critic"
        if _findings_corrector_re.match(stage):
            return "findings_corrector"
        if _opt_critic_re.match(stage):
            return "optimization_critic"
        if _opt_corrector_re.match(stage):
            return "optimization_corrector"
        if stage in _legacy_map:
            return _legacy_map[stage]
        m = _retry_re.match(stage)
        if m:
            return _legacy_map.get(m.group(1), m.group(1))
        return stage

    @staticmethod
    def _dedup_for_duration(records: list[dict]) -> list[dict]:
        """
        Дедупликация записей по original stage для подсчёта duration.
        При retry одного batch (block_batch_019) записывается несколько records.
        Для duration оставляем только последнюю запись per original stage.
        """
        by_stage: dict[str, dict] = {}
        for r in records:
            orig_stage = r.get("stage", "?")
            existing = by_stage.get(orig_stage)
            if existing is None or r.get("timestamp", "") > existing.get("timestamp", ""):
                by_stage[orig_stage] = r
        return list(by_stage.values())

    @staticmethod
    def _get_pipeline_durations(project_id: str) -> dict[str, int]:
        """
        Прочитать pipeline_log.json и вернуть wall-clock duration (ms) по этапам.
        Ключи приведены к stage-именам usage (block_analysis, findings_merge и т.д.).
        """
        log_path = _usage_output_dir(project_id) / "pipeline_log.json"
        if not log_path.exists():
            return {}

        try:
            with open(log_path, encoding="utf-8") as f:
                log = json.load(f)
        except Exception:
            return {}

        # Маппинг ключей pipeline_log → ключи usage stages_summary
        _stage_map = {
            "crop_blocks": "crop_blocks",
            "text_analysis": "text_analysis",
            "block_analysis": "block_analysis",
            "findings_merge": "findings_merge",
            "norm_verify": "norm_verify",
            "norm_fix": "norm_fix",
            "optimization": "optimization",
            "excel": "excel",
        }

        result = {}
        stages = log.get("stages", {})
        for log_key, usage_key in _stage_map.items():
            stage_data = stages.get(log_key, {})
            started = stage_data.get("started_at")
            completed = stage_data.get("completed_at")
            if started and completed:
                try:
                    s = datetime.fromisoformat(started)
                    e = datetime.fromisoformat(completed)
                    dur_ms = int((e - s).total_seconds() * 1000)
                    if dur_ms > 0:
                        result[usage_key] = dur_ms
                except (ValueError, TypeError):
                    pass
        return result

    @staticmethod
    def _get_audit_started_at(project_id: str) -> str | None:
        """
        Вернуть timestamp начала текущего аудита из pipeline_log.json.
        Берём started_at первого этапа (crop_blocks или text_analysis).
        """
        log_path = _usage_output_dir(project_id) / "pipeline_log.json"
        if not log_path.exists():
            return None
        try:
            with open(log_path, encoding="utf-8") as f:
                log = json.load(f)
        except Exception:
            return None
        stages = log.get("stages", {})
        # Ищем started_at первого этапа по порядку. По флагу block→text блоки идут первыми.
        from backend.app.core import config as cfg
        if getattr(cfg, "PIPELINE_BLOCKS_BEFORE_TEXT_ENABLED", False):
            order = ("crop_blocks", "block_analysis", "text_analysis", "findings_merge")
        else:
            order = ("crop_blocks", "text_analysis", "block_analysis", "findings_merge")
        for key in order:
            started = (stages.get(key) or {}).get("started_at")
            if started:
                return started
        return None

    # ── Session Reset ────────────────────────────────────────

    def reset_session(self):
        """Сброс сессионного счётчика."""
        with _lock:
            self._session_reset_at = datetime.now().isoformat()
            self._save()

    def clear_all(self):
        """Полная очистка всех записей usage."""
        with _lock:
            now = datetime.now().isoformat()
            # Помечаем очищенными, чтобы карточки этапов обнулились у всех,
            # а не остались висеть со старыми цифрами (см. clear_project_usage).
            if getattr(self, "_cleared", None) is None:
                self._cleared = {}
            for r in self._records:
                pid = r.get("project_id")
                if pid:
                    self._cleared[pid] = now
            self._records = []
            self._session_reset_at = now
            self._save()

    # ── History ──────────────────────────────────────────────

    def get_recent(self, limit: int = 50) -> list[dict]:
        """Последние N записей."""
        with _lock:
            return list(reversed(self._records[-limit:]))

    # ── Per-project aggregation ─────────────────────────────

    def get_project_usage(self, project_id: str) -> dict:
        """Агрегация usage по проекту: total + по этапам (stages_summary).
        Учитывает только записи текущего прогона (по started_at из pipeline_log)."""
        audit_started = self._get_audit_started_at(project_id)
        with _lock:
            project_recs = [r for r in self._records if r.get("project_id") == project_id]
        # Фильтр: только записи текущего прогона аудита
        if audit_started and project_recs:
            project_recs = [r for r in project_recs if r.get("timestamp", "") >= audit_started]
        if not project_recs:
            return {
                "project_id": project_id,
                "total_input_tokens": 0,
                "total_output_tokens": 0,
                "total_tokens": 0,
                "total_cost_usd": 0.0,
                "paid_cost_usd": 0.0,
                "free_cost_usd": 0.0,
                "total_calls": 0,
                "stages_summary": {},
            }

        t_in, t_out, t_cost, t_calls = self._sum_records(project_recs)

        stages: dict[str, list[dict]] = defaultdict(list)
        for r in project_recs:
            stages[self._normalize_stage_key(r.get("stage", "unknown"))].append(r)

        # Чистое время из pipeline_log (wall-clock: completed_at - started_at)
        pipeline_durations = self._get_pipeline_durations(project_id)

        stages_summary = {}
        for stage, recs in stages.items():
            s_in, s_out, s_cost, s_calls = self._sum_records(recs)
            s_notional = self._sum_notional(recs)
            # Приоритет: pipeline_log (wall-clock) > дедуплицированный duration_ms
            if stage in pipeline_durations:
                s_duration = pipeline_durations[stage]
            else:
                deduped = self._dedup_for_duration(recs)
                non_retry = [r for r in deduped if not r.get("is_retry", False)]
                dur_recs = non_retry if non_retry else deduped
                s_duration = sum(r.get("duration_ms", 0) for r in dur_recs)
            # Определить модель этапа: последняя (не retry) запись
            stage_model = ""
            non_retry_recs = [r for r in recs if not r.get("is_retry", False)]
            model_recs = non_retry_recs if non_retry_recs else recs
            if model_recs:
                stage_model = model_recs[-1].get("model", "")
            stages_summary[stage] = {
                "models": _last_run_models(model_recs),
                "input_tokens": s_in,
                "output_tokens": s_out,
                "total_tokens": s_in + s_out,
                "cost_usd": round(s_cost, 4),
                "paid_cost_usd": round(s_cost, 4),
                "free_cost_usd": round(s_notional, 4),
                "notional_cost_usd": round(s_notional, 4),
                "calls": s_calls,
                "duration_ms": s_duration,
                "model": stage_model,
            }

        # "Сэкономлено" — теоретическая стоимость CLI-вызовов (по подписке = $0)
        notional = self._sum_notional(project_recs)

        return {
            "project_id": project_id,
            "total_input_tokens": t_in,
            "total_output_tokens": t_out,
            "total_tokens": t_in + t_out,
            "total_cost_usd": round(t_cost, 4),
            "paid_cost_usd": round(t_cost, 4),
            "free_cost_usd": round(notional, 4),
            "notional_cost_usd": round(notional, 4),
            "total_calls": t_calls,
            "stages_summary": stages_summary,
        }

    @staticmethod
    def _empty_usage_entry() -> dict:
        """Нулевая сводка — проект есть, расхода текущего прогона нет."""
        return {
            "total_input_tokens": 0,
            "total_output_tokens": 0,
            "total_tokens": 0,
            "total_cost_usd": 0.0,
            "paid_cost_usd": 0.0,
            "free_cost_usd": 0.0,
            "notional_cost_usd": 0.0,
            "total_calls": 0,
            "stages_summary": {},
        }

    def get_all_projects_usage(self) -> dict:
        """Краткая сводка usage по всем проектам (с duration по этапам)."""
        from backend.app.services.storage.projects_v2_adapter import document_lookup_snapshot

        with document_lookup_snapshot():
            return self._aggregate_projects_usage()

    def _aggregate_projects_usage(self) -> dict:
        with _lock:
            records = list(self._records)
            cleared = dict(getattr(self, "_cleared", None) or {})

        projects: dict[str, list[dict]] = defaultdict(list)
        for r in records:
            pid = r.get("project_id")
            if pid:
                projects[pid].append(r)

        result = {}
        # Проекты со сброшенным usage (свежий аудит только стартовал) должны
        # остаться в ответе с нулями: иначе фронт не получает ключ и оставляет
        # в карточках этапов расход прошлого прогона.
        for pid in cleared:
            if pid not in projects:
                result[pid] = self._empty_usage_entry()

        for pid, recs in projects.items():
            # Фильтр: только записи текущего прогона аудита
            audit_started = self._get_audit_started_at(pid)
            if audit_started:
                recs = [r for r in recs if r.get("timestamp", "") >= audit_started]
            if not recs:
                # Все записи — от прошлого прогона: отдаём нули, а не пропуск.
                result[pid] = self._empty_usage_entry()
                continue
            t_in, t_out, t_cost, t_calls = self._sum_records(recs)
            notional = self._sum_notional(recs)

            # stages_summary с duration
            stages: dict[str, list[dict]] = defaultdict(list)
            for r in recs:
                stages[self._normalize_stage_key(r.get("stage", "unknown"))].append(r)

            # Чистое время из pipeline_log
            pipeline_durations = self._get_pipeline_durations(pid)

            stages_summary = {}
            for stage, srecs in stages.items():
                if stage in pipeline_durations:
                    s_dur = pipeline_durations[stage]
                else:
                    deduped = self._dedup_for_duration(srecs)
                    non_retry = [r for r in deduped if not r.get("is_retry", False)]
                    dur_recs = non_retry if non_retry else deduped
                    s_dur = sum(r.get("duration_ms", 0) for r in dur_recs)
                s_in, s_out, s_cost, s_calls = self._sum_records(srecs)
                s_notional = self._sum_notional(srecs)
                # Модель этапа: последняя non-retry запись (как в get_project_usage)
                stage_model = ""
                non_retry_recs = [r for r in srecs if not r.get("is_retry", False)]
                model_recs = non_retry_recs if non_retry_recs else srecs
                if model_recs:
                    stage_model = model_recs[-1].get("model", "")
                stages_summary[stage] = {
                    "models": _last_run_models(model_recs),
                    "input_tokens": s_in,
                    "output_tokens": s_out,
                    "total_tokens": s_in + s_out,
                    "cost_usd": round(s_cost, 4),
                    "paid_cost_usd": round(s_cost, 4),
                    "free_cost_usd": round(s_notional, 4),
                    "notional_cost_usd": round(s_notional, 4),
                    "calls": s_calls,
                    "duration_ms": s_dur,
                    "model": stage_model,
                }

            result[pid] = {
                "total_input_tokens": t_in,
                "total_output_tokens": t_out,
                "total_tokens": t_in + t_out,
                "total_cost_usd": round(t_cost, 4),
                "paid_cost_usd": round(t_cost, 4),
                "free_cost_usd": round(notional, 4),
                "notional_cost_usd": round(notional, 4),
                "total_calls": t_calls,
                "stages_summary": stages_summary,
            }
        return result


# ══════════════════════════════════════════════════════════════
# GlobalUsageScanner — парсинг ВСЕХ JSONL из ~/.claude/projects/
# ══════════════════════════════════════════════════════════════

def _classify_model(model_id: str) -> str:
    """Определить семейство модели по ID."""
    m = model_id.lower()
    if "sonnet" in m:
        return "sonnet"
    if "opus" in m:
        return "opus"
    if "haiku" in m:
        return "haiku"
    return "other"


def _next_weekly_reset(now: datetime, reset_weekday: int, reset_hour: int) -> datetime:
    """Следующий еженедельный сброс.

    reset_weekday: 0=пн, 1=вт, ..., 3=чт, 6=вс
    reset_hour: час UTC (для MSK 17:00 = UTC 14:00)
    """
    days_ahead = (reset_weekday - now.weekday()) % 7
    reset = now.replace(hour=reset_hour, minute=0, second=0, microsecond=0)
    reset += timedelta(days=days_ahead)
    if reset <= now:
        reset += timedelta(weeks=1)
    return reset


def _prev_weekly_reset(now: datetime, reset_weekday: int, reset_hour: int) -> datetime:
    """Предыдущий еженедельный сброс (начало текущего недельного окна)."""
    nxt = _next_weekly_reset(now, reset_weekday, reset_hour)
    return nxt - timedelta(weeks=1)


def _format_duration(seconds: int) -> str:
    """Форматировать секунды в читаемую строку: '4 ч 31 мин'."""
    if seconds <= 0:
        return "сейчас"
    hours = seconds // 3600
    minutes = (seconds % 3600) // 60
    parts = []
    if hours > 0:
        parts.append(f"{hours} ч")
    if minutes > 0:
        parts.append(f"{minutes} мин")
    return " ".join(parts) if parts else "< 1 мин"


class GlobalUsageScanner:
    """Парсит JSONL файлы Claude Code для глобальной статистики.

    Кэширует результат на CACHE_TTL секунд для производительности.
    Фильтрует файлы по mtime для минимизации I/O.
    """

    CACHE_TTL = 30  # секунд между полными сканированиями

    def __init__(self):
        self._cache: Optional[GlobalUsageCounters] = None
        self._cache_at: float = 0
        self._lock = threading.Lock()
        # Настройки сброса (по умолчанию чт 00:00 UTC = чт 03:00 MSK)
        # Можно менять через set_weekly_reset()
        self.weekly_reset_weekday = WEEKLY_RESET_WEEKDAY
        self.weekly_reset_hour_utc = WEEKLY_RESET_HOUR_UTC
        # Лимиты (output_tokens как основная метрика)
        self.session_5h_limit = WINDOW_5H_TOKEN_LIMIT
        self.weekly_all_limit = WEEKLY_TOKEN_LIMIT
        # Пользовательские смещения для отображаемых счётчиков
        # (вычитаются из значений, полученных из JSONL)
        self._offsets: dict[str, int] = {
            "session_5h": 0,
            "weekly_all": 0,
            "weekly_sonnet": 0,
        }
        self._load_offsets()

    # ── Offsets persistence ─────────────────────────────────

    def _load_offsets(self):
        if not USAGE_OFFSETS_FILE.exists():
            return
        try:
            with open(USAGE_OFFSETS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            for k in self._offsets.keys():
                v = data.get(k, 0)
                if isinstance(v, (int, float)):
                    self._offsets[k] = max(0, int(v))
        except (json.JSONDecodeError, OSError):
            pass

    def _save_offsets(self):
        _DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = USAGE_OFFSETS_FILE.with_suffix(".tmp")
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self._offsets, f, ensure_ascii=False, indent=2)
            tmp.replace(USAGE_OFFSETS_FILE)
        except OSError:
            if tmp.exists():
                tmp.unlink(missing_ok=True)

    def clear_offsets(self):
        """Сбросить пользовательские смещения (показать «как есть»)."""
        with self._lock:
            for k in self._offsets.keys():
                self._offsets[k] = 0
            self._save_offsets()
        self.invalidate_cache()

    def clear_displayed_counters(self):
        """Установить смещения = текущим измеренным значениям, чтобы дисплей показал 0."""
        # Считаем «сырые» значения (без offsets), чтобы зафиксировать их в смещении
        raw = self._scan_raw()
        sonnet_raw = (raw.weekly_by_model.get("sonnet") or {}).get("total_tokens", 0)
        with self._lock:
            self._offsets["session_5h"] = int(raw.session_5h_total_tokens)
            self._offsets["weekly_all"] = int(raw.weekly_all_total_tokens)
            self._offsets["weekly_sonnet"] = int(sonnet_raw)
            self._save_offsets()
        self.invalidate_cache()

    def set_displayed_percent(self, scope: str, percent: float):
        """Подкрутить смещение так, чтобы для scope отображался указанный процент.

        scope: 'session_5h' | 'weekly_all' | 'weekly_sonnet'
        percent: 0..100
        """
        if scope not in self._offsets:
            raise ValueError(f"Unknown scope: {scope}")
        try:
            pct = float(percent)
        except (TypeError, ValueError):
            raise ValueError("percent must be a number")
        pct = max(0.0, min(100.0, pct))

        if scope in ("session_5h", "weekly_all", "weekly_sonnet"):
            limit = (self.session_5h_limit if scope == "session_5h"
                     else self.weekly_all_limit)
        else:
            limit = self.weekly_all_limit

        raw = self._scan_raw()
        if scope == "session_5h":
            measured = int(raw.session_5h_total_tokens)
        elif scope == "weekly_all":
            measured = int(raw.weekly_all_total_tokens)
        else:
            measured = int((raw.weekly_by_model.get("sonnet") or {}).get("total_tokens", 0))

        target_total = int(limit * pct / 100.0)
        new_offset = max(0, measured - target_total)
        with self._lock:
            self._offsets[scope] = new_offset
            self._save_offsets()
        self.invalidate_cache()
        return {"scope": scope, "offset_tokens": new_offset, "applied_percent": pct}

    def get_counters(self) -> GlobalUsageCounters:
        """Получить глобальные счётчики (с кэшированием) с применением offsets."""
        now = time.time()
        if self._cache and (now - self._cache_at) < self.CACHE_TTL:
            return self._cache

        with self._lock:
            # Double-check после получения блокировки
            if self._cache and (time.time() - self._cache_at) < self.CACHE_TTL:
                return self._cache
            raw = self._scan()
            result = self._apply_offsets(raw)
            self._cache = result
            self._cache_at = time.time()
            return result

    def _scan_raw(self) -> GlobalUsageCounters:
        """Сырое сканирование без offsets — для расчёта новых смещений."""
        return self._scan()

    def _apply_offsets(self, raw: GlobalUsageCounters) -> GlobalUsageCounters:
        """Применить пользовательские offsets к сырым значениям из JSONL."""
        off_s = max(0, int(self._offsets.get("session_5h", 0) or 0))
        off_w = max(0, int(self._offsets.get("weekly_all", 0) or 0))
        off_sonnet = max(0, int(self._offsets.get("weekly_sonnet", 0) or 0))

        # Если все offsets нулевые — отдаём как есть
        if off_s == 0 and off_w == 0 and off_sonnet == 0:
            return raw

        data = raw.model_dump()

        # session_5h: уменьшаем total на offset, percent пересчитываем; остальные поля не трогаем
        if off_s > 0:
            adj_total = max(0, data["session_5h_total_tokens"] - off_s)
            data["session_5h_total_tokens"] = adj_total
            limit = data.get("session_5h_limit") or 0
            data["session_5h_percent"] = (
                min(100.0, round(adj_total / limit * 100, 1)) if limit > 0 else 0
            )

        if off_w > 0:
            adj_total = max(0, data["weekly_all_total_tokens"] - off_w)
            data["weekly_all_total_tokens"] = adj_total
            limit = data.get("weekly_all_limit") or 0
            data["weekly_all_percent"] = (
                min(100.0, round(adj_total / limit * 100, 1)) if limit > 0 else 0
            )

        # Sonnet — отдельный offset на семейство sonnet внутри weekly_by_model
        wbm = dict(data.get("weekly_by_model") or {})
        if off_sonnet > 0 and "sonnet" in wbm:
            entry = dict(wbm["sonnet"])
            adj_total = max(0, int(entry.get("total_tokens", 0)) - off_sonnet)
            entry["total_tokens"] = adj_total
            limit = data.get("weekly_all_limit") or 0
            entry["percent"] = (
                min(100.0, round(adj_total / limit * 100, 1)) if limit > 0 else 0
            )
            wbm["sonnet"] = entry
            data["weekly_by_model"] = wbm

        return GlobalUsageCounters(**data)

    def invalidate_cache(self):
        """Сбросить кэш (для принудительного пересканирования)."""
        self._cache = None
        self._cache_at = 0

    def set_weekly_reset(self, weekday: int, hour_utc: int):
        """Изменить день/время еженедельного сброса."""
        self.weekly_reset_weekday = weekday
        self.weekly_reset_hour_utc = hour_utc
        self.invalidate_cache()

    def set_limits(self, session_5h: int = 0, weekly_all: int = 0):
        """Обновить лимиты."""
        if session_5h > 0:
            self.session_5h_limit = session_5h
        if weekly_all > 0:
            self.weekly_all_limit = weekly_all
        self.invalidate_cache()

    def _scan(self) -> GlobalUsageCounters:
        """Полное сканирование JSONL файлов."""
        t0 = time.time()
        now_utc = datetime.now(timezone.utc)
        now_local = datetime.now()

        # Временные границы
        cutoff_5h = now_utc - timedelta(hours=5)
        weekly_start = _prev_weekly_reset(
            now_utc, self.weekly_reset_weekday, self.weekly_reset_hour_utc
        )
        weekly_next = _next_weekly_reset(
            now_utc, self.weekly_reset_weekday, self.weekly_reset_hour_utc
        )

        # Для фильтрации файлов по mtime — берём самую раннюю границу (weekly)
        oldest_needed = weekly_start.timestamp()

        # Собираем JSONL файлы
        jsonl_files = self._find_jsonl_files(oldest_needed)

        # Аккумуляторы
        # 5h window
        s5h_out = s5h_in = s5h_cache_r = s5h_cache_c = s5h_msgs = 0
        s5h_oldest_ts = None

        # Weekly — all models
        wk_out = wk_in = wk_msgs = 0

        # Weekly — per model family
        wk_model: dict[str, dict] = defaultdict(
            lambda: {"output_tokens": 0, "input_tokens": 0, "cache_read_tokens": 0,
                     "cache_create_tokens": 0, "total_tokens": 0, "messages": 0}
        )

        total_files = len(jsonl_files)
        total_messages = 0

        for fpath in jsonl_files:
            try:
                with open(fpath, "r", encoding="utf-8", errors="replace") as f:
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            obj = json.loads(line)
                        except json.JSONDecodeError:
                            continue

                        # Только assistant-сообщения с usage
                        if obj.get("type") != "assistant":
                            continue
                        msg = obj.get("message", {})
                        if not isinstance(msg, dict):
                            continue
                        usage = msg.get("usage")
                        if not usage:
                            continue

                        # Таймстемп
                        ts_str = obj.get("timestamp", "")
                        if not ts_str:
                            continue
                        try:
                            ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                            if ts.tzinfo is None:
                                ts = ts.replace(tzinfo=timezone.utc)
                        except (ValueError, TypeError):
                            continue

                        # Извлекаем токены
                        out_tok = usage.get("output_tokens", 0) or 0
                        in_tok = usage.get("input_tokens", 0) or 0
                        cache_r = usage.get("cache_read_input_tokens", 0) or 0
                        cache_c = usage.get("cache_creation_input_tokens", 0) or 0
                        model_id = msg.get("model", "unknown")
                        family = _classify_model(model_id)

                        total_messages += 1

                        # Weekly (все что после weekly_start)
                        if ts >= weekly_start:
                            wk_out += out_tok
                            wk_in += in_tok
                            wk_msgs += 1
                            md = wk_model[family]
                            md["output_tokens"] += out_tok
                            md["input_tokens"] += in_tok
                            md["cache_read_tokens"] += cache_r
                            md["cache_create_tokens"] += cache_c
                            md["total_tokens"] += out_tok + in_tok
                            md["messages"] += 1

                        # 5h window
                        if ts >= cutoff_5h:
                            s5h_out += out_tok
                            s5h_in += in_tok
                            s5h_cache_r += cache_r
                            s5h_cache_c += cache_c
                            s5h_msgs += 1
                            if s5h_oldest_ts is None or ts < s5h_oldest_ts:
                                s5h_oldest_ts = ts

            except OSError:
                continue

        # Расчёт процентов
        s5h_total = s5h_out + s5h_in
        s5h_pct = min(100.0, round(s5h_total / self.session_5h_limit * 100, 1)) if self.session_5h_limit > 0 else 0

        wk_all_total = wk_out + wk_in
        wk_all_pct = min(100.0, round(wk_all_total / self.weekly_all_limit * 100, 1)) if self.weekly_all_limit > 0 else 0

        # Таймер сброса 5h окна
        if s5h_oldest_ts:
            resets_at = s5h_oldest_ts + timedelta(hours=5)
            resets_in = max(0, int((resets_at - now_utc).total_seconds()))
        else:
            resets_in = 0
        resets_in_text = _format_duration(resets_in)

        # Таймер сброса недельного
        weekly_resets_in = max(0, int((weekly_next - now_utc).total_seconds()))
        # Форматирование: "четверг в 20:00"
        days_ru = ["понедельник", "вторник", "среда", "четверг", "пятница", "суббота", "воскресенье"]
        # Конвертируем UTC час в локальное время для отображения
        weekly_next_local = weekly_next.astimezone(tz=None)
        weekly_resets_text = f"{days_ru[weekly_next_local.weekday()]} в {weekly_next_local.strftime('%H:%M')}"

        # Per-model weekly dict
        wk_model_out = {}
        for fam, data in wk_model.items():
            pct = min(100.0, round(data["total_tokens"] / self.weekly_all_limit * 100, 1)) if self.weekly_all_limit > 0 else 0
            wk_model_out[fam] = {**data, "percent": pct}

        elapsed_ms = int((time.time() - t0) * 1000)

        return GlobalUsageCounters(
            session_5h_output_tokens=s5h_out,
            session_5h_input_tokens=s5h_in,
            session_5h_cache_read_tokens=s5h_cache_r,
            session_5h_cache_create_tokens=s5h_cache_c,
            session_5h_total_tokens=s5h_total,
            session_5h_messages=s5h_msgs,
            session_5h_percent=s5h_pct,
            session_5h_limit=self.session_5h_limit,
            session_5h_resets_in_sec=resets_in,
            session_5h_resets_in_text=resets_in_text,
            weekly_all_output_tokens=wk_out,
            weekly_all_input_tokens=wk_in,
            weekly_all_total_tokens=wk_all_total,
            weekly_all_messages=wk_msgs,
            weekly_all_percent=wk_all_pct,
            weekly_all_limit=self.weekly_all_limit,
            weekly_resets_at=weekly_resets_text,
            weekly_resets_in_sec=weekly_resets_in,
            weekly_by_model=wk_model_out,
            scanned_files=total_files,
            scanned_messages=total_messages,
            scan_duration_ms=elapsed_ms,
            last_scan_at=now_local.isoformat(),
            covers_all_usage=False,
        )

    def _find_jsonl_files(self, oldest_mtime: float) -> list[Path]:
        """Найти все JSONL файлы новее указанного mtime."""
        result = []
        if not CLAUDE_SESSIONS_DIR.exists():
            return result

        for project_dir in CLAUDE_SESSIONS_DIR.iterdir():
            if not project_dir.is_dir():
                continue
            # Основные JSONL (сессии)
            for f in project_dir.glob("*.jsonl"):
                try:
                    if os.path.getmtime(f) >= oldest_mtime:
                        result.append(f)
                except OSError:
                    continue
            # Subagent JSONL
            subagents = project_dir / "subagents" if False else None
            # Пока пропускаем subagents — они дублируют данные основной сессии
        return result


    # ── Rate Limit Check ──────────────────────────────────────

    def check_rate_limit(self, threshold_pct: float = 90.0) -> dict:
        """
        Проверить, можно ли запускать новую Claude CLI сессию.

        Args:
            threshold_pct: порог в процентах (по умолчанию 90%)

        Returns:
            {
                "can_proceed": bool,
                "reason": str,
                "wait_seconds": int,     # сколько ждать до сброса
                "usage_pct": float,      # текущий % использования
                "resets_in_text": str,   # "2 ч 15 мин"
            }
        """
        counters = self.get_counters()

        pct = counters.session_5h_percent
        wait_sec = counters.session_5h_resets_in_sec

        if pct >= 100.0:
            return {
                "can_proceed": False,
                "reason": f"5ч лимит исчерпан ({pct:.0f}%)",
                "wait_seconds": wait_sec,
                "usage_pct": pct,
                "resets_in_text": counters.session_5h_resets_in_text,
            }

        if pct >= threshold_pct:
            return {
                "can_proceed": False,
                "reason": f"5ч лимит близок к исчерпанию ({pct:.0f}%)",
                "wait_seconds": wait_sec,
                "usage_pct": pct,
                "resets_in_text": counters.session_5h_resets_in_text,
            }

        return {
            "can_proceed": True,
            "reason": f"OK ({pct:.0f}% использовано)",
            "wait_seconds": 0,
            "usage_pct": pct,
            "resets_in_text": "",
        }


# ══════════════════════════════════════════════════════════════
# PaidCostTracker — счётчик расходов на платные API (OpenRouter)
# ══════════════════════════════════════════════════════════════

PAID_COST_FILE = _DATA_DIR / "paid_cost.json"
# Snapshot production-пути на момент импорта модуля. Используется гардом в
# record_paid(), чтобы под pytest не писать в боевой paid_cost.json через
# глобальный paid_cost_tracker. Тесты, которые monkeypatch'ат PAID_COST_FILE
# на tmp_path, под гард не попадают — путь у них другой.
_PRODUCTION_PAID_COST_FILE = PAID_COST_FILE
_MONTH_KEY_RE = re.compile(r"^\d{4}-(?:0[1-9]|1[0-2])$")


class PaidCostTracker:
    """Трекер реальных расходов на платные нейросети (Gemini, GPT и др.).

    Хранит:
    - total_lifetime_usd — никогда не обнуляется
    - display_usd — обнуляется пользователем через UI
    - daily_breakdown[YYYY-MM-DD] = {total, by_model, by_project, by_stage, n_calls}
    - monthly_calibrations[YYYY-MM] — поправка к tracked-сумме конкретного
      календарного месяца. Она не переносится на следующий месяц.
    """

    def __init__(self):
        self._data = {
            "total_lifetime_usd": 0.0,
            "display_usd": 0.0,
            "reset_history": [],
            "daily_breakdown": {},
            "monthly_calibrations": {},
            "monthly_calibration_history": [],
            "monthly_limit_overrides_usd": {},
        }
        self._lock = threading.Lock()
        self._load()

    def _load(self):
        try:
            if PAID_COST_FILE.exists():
                with open(PAID_COST_FILE, "r", encoding="utf-8") as f:
                    loaded = json.load(f)
                if isinstance(loaded, dict):
                    self._data = loaded
        except (json.JSONDecodeError, OSError):
            pass
        if not isinstance(self._data.get("daily_breakdown"), dict):
            self._data["daily_breakdown"] = {}
        if not isinstance(self._data.get("monthly_calibrations"), dict):
            self._data["monthly_calibrations"] = {}
        if not isinstance(self._data.get("monthly_calibration_history"), list):
            self._data["monthly_calibration_history"] = []
        if not isinstance(self._data.get("monthly_limit_overrides_usd"), dict):
            self._data["monthly_limit_overrides_usd"] = {}

    @staticmethod
    def _effective_now(now: datetime | date | None = None) -> datetime:
        """Нормализовать clock для production и детерминированных тестов."""
        if now is None:
            return datetime.now()
        if isinstance(now, datetime):
            return now
        if isinstance(now, date):
            return datetime.combine(now, datetime.min.time())
        raise ValueError("now must be a datetime or date")

    @classmethod
    def _resolve_month_key(
        cls,
        month: str | None = None,
        *,
        now: datetime | date | None = None,
    ) -> tuple[str, datetime]:
        effective_now = cls._effective_now(now)
        current_month = effective_now.strftime("%Y-%m")
        if month is None:
            return current_month, effective_now
        if not isinstance(month, str) or not _MONTH_KEY_RE.fullmatch(month):
            raise ValueError("month must have YYYY-MM format")
        # Не позволяем заранее занести overlay в будущий месяц: иначе он
        # незаметно станет стартовым расходом после rollover.
        if month > current_month:
            raise ValueError("month must not be in the future")
        return month, effective_now

    @staticmethod
    def _finite_float(value, default: float | None = 0.0) -> float | None:
        try:
            result = float(value)
        except (TypeError, ValueError):
            return default
        return result if math.isfinite(result) else default

    def _monthly_tracked_usd(self, month_key: str) -> float:
        """Сумма daily_breakdown только за указанный календарный месяц."""
        total = 0.0
        breakdown = self._data.get("daily_breakdown", {})
        if not isinstance(breakdown, dict):
            return total
        for day_key, entry in breakdown.items():
            if (
                not isinstance(day_key, str)
                or len(day_key) != 10
                or not day_key.startswith(f"{month_key}-")
                or not isinstance(entry, dict)
            ):
                continue
            # Отсекаем похожие, но не календарные ключи (например 2026-02-31).
            try:
                datetime.strptime(day_key, "%Y-%m-%d")
            except ValueError:
                continue
            value = self._finite_float(entry.get("total"), default=None)
            if value is not None:
                total += value
        return round(total, 6)

    def _monthly_payload(self, month_key: str) -> dict:
        tracked = self._monthly_tracked_usd(month_key)
        calibrations = self._data.get("monthly_calibrations", {})
        calibration = calibrations.get(month_key) if isinstance(calibrations, dict) else None
        if not isinstance(calibration, dict):
            calibration = {}

        adjustment = self._finite_float(
            calibration.get("adjustment_usd"), default=0.0,
        ) or 0.0
        spent = round(tracked + adjustment, 6)
        configured_limit = (
            self._finite_float(PAID_API_MONTHLY_LIMIT_USD, default=0.0) or 0.0
        )
        overrides = self._data.get("monthly_limit_overrides_usd", {})
        override_limit = (
            self._finite_float(overrides.get(month_key), default=None)
            if isinstance(overrides, dict) and month_key in overrides
            else None
        )
        limit_is_override = override_limit is not None and override_limit >= 0
        limit = override_limit if limit_is_override else configured_limit
        limit = max(0.0, limit)
        remaining = max(0.0, limit - spent)
        over_limit = max(0.0, spent - limit)
        percent = round(spent / limit * 100, 1) if limit > 0 else 0.0

        calibrated_to = self._finite_float(
            calibration.get("calibrated_to_usd", calibration.get("actual_spent_usd")),
            default=None,
        )
        calibrated_at = calibration.get("calibrated_at")
        if not isinstance(calibrated_at, str) or not calibrated_at:
            calibrated_at = None

        return {
            "month_key": month_key,
            "monthly_spent_usd": spent,
            "monthly_tracked_usd": tracked,
            "monthly_adjustment_usd": round(adjustment, 6),
            "monthly_limit_usd": round(limit, 6),
            "monthly_limit_is_override": limit_is_override,
            "monthly_remaining_usd": round(remaining, 6),
            # Намеренно НЕ clamp'им: dashboard должен честно показывать >100%.
            "monthly_percent": percent,
            "monthly_over_limit_usd": round(over_limit, 6),
            "monthly_calibrated_to_usd": (
                round(calibrated_to, 6) if calibrated_to is not None else None
            ),
            "monthly_calibrated_at": calibrated_at,
        }

    def _get_payload_for_month(self, month_key: str) -> dict:
        return {
            # Legacy-поля остаются неизменными для старых клиентов.
            "display_usd": round(self._data.get("display_usd", 0.0), 4),
            "total_lifetime_usd": round(self._data.get("total_lifetime_usd", 0.0), 4),
            **self._monthly_payload(month_key),
        }

    def _save(self):
        try:
            PAID_COST_FILE.parent.mkdir(parents=True, exist_ok=True)
            tmp = PAID_COST_FILE.with_suffix(".json.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self._data, f, indent=2, ensure_ascii=False)
            tmp.replace(PAID_COST_FILE)
        except OSError:
            pass

    def add(
        self,
        cost_usd: float,
        *,
        model: str = "",
        project_id: str = "",
        stage: str = "",
        now: datetime | date | None = None,
    ):
        """Добавить расход с разбивкой по дню/модели/проекту/этапу."""
        cost_usd = self._finite_float(cost_usd, default=None)
        if cost_usd is None or cost_usd <= 0:
            return
        day = self._effective_now(now).date().isoformat()
        with self._lock:
            # Перечитываем файл, чтобы не затереть инкременты, сделанные другим
            # процессом (subprocess-скрипты, второй инстанс backend и т.п.).
            self._load()
            self._data["total_lifetime_usd"] = round(
                self._data.get("total_lifetime_usd", 0.0) + cost_usd, 6,
            )
            self._data["display_usd"] = round(
                self._data.get("display_usd", 0.0) + cost_usd, 6,
            )
            breakdown = self._data.setdefault("daily_breakdown", {})
            day_entry = breakdown.setdefault(day, {
                "total": 0.0,
                "n_calls": 0,
                "by_model": {},
                "by_project": {},
                "by_stage": {},
            })
            day_entry["total"] = round(day_entry.get("total", 0.0) + cost_usd, 6)
            day_entry["n_calls"] = int(day_entry.get("n_calls", 0)) + 1
            for bucket_key, bucket_field in (
                (model or "unknown", "by_model"),
                (project_id or "unknown", "by_project"),
                (stage or "unknown", "by_stage"),
            ):
                bucket = day_entry.setdefault(bucket_field, {})
                bucket[bucket_key] = round(bucket.get(bucket_key, 0.0) + cost_usd, 6)
            self._save()

    def get(self, *, now: datetime | date | None = None) -> dict:
        """Текущие значения счётчиков (без daily_breakdown — для лёгкого polling).

        Перечитываем файл, чтобы видеть инкременты от subprocess'ов
        (skripты simulate_*, ad-hoc запуски pipeline и т.п.).
        """
        month_key, _ = self._resolve_month_key(now=now)
        with self._lock:
            self._load()
            return self._get_payload_for_month(month_key)

    def calibrate_month(
        self,
        actual_spent_usd: float,
        *,
        month: str | None = None,
        now: datetime | date | None = None,
    ) -> dict:
        """Сверить tracked-сумму календарного месяца с фактическим расходом.

        Сохраняется не замена daily_breakdown, а помесячный adjustment. Поэтому
        сразу после сверки ``monthly_spent_usd == actual_spent_usd``, каждый
        последующий add() увеличивает итог, а следующий месяц начинает с нуля.
        """
        if isinstance(actual_spent_usd, bool):
            raise ValueError("amount_usd must be a finite non-negative number")
        actual = self._finite_float(actual_spent_usd, default=None)
        if actual is None or actual < 0:
            raise ValueError("amount_usd must be a finite non-negative number")
        actual = round(actual, 6)
        month_key, effective_now = self._resolve_month_key(month, now=now)

        with self._lock:
            self._load()
            tracked = self._monthly_tracked_usd(month_key)
            calibrated_at = effective_now.isoformat(timespec="seconds")
            record = {
                "tracked_usd_at_calibration": tracked,
                "calibrated_to_usd": actual,
                "adjustment_usd": round(actual - tracked, 6),
                "calibrated_at": calibrated_at,
            }
            calibrations = self._data.setdefault("monthly_calibrations", {})
            calibrations[month_key] = record

            # Append-only audit внутри агрегатного файла: повторная калибровка
            # не стирает сведения о предыдущей сверке.
            history = self._data.setdefault("monthly_calibration_history", [])
            history.append({"month_key": month_key, **record})
            self._save()
            return self._get_payload_for_month(month_key)

    def get_daily(self, days: int = 30) -> dict:
        """Daily breakdown за последние N дней + total.

        Перечитываем файл по тем же причинам, что и в get() — иначе backend
        in-memory state расходится с инкрементами из subprocess'ов.
        """
        from datetime import timedelta as _td
        today = datetime.now().date()
        cutoff = (today - _td(days=max(0, days - 1))).isoformat()
        with self._lock:
            self._load()
            breakdown = dict(self._data.get("daily_breakdown", {}))
        days_out = []
        for d in sorted(breakdown.keys(), reverse=True):
            if d < cutoff:
                continue
            entry = breakdown[d]
            days_out.append({
                "date": d,
                "total": round(entry.get("total", 0.0), 4),
                "n_calls": entry.get("n_calls", 0),
                "by_model": {k: round(v, 4) for k, v in entry.get("by_model", {}).items()},
                "by_project": {k: round(v, 4) for k, v in entry.get("by_project", {}).items()},
                "by_stage": {k: round(v, 4) for k, v in entry.get("by_stage", {}).items()},
            })
        total_window = round(sum(d["total"] for d in days_out), 4)
        return {
            "days": days_out,
            "window_days": days,
            "window_total_usd": total_window,
        }

    def reset_display(self):
        """Обнулить отображаемый счётчик, сохранив запись в истории.

        daily_breakdown НЕ обнуляется — это исторический срез.
        """
        with self._lock:
            self._load()
            amount = self._data.get("display_usd", 0.0)
            if amount > 0:
                history = self._data.get("reset_history", [])
                history.append({
                    "date": datetime.now().isoformat(),
                    "amount": round(amount, 4),
                })
                self._data["reset_history"] = history
            self._data["display_usd"] = 0.0
            self._save()

    # ─── Единый paid-API helper (фаза 5: invariant fix) ─────────────
    # Расхождение 9 vs 15 в paid_cost.json и paid_cost_events.jsonl произошло
    # потому, что .add() и record_paid_event() были двумя независимыми
    # вызовами, и каждое новое место учёта могло забыть один из них.
    # record_paid() — единственный путь, гарантирующий обе записи атомарно
    # с точки зрения caller'а. Новые callsite'ы должны использовать его.
    # Старые .add()-only callsite'ы остаются совместимы (но не пишут events).
    def record_paid(
        self,
        cost_usd: float,
        *,
        model: str = "",
        project_id: str = "",
        stage: str = "",
        source: str = "",
        job_id: str = "",
        version_id: str = "",
        input_tokens: int = 0,
        output_tokens: int = 0,
        response_id: str = "",
        extra: dict | None = None,
    ) -> None:
        """Учесть платный вызов: paid_cost.json + paid_cost_events.jsonl.

        Атомарно с точки зрения caller'а: невозможно увеличить paid_cost.json
        без append-only записи в paid_cost_events.jsonl. Если cost_usd<=0 —
        событие не пишется (например, cache hit или Claude CLI subscription).
        """
        if cost_usd is None or cost_usd <= 0:
            return
        # Гард: под pytest не писать в боевой paid_cost.json. Tests, которые
        # специально хотят проверить запись, изолируют PAID_COST_FILE через
        # monkeypatch на tmp_path — у них PAID_COST_FILE != production-snapshot
        # и гард их пропускает. Регрессия 2026-05-18: тест
        # test_record_findings_only_usage_openrouter_writes_real_cost дёргает
        # PipelineManager._record_findings_only_usage(), который ходит в
        # глобальный paid_cost_tracker и писал реальные $0.3227 в
        # backend/app/data/paid_cost.json при каждом прогоне.
        import os
        if (
            os.environ.get("PYTEST_CURRENT_TEST")
            and PAID_COST_FILE == _PRODUCTION_PAID_COST_FILE
            and os.environ.get("PAID_COST_ALLOW_WRITE") != "1"
        ):
            return
        # Шаг 1: bucket-aggregate в paid_cost.json (под lock'ом).
        self.add(cost_usd, model=model, project_id=project_id, stage=stage)
        # Шаг 2: append-only forensic event. Импорт локальный — circular import
        # safety (usage_service не должен зависеть от llm/* на module load).
        try:
            from backend.app.services.llm import paid_api_events
            paid_api_events.record_paid_event(
                cost_usd=cost_usd,
                model=model,
                project_id=project_id,
                version_id=version_id,
                stage=stage,
                source=source,
                job_id=job_id,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                response_id=response_id,
                extra=extra,
            )
        except Exception:  # noqa: BLE001
            # Запись события не должна валить учёт. Лог.
            import logging
            logging.getLogger(__name__).exception(
                "paid_api_events.record_paid_event failed inside record_paid()"
            )


# ══════════════════════════════════════════════════════════════
# Расход подписки по инженерам (группировка JSONL по папкам проектов)
# ══════════════════════════════════════════════════════════════

# Прайс Claude, USD за 1M токенов: (input, output, cache_write, cache_read).
# cache_write = 1.25× input (5-мин TTL), cache_read = 0.1× input.
# Актуальные тарифы (Opus 4.8 = $5/$25, НЕ старые $15/$75 от Opus 3!).
# Стоимость — оценка (подписка Max платится фиксировано); нужна лишь для
# сравнения «кто больше нагрузил».
_SUBSCRIPTION_PRICE = {
    # 5.5 — раньше общих ключей: подбор идёт по первой подстроке.
    "opus-5-5":   (4.0, 20.0, 5.0, 0.20),   # claude-opus-5-5
    "sonnet-5-5": (2.0, 10.0, 2.5, 0.20),   # claude-sonnet-5-5
    "opus":   (5.0, 25.0, 6.25, 0.50),   # claude-opus-5 / 4-8 / 4-7 / 4-6
    "sonnet": (3.0, 15.0, 3.75, 0.30),   # claude-sonnet-5 / 4-6
    "haiku":  (1.0, 5.0, 1.25, 0.10),    # claude-haiku-4-5
    "fable":  (10.0, 50.0, 12.50, 1.00), # claude-fable-5
}

# Недельный лимит подписки в «эквиваленте API-стоимости $». Anthropic мерит
# лимит по взвешенной стоимости (кэш/контекст/output), а не по чистым токенам,
# поэтому база для «% лимита» — доллары, а не токены.
# Основной путь — калибровка по снимку подписки (см.
# _read_subscription_snapshot); константа — запасной вариант. 11.10.2026:
# подписка 30% при $636 без повторов → ~$2120/нед. Прежние $4480 (06.07)
# были подобраны по счёту с повторами строк и завышали лимит вдвое.
# Fable — отдельная квота (21% ≈ $686 → ~$3270/нед, тоже старый счёт).
# Пере-калибровать: env SUBSCRIPTION_WEEKLY_LIMIT_USD / _FABLE_WEEKLY_LIMIT_USD.
_SUB_WEEKLY_LIMIT_USD = float(os.environ.get("SUBSCRIPTION_WEEKLY_LIMIT_USD", "2120"))
_SUB_FABLE_WEEKLY_LIMIT_USD = float(
    os.environ.get("SUBSCRIPTION_FABLE_WEEKLY_LIMIT_USD", "3270")
)


# Снимок лимитов, который Claude Code сам кэширует из ответа сервера
# подписки (то же, что показывает /usage): процент недели и момент сброса.
CLAUDE_USAGE_CACHE_FILE = Path.home() / ".claude.json"

# Ниже этого процента калибровка лимита по снимку ненадёжна: подписка отдаёт
# целые проценты, и при 2% ошибка округления — ±25%.
_SUB_CALIBRATION_MIN_PCT = 10.0


def _read_subscription_snapshot() -> Optional[dict]:
    """Недельный лимит из кэша Claude Code: {pct, resets_at, fetched_at}.

    None — снимка нет или он нечитаем; тогда работают константы.
    """
    try:
        data = json.loads(CLAUDE_USAGE_CACHE_FILE.read_text(encoding="utf-8"))
        cache = data["cachedUsageUtilization"]
        week = cache["utilization"]["seven_day"]
        pct = float(week["utilization"])
        resets_at = datetime.fromisoformat(str(week["resets_at"]).replace("Z", "+00:00"))
        fetched_at = datetime.fromtimestamp(float(cache["fetchedAtMs"]) / 1000, timezone.utc)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return None
    if resets_at.tzinfo is None:
        resets_at = resets_at.replace(tzinfo=timezone.utc)
    # Сервер отдаёт «2026-10-14T23:59:59.6» — это сброс в 00:00.
    resets_at = (resets_at + timedelta(seconds=30)).replace(second=0, microsecond=0)
    return {"pct": pct, "resets_at": resets_at, "fetched_at": fetched_at}


def _subscription_price(model_id: str):
    m = (model_id or "").lower()
    for key, price in _SUBSCRIPTION_PRICE.items():
        if key in m:
            return price
    return _SUBSCRIPTION_PRICE["sonnet"]


# Рабочие папки инженеров с 08.10.2026 — ~/projects/OSA/<инициалы>.
# Код сравнивается с ЦЕЛЫМ сегментом имени: «OSA-KA» не должно ловить «OSA-KAE».
_OSA_SHORT_CODES = {
    "RI": ("repnikov", "Репников И. А."),
    "MP": ("maksheev", "Макшеев П.Ю."),
    "KA": ("kulik", "Кулик А.С."),   # выведен 02.12.2026, см. _SUBSCRIPTION_EXCLUDED_IDS
    "KAE": ("kalinina", "Калинина А."),
    "KF": ("kuldiaev", "Кульдяев Ф. С."),
    "GA": ("grivapsch", "Гривапш А. А."),
}
# Кириллическая «OSA/КА» (Калинина, до переименования в KAE): Claude Code
# кодирует кириллицу дефисами, поэтому только точное совпадение.
_OSA_LEGACY_CYRILLIC_KA = "-home-coder-projects-OSA---"


def _subscription_folder_key(dirname: str) -> str:
    """Папка транскрипта → ключ рабочей папки: старая «OSA/КА» = «OSA/KAE»."""
    if dirname == _OSA_LEGACY_CYRILLIC_KA:
        return "-home-coder-projects-OSA-KAE"
    return dirname or ""


def _subscription_folder_label(dirname: str) -> str:
    """Имя папки транскрипта → читаемая рабочая папка («OSA/RI»)."""
    d = _subscription_folder_key(dirname)
    if "-OSA-" in d:
        return "OSA/" + d.split("-OSA-", 1)[1]
    for prefix in ("-home-coder-projects-", "-home-coder-"):
        if d.startswith(prefix):
            return d[len(prefix):]
    return d


# Сотрудники, выведенные из портала, в «Расходе подписки» не показываются.
# kulik — Кулик А. С., выведен 02.12.2026.
_SUBSCRIPTION_EXCLUDED_IDS = frozenset({"kulik"})


def _subscription_person(dirname: str):
    """Папка транскрипта (~/.claude/projects/<dir>) → (id, ФИО) инженера.

    Людмила (-home-coder-Uzun), выведенные сотрудники
    (`_SUBSCRIPTION_EXCLUDED_IDS`) и всё прочее намеренно не показываются.
    """
    person = _subscription_person_raw(dirname)
    if person is not None and person[0] in _SUBSCRIPTION_EXCLUDED_IDS:
        return None
    return person


def _subscription_person_raw(dirname: str):
    d = dirname or ""
    if d == _OSA_LEGACY_CYRILLIC_KA:
        return _OSA_SHORT_CODES["KAE"]
    if "-OSA-" in d:
        code = d.split("-OSA-", 1)[1].split("-", 1)[0]
        if code in _OSA_SHORT_CODES:
            return _OSA_SHORT_CODES[code]
    identity = identity_for_source_directory(d)
    if identity is not None:
        return (identity.employee_id, identity.display_name)
    if "OSA-Kulik" in d:
        return ("kulik", "Кулик А.С.")
    if "OSA-Repnikov" in d:
        return ("repnikov", "Репников И. А.")
    if "OSA-Grivapsch" in d:
        return ("grivapsch", "Гривапш А. А.")
    if "OSA-Kuldiaev" in d:
        return ("kuldiaev", "Кульдяев Ф. С.")
    if "OSA-Alexandra" in d:            # Александра Калинина
        return ("kalinina", "Калинина А.")
    # Сравнение регистронезависимое: боевые релизы лежат в
    # ~/auditmanager/releases/... (нижний регистр) и раньше выпадали из
    # учёта целиком — их расход не попадал ни к кому.
    dl = d.lower()
    if "projects-pdf-proverka" in dl or "auditmanager" in dl:
        return ("uzun", "Узун А.И.")
    return None


def scan_subscription_by_person(days: int = 7) -> dict:
    """Расход подписки Claude по инженерам за ТЕКУЩУЮ недельную квоту.

    Окно = от последнего еженедельного сброса лимитов (по умолчанию
    понедельник 00:00 MSK = воскресенье 21:00 UTC) до сейчас. Дни-колонки — это
    календарные сутки по МСК, начиная с даты сброса, поэтому таблица всегда
    начинается с дня сброса (первый столбец — частичный).

    Токены считаются точно (из поля usage), стоимость — оценка по прайсу
    Claude. Людмила исключена по требованию. Параметр `days` игнорируется —
    окно определяется недельным сбросом.

    Claude Code пишет каждый блок ответа (thinking / text / tool_use)
    отдельной строкой и копирует в неё usage ВСЕГО запроса, а возобновлённая
    сессия переносит историю в новый файл. Поэтому запрос считается один раз
    по (message.id, requestId) — без этого расход завышался в ~2,5 раза.
    Транскрипты сабагентов лежат во вложенных каталогах и тоже считаются.

    Неделя и «% лимита» сверяются со снимком подписки из кэша Claude Code:
    сброс — его `resets_at`, лимит в $ — расход до момента снимка / процент
    снимка. Без снимка — константы WEEKLY_RESET_* и _SUB_WEEKLY_LIMIT_USD.
    """
    now_utc = datetime.now(timezone.utc)
    snapshot = _read_subscription_snapshot()
    if snapshot is not None:
        # Снимок мог остаться с прошлой недели — доводим сброс до будущего.
        next_reset = snapshot["resets_at"]
        if next_reset <= now_utc:
            next_reset += timedelta(weeks=(now_utc - next_reset) // timedelta(weeks=1) + 1)
        week_start = next_reset - timedelta(weeks=1)
        # Процент снимка относится к текущей неделе, только если снят в ней.
        if not (week_start <= snapshot["fetched_at"] <= now_utc):
            snapshot = {**snapshot, "pct": None}
    else:
        reset_weekday = getattr(global_scanner, "weekly_reset_weekday", WEEKLY_RESET_WEEKDAY)
        reset_hour = getattr(global_scanner, "weekly_reset_hour_utc", WEEKLY_RESET_HOUR_UTC)
        week_start = _prev_weekly_reset(now_utc, reset_weekday, reset_hour)

    # Столбцы — настоящие календарные сутки по МСК (00:00–24:00), от даты
    # сброса до сегодня включительно. Считаем только записи внутри недельного
    # окна (ts ≥ week_start); при сбросе в 00:00 МСК первый столбец — полные
    # сутки, при смещённом сбросе — частичный. Сумма столбцов = «Итого».
    start_local_date = week_start.astimezone(MSK_TZ).date()
    today_local = now_utc.astimezone(MSK_TZ).date()
    # До 8 календарных дат: смещённый сброс (напр. пн 17:00) задевает 8 суток.
    n_days = max(1, min((today_local - start_local_date).days + 1, 8))
    day_keys = [(start_local_date + timedelta(days=i)).isoformat() for i in range(n_days)]
    day_key_set = set(day_keys)

    # mtime-отсечка: файлы, менявшиеся с начала недели (−сутки запаса).
    cutoff = (week_start - timedelta(days=1)).timestamp()

    people: dict[str, dict] = {}
    fable_cost_total = 0.0  # Fable 5 — отдельная квота Anthropic, не в основном %
    # Весь расход основной квоты, включая папки без инженера: подписка
    # считает всё, поэтому калибровка лимита идёт по нему.
    all_cost = 0.0
    all_cost_at_snapshot = 0.0
    unattributed_cost = 0.0
    seen_requests: set[tuple] = set()

    def _get_person(pid: str, name: str) -> dict:
        p = people.get(pid)
        if p is None:
            p = {
                "id": pid, "name": name,
                "by_day": {d: {"tokens": 0, "cost": 0.0} for d in day_keys},
                "total_tokens": 0, "total_cost": 0.0,
                "folders": {},
            }
            people[pid] = p
        return p

    def _get_folder(p: dict, dirname: str) -> dict:
        f = p["folders"].get(dirname)
        if f is None:
            f = {
                "dir": dirname, "label": _subscription_folder_label(dirname),
                "by_day": {d: {"tokens": 0, "cost": 0.0} for d in day_keys},
                "total_tokens": 0, "total_cost": 0.0,
            }
            p["folders"][dirname] = f
        return f

    if CLAUDE_SESSIONS_DIR.exists():
        for project_dir in CLAUDE_SESSIONS_DIR.iterdir():
            if not project_dir.is_dir():
                continue
            person = _subscription_person(project_dir.name)
            for fpath in project_dir.rglob("*.jsonl"):
                try:
                    if os.path.getmtime(fpath) < cutoff:
                        continue
                except OSError:
                    continue
                try:
                    with open(fpath, "r", encoding="utf-8", errors="replace") as f:
                        for line in f:
                            if '"usage"' not in line:
                                continue
                            line = line.strip()
                            if not line:
                                continue
                            try:
                                obj = json.loads(line)
                            except json.JSONDecodeError:
                                continue
                            if obj.get("type") != "assistant":
                                continue
                            msg = obj.get("message", {})
                            if not isinstance(msg, dict):
                                continue
                            usage = msg.get("usage")
                            if not usage:
                                continue
                            ts_str = obj.get("timestamp", "")
                            if not ts_str:
                                continue
                            try:
                                ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                                if ts.tzinfo is None:
                                    ts = ts.replace(tzinfo=timezone.utc)
                            except (ValueError, TypeError):
                                continue
                            # Только внутри недельного окна (с момента сброса).
                            if ts < week_start:
                                continue
                            # Столбец = календарные сутки по МСК.
                            day = ts.astimezone(MSK_TZ).date().isoformat()
                            if day not in day_key_set:
                                continue
                            req_key = (msg.get("id"), obj.get("requestId"))
                            if req_key != (None, None):
                                if req_key in seen_requests:
                                    continue
                                seen_requests.add(req_key)
                            in_tok = usage.get("input_tokens", 0) or 0
                            out_tok = usage.get("output_tokens", 0) or 0
                            cache_r = usage.get("cache_read_input_tokens", 0) or 0
                            cache_c = usage.get("cache_creation_input_tokens", 0) or 0
                            model_id = (msg.get("model", "") or "").lower()
                            pi, po, pcw, pcr = _subscription_price(model_id)
                            # Стоимость — полная (все 4 категории по своим тарифам).
                            cost = (in_tok * pi + out_tok * po
                                    + cache_c * pcw + cache_r * pcr) / 1e6
                            # Счётчик «токенов» — только реальная работа модели
                            # (вход + выход), без кэша: так число понятно человеку.
                            tot = in_tok + out_tok
                            if "fable" not in model_id:
                                all_cost += cost
                                if snapshot is not None and ts <= snapshot["fetched_at"]:
                                    all_cost_at_snapshot += cost
                            if person is None:
                                if "fable" not in model_id:
                                    unattributed_cost += cost
                                continue
                            pid, pname = person
                            p = _get_person(pid, pname)
                            fold = _get_folder(p, _subscription_folder_key(project_dir.name))
                            cell = p["by_day"][day]
                            fcell = fold["by_day"][day]
                            cell["tokens"] += tot
                            p["total_tokens"] += tot
                            fcell["tokens"] += tot
                            fold["total_tokens"] += tot
                            # Fable 5 — отдельная недельная квота, в основной % не идёт.
                            if "fable" in model_id:
                                fable_cost_total += cost
                            else:
                                cell["cost"] += cost
                                p["total_cost"] += cost
                                fcell["cost"] += cost
                                fold["total_cost"] += cost
                except OSError:
                    continue

    people_list = sorted(people.values(), key=lambda x: -x["total_cost"])
    totals_by_day = {d: {"tokens": 0, "cost": 0.0} for d in day_keys}
    g_tokens = 0
    g_cost = 0.0
    for p in people_list:
        for d in day_keys:
            totals_by_day[d]["tokens"] += p["by_day"][d]["tokens"]
            totals_by_day[d]["cost"] += p["by_day"][d]["cost"]
            p["by_day"][d]["cost"] = round(p["by_day"][d]["cost"], 2)
        g_tokens += p["total_tokens"]
        g_cost += p["total_cost"]
        p["total_cost"] = round(p["total_cost"], 2)
        # Разбивка по рабочим папкам инженера — видно, откуда расход.
        folders = sorted(p["folders"].values(), key=lambda x: -x["total_cost"])
        for f in folders:
            for d in day_keys:
                f["by_day"][d]["cost"] = round(f["by_day"][d]["cost"], 2)
            f["total_cost"] = round(f["total_cost"], 2)
        p["folders"] = folders
    for d in day_keys:
        totals_by_day[d]["cost"] = round(totals_by_day[d]["cost"], 2)

    # Доля недельного лимита (по $, основной лимит Opus/Sonnet/Haiku).
    snapshot_pct = snapshot["pct"] if snapshot is not None else None
    if (snapshot_pct is not None and snapshot_pct >= _SUB_CALIBRATION_MIN_PCT
            and all_cost_at_snapshot > 0):
        limit = all_cost_at_snapshot / (snapshot_pct / 100)
        limit_source = "subscription"
    else:
        limit = _SUB_WEEKLY_LIMIT_USD
        limit_source = "estimate"
    for p in people_list:
        p["pct_limit"] = round(p["total_cost"] / limit * 100, 1) if limit else 0.0
        for f in p["folders"]:
            f["pct_limit"] = round(f["total_cost"] / limit * 100, 1) if limit else 0.0
    totals_pct = round(g_cost / limit * 100, 1) if limit else 0.0
    fable_limit = _SUB_FABLE_WEEKLY_LIMIT_USD
    fable_pct = round(fable_cost_total / fable_limit * 100, 1) if fable_limit else 0.0

    week_start_local = week_start.astimezone(MSK_TZ)
    return {
        "days": day_keys,
        "people": people_list,
        "totals": {
            "by_day": totals_by_day, "tokens": g_tokens,
            "cost": round(g_cost, 2), "pct_limit": totals_pct,
        },
        "window_days": n_days,
        "week_start": week_start_local.isoformat(timespec="minutes"),
        "week_start_date": start_local_date.isoformat(),
        "week_start_time": week_start_local.strftime("%H:%M"),
        "plan": "Claude Max 20x",
        "weekly_limit_usd": round(limit, 2),
        "limit_source": limit_source,
        # Расход основной квоты из папок, не привязанных к инженеру (/tmp и т.п.).
        "unattributed_cost": round(unattributed_cost, 2),
        "all_pct_limit": round(all_cost / limit * 100, 1) if limit else 0.0,
        "subscription": None if snapshot is None else {
            "pct": snapshot_pct,
            "resets_at": snapshot["resets_at"].isoformat(timespec="minutes"),
            "fetched_at": snapshot["fetched_at"].isoformat(timespec="seconds"),
        },
        "fable": {
            "cost": round(fable_cost_total, 2),
            "limit_usd": round(fable_limit, 2),
            "pct_limit": fable_pct,
        },
    }


# Глобальные экземпляры
usage_tracker = UsageTracker()
global_scanner = GlobalUsageScanner()
paid_cost_tracker = PaidCostTracker()
