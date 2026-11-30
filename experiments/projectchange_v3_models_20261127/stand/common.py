"""Общие настройки стенда сравнения моделей (ProjectChange V3, 27.11.2026).

Стенд запускается из корня рабочей копии ветки experiment/projectchange-v3-models:
  PYTHONPATH=. <venv>/python experiments/projectchange_v3_models_20261127/stand/<скрипт>.py ...
Результаты пишутся в комплект (``--kit`` или переменная PCV3_MODELS_KIT), код стенда — в ветке.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
from pathlib import Path

STAND = Path(__file__).resolve().parent
EXPERIMENT_ID = "pcv3_models_20261127"
DEFAULT_KIT = "/home/coder/projects/PDF-proverka/experiments/projectchange_v3_models_20261127/results"
STAGE3_KIT = "/home/coder/projects/PDF-proverka/experiments/projectchange_v3_stage3_20261126/results"
# Закреплённые CLI боевой службы. Переменные PCV3_MODELS_*_BIN нужны только тесту стенда с подставным CLI.
CLAUDE_BIN = os.environ.get("PCV3_MODELS_CLAUDE_BIN", "/home/coder/auditmanager/tools/claude-code/2.1.327/claude")
CODEX_BIN = os.environ.get("PCV3_MODELS_CODEX_BIN", "/home/coder/auditmanager/shared/codex-cli/codex-0.170.0/codex")

# Запрошенные модели: порядок таблицы задания. Ключ — профиль движка.
REQUESTED = [
    {"profile": "opus55", "channel": "Подписка Claude", "requested_name": "Opus 5.5", "requested_id": "claude-opus-5-5"},
    {"profile": "sonnet55", "channel": "Подписка Claude", "requested_name": "Sonnet 5.5", "requested_id": "claude-sonnet-5-5"},
    {"profile": "haiku55", "channel": "Подписка Claude", "requested_name": "Haiku 5.5", "requested_id": "claude-haiku-5-5"},
    {"profile": "sol61", "channel": "Подписка Codex", "requested_name": "Sol 6.1 (базовая)", "requested_id": "gpt-6.1-sol"},
    {"profile": "sol62", "channel": "Подписка Codex", "requested_name": "Sol 6.2", "requested_id": "gpt-6.2-sol"},
    {"profile": "astra62", "channel": "Подписка Codex", "requested_name": "Astra 6.2", "requested_id": "gpt-6.2-astra"},
]
PROFILES = [row["profile"] for row in REQUESTED]


def kit() -> Path:
    return Path(os.environ.get("PCV3_MODELS_KIT", DEFAULT_KIT)).resolve()


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def pin_binaries() -> None:
    """Закреплённые CLI — те же, что у боевой службы; задаются до импорта шлюза."""
    os.environ.setdefault("STAGE_COMPARISON_AI_CODEX_BIN", CODEX_BIN)
    os.environ.setdefault("PROJECT_COMPARISON_V3_CLAUDE_BIN", CLAUDE_BIN)
    os.environ.setdefault("PAID_API_ENABLED", "false")
    os.environ.setdefault("AUDIT_OPENROUTER_ENABLED", "false")


def make_provider(profile_key: str):
    from backend.app.services.project_change_v3.contracts import MODEL_PROFILES
    from backend.app.services.project_change_v3.provider import ClaudeOpusProvider, CodexProvider

    profile = MODEL_PROFILES[profile_key]
    if profile.selection == "codex":
        return CodexProvider(model=profile.model), profile, os.environ["STAGE_COMPARISON_AI_CODEX_BIN"]
    binary = os.environ["PROJECT_COMPARISON_V3_CLAUDE_BIN"]
    return ClaudeOpusProvider(model=profile.model, binary=binary), profile, binary



class RoutingProvider:
    """Смешанная конфигурация: модель назначается по имени стадии, остальные стадии выполняет модель поиска.

    Код движка не меняется: движок получает один объект-исполнитель и на каждом обращении передаёт имя стадии.
    Квитанция и ответ каждого обращения берутся у исполнителя, который его выполнил, поэтому в артефактах и журнале
    записана фактическая модель стадии. Поля ``model`` / ``provider`` / ``reasoning`` самого объекта — модель поиска:
    ими движок подписывает прогон в целом.
    """

    def __init__(self, default, routes: dict):
        self._default, self._routes = default, dict(routes)
        self.provider, self.model = getattr(default, "provider", None), getattr(default, "model", None)
        self.reasoning = getattr(default, "reasoning", None)
        self.last_transport = None
        self.last_response = None
        self.cancel_token = None

    def __copy__(self):
        import copy

        clone = RoutingProvider(copy.copy(self._default), {stage: copy.copy(p) for stage, p in self._routes.items()})
        clone.cancel_token = self.cancel_token
        return clone

    def complete(self, *, stage, **kwargs):
        target = self._routes.get(stage, self._default)
        if hasattr(target, "cancel_token"):
            target.cancel_token = self.cancel_token
        for name in ("last_transport", "last_response"):
            if hasattr(target, name):
                setattr(target, name, None)
        try:
            return target.complete(stage=stage, **kwargs)
        finally:
            self.last_transport = getattr(target, "last_transport", None)
            self.last_response = getattr(target, "last_response", None)


def install_routes(routes: dict) -> None:
    """Подменить выдачу исполнителя движком: стадии из ``routes`` (имя стадии → ключ профиля) идут своей моделью."""
    from backend.app.services.project_change_v3 import engine as engine_mod
    from backend.app.services.project_change_v3 import provider as provider_mod

    original = provider_mod.get_provider

    def routed():
        base = original()
        if provider_mod._test_provider is not None:
            return base
        return RoutingProvider(base, {stage: make_provider(key)[0] for stage, key in routes.items()})

    provider_mod.get_provider = routed
    engine_mod.get_provider = routed


def repo_state() -> dict:
    run = lambda *args: subprocess.run(["git", *args], capture_output=True, text=True).stdout.strip()  # noqa: E731
    # backend_tree — хеш дерева кода движка: он не меняется, когда в ветку добавляется код стенда.
    return {"commit": run("rev-parse", "HEAD"), "branch": run("rev-parse", "--abbrev-ref", "HEAD"),
            "backend_tree": run("rev-parse", "HEAD:backend"),
            "tracked_changes": run("status", "--porcelain", "--untracked-files=no") or "нет",
            "worktree": os.getcwd()}


def write_json(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=1), encoding="utf-8")


def read_json(path: Path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def markup_path() -> Path:
    """Файл разметки для всех расчётов: PCV3_MARKUP, иначе действующая разметка комплекта (scoring/gold/ACTIVE.json —
    эталон инженера после приёмки), иначе замороженная предварительная разметка.

    Все скрипты оценки обязаны брать разметку отсюда: иначе пересчёт под новый эталон даёт смесь старых и новых
    знаменателей (так было в miner_report.py и score_consolidator.py до 28.11.2026, замечание внешней проверки).
    """
    if os.environ.get("PCV3_MARKUP"):
        return Path(os.environ["PCV3_MARKUP"])
    gold = kit() / "scoring" / "gold"
    active = gold / "ACTIVE.json"
    if active.exists():
        return gold / json.loads(active.read_text(encoding="utf-8"))["markup"]
    return gold / "markup_preliminary.json"


def main_core_claims(markup: dict, cls: str = "ИЗМЕНЕНИЕ") -> set[str]:
    """Основные утверждения единиц основного класса разметки (знаменатель показателя «основных утверждений»)."""
    return {c["claim_id"] for cand in markup["candidates"] if cand["class"] == cls for c in cand["claims"] if c["core"]}


def tp_claims(call: dict) -> set[str]:
    """Утверждения разметки с меткой TP в одном вызове (по данным scores_<серия>.json)."""
    return {g for card in call.get("card_details") or [] for claim in card["claims"] if claim["label"] == "TP" for g in claim.get("gold") or []}
