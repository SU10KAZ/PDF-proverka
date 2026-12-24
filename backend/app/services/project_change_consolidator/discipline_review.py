"""Apply a trusted local snapshot of Claude Opus 5.6 decisions to the discipline preview.

The snapshot is prepared and validated outside the application. Its checksums
detect edits and stale inputs. Authenticity depends on the trusted local directory.
This module never writes to disk, calls a model or edits a card.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
from collections import Counter, defaultdict
from copy import deepcopy
from dataclasses import asdict
from pathlib import Path

from backend.app.services.project_change_v3.discipline_scope import RULES

from .discipline_report import _for_parameter, _repeat_key
from .discipline_review_policy import POLICY

logger = logging.getLogger(__name__)

ENV = "PROJECT_COMPARISON_CLAUDE_REVIEW_DIR"
SCHEMA = "projectchange-discipline-review/1"
MODEL = "claude-opus-5-6"
MAX_BYTES = 16 * 1024 * 1024
MAX_NOTE = 1500
UNAVAILABLE_NOTE = "Проверенные решения Claude недоступны или не соответствуют отчёту. Требуется сверка"
REPEAT_NOTE = "Проверить повтор. Такое же изменение сохранено в другой строке"

_REPO = Path(__file__).resolve().parents[4]
_RUN_IDS = ("session_id", "pair_id", "source_run_id", "consolidator_run_id")
_VIEW_IDS = (*_RUN_IDS, "source_result_sha256", "shadow_result_sha256")
_CARD_FIELDS = ("id", "title", "summary", "old_state", "new_state", "parameters", "channel", "verification")
_ROW_FIELDS = {"id", "ordinal", "action", "note", "evidence"}
_ACTIONS = ("KEEP", "CHECK", "EXCLUDE")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_INVALID_XML = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ufffe\uffff]")


def _digest(value) -> str:
    text = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _identity(view: dict, fields: tuple) -> dict:
    found = {k: view.get(k) for k in fields}
    if any(type(v) is not str or not v.strip() for v in found.values()):
        raise ValueError("Не заданы идентификаторы отчёта")
    return found


def filename(view: dict) -> str:
    """Identifiers are hashed, so they can never form a path."""
    return _digest(_identity(view, _RUN_IDS)) + ".json"


def _units(view: dict, preview: dict) -> list:
    """Pair each preview row with its card and parameter, in report order."""
    cards, projected = view["consolidated"], preview["cards"]
    ids = [c["id"] for c in cards]
    if (ids != [c["id"] for c in projected] or len(set(ids)) != len(ids)
            or any(type(cid) is not str or not cid.strip() for cid in ids)):
        raise ValueError("Карточки пробы не совпадают с отчётом")
    units = []
    for card, shown in zip(cards, projected):
        params = card.get("parameters") or [{}]
        # The same numbering as in discipline_report.build: 0 means no parameter.
        ordinals = [r["ordinal"] for r in shown["parameters"]]
        if (any(type(n) is not int for n in ordinals)
                or ordinals != [i if p else 0 for i, p in enumerate(params, 1)]):
            raise ValueError("Параметры пробы не совпадают с отчётом")
        units.extend((card, p, r) for p, r in zip(params, shown["parameters"]))
    if len({(card["id"], r["ordinal"]) for card, _, r in units}) != len(units):
        raise ValueError("Повтор номера карточки или параметра")
    return units


def _check_row(row: dict, card_id: str, ordinal: int) -> None:
    if type(row) is not dict or set(row) != _ROW_FIELDS:
        raise ValueError("Неожиданный состав полей решения")
    if type(row["id"]) is not str or type(row["ordinal"]) is not int:
        raise ValueError("Неверный тип номера карточки или параметра")
    if (row["id"], row["ordinal"]) != (card_id, ordinal):
        raise ValueError("Решения неполны или нарушена их очередность")
    if type(row["action"]) is not str or row["action"] not in _ACTIONS:
        raise ValueError("Неизвестное решение")
    note, evidence = row["note"], row["evidence"]
    if type(note) is not str or not note.strip() or len(note) > MAX_NOTE or _INVALID_XML.search(note):
        raise ValueError("Недопустимое пояснение")
    if type(evidence) is not list or any(type(h) is not str or not _SHA256.fullmatch(h) for h in evidence):
        raise ValueError("Недопустимый хэш ответа")
    if len(set(evidence)) != len(evidence) or len(evidence) < (2 if row["action"] == "EXCLUDE" else 1):
        raise ValueError("Недостаточно различных ответов")


def _validate(view: dict, preview: dict, rows: list) -> None:
    units = _units(view, preview)
    if type(rows) is not list or len(rows) != len(units):
        raise ValueError("Неполный комплект решений")
    originals = view.get("original") or []
    counts = Counter(c["id"] for c in originals)
    sources = {c["id"]: c.get("evidence") for c in originals if counts[c["id"]] == 1}
    for row, (card, param, shown) in zip(rows, units):
        _check_row(row, card["id"], shown["ordinal"])
        if row["action"] != "EXCLUDE":
            continue
        if not param:
            raise ValueError("Нельзя исключить карточку без параметров")
        paged = all(any(ref["pages"] for ref in shown["refs"][side]) for side in ("OLD", "NEW"))
        if not paged or not _for_parameter(card, param, sources)[1]:
            raise ValueError("Нельзя исключить параметр без связи со страницами П и РД")


def _binding(view: dict, preview: dict) -> str:
    return _digest({
        "schema": SCHEMA, "model": MODEL, "policy": POLICY,
        "rules": {key: asdict(rule) for key, rule in RULES.items()},
        "view": _identity(view, _VIEW_IDS), "preview": preview,
        "cards": [{k: card.get(k) for k in _CARD_FIELDS} for card in view["consolidated"]],
    })


def make_artifact(view: dict, preview: dict, rows: list) -> dict:
    """Build the snapshot from the untouched preview and a full ordered list of decisions."""
    try:
        _validate(view, preview, rows)
        body = {"schema": SCHEMA, "model": MODEL, "binding_sha256": _binding(view, preview),
                "rows": deepcopy(rows)}
        return {**body, "content_sha256": _digest(body)}
    except (AttributeError, KeyError, TypeError) as exc:
        raise ValueError("Повреждена структура данных проверки") from exc


def _unique(pairs: list) -> dict:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Повтор ключа в файле решений")
    return result


def _load(view: dict, preview: dict, configured: str) -> list:
    root = Path(configured)
    if not root.is_absolute() or root.resolve().is_relative_to(_REPO):
        raise ValueError("Каталог решений должен быть абсолютным и вне репозитория")
    path = root / filename(view)
    if path.is_symlink() or not path.is_file():
        raise ValueError("Файл решений отсутствует")
    with path.open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("Файл решений слишком велик")
    artifact = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
    # Rebuilding checks the schema, model, binding, checksum and field set at once.
    if artifact != make_artifact(view, preview, artifact["rows"]):
        raise ValueError("Файл решений не соответствует отчёту")
    return artifact["rows"]


def _merge(view: dict, result: dict, rows: list) -> None:
    repeats = defaultdict(list)
    for row, (_, param, shown) in zip(rows, _units(view, result)):
        shown.update(action=row["action"], note=row["note"])
        key = _repeat_key(param, shown["location"])
        if key:
            repeats[key].append(shown)
    for group in repeats.values():
        if any(shown["action"] != "EXCLUDE" for shown in group):
            for shown in group:
                if shown["action"] == "EXCLUDE":
                    shown.update(action="CHECK", note=REPEAT_NOTE)


def apply(view: dict, preview: dict) -> dict:
    """Return the preview with reviewed decisions, or with every row marked CHECK."""
    configured = os.environ.get(ENV, "").strip()
    if not configured:
        return preview
    result = deepcopy(preview)
    try:
        _merge(view, result, _load(view, preview, configured))
        result["claude_review"] = "applied"
    except Exception as exc:  # Any failure must leave the whole report visible.
        logger.warning("Discipline review snapshot was not applied: %s: %s", type(exc).__name__, exc)
        result = deepcopy(preview)
        for card in result["cards"]:
            for shown in card["parameters"]:
                shown.update(action="CHECK", note=UNAVAILABLE_NOTE)
        result["claude_review"] = "unavailable"
    return result
