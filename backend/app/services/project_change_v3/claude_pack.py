"""Пакеты вызовов на Claude по образцу Codex (эксперимент 21.12.2026), версия 1.

Два флага, оба по умолчанию выключены; действуют только на профилях Claude Code
(не Codex «Стандартный/Быстрый», не Antigravity). Пакеты Miner — только в стандартном
режиме, пакеты проверки — в стандартном и гибридном (этап проверки у них общий):

* ``PROJECT_COMPARISON_V3_CLAUDE_MINER_PACK=1`` — Miner объединяет до пяти областей
  с общими страницами в один вызов (тот же механизм, что у Codex: ``mixed.group_regions``,
  ``mixed.combine``, ``mixed.mine_group``). Пакет должен помещаться в 400 000 токенов
  по оценке транспорта Claude и в конверт CLI (картинки, base64, байты запроса).
* ``PROJECT_COMPARISON_V3_CLAUDE_VERIFY_PACK=1`` — проверка параметров: до 24 параметров
  в пакете, одинаковые источники передаются один раз (``mixed.share_sources`` +
  ``mixed.VERIFY_NOTE``). Промпт проверки — действующий набор (``VERIFY_PROMPT``),
  повторной проверки нет.

Без флагов провенанс, промпты и вызовы прежние: ключ ``claude_pack`` в провенансе
появляется только при действующем флаге.
"""
from __future__ import annotations

import os
from typing import Any

MINER_ENV = "PROJECT_COMPARISON_V3_CLAUDE_MINER_PACK"
VERIFY_ENV = "PROJECT_COMPARISON_V3_CLAUDE_VERIFY_PACK"
VERSION = "projectchange_v3_claude_pack/1"
PROVIDER = "claude_code_cli_subscription"
MINER_BUDGET = 400_000
MINER_MAX_REGIONS = 5
VERIFY_LIMIT = 24


def _on(name: str) -> bool:
    return os.environ.get(name, "0").strip() == "1"


def applicable(profile=None, modes=None) -> bool:
    """Профиль Claude Code, не смешанный Codex, режим из ``modes`` (по умолчанию — стандартный)."""
    from . import comparison_mode, mixed
    from .contracts import active_profile

    profile = profile or active_profile()
    return (profile.provider == PROVIDER and profile.key not in mixed.KEYS
            and comparison_mode.current() in (modes or (comparison_mode.STANDARD,)))


def miner_enabled(profile=None) -> bool:
    return _on(MINER_ENV) and applicable(profile)


def verify_enabled(profile=None) -> bool:
    from .comparison_mode import HYBRID, STANDARD

    return _on(VERIFY_ENV) and applicable(profile, (STANDARD, HYBRID))


def verify_prompt_sha256() -> str:
    from .contracts import VERIFY_PROMPT
    from .mixed import VERIFY_NOTE
    from .transport import sha256_text

    return sha256_text(VERIFY_PROMPT + VERIFY_NOTE)


def provenance(profile=None) -> dict[str, Any]:
    """Записи провенанса; пусто, если ни один флаг не действует (провенанс прежний)."""
    miner, verify = miner_enabled(profile), verify_enabled(profile)
    if not (miner or verify):
        return {}
    from .mixed import MINER_NOTE, VERIFY_NOTE
    from .transport import sha256_text

    out: dict[str, Any] = {"claude_pack": {
        "version": VERSION, "miner": miner, "verification": verify,
        **({"miner_budget_tokens": MINER_BUDGET, "miner_max_regions": MINER_MAX_REGIONS,
            "miner_note_sha256": sha256_text(MINER_NOTE)} if miner else {}),
        **({"verification_max_items": VERIFY_LIMIT, "verify_note_sha256": sha256_text(VERIFY_NOTE)}
           if verify else {}),
    }}
    if verify:
        out["verification_prompt_sha256"] = verify_prompt_sha256()
    return out


def measure(request: dict[str, Any], cache=None, *, budget: int | None = None) -> dict[str, Any]:
    """Оценка запроса по транспорту Claude (те же картинки, base64, байты запроса)."""
    from .provider import build_codex_payload
    from .transport import image_info, measure_request

    read = cache or image_info
    payload, paths, _ = build_codex_payload(request["prompt"], request["data"], request["images"],
                                           image_digest=lambda path: read(path)["sha256"])
    return measure_request(payload, paths, request["schema"], selection="claude", provider=PROVIDER,
                           stage="Miner", read_image=read, claude_budget=budget)


def estimate_miner(request: dict[str, Any], cache) -> dict[str, Any]:
    """Оценщик для ``mixed.group_regions``: пакет Miner — не больше 400 000 токенов."""
    return measure(request, cache, budget=MINER_BUDGET)


def verification_request(batch_data: dict[str, Any], batch_images: list[dict[str, Any]], pair_id: str,
                         schema: dict[str, Any]) -> dict[str, Any]:
    from .contracts import VERIFY_PROMPT
    from . import mixed

    return mixed.verification_request(dict(data=batch_data, images=batch_images), pair_id, VERIFY_PROMPT, schema)


def is_miner_packet(stage: str, data: Any) -> bool:
    return stage == "MINING" and isinstance(data, dict) and isinstance(data.get("tasks"), list)
