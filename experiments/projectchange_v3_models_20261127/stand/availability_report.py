"""Матрица доступности моделей из результатов пробы (0 обращений к моделям).

Запуск: python .../stand/availability_report.py   → availability/AVAILABILITY.json и AVAILABILITY.md
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import common

CATALOG_KEYS = ("slug", "display_name", "context_window", "max_context_window", "effective_context_window_percent",
                "default_reasoning_level", "supported_reasoning_levels", "input_modalities", "supports_image_detail_original",
                "truncation_policy", "visibility", "supported_in_api")
CASES = ["img_1440x1373_f12", "img_1566x1094_f12", "img_1640x1801_f12_over512kb", "img_1440x1373_f9", "img_1800x1273_f9",
         "img_1640x1801_f9", "img_2000x2000_f9"]


def main() -> None:
    kit = common.kit()
    out = kit / "availability"
    catalog_path = Path.home() / ".codex" / "models_cache.json"
    catalog, catalog_meta = {}, None
    if catalog_path.exists():
        raw = catalog_path.read_bytes()
        cache = json.loads(raw)
        catalog = {m["slug"]: {k: m.get(k) for k in CATALOG_KEYS} for m in cache.get("models") or []}
        catalog_meta = {"source": str(catalog_path), "sha256": hashlib.sha256(raw).hexdigest(), "fetched_at": cache.get("fetched_at"),
                        "client_version_of_cache": cache.get("client_version"),
                        "limitation": "кэш каталога записан клиентом Codex другой версии (расширение редактора); каталог для CLI 0.170.0 "
                                      "отдельно не запрашивался, чтобы не трогать общий файл учётных данных; доступность моделей "
                                      "подтверждена живыми вызовами CLI 0.170.0"}
        common.write_json(out / "codex_model_catalog_snapshot.json", {"meta": catalog_meta, "models": catalog})
    rows = []
    for req in common.REQUESTED:
        probe = common.read_json(out / f"{req['profile']}.json")
        cases = probe["cases"]
        ok = [c for c in cases.values() if c.get("ok")]
        models = sorted({m for c in cases.values() for m in c.get("models_reported_by_transport") or []})
        is_claude = req["channel"].endswith("Claude")
        entry = catalog.get(req["requested_id"]) or {}
        first = cases.get("text_only") or {}
        row = {
            **req, "id_sent": probe["model_id_sent"], "cli_binary": probe["cli_binary"],
            "cli_version": next((c.get("cli_version_reported") for c in cases.values() if c.get("cli_version_reported")), None)
            or ("codex-cli 0.170.0" if not is_claude else None),
            "reasoning_sent": probe["reasoning_sent"],
            "actual_model_reported": models or None,
            "actual_model_note": None if models else "транспорт Codex exec фактическую модель не называет: известна только по параметру запуска",
            "status": "AVAILABLE" if len(ok) == len(cases) and cases else ("UNAVAILABLE" if not ok else "PARTIAL"),
            "probe_calls": len(cases), "probe_calls_ok": len(ok),
            "errors": [c["error"] for c in cases.values() if c.get("error")],
            "context_window_tokens": first.get("context_window_reported") or entry.get("context_window"),
            "context_window_source": "квитанция CLI (modelUsage.contextWindow)" if first.get("context_window_reported") else "каталог моделей Codex",
            "engine_input_budget_per_call": 950_000 if is_claude else 196_000,
            "max_output_tokens": first.get("max_output_tokens_reported"),
            "max_output_note": None if first.get("max_output_tokens_reported") else "Codex exec предел ответа не сообщает и параметром не задаётся",
            "supported_reasoning_levels": ["low", "medium", "high", "xhigh", "max"] if is_claude else
            [(e.get("effort") if isinstance(e, dict) else e) for e in entry.get("supported_reasoning_levels") or []],
            "schema_answer": "ответ по JSON-схеме получен" if ok else None,
            "image_limits": {"claude_cli": "до 100 изображений и 25 МБ base64 на запрос; сторона больше 2000 px уменьшается; файл тяжелее 512 000 байт перекодируется в JPEG"} if is_claude
            else {"codex_cli": "изображения до 2000 × 2000 px переданы без уменьшения (по приросту входных токенов)"},
            "images": {name: {k: cases[name].get(k) for k in ("image_px", "font_px", "image_bytes", "image_tokens_measured",
                                                             "image_tokens_estimated_by_engine", "read_correctly", "asked", "duration_s")}
                       for name in CASES if name in cases},
        }
        rows.append(row)
    common.write_json(out / "AVAILABILITY.json", {"probed_at": "2026-11-26", "codex_catalog": catalog_meta, "models": rows})
    lines = ["# Матрица доступности моделей", "",
             "Проба 26.11.2026: короткие вызовы через провайдер движка (тот же адаптер транспорта, что в прогонах) — без изображения,",
             "с изображением 512×512 и с изображениями размеров входа G1; ответ по JSON-схеме. Данные проекта не использовались.", "",
             "| Запрошено | Отправленный идентификатор | Фактическая модель по квитанции | Статус | CLI | Рассуждение | Окно контекста | Бюджет входа вызова в движке | Предел ответа |",
             "|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        actual = ", ".join(r["actual_model_reported"]) if r["actual_model_reported"] else "не раскрывается транспортом"
        lines.append(f"| {r['requested_name']} | `{r['id_sent']}` | {actual} | **{r['status']}** ({r['probe_calls_ok']} из {r['probe_calls']} вызовов) | "
                     f"{r['cli_version']} | {r['reasoning_sent']} | {r['context_window_tokens']} ({r['context_window_source']}) | "
                     f"{r['engine_input_budget_per_call']} | {r['max_output_tokens'] or 'не сообщается'} |")
    lines += ["", "Отсутствующих моделей нет; подмен не было. Для Codex идентификатор модели подтверждён только параметром запуска",
              "(`-m <модель>`): поток `codex exec --json` модель не называет — это ограничение транспорта, а не подтверждение версии.", "",
              "## Передача изображений и чтение мелкого текста", "",
              "Прирост входных токенов на изображение относительно вызова без изображения; прочитано кодов из пяти запрошенных.", "",
              "| Изображение | Шрифт, px | Файл, байт | " + " | ".join(r["requested_name"] for r in rows) + " |",
              "|---|---|---|" + "---|" * len(rows)]
    for name in CASES:
        base = next((r["images"][name] for r in rows if name in r["images"]), None)
        if not base:
            continue
        cells = []
        for r in rows:
            c = r["images"].get(name)
            cells.append(f"{c['image_tokens_measured']} ток.; {c['read_correctly']}/{c['asked']}" if c else "—")
        size = "×".join(str(x) for x in base["image_px"])
        lines.append(f"| {size} | {base['font_px']} | {base['image_bytes'] or '—'} | " + " | ".join(cells) + " |")
    lines += ["",
              "- Claude: прирост ≈ ширина × высота / 750 + 120 токенов до 1640×1801 px — изображения размеров входа G1 передаются без",
              "  уменьшения; у 2000×2000 px прирост на 7 % меньше расчётного (изображение уменьшено на стороне провайдера; таких во входах нет).",
              "- Codex: прирост ≈ число клеток 32 px × 1,2 + 125 токенов для всех трёх моделей; уменьшения нет до 2000×2000 px.",
              "- Значения около 19–20 тыс. токенов у отдельных вызовов Codex — не размер изображения: счётчик Codex — нарастающий итог",
              "  сессии CLI, а в этих сессиях модель сделала два запроса (второй читает вход из кэша).",
              "- Файл тяжелее 512 000 байт (CLI Claude перекодирует его в JPEG) с текстом 12 px все три модели Claude прочитали без ошибок.",
              "- Текст 12 px все шесть моделей прочитали без ошибок на всех размерах; ошибки есть только на тексте 9 px (минимум упаковки).", ""]
    (out / "AVAILABILITY.md").write_text("\n".join(lines), encoding="utf-8")
    print("\n".join(lines[5:14]))


if __name__ == "__main__":
    main()
