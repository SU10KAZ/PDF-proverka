"""Проба доступности шести запрошенных моделей: короткий вызов с изображением и схемой ответа.

Данные проекта не используются: изображения синтетические (сетка случайных пятизначных кодов заданной высоты шрифта).
Вызовы идут через провайдер движка — тот же адаптер транспорта, что в прогонах (``provider.complete``).

Что измеряется для каждой модели:
  1) доступность: ответ по схеме на вызов без изображения и с изображением 512×512;
  2) фактическая модель, если транспорт её называет (Claude — да, Codex exec — нет);
  3) версия CLI, параметр рассуждения, окно контекста и предел ответа, если транспорт их сообщает;
  4) передача изображений размеров, которые встречаются в замороженном входе G1: прирост входных токенов
     на изображение относительно вызова без изображения и чтение кодов высотой 12 и 9 px.

Запуск из корня рабочей копии:
  PYTHONPATH=. <venv>/python experiments/projectchange_v3_models_20261127/stand/probe_models.py [--profiles a,b] [--quick]
Повторный запуск продолжает: выполненные случаи не повторяются.
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import hashlib
import json
import random
import threading
import time
from pathlib import Path

import common
from journal import Journal

ALPHABET = "ABCEHKMPTX0123456789"
SCHEMA = {"type": "object", "properties": {"codes": {"type": "array", "items": {"type": "string"}}},
          "required": ["codes"], "additionalProperties": False}
# (имя случая, размер, высота шрифта px). Размеры — как у изображений входа G1 и предел CLI Claude (2000 px).
CASES = [
    ("text_only", None, None),
    ("img_512x512_f16", (512, 512), 16),
    ("img_1440x1373_f12", (1440, 1373), 12),
    ("img_1440x1373_f9", (1440, 1373), 9),
    ("img_1566x1094_f12", (1566, 1094), 12),
    ("img_1800x1273_f9", (1800, 1273), 9),
    ("img_1640x1801_f9", (1640, 1801), 9),
    ("img_2000x2000_f9", (2000, 2000), 9),
    # Файл больше 512 000 байт: такие изображения CLI Claude перекодирует в JPEG (в G1 это 2 кадра из 36).
    ("img_1640x1801_f12_over512kb", (1640, 1801), 12),
]
QUICK = {"text_only", "img_512x512_f16"}
_lock = threading.Lock()


def make_image(path: Path, width: int, height: int, font_px: int, seed: int, speckle: bool = False) -> list[list[str]]:
    from PIL import Image, ImageDraw, ImageFont

    rng = random.Random(seed)
    image = Image.new("RGB", (width, height), "white")
    if speckle:
        # Слабый случайный фон (как у отсканированного листа) делает PNG тяжелее порога перекодирования.
        noise = Image.frombytes("L", (width, height), bytes(rng.randrange(236, 256) for _ in range(width * height)))
        image = Image.merge("RGB", (noise, noise, noise))
    draw = ImageDraw.Draw(image)
    font = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", font_px)
    cell_w, cell_h = font_px * 6, font_px * 3
    grid = []
    for r in range(max(1, height // cell_h)):
        row = []
        for c in range(max(1, width // cell_w)):
            code = "".join(rng.choice(ALPHABET) for _ in range(5))
            draw.text((c * cell_w + 4, r * cell_h + 4), code, fill="black", font=font)
            row.append(code)
        grid.append(row)
    if not path.exists():
        image.save(path, "PNG")
    return grid


def positions(grid: list[list[str]]) -> list[tuple[int, int]]:
    rows, cols = len(grid), len(grid[0])
    return [(0, 0), (0, cols - 1), (rows // 2, cols // 2), (rows - 1, 0), (rows - 1, cols - 1)]


def build_case(images_dir: Path, index: int, name: str, size, font_px):
    if size is None:
        return "Изображения нет. Верни JSON по схеме: codes = пустой список.", [], [], None
    path = images_dir / f"{name}.png"
    grid = make_image(path, size[0], size[1], font_px, seed=20261127 + index, speckle=name.endswith("over512kb"))
    asked = positions(grid)
    where = "; ".join(f"строка {r + 1} столбец {c + 1}" for r, c in asked)
    prompt = ("На изображении сетка пятизначных кодов. Верни JSON по схеме: codes = коды в таком порядке: "
              f"{where} (нумерация с единицы, сверху вниз и слева направо). "
              "Если код не читается, верни строку UNREADABLE на его месте.")
    images = [{"path": str(path), "label": {"kind": "PROBE", "case": name}}]
    return prompt, images, [grid[r][c] for r, c in asked], size


def raw_input_tokens(receipt: dict | None, selection: str) -> int | None:
    usage = (receipt or {}).get("usage") or {}
    return usage.get("input_tokens") if usage else None


def probe_profile(row: dict, out: Path, images_dir: Path, journal: Journal, quick: bool) -> dict:
    from backend.app.services.project_change_v3 import transport
    from backend.app.services.project_change_v3.provider import ProviderError

    key = row["profile"]
    result_path = out / f"{key}.json"
    done = common.read_json(result_path) if result_path.exists() else {"profile": key, "cases": {}}
    provider, profile, binary = common.make_provider(key)
    done.update({**row, "model_id_sent": profile.model, "provider": profile.provider, "cli_binary": binary,
                 "reasoning_sent": provider.reasoning, "timeout_s": provider.timeout_s})
    for index, (name, size, font_px) in enumerate(CASES):
        if quick and name not in QUICK:
            continue
        if name in done["cases"] and done["cases"][name].get("final"):
            continue
        prompt, images, expected, px = build_case(images_dir, index, name, size, font_px)
        provider, profile, binary = common.make_provider(key)
        call_id = f"probe_{key}_{name}_{int(time.time())}"
        started, t0 = common.now(), time.monotonic()
        answer, error = None, None
        try:
            answer = provider.complete(stage="PROBE", call_id=call_id, pair_id="probe", prompt=prompt,
                                       data={"note": "availability probe", "case": name}, schema=SCHEMA, images=images)
        except ProviderError as exc:
            error = {"code": exc.code, "message": str(exc.message)[:3000]}
        except Exception as exc:  # noqa: BLE001
            error = {"code": "harness_exception", "message": f"{type(exc).__name__}: {exc}"[:3000]}
        receipt = provider.last_transport or {}
        wire = receipt.get("wire") or {}
        case = {"call_id": call_id, "started": started, "duration_s": round(time.monotonic() - t0, 1),
                "ok": answer is not None, "error": error, "usage": receipt.get("usage"),
                "models_reported_by_transport": receipt.get("assistant_models"),
                "auxiliary_models": receipt.get("auxiliary_models"),
                "context_window_reported": wire.get("context_window"),
                "max_output_tokens_reported": wire.get("max_output_tokens"),
                "max_output_tokens_requested": wire.get("max_output_tokens_requested"),
                "cli_version_reported": wire.get("cli_version"), "stop_reason": wire.get("stop_reason"),
                "cost_usd_reported_by_cli": wire.get("total_cost_usd"),
                "image_transport_lossy": receipt.get("image_transport_lossy"),
                "final": True}
        if px:
            got = (answer or {}).get("codes") if isinstance(answer, dict) else None
            estimate = transport.measure_request(prompt, [images[0]["path"]], SCHEMA, selection=profile.selection, stage="Miner")
            case.update({"image_px": list(px), "font_px": font_px, "expected": expected, "answered": got,
                         "read_correctly": sum(1 for a, b in zip(expected, got or []) if a == b), "asked": len(expected),
                         "image_tokens_estimated_by_engine": estimate.get("estimated_image_tokens"),
                         "image_sha256": hashlib.sha256(Path(images[0]["path"]).read_bytes()).hexdigest(),
                         "image_bytes": Path(images[0]["path"]).stat().st_size})
        # отказ по лимиту или перегрузке не считается окончательным ответом о доступности: случай повторится
        message = f"{(error or {}).get('code')} {(error or {}).get('message')}".lower()
        if error and any(mark in message for mark in ("429", "rate limit", "overloaded", "at capacity", "usage limit", "529")):
            case["final"] = False
        done["cases"][name] = case
        with _lock:
            common.write_json(result_path, done)
            print(json.dumps({"profile": key, "case": name, "ok": case["ok"], "s": case["duration_s"],
                              "usage": case["usage"], "models": case["models_reported_by_transport"],
                              "read": f"{case.get('read_correctly')}/{case.get('asked')}" if px else None,
                              "error": error}, ensure_ascii=False)[:700], flush=True)
    base = (done["cases"].get("text_only") or {}).get("usage") or {}
    for name, case in done["cases"].items():
        if case.get("image_px") and case.get("usage") and base:
            case["image_tokens_measured"] = (case["usage"].get("input_tokens") or 0) - (base.get("input_tokens") or 0)
            case["image_tokens_note"] = "прирост входа относительно вызова без изображения; тексты запросов разной длины — погрешность до нескольких десятков токенов"
    common.write_json(result_path, done)
    return done


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profiles", default=",".join(common.PROFILES))
    ap.add_argument("--quick", action="store_true", help="только доступность: без изображения и 512×512")
    ap.add_argument("--concurrency", type=int, default=6)
    args = ap.parse_args()
    common.pin_binaries()
    kit = common.kit()
    out = kit / "availability"
    images_dir = out / "probe_images"
    images_dir.mkdir(parents=True, exist_ok=True)
    journal = Journal(out, experiment_id=common.EXPERIMENT_ID, config_id="availability", run_id="availability",
                      series="availability", blobs=kit / "blobs",
                      context={"repo": common.repo_state(), "profiles": args.profiles, "quick": args.quick}).start(reason="probe")
    rows = [row for row in common.REQUESTED if row["profile"] in args.profiles.split(",")]
    try:
        with cf.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            futures = {pool.submit(probe_profile, row, out, images_dir, journal, args.quick): row for row in rows}
            for future in cf.as_completed(futures):
                try:
                    future.result()
                except Exception as exc:  # noqa: BLE001
                    print(json.dumps({"profile": futures[future]["profile"], "crashed": f"{type(exc).__name__}: {exc}"},
                                     ensure_ascii=False), flush=True)
    finally:
        journal.stop()


if __name__ == "__main__":
    main()
