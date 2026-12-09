"""Этап 0 гибридного метода: сколько запросов и токенов дали бы текстовый и графический потоки.

Модель не вызывается. Вход — подготовленные исходники готового стандартного прогона V3
(``<run>/project_change_v3/source``) и его карта соответствий (``project_change_v3_semantic_map.json``).

Что считается:
* текстовый поток каждой стороны (текст, таблицы, описания чертежей; штамп — заголовок страницы);
* порции при нескольких бюджетах; запросы текстового Mapper и текстового Miner:
  - «OLD целиком» — если весь текст OLD помещается в одну порцию;
  - «по карте» — пары порций, которые связала бы карта стандартного прогона (заменитель
    ещё не построенного текстового Mapper);
  - «верхняя граница» — все пары порций OLD×NEW;
* графический поток: изображения (кропы, страница целиком, тайлы) тех областей карты, где
  графика есть с обеих сторон, без текстового слоя страниц.

Оценка токенов — правило движка (байты UTF-8 / 2 для текста, патчи 32 px для изображений Codex),
то есть осторожная, а не счёт токенизатора. Фактические расходы стандартного прогона берутся из его state.json.

Запуск: python stage0_measure.py --pair <имя> <каталог прогона> [--pair ...] --out <results>
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from backend.app.services.project_change_v3 import text_stream as ts  # noqa: E402
from backend.app.services.project_change_v3.transport import image_info  # noqa: E402

BUDGETS = (40_000, 60_000, 80_000)
REQUEST_OVERHEAD = 6_000  # промпт и схема ответа: оценка по нынешним промптам Miner (2–5 КБ) со схемой


def codex_image_tokens(px):
    w, h = px
    return (((w + 31) // 32 * ((h + 31) // 32)) * 6 + 4) // 5 + 256


def rebase(ref: str, source_dir: Path) -> Path:
    marker = "/project_change_v3/source/"
    return source_dir / ref.split(marker, 1)[1] if marker in ref else Path(ref)


def page_graphics(source_dir: Path, side: str) -> dict[int, dict]:
    """Изображения страницы, как их видит Miner: кропы графики, страница целиком при графике, тайлы."""
    out = {}
    for path in sorted((source_dir / side.lower()).glob("p*/page.json")):
        rec = json.loads(path.read_text(encoding="utf-8"))
        refs = [b["graphic_crop_ref"] for b in rec["blocks"] if b.get("graphic_crop_ref")]
        has_graphic = any(b.get("modality") == "GRAPHIC" for b in rec["blocks"])
        if has_graphic and rec.get("full_page_ref"):
            refs.append(rec["full_page_ref"])
        refs += [t["ref"] for t in rec.get("legible_tiles") or []]
        tokens, missing = 0, 0
        for ref in refs:
            p = rebase(ref, source_dir)
            if not p.exists():
                missing += 1
                continue
            tokens += codex_image_tokens(image_info(str(p))["px"])
        out[int(rec["physical_page"])] = {"graphic": has_graphic, "images": len(refs), "tokens": tokens,
                                          "missing": missing}
    return out


def portion_of_pages(portions):
    where = {}
    for portion in portions:
        for page in portion.page_numbers:
            where.setdefault(page, set()).add(portion.index)
    return where


def measure_pair(name: str, run_dir: Path) -> dict:
    source = run_dir / "project_change_v3" / "source"
    old, new = ts.load_side(source, "OLD"), ts.load_side(source, "NEW")
    smap_path = run_dir / "project_change_v3_semantic_map.json"
    regions = json.loads(smap_path.read_text(encoding="utf-8"))["regions"] if smap_path.exists() else []
    state = json.loads((run_dir / "state.json").read_text(encoding="utf-8"))
    usage = ((state.get("provenance") or {}).get("usage_total") or state.get("usage_total") or {})
    result = {"pair": name, "run_dir": str(run_dir), "standard_run": {
        "model_calls": state.get("model_calls"), "input_tokens": usage.get("input_tokens"),
        "output_tokens": usage.get("output_tokens")},
        "old": ts.side_summary(old), "new": ts.side_summary(new), "map_regions": len(regions), "budgets": {}}

    for budget in BUDGETS:
        po, pn = ts.make_portions(old, budget), ts.make_portions(new, budget)
        old_where, new_where = portion_of_pages(po), portion_of_pages(pn)
        tok_o = {p.index: p.tokens for p in po}
        tok_n = {p.index: p.tokens for p in pn}
        routed = set()
        for r in regions:
            for a in r.get("old_pages") or []:
                for b in r.get("new_pages") or []:
                    for i in old_where.get(int(a), ()):
                        for j in new_where.get(int(b), ()):
                            routed.add((i, j))

        def cost(pairs):
            pairs = list(pairs)
            return {"calls": len(pairs), "input_tokens": sum(tok_o[i] + tok_n[j] + REQUEST_OVERHEAD for i, j in pairs)}

        result["budgets"][budget] = {
            "old_portions": len(po), "new_portions": len(pn),
            "max_portion_tokens": max(p.tokens for p in [*po, *pn]),
            "old_whole_fits": len(po) == 1,
            "text_by_map": cost(sorted(routed)),
            "text_upper_bound": cost((i, j) for i in tok_o for j in tok_n),
        }

    g_old, g_new = page_graphics(source, "OLD"), page_graphics(source, "NEW")
    calls, tokens, once = 0, 0, set()
    for r in regions:
        op = [int(a) for a in r.get("old_pages") or [] if g_old.get(int(a), {}).get("graphic")]
        np_ = [int(b) for b in r.get("new_pages") or [] if g_new.get(int(b), {}).get("graphic")]
        if not op or not np_:
            continue
        t = sum(g_old[a]["tokens"] for a in op) + sum(g_new[b]["tokens"] for b in np_)
        n = max(1, math.ceil(t / (196_000 - REQUEST_OVERHEAD)))
        calls += n
        tokens += t + n * REQUEST_OVERHEAD
        once |= {("OLD", a) for a in op} | {("NEW", b) for b in np_}
    # Упаковка «по новой странице»: страница NEW с графикой идёт один раз вместе со всеми
    # сопоставленными ей страницами OLD с графикой; соседние NEW с тем же набором OLD
    # складываются в один запрос, пока помещаются в бюджет.
    olds_of: dict[int, set[int]] = {}
    for r in regions:
        op = {int(a) for a in r.get("old_pages") or [] if g_old.get(int(a), {}).get("graphic")}
        for b in r.get("new_pages") or []:
            if op and g_new.get(int(b), {}).get("graphic"):
                olds_of.setdefault(int(b), set()).update(op)
    cap = 196_000 - REQUEST_OVERHEAD
    packed_calls, packed_tokens, batch_new, batch_old = 0, 0, [], set()

    def batch_cost(news, olds):
        return sum(g_new[b]["tokens"] for b in news) + sum(g_old[a]["tokens"] for a in olds)

    def flush():
        nonlocal packed_calls, packed_tokens, batch_new, batch_old
        if batch_new:
            t = batch_cost(batch_new, batch_old)
            n = max(1, math.ceil(t / cap))
            packed_calls += n
            packed_tokens += t + n * REQUEST_OVERHEAD
        batch_new, batch_old = [], set()

    for b in sorted(olds_of):
        if batch_new and batch_cost([*batch_new, b], batch_old | olds_of[b]) > cap:
            flush()
        batch_new.append(b)
        batch_old |= olds_of[b]
    flush()
    material = sum(v["tokens"] for v in g_old.values()) + sum(v["tokens"] for v in g_new.values())
    result["graphic"] = {
        "pages_with_graphic": {"old": sum(v["graphic"] for v in g_old.values()),
                               "new": sum(v["graphic"] for v in g_new.values())},
        "images": sum(v["images"] for v in [*g_old.values(), *g_new.values()]),
        "missing_images": sum(v["missing"] for v in [*g_old.values(), *g_new.values()]),
        "material_once_tokens": material,
        "by_map_both_sides": {"regions_calls": calls, "input_tokens": tokens, "pages_involved": len(once)},
        "packed_by_new_page": {"calls": packed_calls, "input_tokens": packed_tokens,
                               "new_pages": len(olds_of)},
    }
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pair", nargs=2, action="append", metavar=("NAME", "RUN_DIR"), required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    rows = [measure_pair(name, Path(run)) for name, run in args.pair]
    (out / "stage0_measure.json").write_text(json.dumps(rows, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(rows, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
