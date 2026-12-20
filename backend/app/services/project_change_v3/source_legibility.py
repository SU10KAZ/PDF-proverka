"""Legible sources for large sheets (3.30.0, ``PROJECT_COMPARISON_V3_LEGIBLE_SOURCES=1``; off by default).

A drawing sheet of several A1 lengths is rendered by the source package at most 1800 px wide: its
lettering becomes 2–4 px high and no model can read it.  This module decides from the PAGE ITSELF what a
reader needs — nothing here knows an object, a sheet number or a designation:

* the PDF text layer of the page, line by line with coordinates in the displayed (rotated) page;
* an estimate of legibility: the main font height in pixels on the best image the package already has;
* when that height is below the threshold — fragments (tiles) of the page at a legible scale, with an
  overlap, in the displayed orientation, each labelled with its area and the source block it belongs to;
* for a sheet without a text layer the font is unknown: typical drawing lettering is assumed, and when
  the sheet is a scan its own resolution limits the scale (enlarging a scan adds no information).

The text layer is a strong source, not the truth: every consumer is told to compare it with the image.
Nothing is corrected here.  The same material goes to the Miner and to the source verification.

What a call receives is bounded by its input budget: when a region does not fit, the planner lowers the
level of the heaviest pages (``PageLevels``) before it gives up — coordinates first, then the layer,
then the tiles — and the choice is recorded.
"""
from __future__ import annotations

import os
import re
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

LEGIBLE_SOURCES_ENV = "PROJECT_COMPARISON_V3_LEGIBLE_SOURCES"
LEGIBILITY_VERSION = "projectchange_v3_legible_sources/1"
TEXT_LAYER_PREFIX = "pdf_text_layer_"
TILE_KIND = "LEGIBLE_TILE"

# What a call gets for one page, from everything to nothing (the planner goes down only when forced).
LEVEL_FULL, LEVEL_LAYER_TEXT, LEVEL_TILES_ONLY, LEVEL_LAYER_ONLY, LEVEL_NONE = 0, 1, 2, 3, 4
LEVEL_NAMES = {LEVEL_FULL: "tiles+layer_with_coordinates", LEVEL_LAYER_TEXT: "tiles+layer_text",
               LEVEL_TILES_ONLY: "tiles_only", LEVEL_LAYER_ONLY: "layer_text_only", LEVEL_NONE: "none"}


def enabled() -> bool:
    from . import mixed
    return os.environ.get(LEGIBLE_SOURCES_ENV, "1" if mixed.enabled() else "0").strip() == "1"


@dataclass(frozen=True)
class Policy:
    """Thresholds of the packing; every value can be overridden per process for measured experiments."""
    target_font_px: float = 12.0      # main font height on a tile
    min_font_px: float = 9.0          # below it on the best existing image the page needs tiles
    assumed_font_pt: float = 7.0      # sheet without a text layer: typical drawing lettering (2.5 mm)
    min_plausible_font_pt: float = 2.0  # smaller lettering is not meant to be read (hatch marks, hidden text)
    max_tile_px_per_pt: float = 4.0   # 288 dpi: a finer scale reads nothing new and multiplies the tiles
    max_tiles_per_page: int = 48      # above it the scale is reduced and the limit is reported
    tile_max_px: int = 1568
    overlap_px: int = 150
    min_layer_words: int = 30
    layer: str = "bbox"               # bbox | center | text — how a text-layer line carries its place
    skip_blank_tiles: bool = False
    start_level: int = LEVEL_FULL

    def summary(self) -> dict[str, Any]:
        return {"version": LEGIBILITY_VERSION, **asdict(self)}


_ENV_FIELDS = {
    "target_font_px": ("PROJECT_COMPARISON_V3_LEGIBLE_TARGET_FONT_PX", float),
    "min_font_px": ("PROJECT_COMPARISON_V3_LEGIBLE_MIN_FONT_PX", float),
    "assumed_font_pt": ("PROJECT_COMPARISON_V3_LEGIBLE_ASSUMED_FONT_PT", float),
    "min_plausible_font_pt": ("PROJECT_COMPARISON_V3_LEGIBLE_MIN_PLAUSIBLE_FONT_PT", float),
    "max_tile_px_per_pt": ("PROJECT_COMPARISON_V3_LEGIBLE_MAX_TILE_PX_PER_PT", float),
    "max_tiles_per_page": ("PROJECT_COMPARISON_V3_LEGIBLE_MAX_TILES_PER_PAGE", int),
    "tile_max_px": ("PROJECT_COMPARISON_V3_LEGIBLE_TILE_MAX_PX", int),
    "overlap_px": ("PROJECT_COMPARISON_V3_LEGIBLE_OVERLAP_PX", int),
    "layer": ("PROJECT_COMPARISON_V3_LEGIBLE_LAYER", str),
    "skip_blank_tiles": ("PROJECT_COMPARISON_V3_LEGIBLE_SKIP_BLANK_TILES", lambda v: v.strip() == "1"),
    "start_level": ("PROJECT_COMPARISON_V3_LEGIBLE_START_LEVEL", int),
}


def policy() -> Policy:
    values: dict[str, Any] = {}
    for name, (env, cast) in _ENV_FIELDS.items():
        raw = os.environ.get(env, "").strip()
        if raw:
            values[name] = cast(raw)
    result = Policy(**values)
    if result.layer not in {"bbox", "center", "text"}:
        raise ValueError("PROJECT_COMPARISON_V3_LEGIBLE_LAYER must be bbox, center or text")
    if not (0 < result.min_font_px <= result.target_font_px and result.tile_max_px > 2 * result.overlap_px >= 0
            and result.start_level in LEVEL_NAMES and result.min_plausible_font_pt > 0
            and result.max_tile_px_per_pt > 0 and result.max_tiles_per_page >= 1):
        raise ValueError("invalid legible-source policy")
    return result


# ---------------------------------------------------------------- reading the page

def _layer_lines(page: Any) -> list[tuple[tuple[float, float, float, float], str]]:
    """Lines of the text layer with boxes normalised to the DISPLAYED page (the layer is unrotated)."""
    import fitz

    width, height = page.rect.width, page.rect.height
    lines = []
    for block in page.get_text("dict")["blocks"]:
        for line in block.get("lines", []):
            text = "".join(span["text"] for span in line["spans"]).strip()
            if not text:
                continue
            rect = fitz.Rect(line["bbox"]) * page.rotation_matrix
            rect.normalize()
            lines.append(((rect.x0 / width, rect.y0 / height, rect.x1 / width, rect.y1 / height), text))
    return lines


def dominant_font_pt(page: Any, min_plausible: float = 0.0) -> float | None:
    """The font size most of the lettering is set in; lettering below ``min_plausible`` is not counted.

    Measured on a real sheet (object 272, drainage volume): 1 152 characters of 0.1 pt marks inside a
    hatch outnumbered the 7–9 pt lettering of the drawing, and the scale chosen for them asked for
    tens of thousands of tiles per sheet.
    """
    sizes: dict[float, int] = {}
    for block in page.get_text("dict")["blocks"]:
        for line in block.get("lines", []):
            for span in line["spans"]:
                size = round(span["size"], 1)
                if size >= min_plausible:
                    sizes[size] = sizes.get(size, 0) + len(span["text"].strip())
    return max(sizes, key=sizes.get) if sizes else None


def tile_grid(total_px: float, pol: Policy) -> tuple[int, float]:
    """Number of tiles along one side and the size of a tile, with the overlap."""
    if total_px <= pol.tile_max_px:
        return 1, total_px
    count = -(-int(total_px - pol.overlap_px) // (pol.tile_max_px - pol.overlap_px))
    return count, (total_px + (count - 1) * pol.overlap_px) / count


def bounded_tile_scale(width_pt: float, height_pt: float, scale: float, pol: Policy) -> tuple[float, str | None]:
    """The scale of the tiles within the limits of the policy, and which limit was applied (if any)."""
    limit = None
    if scale > pol.max_tile_px_per_pt:
        scale, limit = pol.max_tile_px_per_pt, "MAX_TILE_PX_PER_PT"

    def count(value: float) -> int:
        return tile_grid(width_pt * value, pol)[0] * tile_grid(height_pt * value, pol)[0]

    for _ in range(60):
        tiles = count(scale)
        if tiles <= pol.max_tiles_per_page:
            break
        scale = round(scale * max(0.5, (pol.max_tiles_per_page / tiles) ** 0.5 * 0.98), 3)
        limit = "MAX_TILES_PER_PAGE"
    return scale, limit


def text_layer_id(side: str, page_no: int) -> str:
    return f"{TEXT_LAYER_PREFIX}{side.lower()}_p{page_no:03d}"


def text_layer(page: Any, side: str, page_no: int, pol: Policy) -> dict[str, Any] | None:
    """The page's text layer as a source block, or None when the page has no usable layer."""
    if len(page.get_text("words")) < pol.min_layer_words:
        return None
    lines = _layer_lines(page)
    return {
        "block_id": text_layer_id(side, page_no),
        "modality": "TEXT", "source_block_type": "pdf_text_layer", "md_block_type": "",
        "text_source": "PDF_TEXT_LAYER", "bbox": [0, 0, 1, 1],
        "coord_space": "PAGE_ROTATED_NORM; строка = x0,y0,x1,y1|текст",
        "structured_md": "\n".join(f"{b[0]:.3f},{b[1]:.3f},{b[2]:.3f},{b[3]:.3f}|{text}" for b, text in lines),
        "tables": [], "existing_description": "", "graphic_crop_ref": "", "graphic_crop_sha256": "",
    }


def layer_for_level(block: dict[str, Any], level: int, pol: Policy) -> dict[str, Any] | None:
    """The stored layer (full boxes) in the form a call of this level receives."""
    if level in (LEVEL_TILES_ONLY, LEVEL_NONE):
        return None
    form = "text" if level in (LEVEL_LAYER_TEXT, LEVEL_LAYER_ONLY) else pol.layer
    if form == "bbox":
        return block
    rows = []
    for line in str(block.get("structured_md") or "").splitlines():
        coords, _, text = line.partition("|")
        if form == "text":
            rows.append(text)
        else:
            x0, y0, x1, y1 = (float(v) for v in coords.split(","))
            rows.append(f"{(x0 + x1) / 2:.2f},{(y0 + y1) / 2:.2f}|{text}")
    space = {"text": "строка = текст (без координат)", "center": "PAGE_ROTATED_NORM; строка = x,y центра|текст"}[form]
    return {**block, "coord_space": space, "structured_md": "\n".join(rows)}


def scan_resolution(page: Any) -> float | None:
    """Pixels per point of the raster that covers the page (None: the page is not a scan)."""
    import fitz

    area = page.rect.width * page.rect.height
    best = None
    for info in page.get_image_info():
        box = fitz.Rect(info["bbox"])
        if box.get_area() >= 0.5 * area and box.width > 0:
            best = max(best or 0.0, info["width"] / box.width)
    return best


def assess(page: Any, blocks: list[dict[str, Any]], has_layer: bool, pol: Policy) -> dict[str, Any]:
    """Is the main lettering legible on the best image the source package already has?"""
    width, height = page.rect.width, page.rect.height
    best = 1800 / max(width, height)                      # the full-page image of the package
    for block in blocks:
        if block.get("modality") == "GRAPHIC" and block.get("graphic_crop_ref"):
            bw = (block["bbox"][2] - block["bbox"][0]) * width
            bh = (block["bbox"][3] - block["bbox"][1]) * height
            if bw * bh >= 0.3 * width * height:          # a crop of a large graphic block (package rule)
                best = max(best, min(1800 / max(bw, bh), 3.0))
    measured = dominant_font_pt(page, pol.min_plausible_font_pt) if has_layer else None
    font = measured or pol.assumed_font_pt
    scale = round(pol.target_font_px / font, 2)
    native = None if has_layer else scan_resolution(page)
    limited = native is not None and native < scale
    wanted = round(min(scale, native), 2) if limited else scale
    bounded, limit = bounded_tile_scale(width, height, wanted, pol)
    return {
        "version": LEGIBILITY_VERSION, "text_layer": "PRESENT" if has_layer else "ABSENT",
        "font_pt": font, "font_source": "TEXT_LAYER" if measured else "ASSUMED",
        "best_existing_px_per_pt": round(best, 3), "font_px_existing": round(font * best, 1),
        "needs_tiles": font * best < pol.min_font_px,
        "tile_px_per_pt": bounded,
        # A scan cannot be read better than it was scanned: the limit is reported, never hidden.
        **({"scan_native_px_per_pt": round(native, 2), "limited_by_scan_resolution": limited}
           if native is not None else {}),
        # So is a limit of the policy: the lettering on the tiles is then smaller than the target.
        **({"tile_scale_limited_by": limit, "tile_px_per_pt_wanted": wanted,
            "font_px_on_tile": round(font * bounded, 1)} if limit else {}),
    }


def render_tiles(page: Any, side: str, page_no: int, blocks: list[dict[str, Any]], out_dir: Path,
                 scale: float, pol: Policy) -> list[dict[str, Any]]:
    """Tiles of the whole displayed page at ``scale`` px/pt, with an overlap."""
    import fitz

    width_pt, height_pt = page.rect.width, page.rect.height
    width_px, height_px = width_pt * scale, height_pt * scale

    cols, tile_w = tile_grid(width_px, pol)
    rows, tile_h = tile_grid(height_px, pol)
    if cols * rows > pol.max_tiles_per_page:
        raise ValueError(f"tile grid {rows}x{cols} exceeds the limit of the policy ({pol.max_tiles_per_page})")
    graphic = [b for b in blocks if b.get("modality") == "GRAPHIC"]
    out_dir.mkdir(parents=True, exist_ok=True)
    result = []
    for r in range(rows):
        for c in range(cols):
            x0 = c * (tile_w - pol.overlap_px) if cols > 1 else 0
            y0 = r * (tile_h - pol.overlap_px) if rows > 1 else 0
            clip = fitz.Rect(x0 / scale, y0 / scale, min(width_pt, (x0 + tile_w) / scale),
                             min(height_pt, (y0 + tile_h) / scale))
            pix = page.get_pixmap(matrix=fitz.Matrix(scale, scale), clip=clip, alpha=False)
            if pol.skip_blank_tiles and pix.is_unicolor:
                continue
            name = f"tile_{side.lower()}_p{page_no:03d}_r{r + 1}c{c + 1}.png"
            pix.save(out_dir / name)
            bbox = [round(clip.x0 / width_pt, 4), round(clip.y0 / height_pt, 4),
                    round(clip.x1 / width_pt, 4), round(clip.y1 / height_pt, 4)]

            def overlap(block: dict[str, Any]) -> float:
                bx = block["bbox"]
                w = max(0.0, min(bbox[2], bx[2]) - max(bbox[0], bx[0]))
                h = max(0.0, min(bbox[3], bx[3]) - max(bbox[1], bx[1]))
                return w * h / ((bbox[2] - bbox[0]) * (bbox[3] - bbox[1]))

            parent = max(graphic, key=overlap) if graphic else None
            result.append({
                "ref": str(out_dir / name), "name": name, "size_px": [pix.width, pix.height],
                "bbox": bbox, "px_per_pt": scale, "grid": f"r{r + 1}c{c + 1} из {rows}x{cols}",
                "block_id": parent["block_id"] if parent and overlap(parent) >= 0.5 else "",
            })
    return result


def prepare_page(page: Any, side: str, page_no: int, record: dict[str, Any], page_dir: Path,
                 pol: Policy | None = None) -> None:
    """Add the legibility assessment, the text layer and (when needed) tiles to a page record."""
    from .source_prep import sha256_file

    pol = pol or policy()
    from . import mixed
    layer = None if mixed.enabled() else text_layer(page, side, page_no, pol)
    assessment = assess(page, record["blocks"], layer is not None, pol)
    tiles: list[dict[str, Any]] = []
    if assessment["needs_tiles"]:
        tiles = render_tiles(page, side, page_no, record["blocks"], page_dir / "legible",
                             assessment["tile_px_per_pt"], pol)
        for tile in tiles:
            tile["sha256"] = sha256_file(tile["ref"])
    record["legibility"] = {**assessment, "tiles": len(tiles),
                            "text_layer_lines": (layer["structured_md"].count("\n") + 1) if layer else 0}
    if layer is not None:
        record["pdf_text_layer_block"] = layer
    if tiles:
        record["legible_tiles"] = tiles


# ---------------------------------------------------------------- what a call receives

class PageLevels:
    """Level of every page for the calls of one run; lowered only when a call does not fit."""

    def __init__(self, start: int = LEVEL_FULL):
        self.start = start
        self.levels: dict[tuple[str, int], int] = {}
        self.events: list[dict[str, Any]] = []

    def get(self, side: str, page_no: int) -> int:
        return self.levels.get((side, int(page_no)), self.start)

    def lower(self, side: str, page_no: int, reason: str) -> bool:
        current = self.get(side, page_no)
        if current >= LEVEL_NONE:
            return False
        self.levels[(side, int(page_no))] = current + 1
        self.events.append({"side": side, "physical_page": int(page_no), "from": LEVEL_NAMES[current],
                            "to": LEVEL_NAMES[current + 1], "reason": reason})
        return True

    def report(self) -> dict[str, Any]:
        return {"start_level": LEVEL_NAMES[self.start],
                "lowered_pages": [{"side": side, "physical_page": page, "level": LEVEL_NAMES[level]}
                                  for (side, page), level in sorted(self.levels.items())],
                "events": list(self.events)}


# Levels of a run, by its work directory: the Miner calls of a run are made from worker threads.
_RUN_LEVELS: dict[str, PageLevels] = {}


def use_levels(work_dir: Path | str, levels: PageLevels | None) -> None:
    key = str(Path(work_dir).resolve())
    if levels is None:
        _RUN_LEVELS.pop(key, None)
    else:
        _RUN_LEVELS[key] = levels


def levels_for(work_dir: Path | str | None) -> PageLevels | None:
    return None if work_dir is None else _RUN_LEVELS.get(str(Path(work_dir).resolve()))


def page_weight(record: dict[str, Any], level: int) -> int:
    """Rough cost of the legible material of a page at a level (only to choose which page to lower)."""
    tiles = 0 if level in (LEVEL_LAYER_ONLY, LEVEL_NONE) else sum(
        t["size_px"][0] * t["size_px"][1] // 850 for t in record.get("legible_tiles") or [])
    layer = record.get("pdf_text_layer_block")
    chars = 0 if not layer or level in (LEVEL_TILES_ONLY, LEVEL_NONE) else len(layer["structured_md"])
    return tiles + (chars if level == LEVEL_FULL else chars // 2)


def lower_heaviest(levels: PageLevels, records: list[dict[str, Any]], reason: str) -> bool:
    """Lower by one level the page whose legible material costs most; False when nothing is left."""
    candidates = [(page_weight(r, levels.get(r["side"], r["physical_page"])), r) for r in records]
    candidates = [(w, r) for w, r in candidates if w > 0]
    if not candidates:
        return False
    _weight, record = max(candidates, key=lambda item: item[0])
    return levels.lower(record["side"], int(record["physical_page"]), reason)


def page_view(record: dict[str, Any], pol: Policy | None = None, *, work_dir: Path | str | None = None
              ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """A page record as a model sees it, plus the labelled tiles of the page (may be empty)."""
    stored = {"legibility", "pdf_text_layer_block", "legible_tiles"}
    page = {key: value for key, value in record.items() if key not in stored}
    if "legibility" not in record:
        return page, []
    pol = pol or policy()
    levels = levels_for(work_dir)
    level = levels.get(record["side"], record["physical_page"]) if levels is not None else pol.start_level
    block = record.get("pdf_text_layer_block")
    shown = layer_for_level(block, level, pol) if block else None
    page["pdf_text_layer"] = "PRESENT" if shown else ("ABSENT" if block is None else "NOT_INCLUDED")
    if shown:
        page["blocks"] = [*page["blocks"], shown]
    assessment = record["legibility"]
    if assessment.get("limited_by_scan_resolution"):
        page["legibility_note"] = (f"Скан: собственное разрешение {assessment['scan_native_px_per_pt']} px/pt; "
                                   "увеличение не добавляет деталей.")
    tiles = []
    if level not in (LEVEL_LAYER_ONLY, LEVEL_NONE):
        for tile in record.get("legible_tiles") or []:
            tiles.append({"path": tile["ref"], "label": {
                "side": record["side"], "physical_page": record["physical_page"], "kind": TILE_KIND,
                "block_id": tile["block_id"], "bbox": tile["bbox"], "px_per_pt": tile["px_per_pt"],
                "grid": tile["grid"], "ref": tile["name"]}})
    return page, tiles


# ---------------------------------------------------------------- evidence read from the layer

def _squash(text: Any) -> str:
    return re.sub(r"\s+", "", str(text or "")).casefold()


def normalize_legible_evidence(answer: dict[str, Any], pages_by_key: dict[tuple[str, int], dict[str, Any]]
                               ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Evidence read from a tile or from the text layer is bound to the source package, losing nothing.

    The source package knows blocks; tiles and the text layer are views of the same page.  A model that
    read a value on a tile names the tile where the block's own crop is expected (measured: gpt-6.1-sol
    does it in every such card), and a model may cite the text layer as if it were a block.  Neither is
    an error of reading, so neither may cost a rejected answer:

    * a tile named in ``crop_ref`` — or cited by its frame in ``bbox`` — is kept in ``evidence_role``
      («[фрагмент tile_…]»); ``crop_ref`` and ``bbox`` become those of the cited block, as the source
      package defines it;
    * evidence cited as the text layer goes to the block that contains the quoted line — else to the
      largest graphic block of the page — and its role says «[текстовый слой PDF]».
    The quoted fragment is never edited and the shape of an evidence item stays that of the Miner schema.
    """
    changes: list[dict[str, Any]] = []
    for owner_key, id_key in (("projectchanges", "projectchange_id"), ("unresolved_hints", "hint_id")):
        for owner in answer.get(owner_key) or []:
            for item in owner.get("evidence_items") or []:
                record = pages_by_key.get((str(item.get("side")), int(item.get("physical_page") or 0))) or {}
                blocks = record.get("blocks") or []
                if not blocks:
                    continue
                if str(item.get("block_id") or "").startswith(TEXT_LAYER_PREFIX):
                    target, how = None, "LARGEST_BLOCK_OF_PAGE"
                    needle = _squash(item.get("relevant_fragment"))
                    layer = record.get("pdf_text_layer_block")
                    if layer and needle:
                        for line in layer["structured_md"].splitlines():
                            coords, _, text = line.partition("|")
                            squashed = _squash(text)
                            if squashed and (squashed in needle or needle in squashed):
                                x0, y0, x1, y1 = (float(v) for v in coords.split(","))
                                cx, cy = (x0 + x1) / 2, (y0 + y1) / 2
                                inside = [b for b in blocks if b["bbox"][0] <= cx <= b["bbox"][2]
                                          and b["bbox"][1] <= cy <= b["bbox"][3]]
                                if inside:
                                    target = min(inside, key=_area)
                                    how = "BLOCK_CONTAINING_THE_LAYER_LINE"
                                    break
                    if target is None:
                        target = max([b for b in blocks if b.get("modality") == "GRAPHIC"] or blocks, key=_area)
                    changes.append({"owner": owner.get(id_key), "kind": "TEXT_LAYER_CITED_AS_BLOCK",
                                    "from_block": item["block_id"], "to_block": target["block_id"], "rule": how})
                    item["block_id"] = target["block_id"]
                    item["block_type"] = target["modality"]
                    item["bbox"] = list(target["bbox"])
                    item["crop_ref"] = target.get("graphic_crop_ref") or ""
                    item["evidence_role"] = _with_mark(item.get("evidence_role"), LAYER_MARK)
                    continue
                block = next((b for b in blocks if b.get("block_id") == item.get("block_id")), None)
                if block is None:
                    continue
                tiles = record.get("legible_tiles") or []
                named = Path(str(item.get("crop_ref") or "")).name
                tile = next((t for t in tiles if t["name"] == named), None) if named else None
                kind = "TILE_NAMED_AS_CROP"
                if tile is None and item.get("bbox") != block.get("bbox"):
                    # Measured on gpt-6.1-sol: the place of the evidence is given as the frame of the tile.
                    tile = next((t for t in tiles if _same_box(t.get("bbox"), item.get("bbox"))), None)
                    kind = "TILE_FRAME_AS_BBOX"
                if tile is None:
                    continue
                expected = (block.get("graphic_crop_ref") or "") if block.get("modality") == "GRAPHIC" else ""
                changes.append({"owner": owner.get(id_key), "kind": kind, "block": block["block_id"],
                                "tile": tile["name"], "cited_bbox": item.get("bbox")})
                item["evidence_role"] = _with_mark(item.get("evidence_role"), f"[фрагмент {Path(tile['name']).stem}]")
                item["crop_ref"] = expected
                item["bbox"] = list(block["bbox"])           # the tile stays named in the role; the place is the block
    return answer, changes


def _same_box(a: Any, b: Any, tolerance: float = 0.002) -> bool:
    try:
        return len(a) == 4 and len(b) == 4 and all(abs(float(x) - float(y)) <= tolerance for x, y in zip(a, b))
    except (TypeError, ValueError):
        return False


LAYER_MARK = "[текстовый слой PDF]"
TILE_MARK_RE = re.compile(r"\[фрагмент (tile_[a-z]+_p\d+_r\d+c\d+)\]")


def _with_mark(role: Any, mark: str) -> str:
    role = str(role or "").strip()
    return role if mark in role else f"{mark} {role}".strip()


def cited_tiles(evidence_items: list[dict[str, Any]]) -> set[str]:
    """Names of the tiles the evidence of a card was read on (from the marks left by the normalisation)."""
    return {match.group(1) + ".png" for item in evidence_items or []
            for match in TILE_MARK_RE.finditer(str(item.get("evidence_role") or ""))}


def _area(block: dict[str, Any]) -> float:
    return (block["bbox"][2] - block["bbox"][0]) * (block["bbox"][3] - block["bbox"][1])
