"""Prepare generic OLD/NEW structured source packages for ProjectChange V3."""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

from . import sheet_identity, source_legibility, toc_register
from .contracts import SOURCE_PACKAGING_VERSION

_BLOCK_HDR = re.compile(r"^### BLOCK #(\d+) \[([^]]+)\]: (\S+)\s*$", re.M)
_TABLE_RE = re.compile(r"(?:^\s*\|.*\|\s*$\n?)+", re.M)


def sha256_file(path: Path | str) -> str:
    data = Path(path).read_bytes()
    return hashlib.sha256(data).hexdigest()


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def parse_md_blocks(path: Path, *, types: dict[str, str] | None = None) -> dict[str, str]:
    text = path.read_text(encoding="utf-8")
    matches = list(_BLOCK_HDR.finditer(text))
    result: dict[str, str] = {}
    for index, match in enumerate(matches):
        if types is not None:
            types[match.group(3)] = match.group(2).upper()
        end = matches[index + 1].start() if index + 1 < len(matches) else len(text)
        body = text[match.end() : end]
        marker = re.search(r"^## Page \d+\s*$", body, re.M)
        if marker:
            body = body[: marker.start()]
        result[match.group(3)] = "\n".join(
            line
            for line in body.splitlines()
            if not line.startswith(("> **Created:", "> **Crop:", "> **Stamp:"))
        ).strip()
    return result


class SourcePreparationError(ValueError):
    """Source package violates the frozen V3 packaging contract (fail closed)."""


def parse_page_stamps(path: Path) -> dict[int, str]:
    """Read exported stamp metadata only from its physical MD page.

    Repeated metadata is deduplicated; differing records remain verbatim.
    Document-level metadata must never leak into a different assembly sheet.
    """
    pages: dict[int, list[str]] = {}
    page = None
    for line in path.read_text(encoding="utf-8").splitlines():
        heading = re.match(r"^## Page (\d+)(?:\s|$)", line)
        if heading:
            page = int(heading.group(1))
        stamp = re.match(r"^\s*(?:>\s*)?\*\*Stamp:\*\*\s*(.*)$", line)
        if page is not None and stamp and stamp.group(1).strip():
            value = stamp.group(1).strip()
            values = pages.setdefault(page, [])
            if value not in values:
                values.append(value)
    return {page: "\n".join(values) for page, values in pages.items()}


# Frozen V3 contract (ai_first_semantic_mapping_projectchange_v3.prepare_pair):
# a block type outside this table is an error, never a silent TEXT.
_MODALITY_BY_BLOCK_TYPE = {"text": "TEXT", "image": "GRAPHIC", "stamp": "TEXT"}


def _modality(block_type: Any, tables: list[str]) -> str:
    modality = _MODALITY_BY_BLOCK_TYPE.get(block_type) if isinstance(block_type, str) else None
    if modality is None:
        raise SourcePreparationError(f"unknown block_type {block_type!r}")
    if tables and modality == "TEXT":
        return "TABLE"
    return modality


def _block_bbox(block: dict[str, Any]) -> list[Any]:
    bbox = block.get("coords_norm")
    if not isinstance(bbox, list) or len(bbox) != 4 or not all(
        isinstance(value, (int, float)) and not isinstance(value, bool) for value in bbox
    ):
        raise SourcePreparationError(
            f"block {block.get('block_id')!r} has no valid coords_norm bbox"
        )
    return bbox


def _block_shape(block: dict[str, Any]) -> dict[str, Any]:
    # Upload polygons use normalized page coordinates. Keep the original vertices,
    # including concavities, in frozen source records and downstream viewers.
    if not any(key in block for key in ("shape_type", "polygon_points", "polygon_points_norm")):
        return {}
    points = block.get("polygon_points_norm", block.get("polygon_points"))
    return {"shape_type": block.get("shape_type") or ("polygon" if points else "rectangle"),
            "polygon_points": points}


def _block_page(block: dict[str, Any]) -> int:
    page_index = block.get("page_index")
    if not isinstance(page_index, int) or isinstance(page_index, bool) or page_index < 0:
        raise SourcePreparationError(
            f"block {block.get('block_id')!r} has no valid page_index"
        )
    return page_index + 1


def _crop_pixmap(page: Any, coords: list[float], output: Path, max_dimension: int = 1800) -> None:
    import fitz

    rect = page.rect
    clip = (
        fitz.Rect(
            coords[0] * rect.width,
            coords[1] * rect.height,
            coords[2] * rect.width,
            coords[3] * rect.height,
        )
        & rect
    )
    if clip.is_empty or clip.width <= 0 or clip.height <= 0:
        raise SourcePreparationError(f"graphic crop region is empty: {coords!r}")
    scale = min(max_dimension / max(clip.width, clip.height), 3.0)
    page.get_pixmap(matrix=fitz.Matrix(scale, scale), clip=clip, alpha=False).save(output)


def prepare_side(
    *,
    side: str,
    pdf_path: Path,
    blocks_path: Path,
    md_path: Path,
    out_dir: Path,
    register: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    import fitz

    if not pdf_path.is_file():
        raise SourcePreparationError(f"{side} pdf missing: {pdf_path}")
    if not blocks_path.is_file():
        raise SourcePreparationError(f"{side} blocks missing: {blocks_path}")
    # Markdown is mandatory (project contract and frozen V3): no empty-text fallback.
    if not md_path.is_file():
        raise SourcePreparationError(f"{side} markdown missing: {md_path}")
    blocks_payload = json.loads(blocks_path.read_text(encoding="utf-8"))
    blocks = blocks_payload.get("blocks") if isinstance(blocks_payload, dict) else None
    if not isinstance(blocks, list):
        raise SourcePreparationError(f"{side} blocks.json must be an object with a blocks list")
    try:
        md_types: dict[str, str] = {}
        md = parse_md_blocks(md_path, types=md_types)
        page_stamps = parse_page_stamps(md_path)
    except UnicodeDecodeError as exc:
        raise SourcePreparationError(f"{side} markdown is not UTF-8: {md_path}") from exc
    origin_payload: dict[str, Any] = {}
    origin_path = pdf_path.parent / "assembly_origin.json"
    if origin_path.is_file():
        try:
            loaded_origin = json.loads(origin_path.read_text(encoding="utf-8"))
            if isinstance(loaded_origin, dict) and loaded_origin.get("schema") == "project_assembly_origin/1":
                origin_payload = loaded_origin
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            origin_payload = {}
    origin_blocks = origin_payload.get("blocks") or {}
    origin_pages = {
        int(row["assembly_page"]): row
        for row in origin_payload.get("pages") or []
        if isinstance(row, dict) and isinstance(row.get("assembly_page"), int)
    }
    origin_sources = origin_payload.get("sources") or []
    doc = fitz.open(str(pdf_path))
    by_page: dict[int, list[dict[str, Any]]] = {}
    for block in blocks:
        by_page.setdefault(_block_page(block), []).append(block)

    structure: list[dict[str, Any]] = []
    pdf_sha = sha256_file(pdf_path)
    for page_no in range(1, len(doc) + 1):
        page = doc[page_no - 1]
        page_dir = out_dir / side.lower() / f"p{page_no:03d}"
        page_dir.mkdir(parents=True, exist_ok=True)
        full_page = page_dir / "full_page.png"
        scale = 1800 / max(page.rect.width, page.rect.height)
        page.get_pixmap(matrix=fitz.Matrix(scale, scale), alpha=False).save(full_page)
        rows = []
        summary = []
        for block in by_page.get(page_no, []):
            body = md.get(block["block_id"], "")
            text_source = "STRUCTURED_MD"
            stamp_metadata = block.get("block_type") == "stamp" and block["block_id"] not in md
            if stamp_metadata:
                body = page_stamps.get(page_no, "Не указано")
                text_source = "MD_PAGE_STAMP" if page_no in page_stamps else "MD_PAGE_STAMP_UNSPECIFIED"
            tables = [m.group().strip() for m in _TABLE_RE.finditer(body)]
            modality = _modality(block.get("block_type"), tables)
            if md_types.get(block["block_id"]) == "TEXT":
                modality = _modality("text", tables)
            if not stamp_metadata and modality in {"TEXT", "TABLE"} and block["block_id"] not in md:
                raise SourcePreparationError(f"{side} authoritative Markdown missing for block {block['block_id']}")
            if not stamp_metadata and modality in {"TEXT", "TABLE"} and not body:
                text_source = "STRUCTURED_MD_EMPTY"
            bbox = _block_bbox(block)
            crop_ref = ""
            if modality == "GRAPHIC":
                crop = page_dir / f"{block['block_id']}.png"
                _crop_pixmap(page, bbox, crop)
                crop_ref = str(crop)
            row = {
                "block_id": block["block_id"],
                "modality": modality,
                "source_block_type": block.get("block_type"),
                "md_block_type": md_types.get(block["block_id"], ""),
                "text_source": text_source,
                "bbox": bbox,
                **_block_shape(block),
                "structured_md": body,
                "tables": tables,
                "existing_description": body if modality == "GRAPHIC" else "",
                "graphic_crop_ref": crop_ref,
                "graphic_crop_sha256": sha256_file(crop_ref) if crop_ref else "",
            }
            if isinstance(origin_blocks.get(block["block_id"]), dict):
                row["origin"] = origin_blocks[block["block_id"]]
            rows.append(row)
            summary.append(
                {
                    "block_id": row["block_id"],
                    "modality": modality,
                    "md_block_type": row["md_block_type"],
                    "text_source": row["text_source"],
                    "bbox": row["bbox"],
                    "structured_md": body,
                    "tables": tables,
                    "graphic_crop_ref": crop_ref,
                }
            )
        record = {
            "side": side,
            "source_pdf": str(pdf_path),
            "source_pdf_sha256": pdf_sha,
            "physical_page": page_no,
            "blocks": rows,
            "full_page_ref": str(full_page),
            "full_page_sha256": sha256_file(full_page),
        }
        origin_page = origin_pages.get(page_no)
        if origin_page is not None:
            source_index = origin_page.get("source_index")
            record["origin"] = {
                "page": origin_page,
                "source": origin_sources[source_index]
                if isinstance(source_index, int) and 0 <= source_index < len(origin_sources)
                else None,
            }
        if source_legibility.enabled():
            # 3.30.0: text layer, legibility estimate and tiles of a large sheet (kept apart from ``blocks``).
            source_legibility.prepare_page(page, side, page_no, record, page_dir)
        critical_fields: list[dict[str, Any]] = []
        if sheet_identity.enabled():
            # 3.30.0: the title of the sheet in three readings (recognised stamp, PDF text layer, contents).
            stamp_row = next((r for r in rows if r["source_block_type"] == "stamp"), None)
            layer_block = record.get("pdf_text_layer_block") or source_legibility.text_layer(
                page, side, page_no, source_legibility.policy())
            critical_fields = sheet_identity.page_fields(
                stamp_text=stamp_row["structured_md"] if stamp_row else page_stamps.get(page_no, ""),
                stamp_bbox=stamp_row["bbox"] if stamp_row else None, layer_block=layer_block, register=register)
            if critical_fields:
                record["critical_fields"] = critical_fields
                if stamp_row is not None:
                    fixed = sheet_identity.corrected_text(stamp_row["structured_md"], critical_fields)
                    if fixed != stamp_row["structured_md"]:
                        stamp_row["recognised_structured_md"] = stamp_row["structured_md"]
                        stamp_row["structured_md"] = fixed
                        for item in summary:
                            if item["block_id"] == stamp_row["block_id"]:
                                item["structured_md"] = fixed
        page_json = page_dir / "page.json"
        page_json.write_text(
            json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        structure.append({"side": side, "physical_page": page_no, "blocks": summary,
                          **({"critical_fields": critical_fields} if critical_fields else {})})
    doc.close()
    return structure


def prepare_comparison_sources(
    *,
    pair_id: str,
    old_paths: dict[str, Path],
    new_paths: dict[str, Path],
    work_dir: Path,
    object_id: str | None = None,
) -> dict[str, Any]:
    """Build generic OLD/NEW structure for an arbitrary comparison pair."""
    work_dir.mkdir(parents=True, exist_ok=True)
    source_dir = work_dir / "source"
    source_dir.mkdir(parents=True, exist_ok=True)
    structure: list[dict[str, Any]] = []
    md_paths = {"OLD": Path(old_paths.get("markdown") or old_paths.get("md") or ""),
                "NEW": Path(new_paths.get("markdown") or new_paths.get("md") or "")}
    registers: dict[str, dict[str, Any]] = {}
    if toc_register.enabled() or sheet_identity.enabled():
        # 3.30.0: the contents of each side as a register of sheets, read from every contents page.
        for side, md_path in md_paths.items():
            try:
                registers[side] = toc_register.build_register(md_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError):
                registers = {}
                break
    structure.extend(
        prepare_side(
            side="OLD",
            pdf_path=Path(old_paths["pdf"]),
            blocks_path=Path(old_paths["blocks"]),
            md_path=md_paths["OLD"],
            out_dir=source_dir,
            **({"register": registers["OLD"]} if registers else {}),
        )
    )
    structure.extend(
        prepare_side(
            side="NEW",
            pdf_path=Path(new_paths["pdf"]),
            blocks_path=Path(new_paths["blocks"]),
            md_path=md_paths["NEW"],
            out_dir=source_dir,
            **({"register": registers["NEW"]} if registers else {}),
        )
    )
    # The register belongs to THIS preparation of the pair: every run starts here, so a run without the
    # flag (or with unreadable Markdown) drops whatever an earlier run of the same pair had remembered.
    toc_register.forget(pair_id)
    if registers and toc_register.enabled():
        (work_dir / "SHEET_REGISTER.json").write_text(json.dumps(registers, ensure_ascii=False, indent=2), encoding="utf-8")
        toc_register.remember(pair_id, work_dir, registers)
    structure_path = work_dir / "DOCUMENT_STRUCTURE.json"
    structure_path.write_text(
        json.dumps(structure, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    manifest = {
        "schema": "projectchange_v3_source_manifest/1",
        "pair_id": pair_id,
        "object_id": object_id,
        "source_packaging_version": SOURCE_PACKAGING_VERSION,
        "structure_path": str(structure_path),
        "structure_sha256": sha256_file(structure_path),
        "old_pdf_sha256": sha256_file(old_paths["pdf"]),
        "new_pdf_sha256": sha256_file(new_paths["pdf"]),
        "pages": {
            f"{page['side']}:{page['physical_page']}": len(page["blocks"])
            for page in structure
        },
    }
    manifest_path = work_dir / "SOURCE_MANIFEST.json"
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return {
        "pair_id": pair_id,
        "object_id": object_id,
        "structure": structure,
        "structure_path": str(structure_path),
        "structure_sha256": sha256_file(structure_path),
        "manifest": manifest,
        "manifest_path": str(manifest_path),
        "work_dir": str(work_dir),
        "source_packaging_version": SOURCE_PACKAGING_VERSION,
        **({"sheet_register": registers} if registers and toc_register.enabled() else {}),
    }


def mapping_images(structure: list[dict[str, Any]]) -> list[dict[str, Any]]:
    result = []
    for page in structure:
        for block in page["blocks"]:
            if block.get("graphic_crop_ref"):
                result.append(
                    {
                        "path": block["graphic_crop_ref"],
                        "label": {
                            "side": page["side"],
                            "physical_page": page["physical_page"],
                            "kind": "GRAPHIC_CROP",
                            "block_id": block["block_id"],
                            "bbox": block["bbox"],
                            "ref": block["graphic_crop_ref"],
                        },
                    }
                )
    return result


def load_page_record(work_dir: Path, side: str, page_no: int) -> dict[str, Any]:
    path = Path(work_dir) / "source" / side.lower() / f"p{page_no:03d}" / "page.json"
    return json.loads(path.read_text(encoding="utf-8"))


def optimized_region_bundle(
    *,
    pair_id: str,
    region: dict[str, Any],
    work_dir: Path,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Assemble Miner input, keeping all block evidence and full-page raster rules."""
    pages: list[dict[str, Any]] = []
    images: list[dict[str, Any]] = []
    tiles: list[dict[str, Any]] = []
    for side_key, side in (("old_pages", "OLD"), ("new_pages", "NEW")):
        for page_no in region.get(side_key) or []:
            page = load_page_record(work_dir, side, int(page_no))
            # MD is the complete text source, including for legacy-shaped inputs.
            page = {key: value for key, value in page.items()
                    if key not in {"native_page_text", "native_page_text_window"}}
            # Legible material of a large sheet (absent unless the package was prepared with it).
            page, page_tiles = source_legibility.page_view(page, work_dir=work_dir)
            tiles.extend(page_tiles)
            pages.append(page)
            graphic_blocks = [b for b in page["blocks"] if b["modality"] == "GRAPHIC"]
            for block in page["blocks"]:
                if block.get("graphic_crop_ref"):
                    images.append(
                        {
                            "path": block["graphic_crop_ref"],
                            "label": {
                                "side": page["side"],
                                "physical_page": page_no,
                                "kind": "GRAPHIC_CROP",
                                "block_id": block["block_id"],
                                "bbox": block["bbox"],
                                "ref": block["graphic_crop_ref"],
                            },
                        }
                    )
            if graphic_blocks:
                images.append(
                    {
                        "path": page["full_page_ref"],
                        "label": {
                            "side": page["side"],
                            "physical_page": page_no,
                            "kind": "FULL_PAGE_CONTEXT",
                            "block_id": "",
                            "bbox": [0, 0, 1, 1],
                            "ref": page["full_page_ref"],
                        },
                    }
                )
    images.extend(tiles)
    data = {"pair": pair_id, "frozen_region": region, "pages": pages}
    return toc_register.attach(data), images
