"""Инструменты исследовательской проверки: поиск, чтение блока, кроп, расчёт.

Перенос класса ``Corpus`` из пилота experiments/classic_investigator/investigate.py
без изменения поведения инструментов. Отличие одно: источник — папка
``02_work`` версии (document.md, document.pdf, blocks.json), а кропы пишутся в
каталог прогона.
"""
from __future__ import annotations

from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re

SOURCE_FILES = ("document.md", "document.pdf", "blocks.json")


def _sha(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def resolve_sources(version_dir: Path, document_code: str | None = None) -> dict[str, Path]:
    """MD / PDF / blocks.json версии штатным резолвером: нормализованный 02_work,
    иначе исходники 01_input (старые версии без 02_work/blocks.json)."""
    from backend.app.services.storage.projects_v2_source_resolver import resolve_v2_source_files

    files = resolve_v2_source_files(version_dir, document_code)
    paths = {"document.md": files.md_path, "document.pdf": files.pdf_path, "blocks.json": files.blocks_json_path}
    missing = [name for name, path in paths.items() if path is None]
    if missing:
        raise FileNotFoundError(f"нет исходников версии: {', '.join(missing)}")
    return {name: Path(path) for name, path in paths.items()}


class Corpus:
    def __init__(self, sources: dict[str, Path], images: Path):
        self.paths = {name: Path(p) for name, p in sources.items()}
        self.images = Path(images)
        self.images.mkdir(parents=True, exist_ok=True)
        md = self.paths["document.md"].read_text(encoding="utf-8")
        self.blocks: dict[str, dict] = {}
        pattern = r"^### BLOCK #\d+ \[([^\]]+)\]: (\S+)\s*$"
        matches = list(re.finditer(pattern, md, re.M))
        for i, match in enumerate(matches):
            end = matches[i + 1].start() if i + 1 < len(matches) else len(md)
            body = md[match.end():end]
            body = re.split(r"^## Page \d+", body, flags=re.M)[0]
            body = re.sub(r"^>.*$", "", body, flags=re.M).strip()
            self.blocks[match[2]] = {"kind": match[1], "text": body}
        blocks_json = json.loads(self.paths["blocks.json"].read_text(encoding="utf-8"))
        self.meta = {b["block_id"]: b for b in blocks_json["blocks"]}
        if not self.blocks:
            raise ValueError("No authoritative MD blocks")
        self.seen: set[str] = set()
        self.viewed: set[str] = set()

    def source_hashes(self) -> dict[str, str]:
        return {name: _sha(self.paths[name]) for name in SOURCE_FILES}

    def catalogue(self) -> list[dict]:
        return [{"id": k, "kind": b["kind"], "page": self.meta.get(k, {}).get("page_label"),
                 "characters": len(b["text"]), "navigation_only": b["kind"] != "TEXT",
                 "preview": b["text"][:350]} for k, b in self.blocks.items()]

    def execute(self, action: dict):
        tool = action.get("tool")
        if tool == "search":
            q = str(action["query"]).casefold()
            if not q or len(q) > 200:
                raise ValueError("Query length must be 1..200")
            hits = []
            for bid, block in self.blocks.items():
                text = block["text"]
                start = 0
                while (at := text.casefold().find(q, start)) >= 0:
                    hits.append({"id": bid, "offset": at, "navigation_only": block["kind"] != "TEXT",
                                 "excerpt": text[max(0, at - 180):at + 500]})
                    start = at + len(q)
            offset = int(action.get("offset", 0))
            if offset < 0:
                raise ValueError("Negative offset")
            page = hits[offset:offset + 30]
            self.seen.update(x["id"] for x in page if not x["navigation_only"])
            return {"total": len(hits), "hits": page,
                    "next_offset": offset + 30 if len(hits) > offset + 30 else None}, []
        if tool in ("read", "image"):
            bid = action["id"]
            block = self.blocks[bid]
            if tool == "read":
                offset = int(action.get("offset", 0))
                if offset < 0:
                    raise ValueError("Negative offset")
                if block["kind"] == "TEXT":
                    self.seen.add(bid)
                return {"id": bid, "navigation_only": block["kind"] != "TEXT",
                        "text": block["text"][offset:offset + 12000],
                        "next_offset": offset + 12000 if len(block["text"]) > offset + 12000 else None}, []
            if block["kind"] == "TEXT" or self.meta[bid]["block_type"] != "image":
                raise ValueError("Raster access forbidden for authoritative TEXT")
            import fitz
            from PIL import Image
            region = action.get("region", [0, 0, 1, 1])
            x0, y0, x1, y1 = map(float, region)
            if not 0 <= x0 < x1 <= 1 or not 0 <= y0 < y1 <= 1:
                raise ValueError("Invalid region")
            meta = self.meta[bid]
            bx0, by0, bx1, by1 = meta["coords_norm"]
            box = (bx0 + x0 * (bx1 - bx0), by0 + y0 * (by1 - by0),
                   bx0 + x1 * (bx1 - bx0), by0 + y1 * (by1 - by0))
            # PyMuPDF рендерит с учётом поворота страницы; кроп в той же
            # ориентации, что и normalized_page_top_left в метаданных блоков.
            with fitz.open(self.paths["document.pdf"]) as pdf:
                page = pdf[meta["page_index"]]
                scale = min(4, (36000000 / (page.rect.width * page.rect.height)) ** 0.5,
                            3000 / max((box[2] - box[0]) * page.rect.width,
                                       (box[3] - box[1]) * page.rect.height))
                pix = page.get_pixmap(matrix=fitz.Matrix(scale, scale), alpha=False)
                im = Image.frombytes("RGB", (pix.width, pix.height), pix.samples)
                im = im.crop(tuple(round(v * (pix.width if i % 2 == 0 else pix.height))
                                   for i, v in enumerate(box)))
                im.thumbnail((3000, 3000))
                path = self.images / (bid + "_" + hashlib.sha256(str(region).encode()).hexdigest()[:12] + ".png")
                im.save(path)
            self.viewed.add(bid)
            return {"id": bid, "region": region, "image_sha256": _sha(path),
                    "rendition": "new crop from frozen PDF; not historical PNG"}, [str(path)]
        if tool == "calculate":
            refs = action["source_ids"]
            if not refs or any(r not in self.seen | self.viewed for r in refs):
                raise ValueError("Read operand sources first")
            if not action.get("unit") or not action.get("meaning"):
                raise ValueError("Unit and meaning required")
            values = [Decimal(str(v)) for v in action["values"]]
            if not 1 <= len(values) <= 200 or any(not v.is_finite() or abs(v) > Decimal("1e30") for v in values):
                raise ValueError("Invalid operands")
            op = action["operator"]
            if op == "sum":
                value = sum(values)
            elif op == "product":
                value = Decimal(1)
                for v in values:
                    value *= v
            elif op == "divide" and len(values) == 2:
                value = values[0] / values[1]
            else:
                raise ValueError("Unsupported operation")
            return {**action, "value": str(value),
                    "operand_grounding": "model supplied, requires independent review"}, []
        raise ValueError("Unknown tool")

    def validate_findings(self, findings: list[dict]) -> None:
        for f in findings:
            if not f.get("id") or not f.get("claim") or not f.get("evidence"):
                raise ValueError("Missing finding fields")
            if f.get("status") not in ("candidate", "question"):
                raise ValueError("Finding status invalid")
            refs = f.get("source_ids")
            if not refs or any(r not in self.seen | self.viewed for r in refs):
                raise ValueError("Finding cites unread evidence")
