"""Document and page signals for a late, reversible comparison of disciplines.

A shared project volume can cover several working documents. Only the final
card links select the relevant subset. Nothing here changes Mapper input.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from functools import lru_cache
from pathlib import Path

from .discipline_scope import _CODES, _TITLES, _TOKEN, _normalized_title

ENV = "PROJECT_COMPARISON_V3_DISCIPLINE_MAP"
ARTIFACT = "project_change_v3_discipline_map"
VERSION = "projectchange-discipline-map/1"


def enabled() -> bool:
    return os.environ.get(ENV, "").strip().lower() in {"1", "true", "on"}


def _sources(meta: dict, side: str, size: int, pdf_sha: str) -> list[dict]:
    """Reject ambiguous layouts, including holes or a stale assembly revision."""
    ref = meta.get("assembly_ref")
    if not ref:
        if ("assembly_ref" in meta and ref is not None or meta.get("assembly_id")
                or meta.get("assembly_members") or meta.get("kind") in {"assembly", "project_assembly"}):
            raise ValueError("missing assembly reference")
        return [{"code": meta.get("document_code") or meta.get("filename") or "",
                 "version": meta.get("version_id") or "", "start": 1, "end": size}]
    path = Path(ref["origin_path"])
    raw = path.read_bytes()
    manifest = json.loads((path.parent.parent / "manifest.json").read_bytes())
    artifacts = manifest["artifacts"]
    if (any(ref[k] != manifest[k] for k in ("assembly_id", "version_id", "manifest_sha256"))
            or artifacts["assembly_origin.json"]["sha256"] != hashlib.sha256(raw).hexdigest()
            or not pdf_sha or artifacts["document.pdf"]["sha256"] != pdf_sha):
        raise ValueError("assembly files differ from frozen documents")
    data = json.loads(raw)
    stage = "stage_1" if side == "OLD" else "stage_2"
    if (data["schema"] != "project_assembly_origin/1" or not ref["manifest_sha256"]
            or data["manifest_sha256"] != ref["manifest_sha256"] or ref["version_id"] != meta["version_id"]):
        raise ValueError("assembly version mismatch")
    members = meta["assembly_members"]
    if not members or len(members) != len(data["sources"]) or len(data["pages"]) != size:
        raise ValueError("incomplete assembly")
    out = []
    previous = 0
    for i, (src, member) in enumerate(zip(data["sources"], members)):
        start, end = src["page_start"], src["page_end"]
        if (type(start) is not int or type(end) is not int or start != previous + 1 or not start <= end <= size
                or src.get("stage") != stage or not src["document_code"] or not src["version_id"]
                or any(src[k] != member[k] for k in ("document_code", "version_id", "stage"))):
            raise ValueError("invalid source range or revision")
        pages = []
        for number in range(start, end + 1):
            page = data["pages"][number - 1]
            if ((page["assembly_page"], page["source_index"]) != (number, i)
                    or type(page["source_page"]) is not int or page["source_page"] <= 0):
                raise ValueError("inconsistent page origin")
            pages.append(page["source_page"])
        out.append({"code": src["document_code"], "version": src["version_id"], "start": start, "end": end,
                    "source_pages": pages})
        previous = end
    if previous != size:
        raise ValueError("incomplete assembly ranges")
    return out


def layout(pair: dict, sizes: dict, source: dict) -> dict:
    result = {}
    for side, key in (("OLD", "left"), ("NEW", "right")):
        try:
            result[side] = _sources(pair[key], side, sizes[side], source.get(side.lower() + "_pdf_sha256", ""))
        except (KeyError, IndexError, TypeError, ValueError, OSError, AttributeError):
            # Never fall back to the assembly label or the upload default.
            result[side] = []
    return result


# A heading can contain a consumer ("ЭОМ.ИТП"), not a second discipline.
# Codes like ЭН have different meanings even within a single object.
_TOPICS = {
    "EOM": r"электроснабжен|электрооборудован|заземлен|молниезащит|уравнивани[ея] потенциал|\b(?:ГРЩ|ВРУ|ЩФО)\b",
    "LIGHT": r"освещени[еяю]|светильник",
    "SPECIAL": r"дератизацион|мониторинга деформационного|средства связи и сигнализации, доступные|\bОЗДС\b",
    "OV": r"отопление,? (?:и )?вентиляц|вентиляция и кондиционир|холодоснабжен",
    "ITP": (r"индивидуальн\w+ теплов\w+ пункт|тепломеханическ\w+ решения|наружные сети теплоснабжения|"
            r"узел коммерческого уч[её]та тепловой энергии"),
    "VK": r"внутренн\w+ (?:сети |системы )?(?:хозяйственно-питьев\w+ |хозяйственно-бытовой и ливневой )?(?:водопровод|водоснабжен|канализац|водоотведен)",
    "NVK": r"(?:наружн\w+|внутриплощадочные) (?:сети )?(?:дождевой )?(?:водопровод|водоснабжен|канализац|водоотведен)",
    "APS": r"пожарн\w+ сигнализац|оповещени\w* и управлени\w* эвакуац",
    "PT": r"пожаротушени|противопожарн\w+ водопровод",
    "AUTO": r"диспетчеризац|автоматизаци[яи]|автоматизированная система (?:контроля и |коммерческого )?уч[её]та",
    "DRAIN": r"строительное водопонижение|защита плиты покрытия стилобата от подтопления",
    "SS": (r"наружные сети связи|системы связи|сеть передачи данных|радиофикация|сотовой связи|"
           r"систем[аы] (?:радиовещания|экстренной связи|цифрового телевидения|телефонизации)"),
    "SECURITY": r"систем[аы] (?:безопасности|видеонаблюдения|контроля доступа)|пропускная система",
    "POS": r"проект производства работ|проект организации строительства",
    "AR": r"архитектурн\w+ (?:решения|интерьеры)",
    "KR": r"конструктивные решения|железобетонные конструкции|расч[её]т железобетонных колонн|закладные элементы",
}
_TOPICS = {k: re.compile(pattern, re.I) for k, pattern in _TOPICS.items()}


@lru_cache(maxsize=256)
def _titles(text: str) -> frozenset[str]:
    """Cache the complete opening TEXT independently of the pair's alias."""
    lines = [_normalized_title(line) for line in text.splitlines() if line.strip()]
    found = {_TITLES[line] for line in lines if line in _TITLES}
    # Longer title blocks often contain a complete section and part on one line.
    title = " ".join(line for line in lines if len(line) <= 180 or "часть " in line)
    found.update(k for k, pattern in _TOPICS.items() if pattern.search(title))
    return frozenset(found)


def _profiles(code: str, text: str) -> tuple[list[str], list[str], bool]:
    tokens = _TOKEN.findall(code.upper())
    names = {name for name, _ in tokens}
    codes = {_CODES[name] for name in names if name in _CODES}
    families = sorted({name + num for name, num in tokens if name == "ИОС"})
    titles = set(_titles(text))
    if "ОЗДС" in names:
        codes.add("SPECIAL")
    if names & {"ЭГ", "МЗ"}:
        codes.add("EOM")
    if "ЭОМ" in names and "ИТП" in names and "EOM" in titles:
        codes.discard("ITP")
        titles.discard("ITP")
    if "ЭН" in names and "EOM" in titles and "LIGHT" not in titles:
        codes.discard("LIGHT")
    if "SPECIAL" in codes | titles and codes <= {"SPECIAL"} and "электрооборудован" not in text.lower():
        # ОЗДС may be a separate volume under the general power heading.
        titles.discard("EOM")
    # An ambiguous label (e.g. АО) needs an independent lighting title.
    named = bool(codes & titles & {"LIGHT", "EOM"} or
                 names & {"АО", "ЭОП", "ЭОА"} and "LIGHT" in titles)
    return sorted(codes | titles), families, named


def _text(page: dict) -> str:
    return "\n".join(b.get("structured_md") or "" for b in page.get("blocks", []) if b.get("modality") == "TEXT")


def build(pair: dict, structure: list[dict], source: dict) -> dict:
    pages = {"OLD": {}, "NEW": {}}
    for page in structure:
        side, number = page["side"], page["physical_page"]
        if side not in pages or type(number) is not int or number < 1 or number in pages[side]:
            raise ValueError("invalid physical page")
        pages[side][number] = page
    sizes = {side: len(index) for side, index in pages.items()}
    if any(not index or max(index) != len(index) for index in pages.values()):
        raise ValueError("missing physical page")
    ranges = layout(pair, sizes, source)
    docs = {}
    for side, sources in ranges.items():
        docs[side] = []
        for doc in sources:
            start, end = doc["start"], doc["end"]
            first = "\n".join(_text(pages[side][i]) for i in range(start, min(end, start + 1) + 1))
            profiles, families, named = _profiles(doc["code"], first)
            docs[side].append({**doc, "profiles": profiles, "families": families, "named_electric": named})
    # Index the topics of the actual P pages separately. A page may support
    # several RD branches. A keyword alone is never enough to hide a row.
    topics = {}
    for number, page in pages["OLD"].items():
        text = _text(page)
        if text:
            topics[str(number)] = [k for k, pattern in _TOPICS.items() if pattern.search(text)]
    return {"version": VERSION, "structure_sha256": source["structure_sha256"], "sizes": sizes,
            "documents": docs, "old_topics": topics}


def for_report(pair: dict, run: Path, source: dict, hashes: dict) -> dict:
    """Use only a bound artifact, or rebuild from the same frozen TEXT in memory."""
    sha = source["structure_sha256"]
    if ARTIFACT in hashes:
        raw = (run / (ARTIFACT + ".json")).read_bytes()
        if hashlib.sha256(raw).hexdigest() != hashes[ARTIFACT]:
            raise ValueError("discipline map hash mismatch")
        data = json.loads(raw)
        if data.get("version") == VERSION and data.get("structure_sha256") == sha:
            current = layout(pair, data["sizes"], source)
            if all(current[s] == [{k: doc[k] for k in doc if k not in {"profiles", "families", "named_electric"}}
                                  for doc in data["documents"][s]] for s in current):
                return data
    raw = (run / "project_change_v3/DOCUMENT_STRUCTURE.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != sha:
        raise ValueError("discipline map source mismatch")
    return build(pair, json.loads(raw), source)
