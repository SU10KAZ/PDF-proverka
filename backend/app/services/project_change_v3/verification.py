"""Bounded independent source-verification batches for changed parameters."""
from __future__ import annotations

import copy
import os
from collections import Counter
from typing import Any, Callable

#: A rejected answer keeps its own correct results; the missing ones are asked again (off by default).
REASK_ENV = "PROJECT_COMPARISON_V3_VERIFY_REASK"
REASK_VERSION = "projectchange_v3_verify_reask/1"
REASK_LIMIT = 8


def reask_enabled() -> bool:
    return os.environ.get(REASK_ENV, "0").strip() == "1"


def statement_parameter(change: dict[str, Any]) -> dict[str, Any]:
    """The claim of a card without parameters, in the shape of a parameter (3.30.0, work item ordinal 0)."""
    return {
        "kind": "STATEMENT",
        "name": "Утверждение карточки (параметров нет)",
        "old_value": str(change.get("old_state") or ""),
        "new_value": str(change.get("new_state") or ""),
        "unit": "",
        "location": "; ".join(str(x) for x in change.get("locations") or []),
        "change_summary": str(change.get("change_summary") or ""),
    }


def build_verification_batches(
    *,
    work_items: list[dict[str, Any]],
    projectchanges: list[dict[str, Any]],
    page_records: dict[tuple[str, int], dict[str, Any]],
    max_items_per_batch: int = 8,
    max_batches: int | None = None,
    context_pages: dict[str, list[tuple[str, int]]] | None = None,
    legible: bool = False,
    fits: Callable[[dict[str, Any], list[dict[str, Any]]], bool] | None = None,
) -> list[dict[str, Any]]:
    """Batches of parameter work items with their sources.

    ``legible`` (3.30.0, off by default): the verifier gets the same legible material as the Miner — the
    tiles and the PDF text layer of every large sheet whose graphic block is cited.  Work items that read
    the same sheets are put together (their tiles are sent once per batch), and ``fits`` — the transport
    estimate of the whole call — bounds a batch; an item that does not fit alone is sent with less
    legible material, and the batch says so.
    """
    if max_items_per_batch < 1 or (max_batches is not None and max_batches < 0):
        raise ValueError("invalid verification limits")
    changes = {str(change.get("projectchange_id")): change for change in projectchanges}

    def refs_of(work: dict[str, Any]) -> list[tuple[Any, Any, Any]]:
        refs = [tuple(r) for r in work.get("evidence") or []]
        for side, page in (context_pages or {}).get(str(work.get('projectchange_id')), []):
            for block in page_records[(side, page)]['blocks']:
                ref = (side, page, block['block_id'])
                if ref not in refs:
                    refs.append(ref)
        return refs

    def sheets_of(work: dict[str, Any]) -> tuple[tuple[str, int], ...]:
        """Large sheets a work item reads on a graphic block (their legible material goes with it)."""
        found = set()
        for side, page, block_id in refs_of(work):
            record = page_records.get((str(side), int(page))) or {}
            if not (record.get("legible_tiles") or record.get("pdf_text_layer_block")):
                continue
            block = next((b for b in record.get("blocks") or [] if b.get("block_id") == block_id), None)
            if block is not None and block.get("modality") == "GRAPHIC":
                found.add((str(side), int(page)))
        return tuple(sorted(found))

    def compose(chunk: list[dict[str, Any]], mode: str) -> dict[str, Any]:
        payload_items = []
        images = []
        sheets: dict[tuple[str, int], list[str]] = {}
        for work in chunk:
            change = changes.get(str(work.get("projectchange_id")))
            if change is None:
                raise ValueError(f"verification change missing: {work.get('projectchange_id')}")
            parameter = statement_parameter(change) if int(work["parameter_ordinal"]) == 0 else (
                change.get("changed_parameters") or [])[int(work["parameter_ordinal"]) - 1]
            sources = []
            for side, page, block_id in refs_of(work):
                page_record = page_records.get((str(side), int(page)))
                if page_record is None:
                    raise ValueError(f"verification page missing: {side}:{page}")
                block = next((row for row in page_record.get("blocks") or [] if row.get("block_id") == block_id), None)
                if block is None:
                    raise ValueError(f"verification block missing: {side}:{page}:{block_id}")
                sources.append({
                    "side": side,
                    "physical_page": page,
                    "block_id": block_id,
                    "modality": block.get("modality"),
                    "md_block_type": block.get("md_block_type", ""),
                    "text_source": "STRUCTURED_MD",
                    "bbox": block.get("bbox"),
                    "structured_md": block.get("structured_md"),
                    "tables": block.get("tables") or [],
                })
                if block.get("graphic_crop_ref"):
                    images.append({
                        "path": block["graphic_crop_ref"],
                        "label": {"work_item_id": work["work_item_id"], "side": side,
                                  "physical_page": page, "block_id": block_id, "kind": "GRAPHIC_CROP",
                                  "bbox": block.get("bbox")},
                    })
                if block.get("modality") == "GRAPHIC" and page_record.get("full_page_ref"):
                    images.append({
                        "path": page_record["full_page_ref"],
                        "label": {"work_item_id": work["work_item_id"], "side": side,
                                  "physical_page": page, "block_id": "", "kind": "FULL_PAGE_CONTEXT",
                                  "bbox": [0, 0, 1, 1]},
                    })
            if mode != "none":
                for sheet in sheets_of(work):
                    sheets.setdefault(sheet, []).append(work["work_item_id"])
            payload_items.append({
                "work_item_id": work["work_item_id"],
                "projectchange_id": work["projectchange_id"],
                "engineering_subject": change.get("engineering_subject"),
                "parameter": parameter,
                "sources": sources,
            })
        data: dict[str, Any] = {"items": payload_items}
        layers = []
        for (side, page), work_ids in sorted(sheets.items()):
            record = page_records[(side, page)]
            for tile in record.get("legible_tiles") or []:
                images.append({"path": tile["ref"], "label": {
                    "side": side, "physical_page": page, "kind": "LEGIBLE_TILE", "block_id": tile["block_id"],
                    "bbox": tile["bbox"], "px_per_pt": tile["px_per_pt"], "grid": tile["grid"], "ref": tile["name"],
                    "work_item_ids": list(work_ids)}})
            layer = record.get("pdf_text_layer_block")
            if layer and mode == "full":
                layers.append({"side": side, "physical_page": page, "coord_space": layer["coord_space"],
                               "lines": layer["structured_md"], "work_item_ids": list(work_ids)})
        if layers:
            data["page_text_layers"] = layers
        batch = {"work_item_ids": [row["work_item_id"] for row in chunk], "data": data, "images": images}
        if legible:
            batch["legible"] = {"mode": mode, "sheets": [f"{side}:{page}" for side, page in sorted(sheets)],
                                "tiles": sum(1 for image in images if image["label"].get("kind") == "LEGIBLE_TILE"),
                                "text_layers": len(layers)}
        return batch

    ordered = list(work_items)
    if legible:
        ranks = {id(work): index for index, work in enumerate(ordered)}
        ordered.sort(key=lambda work: (not sheets_of(work), sheets_of(work), ranks[id(work)]))
    limit = len(ordered) if max_batches is None else min(len(ordered), max_items_per_batch * max_batches)
    ordered = ordered[:limit]
    batches: list[dict[str, Any]] = []

    def close(chunk: list[dict[str, Any]]) -> None:
        batch = compose(chunk, "full" if legible else "none")
        if legible and fits is not None and not fits(batch["data"], batch["images"]):
            # A single item that does not fit: first without the text layers, then without the tiles.
            for mode in ("tiles", "none"):
                batch = compose(chunk, mode)
                batch["legible"]["reduced_to_fit"] = True
                if fits(batch["data"], batch["images"]):
                    break
        batches.append({"batch_id": f"VERIFY-B{len(batches) + 1:03d}", **batch})

    if fits is None:
        for offset in range(0, limit, max_items_per_batch):
            close(ordered[offset:offset + max_items_per_batch])
        return batches
    current: list[dict[str, Any]] = []
    for work in ordered:
        candidate = [*current, work]
        probe = compose(candidate, "full" if legible else "none")
        if current and (len(candidate) > max_items_per_batch or not fits(probe["data"], probe["images"])):
            close(current)
            current = [work]
        else:
            current = candidate
    if current:
        close(current)
    if max_batches is not None:
        batches = batches[:max_batches]
    return batches


def _ref_key(ref: dict[str, Any]) -> tuple[str, int, str]:
    return str(ref.get("side")), int(ref.get("physical_page") or 0), str(ref.get("block_id") or "")


def reconcile_legible_refs(batch: dict[str, Any], answer: dict[str, Any]) -> dict[str, Any]:
    """Evidence refs of an answer to a batch with legible sheets (3.30.0); a batch without them is untouched.

    The model is shown every tile of the sheets of the batch, so it also cites neighbouring blocks of the
    same sheet and, now and then, a sheet shown for another item.  Measured on a real run: three batches
    out of eighteen were rejected whole for that, twenty parameters were left without a verdict.

    * a ref to a sheet shown in this batch is evidence the model did have: kept;
    * a ref to anything else is dropped from the result and reported (never fatal for the batch);
    * a result that, after that, cites no page of its own item is ``unbound``: its verdict is not applied
      (the parameter stays FAILED), the other results of the batch are.
    """
    info = batch.get("legible")
    report: dict[str, Any] = {"dropped": [], "unbound": []}
    if not info:
        return report
    shown = {(sheet.split(":")[0], int(sheet.split(":")[1])) for sheet in info.get("sheets") or []}
    own = {str(item["work_item_id"]): {(str(s["side"]), int(s["physical_page"]), str(s["block_id"]))
                                         for s in item["sources"]} for item in batch["data"]["items"]}
    for result in answer.get("results") or []:
        work_id = str(result.get("work_item_id") or "")
        sources = own.get(work_id, set())
        pages = {key[:2] for key in sources}
        refs = list(result.get("evidence_refs") or [])
        kept = [ref for ref in refs if _ref_key(ref) in sources or _ref_key(ref)[:2] in shown]
        if kept and len(kept) != len(refs):
            report["dropped"].extend({"work_item_id": work_id, "ref": list(_ref_key(ref))}
                                     for ref in refs if ref not in kept)
            result["evidence_refs"] = kept
        if not any(_ref_key(ref)[:2] in pages for ref in kept):
            report["unbound"].append(work_id)
    return report


def validate_verification_answer(
    *,
    pair_id: str,
    batch: dict[str, Any],
    answer: dict[str, Any],
    unbound: set[str] | None = None,
) -> None:
    """``unbound`` — results of a legible batch already set aside by ``reconcile_legible_refs``."""
    if str(answer.get("pair")) != str(pair_id):
        raise ValueError("verification pair mismatch")
    expected = set(batch["work_item_ids"])
    results = answer.get("results") or []
    actual = [str(row.get("work_item_id") or "") for row in results]
    if len(actual) != len(set(actual)) or set(actual) != expected:
        raise ValueError("verification result IDs are not an exact batch partition")
    allowed_refs = {
        item["work_item_id"]: {
            (str(source["side"]), int(source["physical_page"]), str(source["block_id"]))
            for source in item["sources"]
        }
        for item in batch["data"]["items"]
    }
    graphic_pages = {
        item["work_item_id"]: {
            (str(source["side"]), int(source["physical_page"]))
            for source in item["sources"] if source.get("modality") == "GRAPHIC"
        }
        for item in batch["data"]["items"]
    }
    context_refs = {work_id: set() for work_id in expected}
    for image in batch.get("images") or []:
        label = image.get("label") or {}
        work_id = label.get("work_item_id")
        side_page = (str(label.get("side")), int(label.get("physical_page") or 0))
        if (work_id in expected and image.get("path")
                and label.get("kind") == "FULL_PAGE_CONTEXT" and label.get("block_id") == ""
                and side_page in graphic_pages[work_id]):
            context_refs[work_id].add((*side_page, ""))
    shown = {(sheet.split(":")[0], int(sheet.split(":")[1]))
             for sheet in (batch.get("legible") or {}).get("sheets") or []}
    for result in results:
        cited = {
            (str(ref.get("side")), int(ref.get("physical_page") or 0), str(ref.get("block_id") or ""))
            for ref in result.get("evidence_refs") or []
        }
        work_id = result["work_item_id"]
        if shown:
            # 3.30.0: every sheet of the batch was shown in legible tiles — a ref to it is available evidence;
            # the binding to the item is a ref to one of its own pages.
            if work_id in (unbound or ()):
                continue
            own_pages = {key[:2] for key in allowed_refs[work_id]}
            if not any(key[:2] in own_pages for key in cited) or any(
                    key not in allowed_refs[work_id] and key[:2] not in shown for key in cited):
                raise ValueError(f"verification cites unavailable evidence: {result['work_item_id']}")
            continue
        # A supplied graphic overview can supplement a concrete source-block
        # citation. It cannot replace that binding, cross work items, or make an
        # unprovided page available. Keep TEXT authority in the prepared MD.
        if not cited & allowed_refs[work_id] or not cited <= allowed_refs[work_id] | context_refs[work_id]:
            raise ValueError(f"verification cites unavailable evidence: {result['work_item_id']}")


def apply_verification_results(
    quality: dict[str, Any],
    results: list[dict[str, Any]],
) -> dict[str, Any]:
    by_id = {str(row["work_item_id"]): row for row in results}
    for work in quality.get("verification_work_items") or []:
        result = by_id.get(str(work["work_item_id"]))
        if result is not None:
            work["status"] = result["verdict"]
            work["result"] = result
    counts = {name: 0 for name in ("CONFIRMED", "CORRECTED", "CONFLICT", "UNREADABLE", "PENDING", "FAILED")}
    for work in quality.get("verification_work_items") or []:
        counts.setdefault(work["status"], 0)
        counts[work["status"]] += 1
    quality["verification_results"] = list(results)
    quality["summary"].update({
        "source_verification_completed": counts["CONFIRMED"] + counts["CORRECTED"] + counts["CONFLICT"] + counts["UNREADABLE"],
        "source_verification_confirmed": counts["CONFIRMED"],
        "source_verification_corrected": counts["CORRECTED"],
        "source_verification_conflicts": counts["CONFLICT"],
        "source_verification_unreadable": counts["UNREADABLE"],
        "source_verification_failed": counts["FAILED"],
        "source_verification_pending": counts["PENDING"] + counts["FAILED"],
        "independently_verified": counts["CONFIRMED"],
    })
    quality["summary"]["quality_complete"] = quality["summary"]["source_verification_pending"] == 0
    return quality


def salvage_answer(*, pair_id: str, batch: dict[str, Any], answer: Any) -> tuple[list[dict[str, Any]], list[str]]:
    """(results of a rejected answer that are valid on their own, work items to ask again).

    Measured on Opus 5.5 (24.12.2026): a batch of 24 answered only for its 7 items with a drawing, the 17
    text ones silently left out — three times out of six.  Every result is checked by the same validators
    against its own item: an unknown id is ignored; a repeated id, a foreign source or an unbound result
    is not trusted and the item is asked again.
    """
    wanted = [str(x) for x in batch["work_item_ids"]]
    if not isinstance(answer, dict) or str(answer.get("pair")) != str(pair_id):
        return [], wanted
    rows = [row for row in answer.get("results") or [] if isinstance(row, dict)]
    counts = Counter(str(row.get("work_item_id") or "") for row in rows)
    by_id = {str(row.get("work_item_id") or ""): row for row in rows}
    items = {str(item["work_item_id"]): item for item in batch["data"]["items"]}
    kept, missing = [], []
    for work_id in wanted:
        if counts[work_id] == 1:
            single = {**batch, "work_item_ids": [work_id], "data": {**batch["data"], "items": [items[work_id]]}}
            one = {"pair": pair_id, "results": [copy.deepcopy(by_id[work_id])]}
            try:
                notes = reconcile_legible_refs(single, one)
                validate_verification_answer(pair_id=pair_id, batch=single, answer=one, unbound=set(notes["unbound"]))
                if not notes["unbound"]:
                    kept.extend(one["results"])
                    continue
            except (ValueError, KeyError, TypeError, AttributeError):
                pass
        missing.append(work_id)
    return kept, missing


def reask_batches(batch_id: str, missing: list[str], **build: Any) -> list[dict[str, Any]]:
    """Small batches (up to REASK_LIMIT items) of the items an answer left out; asked once, never again."""
    wanted = set(missing)
    work_items = [work for work in build.pop("work_items") if str(work["work_item_id"]) in wanted]
    batches = build_verification_batches(work_items=work_items, max_items_per_batch=REASK_LIMIT, max_batches=None, **build)
    return [{**batch, "batch_id": f"{batch_id}-R{number}"} for number, batch in enumerate(batches, start=1)]
