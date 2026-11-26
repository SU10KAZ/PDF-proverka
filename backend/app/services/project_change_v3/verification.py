"""Bounded independent source-verification batches for changed parameters."""
from __future__ import annotations

from typing import Any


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
) -> list[dict[str, Any]]:
    if max_items_per_batch < 1 or (max_batches is not None and max_batches < 0):
        raise ValueError("invalid verification limits")
    changes = {str(change.get("projectchange_id")): change for change in projectchanges}
    batches = []
    limit = len(work_items) if max_batches is None else min(len(work_items), max_items_per_batch * max_batches)
    for offset in range(0, limit, max_items_per_batch):
        chunk = work_items[offset:offset + max_items_per_batch]
        payload_items = []
        images = []
        for work in chunk:
            change = changes.get(str(work.get("projectchange_id")))
            if change is None:
                raise ValueError(f"verification change missing: {work.get('projectchange_id')}")
            parameter = statement_parameter(change) if int(work["parameter_ordinal"]) == 0 else (
                change.get("changed_parameters") or [])[int(work["parameter_ordinal"]) - 1]
            sources = []
            refs = list(work.get("evidence") or [])
            for side, page in (context_pages or {}).get(str(work.get('projectchange_id')), []):
                for block in page_records[(side, page)]['blocks']:
                    ref = (side, page, block['block_id'])
                    if ref not in {tuple(r) for r in refs}:
                        refs.append(ref)
            for side, page, block_id in refs:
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
            payload_items.append({
                "work_item_id": work["work_item_id"],
                "projectchange_id": work["projectchange_id"],
                "engineering_subject": change.get("engineering_subject"),
                "parameter": parameter,
                "sources": sources,
            })
        batches.append({
            "batch_id": f"VERIFY-B{len(batches) + 1:03d}",
            "work_item_ids": [row["work_item_id"] for row in chunk],
            "data": {"items": payload_items},
            "images": images,
        })
    return batches


def validate_verification_answer(
    *,
    pair_id: str,
    batch: dict[str, Any],
    answer: dict[str, Any],
) -> None:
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
    for result in results:
        cited = {
            (str(ref.get("side")), int(ref.get("physical_page") or 0), str(ref.get("block_id") or ""))
            for ref in result.get("evidence_refs") or []
        }
        work_id = result["work_item_id"]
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
