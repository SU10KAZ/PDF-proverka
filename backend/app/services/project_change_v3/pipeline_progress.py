"""Persistable UI progress; does not alter comparison inputs or model calls."""
from __future__ import annotations

from copy import deepcopy
from typing import Any

STAGES = ("SOURCE_PREPARATION", "MAPPING", "MINING", "UNMATCHED_REVIEW",
          "DEDUPE", "SOURCE_VERIFICATION", "RESULT")

CALL_STAGE_MAP = {
    "MAPPER": "MAPPING",
    "MAPPING": "MAPPING",
    "SUBJECT_CATALOG": "MINING",
    "SUBJECT_GROUPS": "MINING",
    "SUBJECT_MATCH": "MINING",
    "MINER": "MINING",
    "MINING": "MINING",
    "UNMATCHED_REVIEW": "UNMATCHED_REVIEW",
    "DEDUPE": "DEDUPE",
    "SOURCE_VERIFICATION": "SOURCE_VERIFICATION",
    "SOURCE_RECHECK": "SOURCE_VERIFICATION",
    "CONSOLIDATION": "RESULT",
}


def stage_calls_from_receipts(transport_calls: Any) -> dict[str, int]:
    """Count transport call receipts per 7-stage pipeline step."""
    counts = {stage: 0 for stage in STAGES}
    if not isinstance(transport_calls, list):
        return counts
    for item in transport_calls:
        if not isinstance(item, dict):
            continue
        stage = CALL_STAGE_MAP.get(str(item.get("stage") or "").strip().upper())
        if stage:
            counts[stage] += 1
    return counts


class PipelineProgress:
    def __init__(self) -> None:
        self.current: str | None = None
        self.stages = {key: {"status": "WAITING"} for key in STAGES}

    def update(self, status: str, message: str, reason: str, now: str,
               extra: dict[str, Any]) -> dict[str, Any]:
        operation = extra.get("current_stage")
        stage_calls = extra.pop("stage_model_calls", None)
        stage = "RESULT" if operation in {"PERSISTING", "HUMAN_MAPPING"} else operation
        if status == "RUNNING" and stage in self.stages:
            if self.current and self.current != stage:
                previous = self.stages[self.current]
                if previous["status"] == "RUNNING":
                    previous.update(status="COMPLETED", finished_at=now)
                    if "total" in previous:
                        previous["processed"] = previous["total"]
            self.current = stage
            row = self.stages[stage]
            row.setdefault("started_at", now)
            row.update(status="RUNNING", message=message, operation=operation)
            for key in ("processed", "total", "unit", "current_item"):
                if key in extra:
                    row[key] = extra[key]
            if "mapper_portions" in extra:
                row.update(processed=extra["mapper_portion"] - 1,
                           total=extra["mapper_portions"], unit="portion")
        for key, values in extra.pop("pipeline_updates", {}).items():
            if key in self.stages:
                self.stages[key].update(values)
                if values.get("status") in {"COMPLETED", "SKIPPED", "PARTIAL", "REUSED"}:
                    self.stages[key].setdefault("finished_at", now)
        if status in {"FAILED", "PAUSED", "COMPLETED", "REVIEW"}:
            key = self.current or "SOURCE_PREPARATION"
            row = self.stages[key]
            if status == "PAUSED":
                row.update(status="PAUSED", message=message, paused_at=now)
            elif status == "FAILED":
                row.update(status="CANCELLED" if reason == "v3_cancelled" else "FAILED",
                           message=message, finished_at=now)
            elif row["status"] == "RUNNING":
                row.update(status="PARTIAL" if extra.get("human_mapping_published") is False
                           else "COMPLETED", message=message, finished_at=now)
                if "total" in row:
                    row["processed"] = row["total"]
        if isinstance(stage_calls, dict):
            for key, row in self.stages.items():
                count = stage_calls.get(key)
                if count is not None and (row.get("status") != "WAITING" or int(count) > 0):
                    row["model_calls"] = int(count)
        for row in self.stages.values():
            if row.get("status") != "WAITING":
                row.setdefault("model_calls", 0)
        return {"pipeline_stages": deepcopy(self.stages), "pipeline_current": self.current}
