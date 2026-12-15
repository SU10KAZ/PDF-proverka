"""Reclaim reproducible V3 files under the production pair lock."""
from __future__ import annotations

import hashlib
import logging
import re
import shutil
import stat
from dataclasses import dataclass, field
from pathlib import Path

from backend.app.services.project_change_consolidator.storage import SHADOW_DIR_NAME, ShadowStore
from backend.app.services.project_change_v3 import run_storage as rs
from . import paths

log = logging.getLogger(__name__)
RUN = re.compile(r"[0-9a-f]{32}")


@dataclass
class Plan:
    root: Path
    run_id: str
    tiles: list[Path] = field(default_factory=list)
    failed: list[Path] = field(default_factory=list)

    def files(self):
        yield from self.tiles
        for directory in self.failed:
            yield from (p for p in directory.rglob("*") if p.is_file())

    def summary(self):
        digest = hashlib.sha256(str(self.root / self.run_id).encode())
        size = count = 0
        for path in sorted(self.files()):
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or path.resolve() != path:
                raise ValueError("Unexpected storage path")
            digest.update(str((str(path.relative_to(self.root)), info.st_ino, info.st_ctime_ns, info.st_size)).encode())
            size += info.st_blocks * 512 if info.st_nlink == 1 else 0
            count += 1
        return dict(token=digest.hexdigest(), files=count, bytes=size,
                    tiles=len(self.tiles), failed=len(self.failed))

    def apply(self, token):
        summary = self.summary()
        if not summary["files"] or token != summary["token"]:
            return None
        receipt = self.root / "storage_cleanup" / (self.run_id + "-" + token + ".json")
        audit = dict(summary, run_id=self.run_id, failed_runs=[p.name for p in self.failed],
                     started_at=rs.now())
        rs.atomic(receipt, audit)
        for path in self.tiles:
            path.unlink()
        for directory in self.failed:
            shutil.rmtree(directory)
        rs.atomic(receipt, dict(audit, finished_at=rs.now()))
        return summary


def _referenced(pair, old):
    # A retry can depend on an earlier retry. Inspect other failed runs too.
    session = pair.parents[1]
    files = list(session.glob("*.json"))
    for folder in ("requests", "active"):
        files.extend((paths.comparison_root_path() / "v3_runner" / folder).glob("*.json"))
    files.extend(pair.rglob("*.json"))
    key = old.name.encode()
    for path in files:
        if old in path.parents or path == pair / "prelink_runs" / (old.name + ".json"):
            continue
        if key in path.read_bytes():
            return True
    return False


def _obsolete(old, current, manifest):
    pair = current.parents[2]
    previous = rs.read(old / "run_manifest.json") or {}
    if (previous.get("state") != "FAILED" or previous.get("frozen") is not False
            or previous.get("run_id") != old.name
            or any(previous.get(k) != manifest[k] for k in ("pair_id", "session_id", "object_id"))
            or not previous.get("started_at") or previous["started_at"] >= manifest["started_at"]
            or (old / "project_change_v3_result.json").exists()
            or (old / "human_mapping").exists()
            or (old.parents[1] / SHADOW_DIR_NAME / old.name).exists()):
        return False
    state = rs.read(old / "state.json") or {}
    if (state.get("status") != "FAILED" or state.get("run_id") != old.name
            or state.get("session_id") != manifest["session_id"] or state.get("pair_id") != manifest["pair_id"]):
        return False

    def snapshot(directory):
        return rs.read(pair / "prelink_runs" / (directory.name + ".json")) or {}

    before, after = snapshot(old), snapshot(current)
    identity = before.get("source_identity")
    if (not identity or identity != after.get("source_identity")
            or before.get("drafts", {}).get("state") != "NO_DRAFTS"
            or before.get("sheet_map", {}).get("state") != "FILE_MISSING"):
        return False
    for side in ("OLD", "NEW"):
        sha = identity.get(side, {}).get("pdf_sha256")
        key = side.lower() + "_pdf_sha256"
        if not sha or sha != manifest.get(key) or previous.get(key) not in (None, sha):
            return False
    if any(p.is_symlink() or (not p.is_dir() and p.suffix not in {".json", ".png"})
           for p in old.rglob("*")):
        return False
    return not _referenced(pair, old)


def build_plan(session_id, pair_id):
    """For deletion, recompute inside production_pair_lock and hold it through apply."""
    root = rs.root(session_id, pair_id)
    if root.resolve() != root or not root.is_relative_to(paths.sessions_root_path()):
        raise ValueError("Invalid pair root")
    run_id = (rs.read(root / "current_run.json") or {}).get("run_id")
    stage = rs.read(root / "projectchange_consolidation_stage.json") or {}
    state = rs.read(root / "state.json") or {}
    if (not RUN.fullmatch(run_id or "") or stage.get("source_run_id") != run_id
            or stage.get("status") != "COMPLETED" or not stage.get("finished_at")
            or stage.get("stats", {}).get("calls", {}).get("PROVIDER_FAILED")
            or state.get("status") not in {"REVIEW", "COMPLETED"}
            or state.get("run_id") != run_id or state.get("reason_code") != "v3_completed"):
        return None
    current = root / "runs" / run_id
    if current.resolve() != current or (root / "storage_cleanup").is_symlink():
        raise ValueError("Invalid run path")
    manifest = rs.validate(session_id, pair_id, run_id)
    if manifest["state"] != "COMPLETED_FROZEN" or not manifest.get("frozen"):
        return None
    shadow = ShadowStore(root / SHADOW_DIR_NAME).load_completed(
        run_id, stage["consolidator_run_id"],
        source_result_sha256=manifest["artifacts"]["project_change_v3_result"]["sha256"])
    if shadow["manifest"].get("session_id") != session_id or shadow["manifest"].get("pair_id") != pair_id:
        return None
    plan = Plan(root, run_id)
    source = current / "project_change_v3/source"
    for side in ("old", "new"):
        for folder in (source / side).glob("p*/legible"):
            page = folder.parent.name
            if folder.resolve() != folder or not re.fullmatch(r"p[0-9]+", page):
                continue
            record = rs.read(folder.parent / "page.json") or {}
            for tile in record.get("legible_tiles", []):
                name = tile.get("name", "")
                if not re.fullmatch(rf"tile_{side}_{page}_r[0-9]+c[0-9]+\.png", name):
                    continue
                image = folder / name
                if image.is_file() and not image.is_symlink() and rs.sha(image) == tile.get("sha256"):
                    plan.tiles.append(image)
    plan.tiles = sorted(set(plan.tiles))
    for old in current.parent.iterdir():
        if (old != current and RUN.fullmatch(old.name) and old.is_dir()
                and old.resolve() == old and _obsolete(old, current, manifest)):
            plan.failed.append(old)
    return plan


def after_consolidation(session_id, pair_id, result):
    if not isinstance(result, dict) or result.get("status") != "COMPLETED":
        return
    try:
        plan = build_plan(session_id, pair_id)
        if plan and plan.run_id == result.get("source_run_id"):
            plan.apply(plan.summary()["token"])
    except Exception:
        log.exception("Storage cleanup skipped or incomplete for %s/%s", session_id, pair_id)
