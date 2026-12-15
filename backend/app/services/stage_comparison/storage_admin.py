"""Administrator view of comparison storage. All paths come from local registries."""
import logging
import os
import shutil
import stat
from pathlib import Path

from . import paths, production_store, stage_upload
from .storage_cleanup import build_plan
from backend.app.services.project_change_v3 import run_storage as rs

log = logging.getLogger(__name__)


def _projects():
    base = stage_upload._projects_v2_root() / "objects"
    for folder in sorted(base.glob("*")):
        root = folder / "comparison"
        if not root.is_dir() or root.resolve() != root:
            continue
        data = rs.read(folder / "object.json") or {}
        if data.get("object_id"):
            yield str(data["object_id"]), data.get("display_name") or folder.name, root


def catalog():
    disk = shutil.disk_usage(paths.comparison_root_path())
    return {"free": disk.free, "total": disk.total,
            "projects": [{"id": key, "name": name} for key, name, _ in _projects()]}


def _sessions(root):
    for folder in paths.sessions_root_path().glob("*"):
        if not folder.is_dir() or folder.resolve() != folder:
            continue
        try:
            data = rs.read(folder / "session.json") or {}
            if data.get("id") != folder.name:
                continue
            left, right = (Path(data[k]) for k in ("stage_a_path", "stage_b_path"))
            workspace = left.parent
            if workspace != root and not (workspace.parent == root / "versions"
                                          and workspace.name.startswith("cv")):
                continue
            if left == workspace / "stage_1" and right == workspace / "stage_2":
                yield folder
        except (OSError, ValueError, KeyError, TypeError):
            continue


def _usage(root, seen):
    files = size = shared = 0
    for directory, _, names in os.walk(root):
        for name in names:
            try:
                info = os.stat(os.path.join(directory, name), follow_symlinks=False)
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(info.st_mode):
                continue
            files += 1
            key = (info.st_dev, info.st_ino)
            if key in seen:
                shared += info.st_blocks * 512
            else:
                size += info.st_blocks * 512
                if info.st_nlink > 1:
                    seen.add(key)
    return dict(files=files, bytes=size, shared=shared)


def inspect_project(object_id, approved=None):
    roots = [root for key, _, root in _projects() if key == object_id]
    if len(roots) != 1:
        raise LookupError("Unknown or ambiguous project")
    root = roots[0]
    sessions = list(_sessions(root))
    seen = set()
    result = dict(sessions=len(sessions), busy=0, errors=0, changed=0, tokens=[],
                  files=0, bytes=0, failed=0, tiles=0)
    if approved is None:
        result["documents"] = _usage(root, seen)
        usage = [_usage(s, seen) for s in sessions]
        result["runs"] = {k: sum(row[k] for row in usage) for k in result["documents"]}
    pending = set(approved or [])
    for session in sessions:
        for pair in (session / "pairs").glob("*"):
            production = pair / "production"
            if (production.resolve() != production or not (production / ".pair.lock").is_file()
                    or (production / ".pair.lock").is_symlink()):
                continue
            try:
                if paths.production_dir(session.name, pair.name) != production:
                    continue
                # Do not hold the writer lock during the potentially long preview.
                if production_store.production_pair_runner_active(session.name, pair.name):
                    result["busy"] += 1
                    continue
                plan = build_plan(session.name, pair.name)
                if not plan or not (plan.tiles or plan.failed):
                    continue
                summary = plan.summary()
                token = summary["token"]
                if approved is None:
                    result["tokens"].append(token)
                elif token in pending:
                    with production_store.production_pair_lock(session.name, pair.name):
                        fresh = build_plan(session.name, pair.name)
                        if not fresh or not fresh.apply(token):
                            continue
                        pending.remove(token)
                else:
                    continue
                for k in ("files", "bytes", "failed", "tiles"):
                    result[k] += summary[k]
            except production_store.ProductionConflictError:
                result["busy"] += 1
            except Exception:
                result["errors"] += 1
                log.exception("Storage check failed for %s/%s", session.name, pair.name)
    result["changed"] = len(pending)
    return result
