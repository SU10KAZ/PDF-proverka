"""
project_move_service — перенос проекта (документа projects_v2) в другой объект.

Работает только в режиме `projects_v2_primary`: источник истины — папка
`projects_v2/objects/<объект>/disciplines/<раздел>/documents/<код>`. Перенос
переносит папку документа целиком (все версии, артефакты, кропы, review) в
`objects/<целевой объект>/disciplines/<раздел>/documents/<код>` и синхронизирует
то, что ключуется объектом:

  * `document.json` → object_id / object_folder / discipline;
  * `project_info.section` в версиях (если раздел меняется);
  * `_system/old_to_new_map.json` → пути v2 документа;
  * `decisions_log.json` → object_id у вердиктов этого проекта (чтобы база
    решений эксперта переехала вместе с проектом);
  * `project_groups.json` → проект убирается из групп старого объекта.

Безопасность — тот же контракт, что у переименования: все проверки (объект,
конфликт имени в целевом объекте, идущий аудит) ДО первой мутации, затем снимок
мутируемых JSON → append-only confirmation log → guard. Ничего не удаляется,
операция обратима переносом обратно.
"""
from __future__ import annotations

import json
import os
import shutil
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from backend.app.core import config
from backend.app.services.common import project_service


class MoveError(Exception):
    """Базовая ошибка переноса → 400."""


class MoveNotFoundError(MoveError):
    """Проект или объект не найден → 404."""


class MoveConflictError(MoveError):
    """В целевом объекте уже есть документ с тем же шифром → 409."""


class MoveBusyError(MoveError):
    """По проекту идёт аудит → 409."""


def _within(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
        return True
    except ValueError:
        return False


def _load_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def _atomic_write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def _is_running(*ids: str) -> bool:
    try:
        from backend.app.pipeline.manager import pipeline_manager
    except Exception:
        return False
    for pid in {i for i in ids if i}:
        try:
            if pipeline_manager.is_running(pid):
                return True
        except Exception:
            continue
    return False


def _project_id_forms(code: str, discipline: Optional[str]) -> set[str]:
    forms = {code}
    if discipline:
        forms.add(f"{discipline}/{code}")
    return forms


def _remap_old_to_new_map(map_path: Path, old_doc_dir: Path, new_doc_dir: Path) -> int:
    data = _load_json(map_path)
    if not isinstance(data, dict):
        return 0
    old_prefix, new_prefix = str(old_doc_dir), str(new_doc_dir)

    def _repath(value: Any) -> Any:
        if isinstance(value, str) and (value == old_prefix or value.startswith(old_prefix + os.sep)):
            return new_prefix + value[len(old_prefix):]
        return value

    changed = 0
    for entry in data.get("migrations", []) or []:
        if not isinstance(entry, dict):
            continue
        touched = False
        for key in ("v2_document_dir", "v2_version_dir"):
            if key in entry:
                nv = _repath(entry.get(key))
                if nv != entry.get(key):
                    entry[key] = nv
                    touched = True
        for f in entry.get("files", []) or []:
            if isinstance(f, dict):
                nv = _repath(f.get("new_path"))
                if nv != f.get("new_path"):
                    f["new_path"] = nv
                    touched = True
        if touched:
            changed += 1
    if changed:
        _atomic_write_json(map_path, data)
    return changed


def _remap_decisions_object(path: Path, ids: set[str], old_object_id: str,
                            new_object_id: str) -> int:
    data = _load_json(path)
    if data is None:
        return 0
    entries = data["entries"] if isinstance(data, dict) and "entries" in data else data
    if not isinstance(entries, list):
        return 0
    changed = 0
    for e in entries:
        if not isinstance(e, dict):
            continue
        if e.get("object_id") != old_object_id or e.get("source_project") not in ids:
            continue
        e["object_id"] = new_object_id
        changed += 1
    if changed:
        _atomic_write_json(path, data)
    return changed


def _drop_from_groups(path: Path, ids: set[str], old_object_id: str) -> int:
    """Убрать проект из групп старого объекта (группа другого объекта его не видит)."""
    data = _load_json(path)
    if not isinstance(data, dict):
        return 0
    sections = data.get(old_object_id)
    if not isinstance(sections, dict):
        return 0
    changed = 0
    for glist in sections.values():
        if not isinstance(glist, list):
            continue
        for g in glist:
            if not isinstance(g, dict) or not isinstance(g.get("project_ids"), list):
                continue
            kept = [pid for pid in g["project_ids"] if pid not in ids]
            if len(kept) != len(g["project_ids"]):
                changed += len(g["project_ids"]) - len(kept)
                g["project_ids"] = kept
    if changed:
        _atomic_write_json(path, data)
    return changed


def move_project_to_object(
    project_id: str,
    target_object_id: str,
    section: Optional[str] = None,
    *,
    source_object_id: Optional[str] = None,
    v2_root: Optional[Path] = None,
    decisions_log_file: Optional[Path] = None,
    project_groups_file: Optional[Path] = None,
    check_running: bool = True,
) -> dict[str, Any]:
    """Перенести документ в другой объект (и, по желанию, в другой раздел).

    ``section`` — раздел в целевом объекте; пусто → прежний раздел.
    ``source_object_id`` — объект, в котором проект сейчас (иначе — объект
    запроса из X-Object-Id).
    """
    from backend.app.services.storage import storage_write_facade as _swf
    from backend.app.services.storage.projects_v2_adapter import ProjectsV2Adapter
    from backend.app.services.storage.storage_write_facade import V2Target
    from backend.app.services.storage.v2_primary_wiring import (
        backup_paths_before_destructive,
        guard_destructive_v2_primary,
        record_destructive_confirmation,
    )

    target_object_id = (target_object_id or "").strip()
    if not target_object_id:
        raise MoveError("Не задан целевой объект")

    if v2_root is not None:
        root = Path(v2_root).resolve()
    else:
        if not _swf.v2_is_primary():
            raise MoveError("Перенос между объектами доступен только в режиме projects_v2_primary")
        resolved = _swf.get_write_facade().v2_root()
        if resolved is None:
            raise MoveError("Папка projects_v2 не настроена")
        root = Path(resolved).resolve()

    adapter = ProjectsV2Adapter(root)
    doc = adapter.find_document_by_project_id(project_id, object_id=source_object_id)
    if doc is None:
        raise MoveNotFoundError(f"Проект '{project_id}' не найден")

    doc_dir = Path(doc["doc_dir"]).resolve()
    objects_root = (root / "objects").resolve()
    if not _within(doc_dir, objects_root):
        raise MoveNotFoundError(f"Проект '{project_id}' вне projects_v2")

    code = doc["document_code"]
    old_object_id = doc.get("object_id") or source_object_id or ""
    old_discipline = doc.get("discipline") or doc_dir.parent.parent.name
    new_discipline = (section or "").strip() or old_discipline

    target = next((o for o in adapter.list_objects() if o.get("object_id") == target_object_id), None)
    if target is None:
        raise MoveNotFoundError(f"Объект '{target_object_id}' не найден в projects_v2")
    target_obj_dir = adapter.object_dir(target["folder_name"]).resolve()

    if target_object_id == old_object_id:
        raise MoveError("Проект уже в этом объекте — для смены раздела используйте «Новый раздел»")

    new_doc_dir = target_obj_dir / "disciplines" / new_discipline / "documents" / doc_dir.name
    if not _within(new_doc_dir, objects_root):
        raise MoveError("Целевой путь вне projects_v2")
    if new_doc_dir.exists():
        raise MoveConflictError(
            f"В объекте «{target.get('display_name') or target['folder_name']}», "
            f"раздел {new_discipline}, уже есть проект '{doc_dir.name}'"
        )
    if adapter.find_document(code, object_id=target_object_id) is not None:
        raise MoveConflictError(
            f"В объекте «{target.get('display_name') or target['folder_name']}» "
            f"уже есть проект '{code}'"
        )
    if check_running and _is_running(project_id, code, f"{old_discipline}/{code}"):
        raise MoveBusyError(f"По проекту '{code}' идёт аудит. Сначала отмените его.")

    # ── safety-контракт: снимок → confirmation → guard ──
    map_path = root / "_system" / "old_to_new_map.json"
    backup_id = backup_paths_before_destructive(
        [doc_dir / "document.json", map_path], root, "move_project_object", label=code,
    )
    record_destructive_confirmation(
        V2Target(
            object_folder=doc["object_folder"],
            discipline=old_discipline,
            document_code=code,
            version_id=doc.get("current_version") or "v001",
        ),
        root, op="move_project_object", backup_id=backup_id, project_id=project_id,
    )
    guard_destructive_v2_primary("move_project_object", confirmed=True, backup_id=backup_id)

    # ── APPLY ──
    new_doc_dir.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(doc_dir), str(new_doc_dir))

    warnings: list[str] = []
    dj_path = new_doc_dir / "document.json"
    dj = _load_json(dj_path)
    if isinstance(dj, dict):
        dj["object_id"] = target_object_id
        dj["object_folder"] = target["folder_name"]
        dj["discipline"] = new_discipline
        dj.setdefault("moves", []).append({
            "at": datetime.now().isoformat(timespec="seconds"),
            "from_object_id": old_object_id,
            "from_object_folder": doc.get("object_folder"),
            "from_discipline": old_discipline,
            "to_object_id": target_object_id,
            "to_discipline": new_discipline,
            "backup_id": backup_id,
        })
        _atomic_write_json(dj_path, dj)
    else:
        warnings.append("document.json не прочитан — object_id не обновлён")

    if new_discipline != old_discipline:
        try:
            project_service._write_v2_doc_section(new_doc_dir, new_discipline)
        except Exception as ex:
            warnings.append(f"section: {ex}")

    stores: dict[str, int] = {}
    ids = _project_id_forms(code, old_discipline) | {project_id}
    steps = (
        ("old_to_new_map", lambda: _remap_old_to_new_map(map_path, doc_dir, new_doc_dir)),
        ("decisions_log", lambda: _remap_decisions_object(
            Path(decisions_log_file or config.DECISIONS_LOG_FILE), ids,
            old_object_id, target_object_id)),
        ("project_groups", lambda: _drop_from_groups(
            Path(project_groups_file or config.PROJECT_GROUPS_FILE), ids, old_object_id)),
    )
    for name, fn in steps:
        try:
            stores[name] = fn()
        except Exception as ex:
            warnings.append(f"{name}: {ex}")

    project_service.invalidate_project_cache()
    try:
        from backend.app.services.common import object_stats
        object_stats.invalidate()
    except Exception:
        pass

    print(
        f"[move_project_object] {doc_dir} -> {new_doc_dir} | backup={backup_id} | "
        f"stores={stores} | warnings={warnings}"
    )
    return {
        "status": "moved",
        "project_id": project_id,
        "from_object_id": old_object_id,
        "to_object_id": target_object_id,
        "section": new_discipline,
        "old_path": str(doc_dir),
        "new_path": str(new_doc_dir),
        "backup_id": backup_id,
        "stores": stores,
        "warnings": warnings,
    }
