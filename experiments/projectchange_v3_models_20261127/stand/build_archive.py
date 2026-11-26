"""Архив комплекта сравнения моделей: сборка, манифест, контрольные суммы.

Запуск из корня рабочей копии ветки:
  python experiments/projectchange_v3_models_20261127/stand/build_archive.py --out <папка для архива>
Результат: <out>/PCV3_models_20261127.zip, рядом — MANIFEST.json и SHA256SUMS (они же внутри архива).

Корень архива = корень комплекта (README.md — единая точка входа) плюс папка ``code/``:
  code/stand/      скрипты стенда из коммита ветки (те же, что лежат в репозитории);
  code/snapshot/   модули движка, нужные пересчёту без обращения к моделям (project_change_v3);
  code/models.bundle, code/patches/, code/COMMITS.txt, code/APPLY.md — коммиты ветки поверх вершины A1.

В архив не входят воспроизводимые рабочие копии сквозных прогонов: копии входа внутри стендов
(``e2e/runs/*/projects_v2|appdata|data|action_log``), увеличенные кадры и фрагменты подготовки источников
(``.../project_change_v3/source/``) и прочие изображения стендов. Всё, что реально ушло в модели, лежит в ``blobs/``
(хранилище по содержимому) и входит целиком. Одинаковые файлы крупнее 16 КБ хранятся один раз: вторые и следующие
копии перечислены в ``DEDUP.json`` и восстанавливаются скриптом ``restore.py`` после распаковки.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
NAME = "PCV3_models_20261127"
A1_HEAD = "e4bff4700"
BRANCH = "experiment/projectchange-v3-models"
STAND_REL = "experiments/projectchange_v3_models_20261127/stand"
SNAPSHOT = ["backend/__init__.py", "backend/app/__init__.py", "backend/app/services/__init__.py",
            "backend/app/services/project_change_v3"]
SKIP_PARTS = ("__pycache__", ".pytest_cache", ".fake_state")
E2E_STAND_DIRS = ("projects_v2", "appdata", "data", "action_log")
DEDUP_MIN_BYTES = 16 * 1024

RESTORE = '''"""Восстановить одинаковые файлы, которые в архиве хранятся один раз. Запуск: python restore.py"""
import json
import shutil
from pathlib import Path

here = Path(__file__).resolve().parent
count = 0
for rel, source in json.loads((here / "DEDUP.json").read_text(encoding="utf-8")).items():
    target = here / rel
    if not target.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(here / source, target)
        count += 1
print(f"восстановлено копий: {count}")
'''


def sha(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def want(rel: Path) -> bool:
    parts = rel.parts
    if any(p in SKIP_PARTS for p in parts) or rel.suffix in (".pyc", ".lock", ".pid") or rel.name == ".pair.lock":
        return False
    if rel.suffix == ".zip" or parts[0] in ("code", "logs_recomputed"):
        return False
    if parts[:2] == ("e2e", "runs") and len(parts) > 3:
        if parts[3] in E2E_STAND_DIRS:
            return False
        if "project_change_v3" in parts and "source" in parts:
            return False
        if parts[3] != "collected" and rel.suffix.lower() in (".png", ".jpg", ".jpeg", ".pdf"):
            return False
    return True


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--kit", default="")
    args = ap.parse_args()
    import common

    kit = Path(args.kit).resolve() if args.kit else common.kit()
    out = Path(args.out).resolve()
    stage = out / NAME
    if stage.exists():
        shutil.rmtree(stage)
    stage.mkdir(parents=True)

    git = lambda *a: subprocess.run(["git", "-C", str(REPO), *a], capture_output=True, text=True, check=True).stdout  # noqa: E731
    dirty = git("status", "--porcelain", "--untracked-files=no").strip()
    if dirty:
        raise SystemExit("рабочая копия содержит незакоммиченные правки — архив собирается только из коммита:\n" + dirty)
    head = git("rev-parse", "HEAD").strip()

    seen: dict[str, str] = {}
    dedup: dict[str, str] = {}
    skipped = {"files": 0, "bytes": 0}
    for path in sorted(kit.rglob("*")):
        if not path.is_file() or path.is_symlink():
            continue
        rel = path.relative_to(kit)
        if not want(rel):
            skipped["files"] += 1
            skipped["bytes"] += path.stat().st_size
            continue
        if rel.parts[0] != "blobs" and path.stat().st_size >= DEDUP_MIN_BYTES:
            digest = sha(path)
            if digest in seen:
                dedup[str(rel)] = seen[digest]
                continue
            seen[digest] = str(rel)
        target = stage / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
    (stage / "DEDUP.json").write_text(json.dumps(dedup, ensure_ascii=False, indent=0, sort_keys=True), encoding="utf-8")
    (stage / "restore.py").write_text(RESTORE, encoding="utf-8")

    code = stage / "code"
    (code / "stand").mkdir(parents=True)
    (code / "snapshot").mkdir()
    tar = subprocess.run(["git", "-C", str(REPO), "archive", head, STAND_REL], capture_output=True, check=True).stdout
    subprocess.run(["tar", "-x", "-C", str(code / "stand"), f"--strip-components={len(Path(STAND_REL).parts)}"], input=tar, check=True)
    tar = subprocess.run(["git", "-C", str(REPO), "archive", head, *SNAPSHOT], capture_output=True, check=True).stdout
    subprocess.run(["tar", "-x", "-C", str(code / "snapshot")], input=tar, check=True)
    subprocess.run(["git", "-C", str(REPO), "bundle", "create", str(code / "models.bundle"), f"{A1_HEAD}..{head}"],
                   check=True, capture_output=True)
    (code / "patches").mkdir()
    subprocess.run(["git", "-C", str(REPO), "format-patch", "-q", "-o", str(code / "patches"), f"{A1_HEAD}..{head}"], check=True)
    (code / "COMMITS.txt").write_text(
        f"Вершина ветки A1 (этап 3): {git('rev-parse', A1_HEAD).strip()}\nВетка: {BRANCH}\nВершина: {head}\n\n"
        + git("log", "--reverse", "--format=%H %ad%n    %s", "--date=iso-strict", f"{A1_HEAD}..{head}")
        + "\nИзменённые файлы:\n" + git("diff", "--stat", A1_HEAD, head), encoding="utf-8")
    (code / "APPLY.md").write_text(
        "# Как получить код стенда\n\n"
        f"Ветка `{BRANCH}` стоит поверх вершины ветки A1 этапа 3 (`{A1_HEAD}`, архив `PCV3_stage3_20261126.zip`,\n"
        "папка `code/` того архива). Код движка отличается от A1 пятью строками — профилем модели `haiku55`\n"
        "в `backend/app/services/project_change_v3/contracts.py`; остальное — папка стенда.\n\n"
        "```bash\n"
        "# вариант 1: связка коммитов (в клоне репозитория, где есть вершина A1)\n"
        f"git fetch <путь>/code/models.bundle HEAD:{BRANCH}\n"
        f"git worktree add ../pcv3-models {BRANCH}\n\n"
        "# вариант 2: патчи поверх вершины A1\n"
        f"git worktree add ../pcv3-models -b {BRANCH} {A1_HEAD}\n"
        "cd ../pcv3-models && git am <путь>/code/patches/*.patch\n"
        "```\n\n"
        "Пересчёту без обращения к моделям репозиторий не нужен: достаточно `code/stand/` и `code/snapshot/`\n"
        "из этого архива (команды — в `README.md`, раздел «Пересчёт»).\n\n"
        "Ветка не опубликована и на портал не выкатывалась.\n", encoding="utf-8")

    manifest = {"archive": NAME, "a1_head": git("rev-parse", A1_HEAD).strip(), "branch": BRANCH, "head": head,
                "kit_files_not_included": skipped, "deduplicated_files": len(dedup), "files": {}}
    sums = []
    for path in sorted(stage.rglob("*")):
        if path.is_file():
            rel = str(path.relative_to(stage))
            digest = sha(path)
            manifest["files"][rel] = {"sha256": digest, "bytes": path.stat().st_size}
            sums.append(f"{digest}  {rel}")
    manifest["total_files"] = len(manifest["files"])
    manifest["total_bytes"] = sum(v["bytes"] for v in manifest["files"].values())
    (stage / "MANIFEST.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    (stage / "SHA256SUMS").write_text("\n".join(sums) + "\n", encoding="utf-8")

    archive = out / f"{NAME}.zip"
    if archive.exists():
        archive.unlink()
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        for path in sorted(stage.rglob("*")):
            if path.is_file():
                zf.write(path, f"{NAME}/{path.relative_to(stage)}")
    shutil.copyfile(stage / "MANIFEST.json", out / "MANIFEST.json")
    shutil.copyfile(stage / "SHA256SUMS", out / "SHA256SUMS")
    shutil.rmtree(stage)
    digest = sha(archive)
    (out / "ARCHIVE_SHA256.txt").write_text(f"{digest}  {archive.name}\n", encoding="utf-8")
    print(json.dumps({"archive": str(archive), "bytes": archive.stat().st_size, "sha256": digest, "files": manifest["total_files"],
                      "unpacked_bytes": manifest["total_bytes"], "deduplicated_files": len(dedup),
                      "kit_files_not_included": skipped, "head": head}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
