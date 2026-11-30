"""Проверка архива: распаковка в чистую папку, контрольные суммы, пересчёт без обращения к моделям.

Запуск (репозиторий не нужен, достаточно Python с пакетами стенда):
  python verify_archive.py --archive <PCV3_models_20261127.zip> --work <пустая или несуществующая папка>

Что делается:
  1. архив распаковывается, каждая запись сверяется с SHA256SUMS; ``restore.py`` раскладывает одинаковые файлы;
  2. журналы пересобираются из сырых потоков (``normalize.py`` → ``logs_recomputed/``) и сравниваются с ``logs/`` побайтно;
  3. повторяется сверка (``reconcile.py``) и все расчёты оценки: приёмка книги инженера, проверка единых решений и
     сборка меток серий из обезличенных меток (``harmonize_labels.py --check``, ``unblind.py``), ``to_series.py e2e`` и ``published`` (серии сквозных
     прогонов из результатов прогонов), ``score.py report`` по каждой серии с разметкой, ``score_verifier.py``,
     ``compare_mdfix.py``, ``score_consolidator.py``, ``analyze_e2e.py``, ``unit_paths.py``, ``final_tables.py``,
     ``miner_validation_detail.py``;
  4. файлы комплекта до и после пересчёта сравниваются по содержимому — изменений быть не должно (JSON сравнивается
     по разобранному значению: порядок ключей в части итогов score.py зависит от запуска, числа — нет);
  5. пересчёт под другой эталон: оценка и сводка серии Miner пересчитываются с изменённой копией разметки (одна
     единица переведена в класс «СПОРНО») — итог и число единиц в сводке обязаны измениться, модели не вызываются.

Исполняемые файлы CLI моделей на время проверки подменены на ``/bin/false``, а из PATH убраны все каталоги, кроме
системных: любой вызов модели завершился бы ошибкой.

Изоляция от рабочих каталогов автора: ключ ``--forbid <каталог>`` (можно несколько раз) запрещает шагам пересчёта
открывать файлы и читать каталоги внутри названного пути — обращение завершается ошибкой и попадает в отчёт. Так
проверяется, что расчёты идут только по содержимому архива (внешняя проверка от 30.11.2026 нашла обращение расчёта
сведения к каталогу прежнего этапа). Папка ``--work`` не должна лежать внутри запрещённого пути.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

NAME = "PCV3_models_20261127"
LOG_FILES = ("runs.csv", "stages.csv", "calls.jsonl", "attempts.jsonl", "usage_raw.jsonl")

# Подключается к каждому шагу пересчёта через PYTHONPATH: обращение к запрещённому каталогу — ошибка и запись в журнал.
GUARD = '''import os
import sys

_FORBID = [p.rstrip("/") for p in os.environ.get("PCV3_VERIFY_FORBID", "").split(os.pathsep) if p]
_LOG = os.environ.get("PCV3_VERIFY_FORBID_LOG")


def _hook(event, args):
    if event not in ("open", "os.listdir", "os.scandir") or not args or not isinstance(args[0], (str, bytes, os.PathLike)):
        return
    try:
        path = os.path.realpath(os.fsdecode(args[0]))
    except (TypeError, ValueError):
        return
    for prefix in _FORBID:
        if path == prefix or path.startswith(prefix + "/"):
            if _LOG:
                with open(_LOG, "a", encoding="utf-8") as fh:
                    fh.write(f"{event}\\t{path}\\t{sys.argv[0]}\\n")
            raise PermissionError(f"обращение к запрещённому каталогу: {path}")


if _FORBID:
    sys.addaudithook(_hook)
'''


def sha(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def content(path: Path) -> str:
    """Отпечаток содержимого: для JSON — по разобранному значению (порядок ключей объекта не важен), иначе побайтно."""
    if path.suffix == ".json":
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
            return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()
        except (ValueError, UnicodeDecodeError):
            pass
    return sha(path)


def tree(root: Path, skip: tuple[str, ...]) -> dict[str, str]:
    return {str(p.relative_to(root)): content(p) for p in sorted(root.rglob("*"))
            if p.is_file() and p.relative_to(root).parts[0] not in skip and "__pycache__" not in p.parts}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--archive", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--forbid", action="append", default=[], help="каталог, к которому шагам пересчёта обращаться запрещено")
    args = ap.parse_args()
    work = Path(args.work).resolve()
    forbid = [str(Path(p).resolve()) for p in args.forbid]
    if any(str(work) == p or str(work).startswith(p + "/") for p in forbid):
        raise SystemExit("папка --work лежит внутри запрещённого каталога")
    if work.exists() and any(work.iterdir()):
        raise SystemExit(f"папка {work} не пуста")
    work.mkdir(parents=True, exist_ok=True)
    report: dict = {"archive": str(Path(args.archive).resolve()), "archive_sha256": sha(Path(args.archive)), "steps": []}

    def step(name: str, ok: bool, **detail) -> None:
        report["steps"].append({"step": name, "ok": bool(ok), **detail})
        print(("ПРОЙДЕНО  " if ok else "ОТКАЗ     ") + name + (f"  {json.dumps(detail, ensure_ascii=False)[:300]}" if detail else ""))

    with zipfile.ZipFile(args.archive) as zf:
        zf.extractall(work)
    root = work / NAME
    sums = [line.split("  ", 1) for line in (root / "SHA256SUMS").read_text(encoding="utf-8").splitlines() if line.strip()]
    bad = [rel for digest, rel in sums if not (root / rel).is_file() or sha(root / rel) != digest]
    listed = {rel for _, rel in sums}
    extra = sorted({str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()} - listed - {"MANIFEST.json", "SHA256SUMS"})
    step("контрольные суммы всех файлов архива совпали", not bad and not extra, files=len(sums), mismatched=bad[:5], unlisted=extra[:5])

    env = {"PATH": "/usr/bin:/bin", "HOME": str(work / "home"), "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1",
           "PCV3_MODELS_KIT": str(root), "PYTHONPATH": f"{root / 'code' / 'snapshot'}{os.pathsep}{root / 'code' / 'stand'}",
           "PCV3_MODELS_CLAUDE_BIN": "/bin/false", "PCV3_MODELS_CODEX_BIN": "/bin/false"}
    (work / "home").mkdir()
    stand = root / "code" / "stand"
    guard_log = work / "FORBIDDEN_ACCESS.log"
    if forbid:
        (work / "guard").mkdir()
        (work / "guard" / "sitecustomize.py").write_text(GUARD, encoding="utf-8")
        env.update({"PYTHONPATH": f"{work / 'guard'}{os.pathsep}{env['PYTHONPATH']}", "PCV3_VERIFY_FORBID": os.pathsep.join(forbid),
                    "PCV3_VERIFY_FORBID_LOG": str(guard_log)})
        report["forbidden_paths"] = forbid

    def run(name: str, argv: list[str], cwd: Path, extra_env: dict | None = None, expect: int = 0) -> subprocess.CompletedProcess:
        proc = subprocess.run([sys.executable, *argv], cwd=cwd, env={**env, **(extra_env or {})}, capture_output=True, text=True)
        step(name, proc.returncode == expect, exit_code=proc.returncode, **({"stderr": proc.stderr[-400:]} if proc.returncode != expect else {}))
        return proc

    run("восстановление одинаковых файлов (restore.py)", ["restore.py"], root)
    before = tree(root, ("logs_recomputed", "code"))

    run("журналы пересобраны из сырых потоков (normalize.py)", [str(stand / "normalize.py"), "--kit", str(root), "--out", "logs_recomputed"], root)
    differ = [name for name in LOG_FILES if not (root / "logs_recomputed" / name).exists()
              or sha(root / "logs_recomputed" / name) != sha(root / "logs" / name)]
    step("пересобранные журналы побайтно равны журналам комплекта", not differ, files=list(LOG_FILES), differ=differ)
    run("сверка журналов (reconcile.py)", [str(stand / "reconcile.py"), "--kit", str(root), "--logs", "logs_recomputed"], root)
    same = (root / "logs" / "RECONCILIATION.json").exists() and \
        content(root / "logs_recomputed" / "RECONCILIATION.json") == content(root / "logs" / "RECONCILIATION.json")
    step("итог сверки совпал с итогом комплекта", same)

    scoring = root / "scoring"
    # Эталон инженера переводится заново из его книги: действующая разметка обязана получиться той же.
    books = sorted((scoring / "gold").glob("*.xlsx"))
    if (scoring / "gold" / "ACTIVE.json").exists() and books:
        run("приёмка эталона инженера из книги (import_engineer_gold.py)", [str(stand / "import_engineer_gold.py"), "--xlsx", str(books[0])], root)
    # Метки серий собираются заново из меток разметчиков: единые решения применены полностью (--check), файл меток серии
    # получается из обезличенных меток и ключа (unblind.py) тем же, что лежит в комплекте.
    for key_path in sorted((scoring / "blind_keys").glob("*.json")):
        name = key_path.stem
        target = scoring / f"adjudication_{name}.json"
        if not (scoring / f"harmonization_{name}.json").exists() or not target.exists():
            continue
        run(f"единые решения по меткам применены полностью, набор {name} (harmonize_labels.py --check)",
            [str(stand / "harmonize_labels.py"), name, "--check"], root)
        evaluator = json.loads(target.read_text(encoding="utf-8")).get("evaluator") or ""
        run(f"метки серии из обезличенных меток и ключа, набор {name} (unblind.py)",
            [str(stand / "unblind.py"), name, "--evaluator", evaluator], root)
    # Серии сквозных прогонов строятся заново из результатов прогонов; метки опубликованных карточек — из меток полной серии.
    if (scoring / "adjudication_e2e_eom_final.json").exists():
        run("серия сквозных прогонов ЭОМ из результатов прогонов (to_series.py e2e)", [str(stand / "to_series.py"), "e2e"], root)
        run("серия опубликованных карточек (to_series.py published)", [str(stand / "to_series.py"), "published"], root)
    series = sorted(p.name[len("adjudication_"):-len(".json")] for p in scoring.glob("adjudication_*.json")
                    if (scoring / "series" / p.name[len("adjudication_"):-len(".json")]).is_dir())
    for name in series:
        run(f"оценка серии {name} (score.py report)", ["score.py", "report", f"series/{name}"], scoring)
    for name in sorted(p.name[len("verifier_"):-len("_scores.json")] for p in scoring.glob("verifier_*_scores.json")):
        run(f"оценка проверки, серия {name} (score_verifier.py)", [str(stand / "score_verifier.py"), "--series", name], root)
    if (scoring / "verifier_mdfix_comparison.json").exists():
        run("сравнение правил о Markdown внутри модели (compare_mdfix.py)", [str(stand / "compare_mdfix.py")], root)
    if (root / "miner" / "MINER_G1.json").exists():
        run("сводка серии поиска (miner_report.py)", [str(stand / "miner_report.py")], root)
    if (scoring / "consolidator_scores.json").exists():
        run("оценка сведения (score_consolidator.py)", [str(stand / "score_consolidator.py")], root)
    if (root / "e2e" / "E2E_FACTS.json").exists():
        run("факты сквозных прогонов (analyze_e2e.py)", [str(stand / "analyze_e2e.py")], root)
    if (root / "e2e" / "E2E_UNIT_PATHS.json").exists():
        run("путь единиц разметки по стадиям (unit_paths.py)", [str(stand / "unit_paths.py")], root)
    if (root / "FINAL_TABLE.md").exists():
        run("итоговые таблицы (final_tables.py)", [str(stand / "final_tables.py")], root)
    if (root / "GOLD_V1_COMPARISON.md").exists():
        run("сравнение показателей до и после эталона (gold_compare.py)", [str(stand / "gold_compare.py")], root)
    if (root / "miner" / "VALIDATION_DETAIL.json").exists():
        run("проверка прослеживаемости Miner по карточкам", [str(stand / "miner_validation_detail.py")], root)
    after = tree(root, ("logs_recomputed", "code"))
    changed = sorted(k for k in after if before.get(k) != after[k])
    removed = sorted(k for k in before if k not in after)
    step("пересчёт не изменил ни одного файла комплекта", not changed and not removed, files=len(after), changed=changed[:10], removed=removed[:10])

    # Пересчёт под другой эталон: копия нужной части комплекта, в копии разметки одна единица класса «ИЗМЕНЕНИЕ»
    # переведена в «СПОРНО». Проверяется вся цепочка, а не только score.py: сводка серии поиска обязана взять новую
    # разметку (дефект, найденный внешней проверкой 28.11.2026: miner_report.py читал прежний файл).
    if "miner_G1" in series:
        demo_kit = work / "newgold_kit"
        demo = demo_kit / "scoring"
        shutil.copytree(scoring, demo, ignore=shutil.ignore_patterns("blind", "blind_keys", "__pycache__"))
        for rel in ("miner/MINER_G1.json", "miner/VALIDATION_DETAIL.json", "logs/runs.csv"):
            (demo_kit / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(root / rel, demo_kit / rel)
        active = demo / "gold" / "ACTIVE.json"
        active_name = json.loads(active.read_text(encoding="utf-8"))["markup"] if active.exists() else "markup_preliminary.json"
        markup = json.loads((demo / "gold" / active_name).read_text(encoding="utf-8"))
        moved = None
        for candidate in markup["candidates"]:
            klass = next((k for k in ("class", "klass", "category") if candidate.get(k) == "ИЗМЕНЕНИЕ"), None)
            if klass:
                candidate[klass], moved = "СПОРНО", candidate.get("id") or candidate.get("candidate_id")
                break
        (demo / "markup_changed.json").write_text(json.dumps(markup, ensure_ascii=False, indent=1), encoding="utf-8")
        demo_env = {"PCV3_MARKUP": str(demo / "markup_changed.json"), "PCV3_MODELS_KIT": str(demo_kit)}
        old = content(demo / "scores_miner_G1.json")
        before_summary = json.loads((demo_kit / "miner" / "MINER_G1.json").read_text(encoding="utf-8"))
        run("оценка серии Miner с изменённой разметкой (PCV3_MARKUP)", ["score.py", "report", "series/miner_G1"], demo, demo_env)
        step("итог оценки изменился вслед за разметкой, модели не вызывались",
             moved is not None and content(demo / "scores_miner_G1.json") != old, unit_moved=moved)
        run("сводка серии Miner с изменённой разметкой (miner_report.py)", [str(stand / "miner_report.py")], demo_kit, demo_env)
        after_summary = json.loads((demo_kit / "miner" / "MINER_G1.json").read_text(encoding="utf-8"))
        step("сводка серии поиска взяла новую разметку: число единиц основного класса уменьшилось на одну",
             after_summary.get("main_units") == before_summary.get("main_units", 0) - 1,
             main_units_before=before_summary.get("main_units"), main_units_after=after_summary.get("main_units"),
             core_claims_before=before_summary.get("core_claims"), core_claims_after=after_summary.get("core_claims"))

    if forbid:
        blocked = guard_log.read_text(encoding="utf-8").splitlines() if guard_log.exists() else []
        step("шаги пересчёта не обращались к каталогам вне архива", not blocked, forbidden=forbid, blocked=blocked[:10])
    report["ok"] = all(s["ok"] for s in report["steps"])
    (work / "VERIFY_REPORT.json").write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"итог: {sum(s['ok'] for s in report['steps'])} из {len(report['steps'])}; отчёт: {work / 'VERIFY_REPORT.json'}")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
