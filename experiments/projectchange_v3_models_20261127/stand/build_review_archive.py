"""Компактный архив для внешней независимой проверки (без исходных листов, изображений, промптов и кода движка).

Запуск из корня рабочей копии ветки:
  python experiments/projectchange_v3_models_20261127/stand/build_review_archive.py --out <папка>
Результат: <out>/PCV3_models_review_20261130_v4.zip, внутри — MANIFEST.json и SHA256SUMS. Редакция 1
(PCV3_models_review_20261128.zip) — архив, по которому шла внешняя проверка 28.11.2026; редакция 2 — исправления по
её итогам; редакция 3 — пересчёт по эталону инженера (`PCV3_models_review_20261130_v3.zip`, по нему шла вторая внешняя
проверка 30.11.2026); редакция 4 — перенос решений инженера в метки и исправления по второй проверке. Прежние редакции
не пересобираются.

Состав (корень архива — папка PCV3_models_review_20261130_v4/):
  REVIEW_BRIEF.md          задание проверяющему (из review/REVIEW_BRIEF.md комплекта)
  TASK.md                  исходное задание дословно
  kit/...                  отобранные файлы комплекта по тем же относительным путям: протокол и отступления, журналы,
                           разметка, правила, обезличенные ответы, метки, ключи, итоги расчётов, итоговые таблицы
  author_conclusions/...   выводы исполнителя — проверяющему предложено открыть их после собственного расчёта
  code/stand/...           скрипты стенда из коммита ветки (логика расчётов)

В архив НЕ входят: исходные PDF и изображения листов, входы вызовов моделей (blobs, inputs кроме заданий и истины
серии проверки), сырые ответы прогонов (e2e/runs, miner|verifier|consolidator по каналам), полные тексты промптов,
код движка, файлы настроек и журналы процессов. Перед упаковкой каждый текстовый файл проверяется на ключи, токены и
адреса почты: при находке архив не создаётся.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import zipfile
from pathlib import Path

import common

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
NAME = "PCV3_models_review_20261130_v4"

KIT_PATTERNS = [
    "README.md", "FINAL_TABLE.md", "final_table_runs.csv", "final_table_models.json",
    "GOLD_V1_COMPARISON.md", "gold_v1_comparison.json", "preliminary_0/**/*.md", "preliminary_0/**/*.json", "preliminary_0/*.csv",
    "review/EXTERNAL_REVIEW_chatgpt_20261128.txt", "review/REVIEW_RESPONSE.md",
    "review/EXTERNAL_REVIEW_chatgpt_20261130.txt", "review/REVIEW_RESPONSE_2.md", "review/external_20261130/*",
    "revision_3/**/*.md", "revision_3/**/*.json", "revision_3/*.csv",
    "inputs/consolidator/STAGE3_REFERENCE.json", "inputs/consolidator/STAGE3_A1_r4_consolidated_view.json",
    "protocol/TASK.md", "protocol/PROTOCOL.md", "protocol/MIXED_RULE.md", "protocol/MIXED_DECISION.md",
    "protocol/VERIFIER_MDFIX.md", "protocol/DEVIATIONS.md", "protocol/SCHEDULE.json", "protocol/BASE_FIXATION.json",
    "protocol/QUEUE_*.jsonl", "protocol/EXECUTION_*.jsonl",
    "availability/AVAILABILITY.md", "availability/AVAILABILITY.json",
    "logs/runs.csv", "logs/stages.csv", "logs/calls.jsonl", "logs/attempts.jsonl", "logs/usage_raw.jsonl",
    "logs/RECONCILIATION.json", "logs/FIELDS.md",
    "miner/MINER_G1.md", "miner/MINER_G1.json", "miner/VALIDATION_DETAIL.md", "miner/VALIDATION_DETAIL.json",
    "inputs/verifier/VERIFIER_TRUTH.json", "inputs/verifier/VERIFIER_TASKSET.json",
    "inputs/consolidator/INPUT_MANIFEST.json", "inputs/consolidator/REGION_LABELS_A1_r4.json",
    "verifier_mdfix/VARIANT_RULES.json",
    "e2e/E2E_FACTS.md", "e2e/E2E_FACTS.json", "e2e/E2E_UNIT_PATHS.md", "e2e/E2E_UNIT_PATHS.json",
    "scoring/RULES.md", "scoring/ADJUDICATOR_BRIEF.md", "scoring/EVALUATOR_LOG.txt", "scoring/gold/*.json",
    "scoring/score.py", "scoring/keys.py", "scoring/labels_check.py", "scoring/blind_export.py",
    "scoring/blind/**/*.json", "scoring/blind/**/*.md", "scoring/blind_keys/*.json",
    "scoring/series/**/*.json",
    "scoring/harmonization_*.json", "scoring/adjudication_*.json", "scoring/scores_*.json", "scoring/scores_*.md",
    "scoring/CONSOLIDATOR.md", "scoring/consolidator_scores.json",
    "scoring/VERIFIER_*.md", "scoring/verifier_*_scores.json", "scoring/verifier_*_review.md", "scoring/verifier_overrides.json",
    "scoring/verifier_mdfix_comparison.json",
]
CONCLUSIONS = ["CONCLUSION.md", "TECH_REPORT.md", "LIMITATIONS.md"]
TEXT_SUFFIXES = {".md", ".json", ".jsonl", ".csv", ".txt", ".py", ".sh"}
SECRET_PATTERNS = {
    "ключ вида sk-…": re.compile(r"\bsk-[A-Za-z0-9_\-]{20,}"),
    "токен GitHub": re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}"),
    "JWT": re.compile(r"\beyJ[A-Za-z0-9_\-]{15,}\.[A-Za-z0-9_\-]{15,}\."),
    "заголовок Bearer": re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._\-]{20,}"),
    "закрытый ключ": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "присвоение ключа или пароля": re.compile(r"(?i)\b(api[_-]?key|access[_-]?token|auth[_-]?token|refresh[_-]?token|password|passwd|client[_-]?secret|MESSAGING_TOKEN)\b\"?\s*[:=]\s*\"?[A-Za-z0-9+/_\-]{12,}"),
    "адрес почты": re.compile(r"\b[A-Za-z0-9._%+\-]+@(?!anthropic\.com\b)[A-Za-z0-9\-]+\.[A-Za-z]{2,}\b"),
}


def sha(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    kit = common.kit()
    out = Path(args.out).resolve()
    stage = out / NAME
    if stage.exists():
        shutil.rmtree(stage)
    (stage / "kit").mkdir(parents=True)

    # Из описания отдельной версии проверки берутся только два абзаца правила, без полного текста промпта.
    variant_path = kit / "verifier_mdfix" / "VARIANT.json"
    if variant_path.exists():
        variant = common.read_json(variant_path)
        common.write_json(kit / "verifier_mdfix" / "VARIANT_RULES.json",
                          {k: v for k, v in variant.items() if k != "prompt"})

    missing, copied = [], 0
    for pattern in KIT_PATTERNS:
        found = sorted(p for p in kit.glob(pattern) if p.is_file() and "__pycache__" not in p.parts)
        if not found and not any(ch in pattern for ch in "*?"):
            missing.append(pattern)
        for path in found:
            target = stage / "kit" / path.relative_to(kit)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, target)
            copied += 1
    brief = kit / "review" / "REVIEW_BRIEF.md"
    if not brief.exists():
        raise SystemExit("нет задания проверяющему: review/REVIEW_BRIEF.md")
    shutil.copy2(brief, stage / "REVIEW_BRIEF.md")
    shutil.copy2(kit / "protocol" / "TASK.md", stage / "TASK.md")
    (stage / "author_conclusions").mkdir()
    for name in CONCLUSIONS:
        if (kit / name).exists():
            shutil.copy2(kit / name, stage / "author_conclusions" / name)
        else:
            missing.append(name)
    head = subprocess.run(["git", "-C", str(REPO), "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    rel_stand = str(HERE.relative_to(REPO))
    tar = subprocess.run(["git", "-C", str(REPO), "archive", head, rel_stand], capture_output=True, check=True).stdout
    (stage / "code").mkdir()
    subprocess.run(["tar", "-x", "-C", str(stage / "code"), "--strip-components", str(len(Path(rel_stand).parts) - 1)], input=tar, check=True)

    hits = []
    for path in sorted(p for p in stage.rglob("*") if p.is_file()):
        if path.suffix.lower() not in TEXT_SUFFIXES:
            hits.append({"file": str(path.relative_to(stage)), "what": "нетекстовый файл"})
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for what, pattern in SECRET_PATTERNS.items():
            n = len(pattern.findall(text))
            if n:
                hits.append({"file": str(path.relative_to(stage)), "what": what, "count": n})
    if hits:
        print(json.dumps({"secret_scan_hits": hits[:40], "total": len(hits)}, ensure_ascii=False, indent=1))
        raise SystemExit("архив не создан: проверка на ключи, токены и адреса нашла совпадения")

    files = sorted(p for p in stage.rglob("*") if p.is_file())
    sums = [(sha(p), str(p.relative_to(stage))) for p in files]
    (stage / "SHA256SUMS").write_text("".join(f"{d}  {r}\n" for d, r in sums), encoding="utf-8")
    manifest = {"name": NAME, "repo_commit": head, "files": len(sums), "bytes": sum(p.stat().st_size for p in files),
                "kit_files": copied, "missing": missing,
                "not_included": ["исходные PDF и изображения листов", "входы вызовов моделей (blobs)", "сырые ответы прогонов",
                                 "полные тексты промптов", "код движка", "файлы настроек и журналы процессов"],
                "secret_scan": {"patterns": list(SECRET_PATTERNS), "hits": 0}}
    common.write_json(stage / "MANIFEST.json", manifest)
    archive = out / f"{NAME}.zip"
    if archive.exists():
        archive.unlink()
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as zf:
        for path in sorted(p for p in stage.rglob("*") if p.is_file()):
            zf.write(path, f"{NAME}/{path.relative_to(stage)}")
    shutil.rmtree(stage)
    print(json.dumps({"archive": str(archive), "sha256": sha(archive), "bytes": archive.stat().st_size, **manifest}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
