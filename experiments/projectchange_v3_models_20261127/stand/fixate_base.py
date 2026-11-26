"""Фиксация базы эксперимента: архив этапа 3, код, промпты, схемы, флаги, входы (0 обращений к моделям).

Пишет <комплект>/protocol/BASE_FIXATION.json. Запуск из корня рабочей копии с окружением прогонов:
  PROJECT_COMPARISON_V3_PROMPT_SET=a1 PYTHONPATH=. <venv>/python .../stand/fixate_base.py
"""
from __future__ import annotations

import glob
import hashlib
import json
import os
import subprocess
from pathlib import Path

import common

S3_ROOT = Path(common.STAGE3_KIT).parent
A1_HEAD = "e4bff4700"
A1_CODE = "a09b11d38"


def sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sha_json(value) -> str:
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def git(*args: str) -> str:
    return subprocess.run(["git", *args], capture_output=True, text=True).stdout.strip()


def main() -> None:
    os.environ.setdefault("PROJECT_COMPARISON_V3_PROMPT_SET", "a1")
    from backend.app.services.project_change_consolidator import contracts as cc
    from backend.app.services.project_change_v3 import contracts, engine

    kit = common.kit()
    archive = S3_ROOT / "PCV3_stage3_20261126.zip"
    recorded = (Path(common.STAGE3_KIT) / "ARCHIVE_SHA256.txt").read_text(encoding="utf-8").split()[0]
    zip_ok = subprocess.run(["unzip", "-tq", str(archive)], capture_output=True, text=True)
    # Промпт проверки, записанный в прогонах A1 этапа 3, — для сверки с текущим набором a1.
    stage3_verify_prompts = set()
    for label in ("A1_r2", "A1_r3", "A1_r4", "A1_c1", "A1_c2"):
        for path in glob.glob(str(Path(common.STAGE3_KIT) / "e2e" / "runs" / label / "comparison/sessions/*/pairs/*/production/runs/*/project_change_v3_verification_results.json")):
            stage3_verify_prompts.add(json.loads(Path(path).read_text(encoding="utf-8")).get("prompt_sha256"))
    stage3_meta = common.read_json(Path(common.STAGE3_KIT) / "e2e" / "runs" / "A1_r4" / "run_meta.json")
    env_file = kit / "protocol" / "env_A1_models.env"
    env_rows = [line for line in env_file.read_text(encoding="utf-8").splitlines() if line and not line.startswith("#")]
    stage3_env = {k: v for k, v in stage3_meta["env"].items() if k.startswith(("PROJECT_COMPARISON", "PROJECTCHANGE"))}
    ours = dict(line.split("=", 1) for line in env_rows)
    g1 = common.read_json(kit / "inputs" / "miner" / "G1" / "manifest.json")
    fixation = {
        "fixed_at": common.now(),
        "stage3_archive": {"path": str(archive), "bytes": archive.stat().st_size, "sha256": sha_file(archive),
                           "sha256_recorded_at_stage3": recorded, "zip_integrity": zip_ok.stdout.strip() or zip_ok.stderr.strip()},
        "stage3_baseline_model": "gpt-6.1-sol, xhigh, Codex CLI 0.170.0 (профиль sol61) — исходная измеренная версия; Sol 6.2 на этапе 3 не измерялась",
        "code": {
            "a1_branch": "experiment/projectchange-v3-a1", "a1_head": git("rev-parse", A1_HEAD), "a1_measured_code": git("rev-parse", A1_CODE),
            "a1_head_vs_measured_code": git("diff", "--stat", f"{A1_CODE}..{A1_HEAD}").splitlines()[-1:] or ["нет отличий"],
            "experiment_branch": git("rev-parse", "--abbrev-ref", "HEAD"), "experiment_head_at_fixation": git("rev-parse", "HEAD"),
            "adapter_commit": git("rev-parse", "0ad07a1c3"),
            "engine_diff_a1_head_to_experiment": git("diff", "--stat", f"{A1_HEAD}..HEAD", "--", "backend").splitlines(),
            "backend_tree_a1_head": git("rev-parse", f"{A1_HEAD}:backend"), "backend_tree_experiment": git("rev-parse", "HEAD:backend"),
            "stand_commits": git("log", "--oneline", f"{A1_HEAD}..HEAD").splitlines(),
            "engine_version": contracts.ENGINE_VERSION,
        },
        "prompts": {"set": contracts.PROMPT_SET,
                    "sha256": {"MAPPER": contracts.MAPPER_PROMPT_SHA256, "MINER": contracts.MINER_PROMPT_SHA256,
                               "DEDUPE": contracts.DEDUPE_PROMPT_SHA256, "UNMATCHED": contracts.UNMATCHED_PROMPT_SHA256,
                               "VERIFY": contracts.VERIFY_PROMPT_SHA256, "CONSOLIDATOR": cc.CONSOLIDATOR_PROMPT_SHA256},
                    "verify_prompt_sha256_in_stage3_a1_runs": sorted(p for p in stage3_verify_prompts if p),
                    "verify_prompt_same_as_stage3": stage3_verify_prompts == {contracts.VERIFY_PROMPT_SHA256},
                    "miner_prompt_same_as_G1_manifest": contracts.MINER_PROMPT_SHA256 == g1["prompt_sha256"]},
        "schemas_sha256": {"MAP": sha_json(contracts.MAP_SCHEMA), "MINER": sha_json(engine.miner_contract(False)["schema"]),
                           "DEDUPE": sha_json(contracts.DEDUPE_SCHEMA), "VERIFICATION": sha_json(contracts.VERIFICATION_SCHEMA),
                           "CONSOLIDATOR_DECISION": cc.DECISION_SCHEMA_SHA256, "CONSOLIDATOR_INPUT": cc.INPUT_SCHEMA_SHA256},
        "reasoning_profile": {"all_models": contracts.REASONING,
                              "note": "один уровень xhigh для всех шести моделей, как в боевом V3; одинаковое название уровня "
                                      "у разных моделей не означает одинаковый вычислительный бюджет"},
        "flags": {"env_file": str(env_file.relative_to(kit)), "env_file_sha256": sha_file(env_file), "rows": env_rows,
                  "difference_from_stage3_A1_runs": {k: {"stage3": stage3_env.get(k), "now": ours.get(k)}
                                                     for k in sorted(set(stage3_env) | set(ours)) if stage3_env.get(k) != ours.get(k)}},
        "cli": {"claude": {"binary": common.CLAUDE_BIN, "version": subprocess.run([common.CLAUDE_BIN, "--version"], capture_output=True, text=True).stdout.strip()},
                "codex": {"binary": common.CODEX_BIN, "version": subprocess.run([common.CODEX_BIN, "--version"], capture_output=True, text=True).stdout.strip()}},
        "inputs": {
            "miner_G1": {"payload_sha256": g1["payload_sha256"], "prompt_sha256": g1["prompt_sha256"], "images": len(g1["images_sent"]),
                         "legible_policy": g1["legible_policy"], "preflight": "miner/PREFLIGHT_G1.json"},
            "e2e_eom": common.read_json(kit / "inputs" / "e2e" / "eom" / "INPUT_MANIFEST.json"),
            "e2e_control272": common.read_json(kit / "inputs" / "e2e" / "control272" / "INPUT_MANIFEST.json"),
            "e2e_inputs_identical_to_stage3": "сверено по sha256 всех файлов при копировании",
            "verifier": {"taskset": "inputs/verifier/VERIFIER_TASKSET.json", "truth": "inputs/verifier/VERIFIER_TRUTH.json",
                         "sha256": sha_file(kit / "inputs" / "verifier" / "VERIFIER_TASKSET.json")},
            "consolidator": {"manifest": "inputs/consolidator/INPUT_MANIFEST.json",
                             "sha256": sha_file(kit / "inputs" / "consolidator" / "INPUT_MANIFEST.json")},
        },
        "known_a1_issues_not_attributed_to_models": [
            "проверка при расхождении Markdown и текстового слоя PDF выбирает Markdown, даже искажённый (правило промпта «Markdown — эталон»)",
            "ревизия заменяет в зависимом тексте только буквальное вхождение прежнего значения — возможен остаток",
            "страж «то же обозначение на другой стороне» сравнивает обозначения как строки (номера автоматов разных присоединений)",
            "сведение отправляет составные карточки на ручную проверку",
            "страж «подпись могла быть на графике другой стороны» срабатывает только при неподтверждённом параметре",
        ],
        "known_test_failures_with_flags_forced_on": "31 из 978 (этап 3, tests/TESTS_FLAGS.md): тесты прежнего поведения; A1 несовместим с компактным Miner V3.1 (source_package_mismatch); resume с флагами A1 не покрыт",
    }
    common.write_json(kit / "protocol" / "BASE_FIXATION.json", fixation)
    print(json.dumps({"archive_ok": fixation["stage3_archive"]["sha256"] == recorded, "zip": fixation["stage3_archive"]["zip_integrity"][:60],
                      "verify_prompt_same_as_stage3": fixation["prompts"]["verify_prompt_same_as_stage3"],
                      "miner_prompt_same_as_G1": fixation["prompts"]["miner_prompt_same_as_G1_manifest"],
                      "flags_diff": fixation["flags"]["difference_from_stage3_A1_runs"],
                      "engine_diff": fixation["code"]["engine_diff_a1_head_to_experiment"],
                      "a1_head_vs_code": fixation["code"]["a1_head_vs_measured_code"]}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
