"""Изолированная серия Verifier: фиксированный набор пакетов, все модели канала, проходы по расписанию.

Набор — ``<комплект>/inputs/verifier`` (собирает verifier_build.py): исходные пакеты проверки прогонов этапа 3
с теми же пунктами и источниками. Каждая модель получает одинаковые карточки и источники; прежний вердикт,
правильный ответ и имя модели-автора ей не передаются. Каждый пакет — отдельная сессия CLI без общей истории.
Проход = все пакеты набора (несколько обращений к модели). Промпт — замороженный VERIFY_PROMPT набора a1.

Запуск из корня рабочей копии:
  PROJECT_COMPARISON_V3_LEGIBLE_SOURCES=1 PROJECT_COMPARISON_V3_PROMPT_SET=a1 PYTHONPATH=. <venv>/python \
      .../stand/run_verifier.py --channel codex [--concurrency 6] [--series verifier]
Повторный запуск продолжает: выполненные пакеты не повторяются.
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import copy
import hashlib
import json
import os
import time
import traceback
from pathlib import Path

import common
from journal import Journal
from run_miner import CAPACITY_CODES, CHANNELS, RETRY_POLICY, TRANSIENT_CODES, is_limit


def load_batches(base: Path) -> list[dict]:
    manifest = common.read_json(base / "VERIFIER_TASKSET.json")
    batches = []
    for row in manifest["batches"]:
        frozen = common.read_json(base / "batches" / f"{row['task_batch']}.json")
        images = [{"path": str((base / image["path"]).resolve()), "label": image["label"]} for image in frozen["image_rows"]]
        batches.append({"task_batch": row["task_batch"], "synthetic": row["synthetic"], "pair_id": row["pair_id"],
                        "payload_sha256": row["payload_sha256"], "work_item_ids": frozen["work_item_ids"],
                        "data": frozen["data"], "images": images, "legible": frozen.get("legible")})
    return batches


def one_batch(out: Path, batch: dict, profile_key: str, pass_no: int, prompt: str, schema: dict, journal: Journal) -> dict:
    from backend.app.services.project_change_v3.provider import ProviderError, build_codex_payload
    from backend.app.services.project_change_v3.verification import reconcile_legible_refs, validate_verification_answer

    call_dir = out / f"{profile_key}_p{pass_no}" / batch["task_batch"]
    call_dir.mkdir(parents=True, exist_ok=True)
    meta_path = call_dir / "meta.json"
    if meta_path.exists() and common.read_json(meta_path).get("final"):
        return common.read_json(meta_path)
    payload, _paths, _ = build_codex_payload(prompt, batch["data"], batch["images"])
    if hashlib.sha256(payload.encode("utf-8")).hexdigest() != batch["payload_sha256"]:
        raise RuntimeError(f"вход пакета {batch['task_batch']} отличается от замороженного")
    meta = {"profile": profile_key, "pass": pass_no, "task_batch": batch["task_batch"], "synthetic": batch["synthetic"],
            "items": len(batch["work_item_ids"]), "payload_sha256": batch["payload_sha256"], "attempts": [], "final": False}
    limit_waits, attempt = 0, 0
    with journal.scoped(config_id=f"verifier/{profile_key}", run_id=f"verifier/{profile_key}/p{pass_no}"):
        while True:
            attempt += 1
            provider, _profile, _binary = common.make_provider(profile_key)
            call_id = f"pcv3m_verify_{profile_key}_p{pass_no}_{batch['task_batch']}_a{attempt}"
            started, t0 = common.now(), time.monotonic()
            answer, error = None, None
            try:
                answer = provider.complete(stage="SOURCE_VERIFICATION", call_id=call_id, pair_id=batch["pair_id"], prompt=prompt,
                                           data=batch["data"], schema=schema, images=batch["images"])
            except ProviderError as exc:
                error = {"code": exc.code, "message": str(exc.message)[:2000]}
            except Exception as exc:  # noqa: BLE001
                error = {"code": "harness_exception", "message": f"{type(exc).__name__}: {exc}"[:2000],
                         "trace": traceback.format_exc()[-1500:]}
            row = {"attempt": attempt, "call_id": call_id, "started": started, "finished": common.now(),
                   "duration_s": round(time.monotonic() - t0, 1), "error": error}
            receipt = getattr(provider, "last_transport", None)
            response = answer if answer is not None else getattr(provider, "last_response", None)
            common.write_json(call_dir / f"receipt_attempt_{attempt}.json", receipt)
            if response is not None:
                common.write_json(call_dir / f"answer_raw_attempt_{attempt}.json", response)
            if isinstance(response, dict) and "results" in response:
                # Приёмка ответа кодом движка: согласование ссылок на показанные листы и проверка ответа.
                checked = copy.deepcopy(response)
                try:
                    notes = reconcile_legible_refs(batch, checked)
                    validate_verification_answer(pair_id=batch["pair_id"], batch=batch, answer=checked, unbound=set(notes["unbound"]))
                    row["acceptance"] = {"status": "ACCEPTED", "dropped_refs": len(notes["dropped"]), "unbound": notes["unbound"]}
                except Exception as exc:  # noqa: BLE001
                    row["acceptance"] = {"status": "REJECTED", "error": f"{type(exc).__name__}: {exc}"[:500]}
                common.write_json(call_dir / f"answer_checked_attempt_{attempt}.json", checked)
                row["verdicts"] = {}
                for result in response.get("results") or []:
                    row["verdicts"][result.get("verdict")] = row["verdicts"].get(result.get("verdict"), 0) + 1
            row["usage"] = (receipt or {}).get("usage")
            row["models_reported"] = (receipt or {}).get("assistant_models")
            meta["attempts"].append(row)
            print(json.dumps({"at": common.now(), "profile": profile_key, "pass": pass_no, "batch": batch["task_batch"],
                              "attempt": attempt, "s": row["duration_s"], "error": (error or {}).get("code"),
                              "acceptance": (row.get("acceptance") or {}).get("status"), "verdicts": row.get("verdicts"),
                              "usage": row["usage"]}, ensure_ascii=False)[:520], flush=True)
            common.write_json(meta_path, meta)
            if answer is not None:
                meta.update({"status": "ANSWERED", "final_attempt": attempt, "final": True})
                break
            code = (error or {}).get("code")
            message = f"{code} {(error or {}).get('message')}"
            if code in CAPACITY_CODES:
                meta.update({"status": "FAIL_CAPACITY", "final_attempt": attempt, "final": True, "reason": message[:800]})
                break
            if is_limit(message) and limit_waits < RETRY_POLICY["limit_waits_max"]:
                limit_waits += 1
                journal.event("limit_wait", minutes=RETRY_POLICY["limit_wait_min"], n=limit_waits, reason=message[:300])
                time.sleep(RETRY_POLICY["limit_wait_min"] * 60)
                continue
            if code in TRANSIENT_CODES and attempt - limit_waits < 1 + RETRY_POLICY["technical_retries"]:
                journal.event("technical_retry", wait_s=RETRY_POLICY["technical_retry_wait_s"], reason=message[:300])
                time.sleep(RETRY_POLICY["technical_retry_wait_s"])
                continue
            meta.update({"status": "FAILED", "final_attempt": attempt, "final": True, "reason": message[:800]})
            break
    meta["limit_waits"] = limit_waits
    common.write_json(meta_path, meta)
    return meta


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", required=True, choices=sorted(CHANNELS))
    ap.add_argument("--profiles", default="")
    ap.add_argument("--concurrency", type=int, default=6)
    ap.add_argument("--series", default="verifier")
    ap.add_argument("--passes", default="")
    args = ap.parse_args()
    common.pin_binaries()
    os.environ.setdefault("PROJECT_COMPARISON_V3_LEGIBLE_SOURCES", "1")
    os.environ.setdefault("PROJECT_COMPARISON_V3_PROMPT_SET", "a1")
    kit = common.kit()

    from backend.app.services.project_change_v3 import contracts

    if contracts.PROMPT_SET != "a1":
        raise SystemExit("серия Verifier выполняется с набором промптов a1")
    base = kit / "inputs" / "verifier"
    manifest = common.read_json(base / "VERIFIER_TASKSET.json")
    if contracts.VERIFY_PROMPT_SHA256 != manifest["verify_prompt_sha256"]:
        raise SystemExit("промпт проверки отличается от того, с которым собран набор")
    batches = load_batches(base)
    out = kit / args.series / args.channel
    out.mkdir(parents=True, exist_ok=True)
    schedule = common.read_json(kit / "protocol" / "SCHEDULE.json")["verifier"][args.channel]
    wanted = set(args.profiles.split(",")) if args.profiles else set(CHANNELS[args.channel])
    passes = {int(p) for p in args.passes.split(",")} if args.passes else {1, 2, 3}
    plan = [row for row in schedule if row["profile"] in wanted and row["repeat"] in passes]
    journal = Journal(out, experiment_id=common.EXPERIMENT_ID, config_id=f"verifier/{args.channel}", run_id=f"verifier/{args.channel}",
                      series="verifier", blobs=kit / "blobs",
                      context={"repo": common.repo_state(), "engine_version": contracts.ENGINE_VERSION, "reasoning": contracts.REASONING,
                               "concurrency": args.concurrency, "retry_policy": RETRY_POLICY, "prompt_set": contracts.PROMPT_SET,
                               "verify_prompt_sha256": contracts.VERIFY_PROMPT_SHA256, "batches": len(batches),
                               "items": sum(len(b["work_item_ids"]) for b in batches), "schedule": plan}).start(reason="verifier_series")
    done = []
    try:
        for row in plan:                                   # проходы — по расписанию, один за другим
            t0 = time.monotonic()
            journal.event("pass_start", profile=row["profile"], pass_no=row["repeat"], order=row["order"])
            results = []
            with cf.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
                futures = [pool.submit(one_batch, out, batch, row["profile"], row["repeat"], contracts.VERIFY_PROMPT,
                                       contracts.VERIFICATION_SCHEMA, journal) for batch in batches]
                for future in cf.as_completed(futures):
                    try:
                        results.append(future.result())
                    except Exception as exc:  # noqa: BLE001
                        journal.event("batch_crashed", error=f"{type(exc).__name__}: {exc}"[:500])
            summary = {"profile": row["profile"], "pass": row["repeat"], "wall_s": round(time.monotonic() - t0, 1),
                       "batches": len(batches),
                       **{name.lower(): sum(1 for r in results if r.get("status") == name) for name in ("ANSWERED", "FAILED", "FAIL_CAPACITY")}}
            common.write_json(out / f"{row['profile']}_p{row['repeat']}" / "PASS.json", summary)
            journal.event("pass_end", **summary)
            done.append(summary)
            print(json.dumps(summary, ensure_ascii=False), flush=True)
    finally:
        common.write_json(out / "STATUS.json", {"finished": common.now(), "passes": done})
        journal.stop(passes=len(done))


if __name__ == "__main__":
    main()
