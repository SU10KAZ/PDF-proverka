"""Изолированная серия Miner: один замороженный вход G1, все модели канала, повторы по расписанию.

Вход — ``<комплект>/inputs/miner/G1`` (автоматическая упаковка A1, промпт a1, область P02.B-R001:
OLD стр. 37 ↔ NEW стр. 17, 18, 19). Все модели получают одно и то же содержание: один текст входа
(``payload_sha256`` манифеста) и одни и те же 36 изображений в одном порядке.

Для каждого вызова сохраняются: исходный ответ, ответ после привязки доказательств, результат проверки ответа
кодом движка (как есть и после привязки), квитанция транспорта; журнал — ``<серия>/journal/``.

Запуск из корня рабочей копии (флаг читаемого источника нужен для привязки доказательств):
  PROJECT_COMPARISON_V3_LEGIBLE_SOURCES=1 PYTHONPATH=. <venv>/python .../stand/run_miner.py --channel claude
  ... --preflight            только проверка входа и вместимости, без вызовов
Повторный запуск продолжает серию: завершённые вызовы не повторяются.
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

LIMIT_MARKERS = ("usage limit", "limit reached", "rate limit", "overloaded", "429", "529", "at capacity")
TRANSIENT_CODES = {"provider_gateway_error", "provider_timeout", "provider_exception", "TRANSIENT", "provider_failed",
                   "provider_no_structured_output", "UNKNOWN", "RATE_LIMIT", "TIMEOUT", "PROVIDER_ERROR"}
CAPACITY_CODES = {"miner_context_budget_exceeded", "CONTEXT_WINDOW_EXCEEDED", "CONTEXT_COMPACTED", "transport_integrity"}
RETRY_POLICY = {"limit_wait_min": 15, "limit_waits_max": 4, "technical_retries": 1, "technical_retry_wait_s": 180,
                "capacity_failure": "без повтора, статус FAIL_CAPACITY",
                "schema_or_validation_failure": "без повтора: ответ сохраняется, статус по результату проверки"}
CHANNELS = {"claude": ["opus55", "sonnet55", "haiku55"], "codex": ["sol61", "sol62", "astra62"]}


def load_input(base: Path) -> dict:
    images = common.read_json(base / "images.json")
    rows = [{k: v for k, v in {**row, "path": str((base / row["path"]).resolve())}.items() if k != "sha256"} for row in images]
    return {"prompt": (base / "prompt.txt").read_text(encoding="utf-8"), "data": common.read_json(base / "data.json"),
            "images": rows, "image_sha256": [row["sha256"] for row in images], "manifest": common.read_json(base / "manifest.json")}


def pages_for_validation(data: dict, pages_dir: Path) -> dict:
    """Страницы области с текстовым слоем и фрагментами — то, с чем движок привязывает доказательства."""
    pages = {}
    for page in data["pages"]:
        record = dict(page)
        work = pages_dir / page["side"].lower() / f"p{int(page['physical_page']):03d}" / "page.json"
        if work.exists():
            source = common.read_json(work)
            for key in ("pdf_text_layer_block", "legible_tiles"):
                if source.get(key):
                    record[key] = source[key]
        pages[(page["side"], int(page["physical_page"]))] = record
    return pages


def validate_answer(data: dict, pages: dict, answer: dict) -> dict:
    from backend.app.services.project_change_v3 import source_legibility
    from backend.app.services.project_change_v3.validate import miner_structural_violations, validate_miner

    def check(candidate):
        try:
            validate_miner(data["pair"], data["frozen_region"], candidate, pages)
            return {"status": "PASS"}
        except Exception as exc:  # noqa: BLE001
            return {"status": "FAIL", "message": f"{type(exc).__name__}: {exc}"[:800]}

    bound, rebound = source_legibility.normalize_legible_evidence(copy.deepcopy(answer), pages)
    kinds: dict[str, int] = {}
    for item in rebound:
        kinds[item["kind"]] = kinds.get(item["kind"], 0) + 1
    return {"as_is": check(copy.deepcopy(answer)), "after_binding": check(copy.deepcopy(bound)),
            "structural_violations": miner_structural_violations(data["frozen_region"], answer),
            "rebound_items": len(rebound), "rebound_kinds": kinds, "bound_answer": bound}


def preflight(inp: dict, base: Path, pages: dict, schema: dict, stage3_series: Path | None) -> dict:
    """Проверка манифеста, вместимости для обоих транспортов и того, что текущий проверяющий код принимает ответы G1."""
    from backend.app.services.project_change_v3 import transport
    from backend.app.services.project_change_v3.provider import build_codex_payload

    payload, paths, _ = build_codex_payload(inp["prompt"], inp["data"], inp["images"])
    sha = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    image_sha = [hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in paths]
    out = {"payload_sha256": sha, "payload_matches_manifest": sha == inp["manifest"]["payload_sha256"],
           "prompt_sha256": hashlib.sha256(inp["prompt"].encode("utf-8")).hexdigest(),
           "prompt_matches_manifest": hashlib.sha256(inp["prompt"].encode("utf-8")).hexdigest() == inp["manifest"]["prompt_sha256"],
           "images_sent": len(paths), "image_labels": len(inp["images"]),
           "images_match_manifest": image_sha == [row["sha256"] if isinstance(row, dict) else row for row in inp["manifest"]["images_sent"]]
           if inp["manifest"].get("images_sent") else None,
           "image_sha256": image_sha, "capacity": {}}
    for selection in ("codex", "claude"):
        measured = transport.measure_request(payload, paths, schema, selection=selection, stage="Miner")
        measured.pop("image_rows", None)
        out["capacity"][selection] = measured
    try:
        plan = transport.plan_claude(payload, paths, schema)
        receipt = plan.receipt(paths)
        out["claude_media_envelope"] = {"accepted": True, "image_transport_lossy": receipt.get("image_transport_lossy"),
                                        "images": receipt.get("images")}
    except Exception as exc:  # noqa: BLE001
        out["claude_media_envelope"] = {"accepted": False, "error": f"{type(exc).__name__}: {exc}"[:500]}
    checks = []
    if stage3_series and stage3_series.is_dir():
        for call in sorted(p for p in stage3_series.iterdir() if p.is_dir() and "_G1_" in p.name and (p / "meta.json").exists()):
            meta = common.read_json(call / "meta.json")
            if meta.get("status") != "ANSWERED":
                continue
            answer = common.read_json(call / f"response_attempt_{meta['final_attempt']}.json")
            result = validate_answer(inp["data"], pages, answer)
            checks.append({"stage3_call": call.name, "as_is": result["as_is"]["status"],
                           "after_binding": result["after_binding"]["status"]})
    out["validator_on_stage3_G1_answers"] = checks
    return out


def is_limit(message: str) -> bool:
    low = (message or "").lower()
    return any(marker in low for marker in LIMIT_MARKERS)


def one_call(out: Path, inp: dict, pages: dict, order: int, profile_key: str, repeat: int, schema: dict, journal: Journal) -> dict:
    from backend.app.services.project_change_v3.provider import ProviderError

    call_dir = out / f"{profile_key}_r{repeat}"
    call_dir.mkdir(parents=True, exist_ok=True)
    meta_path = call_dir / "meta.json"
    if meta_path.exists() and common.read_json(meta_path).get("final"):
        return common.read_json(meta_path)
    meta = {"order": order, "profile": profile_key, "repeat": repeat, "input": "G1",
            "payload_sha256": inp["manifest"]["payload_sha256"], "images": len(inp["images"]), "attempts": [], "final": False}
    limit_waits, attempt = 0, 0
    with journal.scoped(config_id=f"miner_G1/{profile_key}", run_id=f"miner_G1/{profile_key}/r{repeat}"):
        while True:
            attempt += 1
            provider, profile, _binary = common.make_provider(profile_key)
            call_id = f"pcv3m_miner_G1_{profile_key}_r{repeat}_a{attempt}"
            started, t0 = common.now(), time.monotonic()
            journal.event("attempt_start", order=order, attempt=attempt, call_id=call_id)
            parsed, error = None, None
            try:
                parsed = provider.complete(stage="MINING", call_id=call_id, pair_id=inp["data"]["pair"], prompt=inp["prompt"],
                                           data=inp["data"], schema=schema, images=inp["images"])
            except ProviderError as exc:
                error = {"code": exc.code, "message": str(exc.message)[:2000]}
            except Exception as exc:  # noqa: BLE001
                error = {"code": "harness_exception", "message": f"{type(exc).__name__}: {exc}"[:2000],
                         "trace": traceback.format_exc()[-1500:]}
            row = {"attempt": attempt, "call_id": call_id, "started": started, "finished": common.now(),
                   "duration_s": round(time.monotonic() - t0, 1), "error": error}
            receipt = getattr(provider, "last_transport", None)
            response = parsed if parsed is not None else getattr(provider, "last_response", None)
            common.write_json(call_dir / f"receipt_attempt_{attempt}.json", receipt)
            if response is not None:
                common.write_json(call_dir / f"response_raw_attempt_{attempt}.json", response)
            if isinstance(response, dict) and "projectchanges" in response:
                try:
                    result = validate_answer(inp["data"], pages, response)
                    common.write_json(call_dir / f"response_bound_attempt_{attempt}.json", result.pop("bound_answer"))
                    common.write_json(call_dir / f"validation_attempt_{attempt}.json", result)
                    row["validation_as_is"] = result["as_is"]["status"]
                    row["validation_after_binding"] = result["after_binding"]["status"]
                except Exception as exc:  # noqa: BLE001
                    row["validation_error"] = f"{type(exc).__name__}: {exc}"[:500]
                row["projectchanges"] = len(response.get("projectchanges") or [])
                row["hints"] = len(response.get("unresolved_hints") or [])
            row["usage"] = (receipt or {}).get("usage")
            row["models_reported"] = (receipt or {}).get("assistant_models")
            row["cost_usd_reported_by_cli"] = ((receipt or {}).get("wire") or {}).get("total_cost_usd")
            meta["attempts"].append(row)
            journal.event("attempt_end", order=order, attempt=attempt, call_id=call_id, duration_s=row["duration_s"],
                          error=(error or {}).get("code"), changes=row.get("projectchanges"))
            print(json.dumps({"at": common.now(), "profile": profile_key, "repeat": repeat, "attempt": attempt,
                              "s": row["duration_s"], "error": (error or {}).get("code"), "changes": row.get("projectchanges"),
                              "hints": row.get("hints"), "validation": row.get("validation_after_binding"),
                              "usage": row["usage"]}, ensure_ascii=False)[:500], flush=True)
            common.write_json(meta_path, meta)
            if parsed is not None:
                meta.update({"status": "ANSWERED", "final_attempt": attempt, "final": True})
                break
            code = (error or {}).get("code")
            message = f"{code} {(error or {}).get('message')}"
            if code in CAPACITY_CODES:
                meta.update({"status": "FAIL_CAPACITY", "final_attempt": attempt, "final": True, "reason": message[:800]})
                break
            if is_limit(message) and limit_waits < RETRY_POLICY["limit_waits_max"]:
                limit_waits += 1
                journal.event("limit_wait", order=order, minutes=RETRY_POLICY["limit_wait_min"], n=limit_waits, reason=message[:300])
                time.sleep(RETRY_POLICY["limit_wait_min"] * 60)
                continue
            if code in TRANSIENT_CODES and attempt - limit_waits < 1 + RETRY_POLICY["technical_retries"]:
                journal.event("technical_retry", order=order, wait_s=RETRY_POLICY["technical_retry_wait_s"], reason=message[:300])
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
    ap.add_argument("--concurrency", type=int, default=3)
    ap.add_argument("--preflight", action="store_true")
    ap.add_argument("--series", default="miner")
    args = ap.parse_args()
    common.pin_binaries()
    os.environ.setdefault("PROJECT_COMPARISON_V3_LEGIBLE_SOURCES", "1")
    kit = common.kit()
    base = kit / "inputs" / "miner" / "G1"
    out = kit / args.series / args.channel
    out.mkdir(parents=True, exist_ok=True)

    from backend.app.services.project_change_v3 import engine
    from backend.app.services.project_change_v3.contracts import ENGINE_VERSION, REASONING
    from backend.app.services.stage_comparison.ai import gateway

    inp = load_input(base)
    pages = pages_for_validation(inp["data"], kit / "inputs" / "miner" / "G1_pages")
    schema = engine.miner_contract(False)["schema"]
    check = preflight(inp, base, pages, schema, Path(common.STAGE3_KIT) / "miner_series" / "runs_sol61_packing")
    check["schema_sha256"] = hashlib.sha256(json.dumps(schema, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    common.write_json(kit / args.series / "PREFLIGHT_G1.json", check)
    ok = check["payload_matches_manifest"] and check["prompt_matches_manifest"] and check["capacity"]["codex"]["fits"] \
        and check["capacity"]["claude"]["fits"] and check["claude_media_envelope"]["accepted"]
    print(json.dumps({"preflight_ok": ok, "payload": check["payload_matches_manifest"], "prompt": check["prompt_matches_manifest"],
                      "codex_fits": check["capacity"]["codex"]["fits"], "claude_fits": check["capacity"]["claude"]["fits"],
                      "codex_estimate": check["capacity"]["codex"]["estimated_input_tokens"],
                      "claude_estimate": check["capacity"]["claude"]["estimated_input_tokens"],
                      "claude_envelope": check["claude_media_envelope"], "validator": check["validator_on_stage3_G1_answers"]},
                     ensure_ascii=False), flush=True)
    if args.preflight or not ok:
        return

    schedule = common.read_json(kit / "protocol" / "SCHEDULE.json")["miner"][args.channel]
    wanted = set(args.profiles.split(",")) if args.profiles else set(CHANNELS[args.channel])
    plan = [row for row in schedule if row["profile"] in wanted]
    journal = Journal(out, experiment_id=common.EXPERIMENT_ID, config_id=f"miner_G1/{args.channel}", run_id=f"miner_G1/{args.channel}",
                      series="miner", blobs=kit / "blobs",
                      context={"repo": common.repo_state(), "engine_version": ENGINE_VERSION, "reasoning": REASONING,
                               "concurrency": args.concurrency, "retry_policy": RETRY_POLICY, "input": "G1",
                               "payload_sha256": check["payload_sha256"], "schema_sha256": check["schema_sha256"],
                               "codex_disabled_features": list(getattr(gateway, "CODEX_DISABLED_FEATURES", ())),
                               "schedule": plan}).start(reason="miner_series")
    results = []
    try:
        with cf.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            futures = [pool.submit(one_call, out, inp, pages, row["order"], row["profile"], row["repeat"], schema, journal)
                       for row in plan]
            for future in cf.as_completed(futures):
                try:
                    results.append(future.result())
                except Exception as exc:  # noqa: BLE001
                    journal.event("call_crashed", error=f"{type(exc).__name__}: {exc}"[:500])
    finally:
        status = {"finished": common.now(), "planned": len(plan),
                  **{name.lower(): sum(1 for r in results if r.get("status") == name) for name in ("ANSWERED", "FAILED", "FAIL_CAPACITY")}}
        common.write_json(out / "STATUS.json", status)
        journal.stop(**status)
        print(json.dumps(status, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
