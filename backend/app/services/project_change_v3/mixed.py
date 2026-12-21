"""Standard comparison with a fixed Codex route per stage, version 1."""
from __future__ import annotations

import hashlib
import json
import re
from collections import Counter, defaultdict

ASTRA = "gpt-6.3-astra"
SOL = "gpt-6.2-sol"
MAIN = "mixed63"
ECONOMY = "mixed63_eco"
KEYS = {MAIN, ECONOMY}
BUDGET = 400_000
WINDOW = 872_000
RECHECK = "SOURCE_RECHECK"
VERIFY_NOTE = """
Массив sources общий. Индексы source_ids каждого задания начинаются с нуля.
Используй только источники и изображения, относящиеся к этому work_item_id.
Верни ровно один ответ для каждого задания.
"""
RECHECK_NOTE = """
В перечне корректировок различай прежнее и действующее решение. Проверяй
тождество узла отдельно от сходства функций. Не приписывай этажи, отметки
и параметры разных корпусов одному узлу без прямого доказательства переноса
или соответствия. Различай общее изменение решения и изменение конкретного
объекта. При неоднозначной привязке укажи CONFLICT и назови обе привязки.
"""
MINER_NOTE = """
В tasks несколько независимых заданий. Для каждого выполни исходную инструкцию.
Индексы task в метках изображений начинаются с 1. Словари текста локальны для
каждого задания. Не смешивай области. Верни answers по одному полному ответу
на каждую область в исходном порядке, сохрани region_id.
"""


def verification_prompt():
    from .contracts import _PROMPTS_DIR
    return (_PROMPTS_DIR / "a1" / "VERIFY_PROMPT.txt").read_text(encoding="utf-8")


def enabled():
    from .contracts import active_profile
    return active_profile().key in KEYS


def routes(key):
    if key not in KEYS:
        return {}
    return {"MAPPING": ASTRA, "MINING": ASTRA, "UNMATCHED_REVIEW": SOL, "DEDUPE": SOL,
            "SOURCE_VERIFICATION": SOL, RECHECK: ASTRA,
            "CONSOLIDATE": SOL if key == ECONOMY else ASTRA}


def usage_by_stage(calls):
    totals = defaultdict(Counter)
    for call in calls:
        if call.get("resumed_from_run_id"):
            continue
        usage = call.get("usage") or {}
        row = totals[call["stage"]]
        row["calls"] += 1
        rate = {ASTRA: 200, SOL: 50}.get(call.get("model"))
        if rate is None or any(usage.get(k) is None for k in ("input_tokens", "output_tokens")):
            row["missing_usage"] += 1
            continue
        for name in ("input_tokens", "cached_input_tokens", "output_tokens", "reasoning_output_tokens"):
            row[name] += usage.get(name) or 0
        uncached = usage["input_tokens"] - (usage.get("cached_input_tokens") or 0)
        row["estimated_credits"] += rate * (uncached + (usage.get("cached_input_tokens") or 0) / 20
                                             + 5 * usage["output_tokens"]) / 1_000_000
    return {stage: dict(row) for stage, row in totals.items()}


def share_sources(data):
    """Deduplicate complete records, including side, page, block and coordinates."""
    sources, ids, items = [], {}, []
    for item in data["items"]:
        new = dict(item)
        refs = []
        for source in new.pop("sources"):
            key = json.dumps(source, sort_keys=True, ensure_ascii=False)
            if key not in ids:
                ids[key] = len(sources)
                sources.append(source)
            refs.append(ids[key])
        items.append(dict(new, source_ids=refs))
    return dict(data, items=items, sources=sources)


def requires_review(item, result):
    if result["verdict"] != "CONFIRMED":
        return True
    buildings = re.findall(r"\bкорпус(?:а|е|у|ом)?\s*№?\s*(\d+)", result.get("explanation") or "", re.I)
    if len(set(buildings)) > 1:
        return True
    # Check proposed equipment codes against conflicting old/new entries on NEW sheets.
    text = " ".join(str(s.get("structured_md") or "") for s in item["sources"] if s["side"] == "NEW")
    codes = re.compile(r"\b[A-ZА-ЯЁ]{2,}[- ]*\d+[/-]\d+", re.I)
    marks = set(codes.findall(text.upper()))
    return len(marks) > 1 and any(mark in str(item["parameter"]).upper() for mark in marks)


def verification_request(batch, pair_id, prompt, schema, *, recheck=False):
    return dict(prompt=prompt + VERIFY_NOTE + (RECHECK_NOTE if recheck else ""),
                data=share_sources({"pair": pair_id, **batch["data"]}),
                images=batch["images"], schema=schema)


def estimate(request, cache):
    from .provider import build_codex_payload
    from .transport import measure_request

    payload, paths, _ = build_codex_payload(request["prompt"], request["data"], request["images"],
                                           image_digest=lambda path: cache(path)["sha256"])
    return measure_request(payload, paths, request["schema"], selection="codex", stage="Miner",
                           read_image=cache, codex_budget=BUDGET)


def combine(requests):
    from .source_compaction import compact

    if len(requests) == 1:
        return requests[0]
    first = requests[0]
    schema = {"type": "object", "additionalProperties": False, "required": ["answers"],
              "properties": {"answers": {"type": "array", "items": first["schema"]}}}
    images = [dict(im, label=dict(im["label"], task=i))
              for i, req in enumerate(requests, 1) for im in req["images"]]
    key = hashlib.sha256(json.dumps([r["call_id"] for r in requests]).encode()).hexdigest()[:20]
    return dict(first, call_id="pack_" + key, prompt=first["prompt"] + MINER_NOTE,
                images=images, schema=schema, data={"tasks": [compact(r["data"])[0] for r in requests]})


def group_regions(items, start, cancelled, estimator=None):
    """Prefer shared sheets. Limit the number of independent outputs in each call.

    ``estimator`` measures a candidate packet; the default is the Codex budget of
    this profile, Claude packets pass ``claude_pack.estimate_miner``.
    """
    from .transport import PlanningImageCache

    estimate_packet = estimator or estimate
    cache = PlanningImageCache()
    groups = []
    for i, region in items:
        if cancelled():
            return
        task = start(i, region)
        req = next(task, None)
        if req is None:
            continue
        pages = {(side, page) for side in ("old_pages", "new_pages") for page in region.get(side, [])}
        choices = sorted((g for g in groups if len(g[0]) < 5 and pages & g[1]),
                         key=lambda g: -len(pages & g[1]))
        for members, existing in choices:
            if estimate_packet(combine([m[1] for m in members] + [req]), cache)["fits"]:
                existing.update(pages)
                members.append((task, req, region["region_id"]))
                break
        else:
            groups.append(([(task, req, region["region_id"])], pages))
        # Bound the lookahead and memory held by live generators on large documents.
        if len(groups) >= 8:
            yield i, groups.pop(0)[0]
    for i, (members, _) in enumerate(groups):
        yield i, members


def mine_group(index, members):
    from .parallel_calls import CallOutcome
    from .provider import ProviderError

    request = combine([m[1] for m in members])
    outcome = yield request
    if len(members) == 1:
        answers = [outcome.response]
    else:
        answers = (outcome.response or {}).get("answers", [])
        if not outcome.error and [r.get("region_id") for r in answers] != [m[2] for m in members]:
            outcome.error = ProviderError("miner_partition", "Ответ не совпал с составом областей пакета")
        if outcome.error:
            answers = [None] * len(members)
    pending = []
    errors = []
    for i, ((task, _, _), answer) in enumerate(zip(members, answers)):
        receipt = dict(outcome.receipt)
        if receipt and len(members) > 1:
            receipt.update(packet_id=request["call_id"], packet_regions=[m[2] for m in members],
                           packet_index=i)
            if i:
                receipt.pop("usage", None)
        try:
            retry = task.send(CallOutcome(response=answer, error=outcome.error, receipt=receipt,
                                          last_response=answer if answer is not None else outcome.last_response))
            pending.append((task, retry))
        except StopIteration:
            pass
        except Exception as exc:
            errors.append(exc)
    if errors:
        raise errors[0]
    for task, retry in pending:
        try:
            while True:
                result = yield retry
                retry = task.send(result)
        except StopIteration:
            pass


def merge_reviews(primary, disputed, batches, work_items):
    """An unavailable or unbound second opinion must not silently confirm a disputed value."""
    replacements = {}
    for batch in batches:
        if batch["status"] == "ACCEPTED":
            unbound = set(batch["legible_refs"].get("unbound", []))
            for row in batch["result"]["results"]:
                if row["work_item_id"] not in unbound:
                    replacements[row["work_item_id"]] = row
    failed = disputed - replacements.keys()
    for item in work_items:
        if item["work_item_id"] in failed:
            item["status"] = "FAILED"
    return [replacements.get(row["work_item_id"], row) for row in primary if row["work_item_id"] not in failed]
