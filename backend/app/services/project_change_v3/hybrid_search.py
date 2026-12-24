"""ProjectChange V3, mode «V2 — гибридный» (comparison_mode ``hybrid``).

Three passes replace Mapper → Miner → review of unmatched pages:

1. text stream: the text, tables and drawing descriptions of both sides in portions, every OLD×NEW
   portion pair (no router, nothing is dropped before a model has read it); the answer gives page
   links, ProjectChange cards and hints;
2. drawings by the map: every NEW page with drawings together with the OLD pages linked to it;
3. residual pass: hints are merged into cards; for every drawing group a completeness check lists
   the items of its sheets (setting ``PROJECT_COMPARISON_V3_HYBRID_SWEEP``, on by default).

The result is assembled as in the blind check of 09.12.2026
(``experiments/projectchange_v3_hybrid_20261209``): text cards except those the drawings refuted,
drawing cards and residual cards; hints not closed by the residual pass and not refuted by the
drawings, plus the residual pass's new hints.  Every request goes through the engine pool
(``parallel_calls``) and the run's provider, so Codex and Claude are handled alike.

Deterministic repairs (no model call): a reference to the whole-page image (``block_id`` "") is bound
to the only drawing of that sheet or dropped when the item cites the same side elsewhere; in the drawing
pass a hint citing only the whole sheet is bound to all its drawings, and a verdict on a text finding may
cite the whole sheet as it is; a card
without evidence on one side becomes a hint; residual decisions without an existing card stay open.
What a repair cannot settle is asked again once with the identical request.
"""
from __future__ import annotations

import copy
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
from typing import Any, Callable, Sequence

from . import contracts, parallel_calls, transport
from . import hybrid_graphic_pass as hgp
from . import hybrid_residual_pass as hrp
from . import hybrid_text_pass as htp
from . import text_stream as ts
from .provider import ProviderError, build_codex_payload
from .source_prep import load_page_record
from .source_ref import expand_miner_output
from .validate import validate_map

VERSION = "projectchange_v3_hybrid/1"
CHECKPOINT = "project_change_v3_hybrid_checkpoint"
ARTIFACT = "project_change_v3_hybrid_search"
ENABLED_ENV = "PROJECT_COMPARISON_V3_HYBRID_ENABLED"
SWEEP_ENV = "PROJECT_COMPARISON_V3_HYBRID_SWEEP"
TEXT_BUDGET_ENV = "PROJECT_COMPARISON_V3_HYBRID_TEXT_PORTION_TOKENS"
GRAPHIC_CAP_ENV = "PROJECT_COMPARISON_V3_HYBRID_GRAPHIC_CAP_TOKENS"
MAX_TEXT_REQUESTS_ENV = "PROJECT_COMPARISON_V3_HYBRID_MAX_TEXT_REQUESTS"
# Model lanes the mode is offered for.  Blind markup of 10.12.2026 (ЭОМ, 19 units): Opus 17–18 against
# Sol 6.2 14 with 56–59 hints in the area (standard A2t on Sol: 18) — Codex stays on the standard mode.
# Gemini 4 Neon XHigh in the same markup: 17 + 1 partial, no false changes — offered with Claude.
LANES_ENV = "PROJECT_COMPARISON_V3_HYBRID_LANES"
LANES = ("claude", "codex", "gemini")
MAX_ATTEMPTS = 2
# Answers asked again once: invalid by schema, or given without opening every image (Antigravity).
#: TRANSIENT here is what the call pool did not already retry as an overload (429, «overloaded»): e.g. the
#: Claude CLI exiting before its final ``result`` line was written in full.  10.12.2026: four such breaks
#: on one Opus pair (G004, G011, G013, G015), each with a complete answer in the stream, failed the run.
#: ERROR_MAX_STRUCTURED_OUTPUT_RETRIES: Claude CLI gave up after its own StructuredOutput retries (the model
#: kept sending one hint as the whole answer).  17.12.2026: O3N6 of p898e51d0fc failed the pair, 23 of 24
#: requests accepted.
RETRYABLE_CODES = {"schema_invalid", "provider_images_not_read", "TRANSIENT", "ERROR_MAX_STRUCTURED_OUTPUT_RETRIES"}
CLOSING = ("MERGED_INTO_CHANGE", "COVERED_BY_EXISTING")
CARD_KEYS = ("projectchange_id", "engineering_subject", "scope", "locations", "change_summary", "old_state",
             "new_state", "changed_parameters", "evidence_items", "confidence", "why_one_event")
HINT_KEYS = ("hint_id", "kind", "engineering_subject", "suspected_change", "old_pages", "new_pages",
             "evidence_items", "missing_proof_or_conflict")
# Engine stage codes: the portal's pipeline shows the three passes in the slots they replace.
STAGE_TEXT, STAGE_GRAPHIC, STAGE_RESIDUAL = "MAPPING", "MINING", "UNMATCHED_REVIEW"


def enabled() -> bool:
    """The mode is offered unless the installation switched it off."""
    return os.environ.get(ENABLED_ENV, "1").strip() == "1"


def lanes() -> tuple[str, ...]:
    """Lanes (``ModelProfile.lane``) whose models may run the mode; Claude and Gemini by default."""
    raw = os.environ.get(LANES_ENV, "claude,gemini")
    picked = tuple(lane for lane in LANES if lane in {part.strip().lower() for part in raw.split(",")})
    return picked if enabled() else ()


def allows(profile) -> bool:
    from . import mixed
    return getattr(profile, "key", None) not in mixed.KEYS and profile.lane in lanes()


def _int_env(name: str, default: int, minimum: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    value = int(raw)
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    return value


@dataclass(frozen=True)
class Settings:
    sweep: bool = True
    text_budget: int = 80_000
    graphic_cap: int = 300_000
    max_text_requests: int = 300

    @classmethod
    def from_env(cls) -> "Settings":
        sweep = os.environ.get(SWEEP_ENV, "1").strip()
        if sweep not in {"0", "1"}:
            raise ValueError(f"{SWEEP_ENV} must be 0 or 1")
        return cls(sweep=sweep == "1",
                   text_budget=_int_env(TEXT_BUDGET_ENV, 80_000, 8_000),
                   graphic_cap=_int_env(GRAPHIC_CAP_ENV, 300_000, 20_000),
                   max_text_requests=_int_env(MAX_TEXT_REQUESTS_ENV, 300, 1))


def contract_provenance(settings: Settings | None = None) -> dict[str, Any]:
    settings = settings or Settings.from_env()
    return {"hybrid_method_version": VERSION,
            "hybrid_prompts_sha256": {"text": htp.PROMPT_SHA256, "graphic": hgp.PROMPT_SHA256,
                                      "residual": hrp.PROMPT_SHA256},
            "hybrid_passes": {"text": htp.VERSION, "graphic": hgp.VERSION, "residual": hrp.VERSION,
                              "stream": ts.VERSION},
            "hybrid_settings": asdict(settings)}


def _without_paths(value: Any) -> Any:
    """A page record without run-local paths; the files themselves stay pinned by their sha256 fields.

    A resumed run prepares its sources into its own folder, so crop and page paths always differ.
    A legible tile keeps its path under ``ref`` (pinned by its ``sha256``), so ``ref`` goes too.
    """
    if isinstance(value, dict):
        return {k: _without_paths(v) for k, v in value.items()
                if not (str(k).endswith("_ref") or k in ("ref", "source_pdf"))}
    if isinstance(value, list):
        return [_without_paths(v) for v in value]
    return value


def _legacy_without_paths(value: Any, run_id: str, donor_run_id: str) -> Any:
    """The page record as identities before 10.12.2026 hashed it, as seen from the donor run.

    Those identities kept a tile's ``ref`` path, which names the run folder, so no run with tiles could
    ever be resumed.  Swapping this run's id for the donor's in ``ref`` reproduces the donor's value.
    """
    if isinstance(value, dict):
        return {k: (v.replace(f"/{run_id}/", f"/{donor_run_id}/") if k == "ref" and isinstance(v, str)
                    else _legacy_without_paths(v, run_id, donor_run_id))
                for k, v in value.items() if not (str(k).endswith("_ref") or k == "source_pdf")}
    if isinstance(value, list):
        return [_legacy_without_paths(v, run_id, donor_run_id) for v in value]
    return value


class HybridError(RuntimeError):
    """A failure of the hybrid search; ``reason`` is the run's reason code."""

    def __init__(self, reason: str, message: str):
        self.reason = reason
        super().__init__(message)


class HybridRecoveryError(HybridError):
    def __init__(self, message: str):
        super().__init__("resume_refused", message)


def digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()


def _owner(item: dict[str, Any]) -> str:
    return str(item.get("projectchange_id") or item.get("hint_id") or item.get("finding_id") or "")


def drawings_of(record: dict[str, Any] | None) -> list[str]:
    return [b["block_id"] for b in (record or {}).get("blocks") or [] if b.get("modality") == "GRAPHIC"]


def repair_page_references(answer: dict[str, Any], records: dict[tuple[str, int], dict[str, Any]],
                           fields: tuple[str, ...], *, spread_hints: bool = False) -> list[dict[str, Any]]:
    """Bind a whole-page image reference (empty block_id) to the sheet's only drawing, or drop it.

    The whole-page image is labelled with an empty block_id (as in the standard Miner). A fact read
    on it belongs to the sheet's drawing when there is exactly one; with several drawings the
    reference is dropped only when the item cites the same side otherwise. Mutates ``answer``.

    ``spread_hints`` (drawing/residual pass): a card or unresolved hint whose only reference to that
    side is the whole sheet is bound to every drawing of the sheet (or all its blocks when there are
    no GRAPHIC blocks) so its refs name real blocks downstream.  10.12.2026: six hints failed an АР
    pair; 14.12.2026: card G-G035-C002 on NEW p101 failed D771520_19-АR_v16 for the same reason.
    """
    repairs: list[dict[str, Any]] = []
    for field in fields:
        for item in answer.get(field) or []:
            evidence = item.get("evidence_items") or []
            kept = []
            for ev in evidence:
                if ev.get("block_id"):
                    kept.append(ev)
                    continue
                key = (ev.get("side"), ev.get("physical_page"))
                drawings = drawings_of(records.get(key))
                row = {"owner": _owner(item), "side": key[0], "physical_page": key[1]}
                if len(drawings) == 1:
                    kept.append({**ev, "block_id": drawings[0]})
                    repairs.append({**row, "action": "BOUND_TO_ONLY_DRAWING", "block_id": drawings[0]})
                elif any(other is not ev and other.get("side") == ev.get("side") and other.get("block_id")
                         for other in evidence):
                    repairs.append({**row, "action": "DROPPED_PAGE_REFERENCE"})
                elif spread_hints and field in ("projectchanges", "unresolved_hints"):
                    targets = drawings or [
                        b["block_id"] for b in (records.get(key) or {}).get("blocks") or [] if b.get("block_id")
                    ]
                    if targets:
                        kept.extend({**ev, "block_id": block} for block in targets)
                        repairs.append({**row, "action": "BOUND_TO_ALL_DRAWINGS", "block_ids": targets})
                    else:
                        kept.append(ev)
                else:
                    kept.append(ev)
            item["evidence_items"] = kept
    return repairs


def one_sided_to_hints(answer: dict[str, Any]) -> list[dict[str, Any]]:
    """A card without evidence on both sides is a hint (the engine publishes two-sided cards only)."""
    repairs, cards = [], []
    for card in answer.get("projectchanges") or []:
        sides = {ev.get("side") for ev in card.get("evidence_items") or []}
        if {"OLD", "NEW"} <= sides:
            cards.append(card)
            continue
        missing = [s for s in ("OLD", "NEW") if s not in sides]
        answer.setdefault("unresolved_hints", []).append({
            "hint_id": card["projectchange_id"], "kind": "UNRESOLVED_HINT",
            "engineering_subject": card["engineering_subject"], "suspected_change": card["change_summary"],
            "old_pages": sorted({ev["physical_page"] for ev in card["evidence_items"] if ev["side"] == "OLD"}),
            "new_pages": sorted({ev["physical_page"] for ev in card["evidence_items"] if ev["side"] == "NEW"}),
            "evidence_items": card["evidence_items"],
            "missing_proof_or_conflict": "Нет доказательства на стороне " + " и ".join(missing) + ".",
        })
        repairs.append({"owner": card["projectchange_id"], "action": "ONE_SIDED_CARD_TO_HINT", "missing": missing})
    answer["projectchanges"] = cards
    return repairs


def _blocks(records: dict[tuple[str, int], dict[str, Any]], keys) -> set[tuple[str, int, str]]:
    return {(side, page, b["block_id"]) for side, page in keys for b in records[(side, page)]["blocks"]}


def check_graphic(answer: dict[str, Any], group: hgp.Group,
                  records: dict[tuple[str, int], dict[str, Any]]) -> list[str]:
    """Every reference must name a block of the group's sheets.

    A verdict on a text finding (``confirmations``) may also cite the whole-page image of a group sheet
    (``block_id`` ""): only its verdict and explanation are used afterwards, never its evidence, and a
    fact outside every crop (a note above the title block, read on a tile) has no other address.
    10.12.2026: one such REJECTED verdict on a sheet with three drawings failed the whole pair.
    """
    keys = [("OLD", p) for p in group.old_pages] + [("NEW", p) for p in group.new_pages]
    blocks = _blocks(records, keys)
    pages = blocks | {(side, page, "") for side, page in keys}
    errors = []
    for field, allowed in (("projectchanges", blocks), ("unresolved_hints", blocks), ("confirmations", pages)):
        for item in answer[field]:
            for ev in item.get("evidence_items") or []:
                if (ev["side"], ev["physical_page"], ev["block_id"]) not in allowed:
                    errors.append(f"{_owner(item)}: {ev['side']} p{ev['physical_page']} {ev['block_id']} "
                                  "не из группы")
    return errors


@dataclass
class Result:
    semantic_map: dict[str, Any]
    answers: list[dict[str, Any]]  # expanded V3-shaped answers, one per contributing request
    ledger: dict[str, Any]

    @property
    def changes(self) -> list[dict[str, Any]]:
        return [c for a in self.answers for c in a["projectchanges"]]

    @property
    def hints(self) -> list[dict[str, Any]]:
        return [h for a in self.answers for h in a["unresolved_hints"]]


class HybridSearch:
    def __init__(self, *, pair_id: str, run_id: str, structure: list[dict[str, Any]], work_dir: Path,
                 source_manifest: dict[str, Any], profile: contracts.ModelProfile, provider: Any,
                 on_outcome: Callable, workers: int, save: Callable, progress: Callable,
                 cancelled: Callable[[], bool] = lambda: False, donor_checkpoint: dict[str, Any] | None = None,
                 settings: Settings | None = None, donor_lineage: Sequence[str] = (),
                 donor_text_limits: Sequence[int] = ()):
        self.pair_id, self.run_id = pair_id, run_id
        self.work_dir, self.source = Path(work_dir), Path(work_dir) / "source"
        self.structure, self.profile, self.provider = structure, profile, provider
        self.on_outcome, self.workers = on_outcome, max(1, int(workers))
        self.save, self.progress, self.cancelled = save, progress, cancelled
        self.settings = settings or Settings.from_env()
        keys = sorted({(p["side"], int(p["physical_page"])) for p in structure})
        self.records = {key: load_page_record(self.work_dir, *key) for key in keys}
        self.expected_pdf = {"OLD": source_manifest.get("old_pdf_sha256"), "NEW": source_manifest.get("new_pdf_sha256")}
        self.images = transport.PlanningImageCache()
        def identity_of(page_value: Callable[[dict[str, Any]], Any], text_limit: int | None = None) -> str:
            # ``max_text_requests`` only refuses a pair before its first call and never changes a request,
            # so it is not part of the identity.  24.12.2026: raising it 300 → 600 refused the resume of
            # 188 intact answers.  ``text_limit`` reproduces an identity saved with the limit inside.
            contract = contract_provenance(self.settings)
            if text_limit is None:
                del contract["hybrid_settings"]["max_text_requests"]
            else:
                contract["hybrid_settings"]["max_text_requests"] = int(text_limit)
            return digest({
                "version": VERSION, "pdf": self.expected_pdf,
                "pages": {f"{s}:{p}": digest(page_value(r)) for (s, p), r in self.records.items()},
                "profile": asdict(profile), "reasoning": contracts.REASONING,
                "contract": contract,
                "source_packaging": contracts.SOURCE_PACKAGING_VERSION,
            })

        self.identity = identity_of(_without_paths)
        self.cache: dict[str, dict[str, Any]] = {}
        if donor_checkpoint:
            donor_identity = donor_checkpoint.get("identity")
            # The old identity names the run whose folder was hashed: the donor itself or, when the donor
            # had adopted its own donor's identity, a run further up the resume chain (10.12.2026: the
            # second resume in a row was refused).
            candidates = dict.fromkeys(str(r) for r in (donor_checkpoint.get("run_id"), *donor_lineage) if r)
            page_values = [_without_paths, *(
                lambda r, d=donor_run_id: _legacy_without_paths(r, run_id, d)
                for donor_run_id in candidates if donor_run_id != run_id)]
            limits = [None, *dict.fromkeys(int(n) for n in (*donor_text_limits, self.settings.max_text_requests))]
            if donor_identity != self.identity and any(
                    donor_identity == identity_of(value, limit) for limit in limits for value in page_values):
                # Same sources and requests saved under an old identity: keep it, so the saved keys match.
                self.identity = donor_identity
            if donor_identity != self.identity:
                raise HybridRecoveryError("источники, модель или настройки гибридного режима изменились")
            for row in donor_checkpoint.get("entries") or []:
                if row.get("answer_sha256") != digest(row.get("answer")):
                    raise HybridRecoveryError("сохранённый ответ гибридного режима изменён")
                self.cache[row["key"]] = row
        self.entries: list[dict[str, Any]] = []
        self.attempts: list[dict[str, Any]] = []
        self.ledger: dict[str, Any] = {
            "schema": VERSION, "run_id": run_id, "pair_id": pair_id, "comparison_mode": "hybrid",
            "settings": asdict(self.settings), "plan": {}, "repairs": [], "gaps": [], "verdicts": [],
            "reused_answers": 0}

    # ---- storage -------------------------------------------------------------
    def persist(self) -> None:
        self.save(CHECKPOINT, {"schema": VERSION, "run_id": self.run_id, "pair_id": self.pair_id,
                               "identity": self.identity, "entries": self.entries, "attempts": self.attempts})
        self.save(ARTIFACT, self.ledger)

    def measure(self, prompt: str, data: Any, schema: dict[str, Any], images: list[dict[str, Any]]) -> dict[str, Any]:
        payload, paths, _ = build_codex_payload(prompt, data, images, image_digest=lambda p: self.images(p)["sha256"])
        return transport.measure_request(payload, paths, schema, selection=self.profile.selection,
                                         provider=self.profile.provider, stage="Miner", read_image=self.images)

    # ---- one request ---------------------------------------------------------
    def ask_item(self, stage: str, name: str, prompt: str, schema: dict[str, Any], data: Any,
                 images: list[dict[str, Any]], prepare: Callable[[dict[str, Any]], list[dict[str, Any]]],
                 check: Callable[[dict[str, Any]], list[str]]):
        """Generator for ``parallel_calls.run_items``: cached answer, or the call and at most one retry.

        ``prepare`` repairs a copy of the answer in place and returns the repairs; ``check`` lists
        what is still wrong.  The accepted (repaired) answer is saved before it is used.
        """
        import jsonschema

        measured = self.measure(prompt, data, schema, images)
        if not measured["fits"]:
            raise HybridError("hybrid_envelope_exceeded",
                              f"V2 {name}: запрос не помещается в вызов модели: {'; '.join(measured['errors'])}")
        image_hashes = [row["sha256"] for row in measured["image_rows"]]
        key = digest({"identity": self.identity, "stage": stage, "name": name, "prompt": digest(prompt),
                      "schema": digest(schema), "data": data, "images": image_hashes})
        if key in self.cache:
            row = self.cache[key]
            self.entries.append(row)
            self.ledger["reused_answers"] += 1
            return copy.deepcopy(row["answer"])
        base_call_id = f"{self.pair_id}_HYBRID_{name}"
        for attempt in range(1, MAX_ATTEMPTS + 1):
            if self.cancelled():
                raise HybridError("v3_cancelled", "cancelled")
            call_id = base_call_id if attempt == 1 else f"{base_call_id}_RETRY_{attempt - 1}"
            request = dict(stage=stage, call_id=call_id, pair_id=self.pair_id, prompt=prompt, data=data,
                           schema=schema, images=images)
            outcome = yield request
            self.on_outcome(request, outcome)
            row = {"key": key, "stage": stage, "name": name, "call_id": call_id, "attempt": attempt,
                   "estimated_input_tokens": measured["estimated_input_tokens"],
                   "transport_receipt": outcome.receipt or None}
            error = outcome.error
            if error is not None and not (isinstance(error, ProviderError) and error.code in RETRYABLE_CODES):
                self.attempts.append({**row, "accepted": False, "error": f"{type(error).__name__}: {error}"})
                self.persist()
                raise error
            raw = outcome.response if error is None else outcome.last_response
            errors: list[str]
            answer: Any = None
            repairs: list[dict[str, Any]] = []
            try:
                if error is not None:
                    raise jsonschema.ValidationError(str(error))
                jsonschema.validate(raw, schema)
                answer = copy.deepcopy(raw)
                repairs = prepare(answer)
                errors = check(answer)
            except jsonschema.ValidationError as exc:
                errors = [f"схема: {getattr(exc, 'message', exc)}"]
            accepted = not errors
            self.attempts.append({**row, "accepted": accepted, "errors": errors[:20], "repairs": repairs,
                                  "raw_answer": raw})
            if accepted:
                entry = {**row, "accepted": True, "answer": answer, "answer_sha256": digest(answer),
                         "repairs": repairs}
                self.entries.append(entry)
                self.cache[key] = entry
                self.ledger["repairs"].extend({"request": name, **r} for r in repairs)
                self.persist()
                return copy.deepcopy(answer)
            self.persist()
            if attempt == MAX_ATTEMPTS:
                raise HybridError("hybrid_validation_failed",
                                  f"V2 {name}: ответ модели не прошёл проверку в {MAX_ATTEMPTS} попытках: "
                                  + "; ".join(errors[:3]))

    def ask_many(self, stage: str, label: str, jobs: list[tuple]) -> list[dict[str, Any]]:
        answers: dict[int, dict[str, Any]] = {}
        done = [0]

        def start(index, job):
            answers[index] = yield from self.ask_item(stage, *job)

        def report():
            done[0] = len(answers)
            self.progress(f"V2 — гибридный: {label}, готово {done[0]} из {len(jobs)}", stage,
                          processed=done[0], total=len(jobs), unit="batch")

        report()
        parallel_calls.run_items(enumerate(jobs), start_item=start, provider=self.provider,
                                 workers=min(self.workers, max(1, len(jobs))), control=parallel_calls.CallControl(),
                                 cancelled=self.cancelled, on_completed=report, thread_name="v3-hybrid")
        if self.cancelled() or len(answers) != len(jobs):
            raise HybridError("v3_cancelled", "cancelled")
        return [answers[i] for i in range(len(jobs))]

    # ---- 1. text -------------------------------------------------------------
    def text_jobs(self) -> list[htp.Job]:
        sides = {side: [ts.page_stream(self.records[key]) for key in sorted(self.records) if key[0] == side]
                 for side in ("OLD", "NEW")}
        portions = {side: ts.make_portions(pages, self.settings.text_budget) for side, pages in sides.items()}
        for side in ("OLD", "NEW"):
            ts.validate_portions(sides[side], portions[side])
            if not portions[side]:
                raise HybridError("hybrid_text_empty", f"V2: у стороны {side} нет текста для сравнения")
        po, pn = portions["OLD"], portions["NEW"]
        return [htp.Job(self.pair_id, a, b, len(po), len(pn)) for a in po for b in pn]

    def text_pass(self) -> tuple[list[htp.Job], list[dict[str, Any]]]:
        jobs = self.text_jobs()
        estimate = sum(self.measure(htp.PROMPT, j.data(), htp.SCHEMA, [])["estimated_input_tokens"] for j in jobs)
        self.ledger["plan"]["text"] = {
            "requests": len(jobs), "estimated_input_tokens": estimate,
            "old_portions": jobs[0].old_total if jobs else 0, "new_portions": jobs[0].new_total if jobs else 0,
            "limit": self.settings.max_text_requests}
        if len(jobs) > self.settings.max_text_requests:
            raise HybridError("hybrid_text_requests_limit",
                              f"V2: текстовый проход потребует {len(jobs)} запросов "
                              f"({jobs[0].old_total} × {jobs[0].new_total} порций) при пределе "
                              f"{self.settings.max_text_requests} ({MAX_TEXT_REQUESTS_ENV}). Для такой пары "
                              "выберите стандартный режим или поднимите предел.")
        self.persist()
        self.progress(f"V2 — гибридный: текст потоком — {len(jobs)} запросов, оценка входа "
                      f"{round(estimate / 1000)} тыс. токенов", STAGE_TEXT)

        def prepare(job):
            def run(answer):
                repairs = repair_page_references(answer, self.records, ("projectchanges", "unresolved_hints"),
                                                 spread_hints=True)
                old, new = set(job.old.page_numbers), set(job.new.page_numbers)
                links = []
                for link in answer["page_links"]:
                    if set(link["old_pages"]) <= old and set(link["new_pages"]) <= new:
                        links.append(link)
                    else:
                        repairs.append({"owner": job.portion_pair, "action": "LINK_OUTSIDE_PORTIONS_DROPPED",
                                        "old_pages": link["old_pages"], "new_pages": link["new_pages"]})
                answer["page_links"] = links
                return repairs + one_sided_to_hints(answer)
            return run

        answers = self.ask_many(STAGE_TEXT, "текст потоком", [
            (job.portion_pair, htp.PROMPT, htp.SCHEMA, job.data(), [], prepare(job),
             lambda a, job=job: htp.check_answer(a, job)) for job in jobs])
        return jobs, answers

    # ---- 2. drawings ---------------------------------------------------------
    def graphic_groups(self, links: list[dict[str, Any]], findings: list[dict[str, Any]]) -> list[hgp.Group]:
        graphic = {key for key, record in self.records.items() if hgp.has_graphic(record)}
        olds_of = hgp.graphic_links(links, graphic)
        cap = self.settings.graphic_cap
        groups: list[hgp.Group] = []

        def make(news, olds):
            keys = {("NEW", b) for b in news} | {("OLD", a) for a in olds}
            rows = [f for f in findings if {tuple(k) for k in f["pages"]} & keys]
            return hgp.Group(self.pair_id, len(groups) + 1, sorted(news), sorted(olds), rows)

        def fits(group):
            data, images = group.payload(self.source)
            m = self.measure(hgp.PROMPT, data, hgp.SCHEMA, images)
            return m["fits"] and m["estimated_input_tokens"] <= cap

        def single(b, olds):
            """One NEW page whose OLD partners do not fit together: the partners in chunks."""
            chunk: list[int] = []
            for a in sorted(olds):
                if chunk and not fits(make([b], set(chunk) | {a})):
                    groups.append(make([b], set(chunk)))
                    chunk = []
                chunk.append(a)
            if chunk:
                groups.append(make([b], set(chunk)))
            self.ledger["gaps"].append({"kind": "GRAPHIC_PARTNERS_SPLIT", "new_page": b, "old_pages": sorted(olds)})

        news: list[int] = []
        olds: set[int] = set()
        for b in olds_of:
            if news and not fits(make([*news, b], olds | olds_of[b])):
                groups.append(make(news, olds))
                news, olds = [], set()
            if not news and not fits(make([b], olds_of[b])):
                single(b, olds_of[b])
                continue
            news.append(b)
            olds |= olds_of[b]
        if news:
            groups.append(make(news, olds))
        for group in groups:
            data, images = group.payload(self.source)
            if not self.measure(hgp.PROMPT, data, hgp.SCHEMA, images)["fits"]:
                raise HybridError("hybrid_envelope_exceeded",
                                  f"V2: чертежи NEW {group.new_pages} с OLD {group.old_pages} не помещаются в вызов")
        return groups

    def graphic_pass(self, text_answers: list[dict[str, Any]]) -> tuple[list[hgp.Group], list[dict[str, Any]]]:
        links = [link for a in text_answers for link in a["page_links"]]
        findings = hgp.text_findings(text_answers)
        self.progress("V2 — гибридный: план сравнения чертежей", STAGE_GRAPHIC)
        groups = self.graphic_groups(links, findings)
        estimate = 0
        for g in groups:
            data, images = g.payload(self.source)
            estimate += self.measure(hgp.PROMPT, data, hgp.SCHEMA, images)["estimated_input_tokens"]
        self.ledger["plan"]["graphic"] = {"requests": len(groups), "estimated_input_tokens": estimate,
                                          "groups": [{"group": g.name, "new": g.new_pages, "old": g.old_pages,
                                                      "findings": [f["finding_id"] for f in g.findings]}
                                                     for g in groups]}
        self.persist()

        def prepare(group):
            known = {f["finding_id"] for f in group.findings}

            def run(answer):
                repairs = repair_page_references(answer, self.records,
                                                 ("projectchanges", "unresolved_hints", "confirmations"),
                                                 spread_hints=True)
                kept = [c for c in answer["confirmations"] if c["finding_id"] in known]
                repairs += [{"owner": c["finding_id"], "action": "UNKNOWN_CONFIRMATION_DROPPED"}
                            for c in answer["confirmations"] if c["finding_id"] not in known]
                answer["confirmations"] = kept
                return repairs + one_sided_to_hints(answer)
            return run

        jobs = []
        for g in groups:
            data, images = g.payload(self.source)
            jobs.append((g.name, hgp.PROMPT, hgp.SCHEMA, data, images, prepare(g),
                         lambda a, g=g: check_graphic(a, g, self.records)))
        return groups, (self.ask_many(STAGE_GRAPHIC, "сравнение чертежей", jobs) if jobs else [])

    # ---- 3. residual ---------------------------------------------------------
    def residual_groups(self, hints, changes, groups: list[hgp.Group]) -> list[hrp.Group]:
        meta = [{"old": g.old_pages, "new": g.new_pages} for g in groups] if self.settings.sweep else []
        planned = hrp.plan(self.pair_id, hints, changes, meta)

        def fits(group):
            data, images = group.payload(self.source)
            return self.measure(hrp.PROMPT, data, hrp.SCHEMA, images)["fits"]

        result: list[hrp.Group] = []

        packs_of: set[int] = set()  # positions of packs made by the fallback; only those are joined

        def merged(groups):
            return self._residual_merge(groups, packs_of, fits, related)

        def add(group, pack=False):
            if pack:
                packs_of.add(len(result))
            result.append(hrp.Group(self.pair_id, len(result) + 1, group.hints, group.changes, group.sweep))

        def related(pages):
            return [c for c in changes if hrp.card_pages(c) & pages]

        def packed(items, make, too_big_gap):
            """Greedy packs in page order: a pack grows while the whole request still fits one call.

            One request per item (the former fallback) multiplied the drawings of every request and
            let neighbouring requests open the same question twice; a pack sees its neighbours.
            """
            packs, current = [], []
            for item in items:
                if current and fits(make(current + [item])):
                    current.append(item)
                    continue
                if current:
                    packs.append(make(current))
                if fits(make([item])):
                    current = [item]
                else:
                    current = []
                    self.ledger["gaps"].append(too_big_gap(item))
            if current:
                packs.append(make(current))
            return packs

        def first_page(keys):
            ordered = sorted(keys, key=lambda k: (k[0] != "OLD", k[1]))
            return ordered[0] if ordered else ("NEW", 0)

        for group in planned:
            if fits(group):
                add(group)
                continue
            if group.sweep:
                for pack in packed(sorted(group.sweep, key=lambda k: (k[0] != "OLD", k[1])),
                                   lambda pages: hrp.Group(self.pair_id, 0, [], related(set(pages)), list(pages)),
                                   lambda key: {"kind": "SWEEP_NOT_FITTING", "pages": [list(key)]}):
                    add(pack, pack=True)
            hints = sorted(group.hints, key=lambda h: first_page(hrp.hint_pages(h)))
            for pack in packed(hints,
                               lambda hs: hrp.Group(self.pair_id, 0, list(hs),
                                                    related(set().union(*(hrp.hint_pages(h) for h in hs)))),
                               lambda hint: {"kind": "HINT_NOT_FITTING", "hint_id": hint["hint_id"]}):
                add(pack, pack=True)
        return merged(result)

    def _residual_merge(self, groups: list[hrp.Group], packs: set[int], fits, related) -> list[hrp.Group]:
        """Second pass: neighbouring fallback packs are joined while the joined request still fits one call.

        Groups that fitted as planned are never touched, so a provider with a large window (Claude)
        asks exactly the requests it asked before the packing existed.
        """
        out: list[hrp.Group] = []
        last_is_pack = False
        for i, g in enumerate(groups):
            is_pack = i in packs
            if out and is_pack and last_is_pack:
                prev = out[-1]
                hints = [*prev.hints, *g.hints]
                sweep = sorted({*prev.sweep, *g.sweep})
                pages = set(sweep).union(*(hrp.hint_pages(h) for h in hints))
                joined = hrp.Group(self.pair_id, 0, hints, related(pages), sweep)
                if fits(joined):
                    out[-1] = joined
                    continue
            out.append(g)
            last_is_pack = is_pack
        return [hrp.Group(self.pair_id, i, g.hints, g.changes, g.sweep) for i, g in enumerate(out, 1)]

    def residual_pass(self, text_answers, graphic_answers, verdicts) -> tuple[list[hrp.Group], list[dict[str, Any]]]:
        hints, changes = [], []
        for a in [*text_answers, *graphic_answers]:
            for h in a["unresolved_hints"]:
                verdict = verdicts.get(h["hint_id"])
                if verdict and verdict["verdict"] == "REJECTED":
                    continue  # refuted by the drawings: not a question for the residual pass
                row = dict(h)
                if verdict:
                    row["graphic_verdict"] = {"verdict": verdict["verdict"], "explanation": verdict["explanation"]}
                hints.append(row)
            for c in a["projectchanges"]:
                if verdicts.get(c["projectchange_id"], {}).get("verdict") == "REJECTED":
                    continue
                row = {k: c[k] for k in ("projectchange_id", "engineering_subject", "change_summary",
                                          "old_state", "new_state")}
                row["evidence_items"] = [{k: e[k] for k in ("side", "physical_page", "block_id")}
                                         for e in c["evidence_items"]]
                if c["projectchange_id"] in verdicts:
                    row["graphic_verdict"] = verdicts[c["projectchange_id"]]["verdict"]
                changes.append(row)
        self.progress("V2 — гибридный: план сверки остатков", STAGE_RESIDUAL)
        groups = self.residual_groups(hints, changes, self._graphic_groups)
        estimate = 0
        for g in groups:
            data, images = g.payload(self.source)
            estimate += self.measure(hrp.PROMPT, data, hrp.SCHEMA, images)["estimated_input_tokens"]
        self.ledger["plan"]["residual"] = {
            "requests": len(groups), "estimated_input_tokens": estimate, "sweep": self.settings.sweep,
            "groups": [{"group": g.name, "hints": [h["hint_id"] for h in g.hints],
                        "pages": [list(k) for k in g.pages], "sweep": [list(k) for k in g.sweep]} for g in groups]}
        self.persist()

        def prepare(group):
            expected = [h["hint_id"] for h in group.hints]
            existing = {c["projectchange_id"] for c in group.changes}
            sweep = set(group.sweep)

            def run(answer):
                repairs = repair_page_references(answer, self.records, ("projectchanges", "unresolved_hints"),
                                                 spread_hints=True)
                new_ids = {c["projectchange_id"] for c in answer["projectchanges"]}
                hint_ids = {h["hint_id"] for h in answer["unresolved_hints"]}
                seen, decisions = set(), []
                for d in answer["dispositions"]:
                    if d["hint_id"] not in expected or d["hint_id"] in seen:
                        repairs.append({"owner": d["hint_id"], "action": "EXTRA_DECISION_DROPPED"})
                        continue
                    seen.add(d["hint_id"])
                    pool = new_ids if d["disposition"] == "MERGED_INTO_CHANGE" else existing
                    if d["disposition"] in CLOSING and not set(d["result_ids"]) & pool:
                        repairs.append({"owner": d["hint_id"], "action": "DECISION_WITHOUT_CARD_LEFT_OPEN",
                                        "disposition": d["disposition"], "result_ids": d["result_ids"]})
                        d = {**d, "disposition": "UNRESOLVED"}
                    decisions.append(d)
                for hint_id in expected:
                    if hint_id not in seen:
                        decisions.append({"hint_id": hint_id, "disposition": "UNRESOLVED", "result_ids": [],
                                          "explanation": "Решение не дано; подсказка остаётся открытой."})
                        repairs.append({"owner": hint_id, "action": "MISSING_DECISION_LEFT_OPEN"})
                answer["dispositions"] = decisions
                pools = {"IN_EXISTING_CARD": existing, "IN_NEW_CARD": new_ids, "IN_NEW_HINT": hint_ids}
                coverage = []
                for item in answer["coverage"]:
                    pool = pools.get(item["status"])
                    if (item["side"], item["physical_page"]) not in sweep or (
                            pool is not None and not set(item["covered_by"]) & pool):
                        repairs.append({"owner": item["item"], "action": "COVERAGE_ROW_DROPPED",
                                        "status": item["status"]})
                        continue
                    coverage.append(item)
                answer["coverage"] = coverage  # nothing valid left: the check asks again
                return repairs + one_sided_to_hints(answer)
            return run

        jobs = []
        for g in groups:
            data, images = g.payload(self.source)
            jobs.append((g.name, hrp.PROMPT, hrp.SCHEMA, data, images, prepare(g),
                         lambda a, g=g: hrp.check_answer(a, g, self.source)))
        return groups, (self.ask_many(STAGE_RESIDUAL, "сверка остатков", jobs) if jobs else [])

    # ---- assembly --------------------------------------------------------------
    def semantic_map(self, links: list[dict[str, Any]]) -> dict[str, Any]:
        """One region per distinct page link of the text pass; pages without a link stay unmatched."""
        unique: dict[tuple, dict[str, Any]] = {}
        for link in links:
            key = (tuple(sorted(link["old_pages"])), tuple(sorted(link["new_pages"])))
            if key[0] and key[1] and key not in unique:
                unique[key] = link
        regions = []
        for i, ((old, new), link) in enumerate(sorted(unique.items()), 1):
            regions.append({
                "region_id": f"H{i:03d}", "old_pages": list(old), "new_pages": list(new),
                "engineering_domain": "", "scope": link["relation"], "locations": [],
                "reason_for_correspondence": link["reason"], "important_text_blocks": [],
                "important_table_blocks": [], "important_graphic_blocks": [],
                "confidence": 0.9 if link["relation"] in hgp.CLOSE else 0.6})
        mapped = {side: {p for r in regions for p in r[side.lower() + "_pages"]} for side in ("OLD", "NEW")}
        value = {"pair": self.pair_id, "regions": regions,
                 "unmatched_old": sorted(p for s, p in self.records if s == "OLD" and p not in mapped["OLD"]),
                 "unmatched_new": sorted(p for s, p in self.records if s == "NEW" and p not in mapped["NEW"]),
                 "coverage_notes": ["Карта построена текстовым проходом режима «V2 — гибридный»: "
                                    "все страницы прочитаны в текстовом потоке."]}
        if regions or value["unmatched_old"] or value["unmatched_new"]:
            validate_map(self.pair_id, value, self.structure)
        return value

    def expand(self, region_id: str, keys: set[tuple[str, int]], changes, hints, notes) -> dict[str, Any]:
        raw = {"pair": self.pair_id, "region_id": region_id,
               "projectchanges": [{k: c[k] for k in CARD_KEYS} for c in changes],
               "unresolved_hints": [{k: h[k] for k in HINT_KEYS} for h in hints],
               "coverage_notes": list(notes)}
        region = {"region_id": region_id,
                  "old_pages": sorted(p for s, p in keys if s == "OLD"),
                  "new_pages": sorted(p for s, p in keys if s == "NEW")}
        expanded, _receipt = expand_miner_output(raw, region=region, pages_by_key=self.records,
                                                 model_visible_pages=None, expected_pdf_sha256=self.expected_pdf)
        return expanded

    def run(self) -> Result:
        self.persist()
        jobs, text_answers = self.text_pass()
        groups, graphic_answers = self.graphic_pass(text_answers)
        self._graphic_groups = groups
        verdicts = {c["finding_id"]: c for a in graphic_answers for c in a["confirmations"]}
        self.ledger["verdicts"] = [{"finding_id": k, "verdict": v["verdict"], "explanation": v["explanation"]}
                                   for k, v in sorted(verdicts.items())]
        residual_groups, residual_answers = self.residual_pass(text_answers, graphic_answers, verdicts)
        closed = {d["hint_id"] for a in residual_answers for d in a["dispositions"] if d["disposition"] in CLOSING}

        def refuted(item_id):
            return verdicts.get(item_id, {}).get("verdict") == "REJECTED"

        answers, used_ids = [], set()

        def unique(items, field):
            out = []
            for item in items:
                if item[field] in used_ids:
                    item = {**item, field: f"{item[field]}~{len(used_ids)}"}
                used_ids.add(item[field])
                out.append(item)
            return out

        for job, a in zip(jobs, text_answers):
            keys = {("OLD", p) for p in job.old.page_numbers} | {("NEW", p) for p in job.new.page_numbers}
            answers.append(self.expand(
                f"HYB_T_{job.portion_pair}", keys,
                unique([c for c in a["projectchanges"] if not refuted(c["projectchange_id"])], "projectchange_id"),
                unique([h for h in a["unresolved_hints"]
                        if h["hint_id"] not in closed and not refuted(h["hint_id"])], "hint_id"),
                a["coverage_notes"]))
        for g, a in zip(groups, graphic_answers):
            keys = {("OLD", p) for p in g.old_pages} | {("NEW", p) for p in g.new_pages}
            answers.append(self.expand(
                f"HYB_G_{g.name}", keys, unique(a["projectchanges"], "projectchange_id"),
                unique([h for h in a["unresolved_hints"]
                        if h["hint_id"] not in closed and not refuted(h["hint_id"])], "hint_id"),
                a["coverage_notes"]))
        for g, a in zip(residual_groups, residual_answers):
            answers.append(self.expand(f"HYB_R_{g.name}", set(g.pages), unique(a["projectchanges"], "projectchange_id"),
                                       unique(a["unresolved_hints"], "hint_id"), a["coverage_notes"]))
            self.ledger.setdefault("coverage", []).append({"group": g.name, "items": len(a["coverage"]),
                                                           "dispositions": a["dispositions"]})
        links = [link for a in text_answers for link in a["page_links"]]
        semantic = self.semantic_map(links)
        self.ledger["summary"] = {
            "requests": {"text": len(jobs), "graphic": len(groups), "residual": len(residual_groups)},
            "projectchanges": sum(len(a["projectchanges"]) for a in answers),
            "unresolved_hints": sum(len(a["unresolved_hints"]) for a in answers),
            "regions": len(semantic["regions"]), "repairs": len(self.ledger["repairs"]),
            "gaps": len(self.ledger["gaps"]), "reused_answers": self.ledger["reused_answers"],
            "estimated_input_tokens": sum((self.ledger["plan"].get(k) or {}).get("estimated_input_tokens", 0)
                                          for k in ("text", "graphic", "residual"))}
        self.persist()
        return Result(semantic, answers, self.ledger)


def is_hybrid_state(state: dict[str, Any]) -> bool:
    return (state.get("provenance") or {}).get("comparison_mode") == "hybrid"


def checkpoint_lineage(session_id: str, pair_id: str, run_id: str) -> list[str]:
    """``run_id`` and the runs it was resumed from, nearest first (``resumed_from``, no loops, at most 16)."""
    from . import run_storage
    chain: list[str] = []
    current = str(run_id or "")
    while current and current not in chain and len(chain) < 16:
        chain.append(current)
        state = run_storage.read(run_storage.run_dir(session_id, pair_id, current) / "state.json") or {}
        parent = (state.get("provenance") or {}).get("resumed_from") or {}
        current = str(parent.get("run_id") or "") if parent.get("mode") == "hybrid_search" else ""
    return chain


def checkpoint_text_limits(session_id: str, pair_id: str, lineage: Sequence[str]) -> list[int]:
    """Text request limits the runs of ``lineage`` recorded; identities before 24.12.2026 contained them."""
    from . import run_storage
    limits: list[int] = []
    for run_id in lineage:
        state = run_storage.read(run_storage.run_dir(session_id, pair_id, run_id) / "state.json") or {}
        value = ((state.get("provenance") or {}).get("hybrid_settings") or {}).get("max_text_requests")
        if isinstance(value, int) and value not in limits:
            limits.append(value)
    return limits


def load_checkpoint(session_id: str, pair_id: str, run_id: str, *,
                    _seen: frozenset = frozenset()) -> tuple[dict[str, Any], dict[str, Any]]:
    """Explicit recovery only, from a failed or paused hybrid run of this pair.

    Every accepted answer of the donor is reused when the new run asks exactly the same request
    (same sources, model, prompts and settings); everything after the search is computed again.

    A resume that failed before saving anything has no checkpoint of its own; its saved answers
    are still those of the run it resumed, so recovery follows ``resumed_from`` to that run.
    10.12.2026: refused resumes hid «Досчитать» of two pairs whose donors were intact.
    A checkpoint that exists but does not match is never skipped.
    """
    from . import run_storage
    directory = run_storage.run_dir(session_id, pair_id, run_id)
    state = run_storage.read(directory / "state.json") or {}
    manifest = run_storage.read(directory / "run_manifest.json") or {}
    if (state.get("status") not in {"FAILED", "PAUSED"} or not is_hybrid_state(state)
            or (manifest.get("session_id"), manifest.get("pair_id"), manifest.get("run_id")) !=
               (session_id, pair_id, run_id)):
        raise ValueError("not a failed hybrid run of this pair")
    path = directory / (CHECKPOINT + ".json")
    parent = ((state.get("provenance") or {}).get("resumed_from") or {})
    if (not path.exists() and parent.get("mode") == "hybrid_search" and parent.get("run_id")
            and parent["run_id"] not in _seen | {run_id} and len(_seen) < 16):
        return load_checkpoint(session_id, pair_id, str(parent["run_id"]), _seen=_seen | {run_id})
    checkpoint = run_storage.read(path)
    expected = (state.get("provenance") or {}).get("hybrid_checkpoint_sha256")
    if not checkpoint or digest(checkpoint) != expected or checkpoint.get("run_id") != run_id:
        raise ValueError("hybrid checkpoint is missing or changed")
    return checkpoint, state
