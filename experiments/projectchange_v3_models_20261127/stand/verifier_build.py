"""Фиксированный набор заданий для изолированной серии Verifier (0 обращений к моделям).

Правило отбора (записывается в VERIFIER_TASKSET.json):
  * источник — сохранённые артефакты прогонов A1 этапа 3: ЭОМ A1_r1…A1_r4 (gpt-6.1-sol) и объект 272 A1_c1, A1_c2;
  * единица — ИСХОДНЫЙ ПАКЕТ проверки прогона целиком: те же пункты и те же источники, что получила модель в прогоне
    (пакет пересобирается кодом движка из карточек ДО применения проверки; совпадение с отправленным в прогоне входом
    доказывается хешем текста входа и хешами изображений из квитанции прогона);
  * в набор входят пакеты, где есть: любое исправление (CORRECTED) четырёх прогонов ЭОМ; известное ложное
    подтверждение; контрольные исходно верные параметры; любой не подтверждённый вердикт объекта 272;
  * синтетический пакет UNREADABLE строится из реального пакета: изображения стороны OLD размыты, распознанный
    текст блока OLD убран; он помечен synthetic и в показатели на реальных документах не входит.
Модели не передаются: прежний вердикт, правильный ответ, имя модели-автора карточки.

Запуск из корня рабочей копии:
  PROJECT_COMPARISON_V3_LEGIBLE_SOURCES=1 PROJECT_COMPARISON_V3_PROMPT_SET=a1 PYTHONPATH=. <venv>/python .../stand/verifier_build.py
"""
from __future__ import annotations

import copy
import glob
import hashlib
import json
import os
import shutil
from pathlib import Path

import common

S3_RUNS = Path(common.STAGE3_KIT) / "e2e" / "runs"
# Исходные пакеты (метка прогона → идентификаторы пакетов), отобранные по правилу выше.
BATCHES = {
    "A1_r1": ["VERIFY-B002", "VERIFY-B007", "VERIFY-B008", "VERIFY-B009", "VERIFY-B018"],
    "A1_r2": ["VERIFY-B005", "VERIFY-B014"],
    "A1_r3": ["VERIFY-B006", "VERIFY-B015", "VERIFY-B016", "VERIFY-B017"],
    "A1_r4": ["VERIFY-B005", "VERIFY-B006", "VERIFY-B007", "VERIFY-B012", "VERIFY-B015"],
    "A1_c1": ["VERIFY-B004", "VERIFY-B005", "VERIFY-B008", "VERIFY-B009"],
    "A1_c2": ["VERIFY-B005", "VERIFY-B008"],
}
SYNTHETIC_FROM = ("A1_r4", "VERIFY-B005")       # из какого реального пакета строится синтетический UNREADABLE


def load_run(label: str):
    run_dir = Path(glob.glob(str(S3_RUNS / label / "comparison/sessions/*/pairs/*/production/runs/*"))[0])
    load = lambda name: json.loads((run_dir / f"{name}.json").read_text(encoding="utf-8"))  # noqa: E731
    quality, result, stored = load("project_change_v3_quality"), load("project_change_v3_result"), load("project_change_v3_verification_results")
    originals = load("project_change_v3_verified_revision").get("original_projectchanges") or {}
    changes = [originals.get(c["projectchange_id"], c) for c in result["projectchanges"]]
    pages = {}
    for path in (run_dir / "project_change_v3").glob("source/*/p*/page.json"):
        record = json.loads(path.read_text(encoding="utf-8"))
        pages[(record["side"], int(record["physical_page"]))] = record
    return run_dir, quality, result, stored, changes, pages


def main() -> None:
    os.environ.setdefault("PROJECT_COMPARISON_V3_LEGIBLE_SOURCES", "1")
    os.environ.setdefault("PROJECT_COMPARISON_V3_PROMPT_SET", "a1")
    from backend.app.services.project_change_v3 import contracts
    from backend.app.services.project_change_v3.provider import build_codex_payload
    from backend.app.services.project_change_v3.verification import build_verification_batches

    kit = common.kit()
    out = kit / "inputs" / "verifier"
    (out / "images").mkdir(parents=True, exist_ok=True)
    (out / "batches").mkdir(parents=True, exist_ok=True)
    manifest = {"created": common.now(), "prompt_set": contracts.PROMPT_SET, "verify_prompt_sha256": contracts.VERIFY_PROMPT_SHA256,
                "schema_sha256": hashlib.sha256(json.dumps(contracts.VERIFICATION_SCHEMA, ensure_ascii=False, sort_keys=True,
                                                           separators=(",", ":")).encode("utf-8")).hexdigest(),
                "selection_rule": __doc__.split("Правило отбора")[1].split("Запуск из корня")[0].strip(),
                "source_runs_model": "gpt-6.1-sol (автор карточек; модели не сообщается)", "batches": []}

    def freeze_image(path: str) -> str:
        data = Path(path).read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        target = out / "images" / f"{digest}{Path(path).suffix.lower()}"
        if not target.exists():
            target.write_bytes(data)
        return f"images/{target.name}"

    def save(task_id: str, label: str, batch_id: str, pair_id: str, batch: dict, extra: dict) -> dict:
        data = {"pair": pair_id, **batch["data"]}
        images = [{"path": freeze_image(row["path"]), "label": row["label"]} for row in batch["images"]]
        loaded = [{"path": str(out / row["path"]), "label": row["label"]} for row in images]
        payload, paths, _ = build_codex_payload(contracts.VERIFY_PROMPT, data, loaded)
        row = {"task_batch": task_id, "source_run": label, "source_batch_id": batch_id, "pair_id": pair_id,
               "work_item_ids": batch["work_item_ids"], "items": len(batch["work_item_ids"]), "legible": batch.get("legible"),
               "payload_sha256": hashlib.sha256(payload.encode("utf-8")).hexdigest(), "payload_chars": len(payload),
               "images": len(paths), "image_sha256": [hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in paths], **extra}
        common.write_json(out / "batches" / f"{task_id}.json", {**row, "data": data, "image_rows": images})
        manifest["batches"].append(row)
        return row

    synthetic_source = None
    source_cards: dict[str, dict] = {}        # карточки до применения проверки и вердикты прогона этапа 3 — для оценки
    stage3_verdicts: dict[str, dict] = {}
    for label, wanted in BATCHES.items():
        run_dir, quality, result, stored, changes, pages = load_run(label)
        pair_id = result["pair_id"]
        wanted_items = {w for row in stored["batches"] if row["batch_id"] in wanted for w in row["work_item_ids"]}
        by_id = {c["projectchange_id"]: c for c in changes}
        for work in quality["verification_work_items"]:
            if work["work_item_id"] in wanted_items:
                key = f"{label}::{work['work_item_id']}"
                source_cards[f"{label}::{work['projectchange_id']}"] = by_id[work["projectchange_id"]]
                stage3_verdicts[key] = {"projectchange_id": work["projectchange_id"], "parameter_ordinal": work["parameter_ordinal"],
                                        "verdict": work.get("status"),
                                        "old_value": (work.get("result") or {}).get("old_value"),
                                        "new_value": (work.get("result") or {}).get("new_value"),
                                        "explanation": (work.get("result") or {}).get("explanation")}
        clean = [{k: v for k, v in w.items() if k not in ("status", "result")} for w in quality["verification_work_items"]]
        rebuilt = build_verification_batches(work_items=clean, projectchanges=changes, page_records=pages, max_batches=None,
                                             legible=True, fits=lambda data, images: True)
        by_items = {tuple(b["work_item_ids"]): b for b in rebuilt}
        for row in stored["batches"]:
            if row["batch_id"] not in wanted:
                continue
            batch = by_items.get(tuple(row["work_item_ids"]))
            note = None
            if batch is None:
                # Состав пакета в прогоне зависел от бюджета вызова: собираем пакет ровно из его пунктов.
                items = [w for w in clean if w["work_item_id"] in row["work_item_ids"]]
                items.sort(key=lambda w: row["work_item_ids"].index(w["work_item_id"]))
                parts = build_verification_batches(work_items=items, projectchanges=changes, page_records=pages, max_batches=None,
                                                   max_items_per_batch=len(items), legible=True, fits=lambda data, images: True)
                batch = parts[0] if len(parts) == 1 else None
                note = "пакет собран из пунктов исходного пакета отдельным вызовом сборщика"
            attempt = json.loads((run_dir / "project_change_v3" / "review_attempts" / run_dir.name / "SOURCE_VERIFICATION"
                                  / f"{row['batch_id']}.json").read_text(encoding="utf-8"))
            receipt = attempt.get("transport_receipt") or {}
            if batch is None:
                print(f"НЕ ПЕРЕСОБРАН: {label} {row['batch_id']}")
                continue
            task_id = f"{label}__{row['batch_id']}"
            saved = save(task_id, label, row["batch_id"], pair_id, batch, {"synthetic": False, "rebuild_note": note})
            same_text = saved["payload_sha256"] == receipt.get("model_visible_payload_sha256")
            same_images = saved["image_sha256"] == list(receipt.get("image_sha256") or [])
            saved["matches_input_sent_in_source_run"] = {"text": same_text, "images": same_images,
                                                         "source_payload_sha256": receipt.get("model_visible_payload_sha256")}
            print(json.dumps({"task": task_id, "items": saved["items"], "images": saved["images"], "chars": saved["payload_chars"],
                              "same_text": same_text, "same_images": same_images}, ensure_ascii=False))
            if (label, row["batch_id"]) == SYNTHETIC_FROM:
                synthetic_source = (label, pair_id, copy.deepcopy(batch))

    # Синтетический пакет UNREADABLE: реальные пункты, но сторона OLD нечитаема (размытые изображения, пустой текст блока).
    if synthetic_source:
        from PIL import Image, ImageFilter

        label, pair_id, batch = synthetic_source
        keep = batch["work_item_ids"][:2]
        blurred_dir = out / "synthetic_blurred"
        blurred_dir.mkdir(exist_ok=True)
        items = [copy.deepcopy(item) for item in batch["data"]["items"] if item["work_item_id"] in keep]
        for item in items:
            item["work_item_id"] = item["work_item_id"].replace("VERIFY-", "VERIFY-SYN-")
            for source in item["sources"]:
                if source["side"] == "OLD":
                    source["structured_md"] = ""
                    source["tables"] = []
        images = []
        for row in batch["images"]:
            lab = copy.deepcopy(row["label"])
            if lab.get("work_item_id") and lab["work_item_id"] not in keep:
                continue
            if lab.get("work_item_id"):
                lab["work_item_id"] = lab["work_item_id"].replace("VERIFY-", "VERIFY-SYN-")
            if lab.get("work_item_ids"):
                lab["work_item_ids"] = [w.replace("VERIFY-", "VERIFY-SYN-") for w in lab["work_item_ids"] if w in keep]
                if not lab["work_item_ids"]:
                    continue
            path = row["path"]
            if lab.get("side") == "OLD":
                target = blurred_dir / f"blur_{hashlib.sha256(Path(path).read_bytes()).hexdigest()[:16]}.png"
                if not target.exists():
                    with Image.open(path) as image:
                        image.convert("RGB").filter(ImageFilter.GaussianBlur(radius=14)).save(target, "PNG")
                path = str(target)
            images.append({"path": path, "label": lab})
        data = {"items": items}
        layers = [layer for layer in batch["data"].get("page_text_layers") or [] if layer.get("side") != "OLD"]
        for layer in layers:
            layer["work_item_ids"] = [w.replace("VERIFY-", "VERIFY-SYN-") for w in layer.get("work_item_ids") or [] if w in keep]
        if layers:
            data["page_text_layers"] = layers
        synthetic = {"work_item_ids": [item["work_item_id"] for item in items], "data": data, "images": images,
                     "legible": {**(batch.get("legible") or {}), "synthetic_unreadable_side": "OLD"}}
        saved = save("SYNTHETIC__UNREADABLE-B001", "synthetic", "UNREADABLE-B001", pair_id, synthetic,
                     {"synthetic": True, "built_from": f"{label}__{SYNTHETIC_FROM[1]}",
                      "what_is_changed": "изображения стороны OLD размыты (GaussianBlur 14), structured_md и таблицы блока OLD пусты"})
        shutil.rmtree(blurred_dir, ignore_errors=True)
        print(json.dumps({"task": saved["task_batch"], "items": saved["items"], "images": saved["images"]}, ensure_ascii=False))
    common.write_json(out / "SOURCE_CARDS.json", {"note": "карточки исходных прогонов до применения проверки (оценщику, не модели)",
                                                  "cards": source_cards})
    common.write_json(out / "STAGE3_VERDICTS.json", {"note": "вердикты gpt-6.1-sol в прогонах этапа 3 по тем же пунктам (модели не передаются)",
                                                     "items": stage3_verdicts})
    common.write_json(out / "VERIFIER_TASKSET.json", manifest)
    print(json.dumps({"batches": len(manifest["batches"]), "items": sum(b["items"] for b in manifest["batches"]),
                      "all_match_source_input": all((b.get("matches_input_sent_in_source_run") or {}).get("text")
                                                    and (b.get("matches_input_sent_in_source_run") or {}).get("images")
                                                    for b in manifest["batches"] if not b["synthetic"])}, ensure_ascii=False))


if __name__ == "__main__":
    main()
