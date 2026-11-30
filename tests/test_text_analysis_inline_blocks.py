"""Текстовый этап получает результаты анализа блоков в самом запросе.

Шаблон отсылает модель к файлу, но текстовые этапы идут без файловых
инструментов, поэтому компактный вид блоков должен быть вложен в запрос.
"""
import json

from backend.app.pipeline.stages.prepare import prompt_builder


def _view():
    return {
        "stage": "01_blocks_for_text",
        "meta": {"total_blocks": 2},
        "blocks": [
            {"block_id": "blk_a", "page": 2, "sheet": "Лист 1",
             "findings": [{"id": "G-001", "finding": "Расхождение сечения кабеля"}]},
            {"block_id": "blk_b", "page": 5, "sheet": "Лист 4",
             "findings": [{"id": "G-002", "finding": "Нет марки выключателя"}]},
        ],
        "context_requests": [
            {"request_id": "D-1", "block_id": "blk_a", "page": 2, "claim": "Нужна спецификация"},
            {"request_id": "D-2", "block_id": "blk_b", "page": 5, "claim": "Нужен расчёт"},
        ],
        "context_request_backlog": [],
    }


def _write(tmp_path, view=None):
    path = tmp_path / "01_blocks_for_text.json"
    path.write_text(json.dumps(view or _view(), ensure_ascii=False), encoding="utf-8")
    return path


def test_view_is_inlined_with_findings_and_context_requests(tmp_path):
    section = prompt_builder._inline_blocks_for_text_section(_write(tmp_path))
    assert "compact view (INLINE)" in section
    assert "File tools are not available" in section
    for marker in ("G-001", "G-002", "D-1", "D-2", "Расхождение сечения кабеля"):
        assert marker in section


def test_missing_or_broken_file_keeps_previous_behaviour(tmp_path):
    assert prompt_builder._inline_blocks_for_text_section(tmp_path / "absent.json") == ""
    broken = tmp_path / "broken.json"
    broken.write_text("{not json", encoding="utf-8")
    assert prompt_builder._inline_blocks_for_text_section(broken) == ""
    as_list = tmp_path / "list.json"
    as_list.write_text("[]", encoding="utf-8")
    assert prompt_builder._inline_blocks_for_text_section(as_list) == ""


def test_oversized_view_drops_requests_then_trailing_blocks(tmp_path, monkeypatch):
    view = _view()
    view["blocks"] = [
        {"block_id": f"blk_{i}", "page": i, "findings": [{"id": f"G-{i:03d}", "finding": "х" * 200}]}
        for i in range(1, 21)
    ]
    path = _write(tmp_path, view)
    full = len(json.dumps(view, ensure_ascii=False, separators=(",", ":")))
    monkeypatch.setattr(prompt_builder, "_INLINE_BLOCKS_FOR_TEXT_MAX_CHARS", full // 2)
    section = prompt_builder._inline_blocks_for_text_section(path)
    assert "D-1" not in section
    assert "Deferred context requests are omitted" in section
    assert "G-001" in section and "G-020" not in section
    assert "of 20 blocks are included" in section
    payload = json.loads(section[section.index('{"stage"'):])
    assert 0 < len(payload["blocks"]) < 20


def test_text_stage_request_contains_the_view(tmp_path, monkeypatch):
    path = _write(tmp_path)
    monkeypatch.setattr(prompt_builder, "_load_and_clean_template",
                        lambda *a, **k: "READ via Read tool: `" + k["BLOCKS_ANALYSIS_PATH"] + "`")
    monkeypatch.setattr(prompt_builder, "_version_output_dir", lambda *_: tmp_path)
    monkeypatch.setattr(prompt_builder, "resolve_existing", lambda *_: path)
    monkeypatch.setattr(prompt_builder, "_resolve_text_analysis_source",
                        lambda *_: ("md", "## Page 2\n\nтекст", ""))
    monkeypatch.setattr(prompt_builder, "get_stage_model", lambda *_: "claude-sonnet-5-5")
    monkeypatch.setattr(prompt_builder, "_read_norms_reference", lambda *_: "")
    monkeypatch.setattr(prompt_builder, "_get_md_file_path", lambda *_: str(tmp_path / "absent.md"))

    monkeypatch.delenv("TEXT_ANALYSIS_INLINE_BLOCKS", raising=False)
    default = prompt_builder.build_text_analysis_messages({"section": "EOM"}, "doc")[0]["content"]
    assert str(path) in default and "INLINE" not in default and "G-001" not in default

    monkeypatch.setenv("TEXT_ANALYSIS_INLINE_BLOCKS", "1")
    system = prompt_builder.build_text_analysis_messages({"section": "EOM"}, "doc")[0]["content"]
    assert str(path) in system
    assert "compact view (INLINE)" in system and "G-001" in system and "G-002" in system

    chunked = prompt_builder.build_text_analysis_messages(
        {"section": "EOM"}, "doc", include_norms=False, md_override="## Page 5\n\nлист 4", skeleton="скелет",
    )[0]["content"]
    # При нарезке вид вкладывается в каждый проход целиком.
    assert "G-001" in chunked and "G-002" in chunked
