from __future__ import annotations

import io
from pathlib import Path

import fitz
import pytest

from backend.app.services.stage_comparison import scanner, stage_storage, stage_upload


def _pdf_bytes(label: str) -> bytes:
    document = fitz.open()
    page = document.new_page(width=200, height=120)
    page.insert_text((20, 40), label)
    payload = document.tobytes()
    document.close()
    return payload


@pytest.fixture
def comparison_dir(tmp_path, monkeypatch) -> Path:
    root = tmp_path / "projects_v2" / "objects" / "Object" / "comparison"
    obj = {"id": "object-1", "name": "Object", "projects_dir": str(tmp_path / "legacy")}
    monkeypatch.setattr(
        stage_upload,
        "resolve_object_dir",
        lambda object_id, create=False: (obj, root),
    )
    return root


def _folder_payload(label: str):
    pdf = _pdf_bytes(label)
    return [
        (io.BytesIO(pdf), f"bundle/{label}.pdf"),
        (io.BytesIO(b"# source markdown"), f"bundle/{label}.md"),
        (io.BytesIO(b"<p>source html</p>"), f"bundle/{label}.html"),
        (io.BytesIO(b'{"pages": []}'), f"bundle/{label}.json"),
        (io.BytesIO(b'{"blocks": []}'), f"bundle/{label}.blocks.json"),
    ]


def test_stage_1_and_stage_2_upload_preserve_sources(comparison_dir):
    first = stage_upload.replace_stage_from_folder(
        "object-1", "stage_1", _folder_payload("design"), "design-folder"
    )
    second = stage_upload.replace_stage_from_folder(
        "object-1", "stage_2", _folder_payload("working"), "working-folder"
    )

    assert first["status"] == second["status"] == "ok"
    assert second["ready_for_comparison"] is True
    for stage_name, stem in (("stage_1", "design"), ("stage_2", "working")):
        stage_dir = comparison_dir / stage_name
        assert stage_storage.is_versioned_stage(stage_dir)
        entries, warnings = scanner.scan_stage_folder(stage_dir)
        assert warnings == []
        assert len(entries) == 1
        assert entries[0].filename == f"{stem}.pdf"
        version_dir = entries[0].pdf_path.parents[1]
        input_names = {path.name for path in (version_dir / "01_input").iterdir()}
        assert {f"{stem}.pdf", f"{stem}.md", f"{stem}.html", f"{stem}.json", f"{stem}.blocks.json"} <= input_names
        assert (version_dir / "02_work" / "document.pdf").is_file()
        assert (version_dir / "02_work" / "document.md").is_file()
        assert entries[0].md_path == version_dir / "02_work" / "document.md"


def test_changed_pdf_creates_a_new_version(comparison_dir):
    stage_upload.replace_stage_from_folder(
        "object-1", "stage_1", _folder_payload("design"), "first"
    )
    changed = _folder_payload("design")
    changed[0] = (io.BytesIO(_pdf_bytes("design changed")), changed[0][1])
    stage_upload.replace_stage_from_folder("object-1", "stage_1", changed, "second")

    document_dir = comparison_dir / "stage_1" / "documents" / "design"
    assert (document_dir / "versions" / "v001" / "01_input" / "design.pdf").is_file()
    assert (document_dir / "versions" / "v002" / "01_input" / "design.pdf").is_file()
    assert (document_dir / "current_version.txt").read_text(encoding="utf-8") == "v002"
    assert list((comparison_dir / "_stage_upload_backups").glob("stage_1_*"))


def test_identical_reupload_reuses_version_but_changed_markdown_creates_new_one(comparison_dir):
    # Keep the exact PDF bytes; regenerating a PDF may change its internal ID.
    contents = [(stream.read(), name) for stream, name in _folder_payload('design')]
    def upload(items, label):
        return stage_upload.replace_stage_from_folder('object-1', 'stage_1',
            [(io.BytesIO(data), name) for data, name in items], label)
    upload(contents, 'first')
    document_dir = comparison_dir / 'stage_1' / 'documents' / 'design'
    original = {p.relative_to(document_dir): p.read_bytes() for p in (document_dir / 'versions').rglob('*') if p.is_file()}
    upload(contents, 'same')
    assert (document_dir / 'current_version.txt').read_text() == 'v001'
    assert not (document_dir / 'versions' / 'v002').exists()
    assert all((document_dir / p).read_bytes() == data for p, data in original.items())
    changed = [(b'# changed authoritative markdown' if name.endswith('.md') else data, name) for data, name in contents]
    upload(changed, 'changed-text')
    assert (document_dir / 'current_version.txt').read_text() == 'v002'
    assert (document_dir / 'versions/v002/02_work/document.md').read_text() == '# changed authoritative markdown'
    assert all((document_dir / p).read_bytes() == data for p, data in original.items())


def test_uploaded_snapshot_is_sealed_and_shared_with_assembly(comparison_dir):
    from backend.app.services.project_assemblies import service
    stage_upload.replace_stage_from_folder("object-1", "stage_1", _folder_payload("design"), "design")
    version = comparison_dir / "stage_1/documents/design/versions/v001"
    original = version / "01_input/design.pdf"
    work = version / "02_work/document.pdf"
    assert original.samefile(work) and not original.stat().st_mode & 0o222
    blob = service._blob(comparison_dir / "assemblies", work, service._sha(work))
    assert original.samefile(blob)
    work.unlink()
    work.write_bytes(b"replacement")
    assert original.read_bytes() == blob.read_bytes() != work.read_bytes()


def test_import_falls_back_to_copy_on_link_error(tmp_path, monkeypatch):
    original = tmp_path / "01_input/document.pdf"
    original.parent.mkdir()
    original.write_bytes(b"data")

    def denied(*args):
        raise PermissionError()

    monkeypatch.setattr(stage_storage.os, "link", denied)
    stage_storage._canonical_work_files(tmp_path, [original], original)
    work = tmp_path / "02_work/document.pdf"
    assert work.read_bytes() == original.read_bytes() and not work.samefile(original)
    from backend.app.services.project_assemblies import service
    blob = service._blob(tmp_path / "assemblies", work, service._sha(work))
    assert blob.read_bytes() == b"data" and not blob.samefile(work)
