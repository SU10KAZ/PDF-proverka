"""Synthetic runs only. No provider calls."""
import errno

import pytest

from backend.app.services.project_change_v3 import hm_builder as hm
from backend.tests.project_change_v3.test_generic_production_boundary_e2e import generic_env
from backend.tests.project_change_v3.test_versioned_run_storage import template


def test_published_run_shares_images_and_ui_only_with_its_own_source(generic_env):
    run = template(generic_env)
    work = run / 'project_change_v3'
    view = run / 'human_mapping'
    assert (view / 'ui_data.json').samefile(work / 'HUMAN_MAPPING_UI_DATA.json')
    images = list((work / 'source').glob('*/*/*.png'))
    assert images
    for image in images:
        assert image.samefile(view / 'assets' / image.relative_to(work / 'source'))


def test_repeat_and_copy_fallback_do_not_modify_an_existing_link(tmp_path, monkeypatch):
    source = tmp_path / 'one'
    source.write_bytes(b'old')
    target = tmp_path / 'view' / 'file'
    hm.publish_view_file(source, target)
    hm.publish_view_file(source, target)
    assert source.stat().st_nlink == 2
    other = tmp_path / 'two'
    other.write_bytes(b'new')

    def unavailable(*args):
        raise OSError(errno.EXDEV, 'cross-device link')

    monkeypatch.setattr(hm.os, 'link', unavailable)
    hm.publish_view_file(other, target)
    assert target.read_bytes() == b'new'
    assert not other.samefile(target)
    assert source.read_bytes() == b'old'
    assert list(target.parent.iterdir()) == [target]


def test_failed_publish_keeps_previous_view(tmp_path, monkeypatch):
    source, target = tmp_path / 'source', tmp_path / 'target'
    source.write_bytes(b'new')
    target.write_bytes(b'old')

    def fail(*args):
        raise PermissionError()

    monkeypatch.setattr(hm.os, 'replace', fail)
    with pytest.raises(PermissionError):
        hm.publish_view_file(source, target)
    assert target.read_bytes() == b'old'
    assert source.stat().st_nlink == 1
    assert len(list(tmp_path.iterdir())) == 2
