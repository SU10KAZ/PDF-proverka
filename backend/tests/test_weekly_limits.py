import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from backend.app.services.common import weekly_limits as limits


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat()


@pytest.mark.parametrize('slot', ['primary', 'secondary'])
def test_codex_week_only(tmp_path, slot):
    now = 1800000000
    folder = tmp_path / '.codex/sessions' / iso(now)[:10].replace('-', '/')
    folder.mkdir(parents=True)
    quota = dict(limit_id='codex', primary=dict(window_minutes=300, used_percent=10, resets_at=now+10))
    quota[slot] = dict(window_minutes=10080, used_percent=34, resets_at=now+1200)
    event = dict(timestamp=iso(now-3), payload=dict(type='token_count', rate_limits=quota))
    (folder / 'log.jsonl').write_text(json.dumps(event) + '\n{"rate_limits":')
    assert limits._codex(tmp_path, now) == dict(remaining=66, observed_at=now-3, resets_at=now+1200)
    assert limits._codex(tmp_path, now+1201) is None


def test_claude_exhausted_is_not_missing(tmp_path):
    now = 1800000000
    assert limits._claude(tmp_path, now) is None
    data = dict(fetchedAtMs=now*1000, utilization=dict(seven_day=dict(utilization=100, resets_at=iso(now+120))))
    (tmp_path / '.claude.json').write_text(json.dumps(dict(cachedUsageUtilization=data)))
    assert limits._claude(tmp_path, now)['remaining'] == 0


def test_agy_separate_weekly_pools(monkeypatch, tmp_path):
    now = 1800000000
    def usage(command, **kwargs):
        assert command[1:] == ['usage', '--json']
        rows = [f'Gemini Models\tWeekly Limit Remaining\t5%\t{iso(now+10)}',
                f'Gemini Models\tFive Hour Limit Remaining\t100%\t{iso(now+10)}',
                f'Claude and GPT models\tWeekly Limit Remaining\t50%\t{iso(now+20)}']
        return SimpleNamespace(stdout=json.dumps(dict(status='SUCCESS', response='\n'.join(rows))))
    monkeypatch.setattr(limits.subprocess, 'run', usage)
    data = limits._agy(tmp_path, now)
    assert data['gemini']['remaining'] == 5
    assert data['claude_gpt']['remaining'] == 50


def test_one_unavailable_provider_does_not_break_others(monkeypatch):
    monkeypatch.setattr(limits, '_cache', {})
    monkeypatch.setattr(limits, '_agy', lambda *_: {})
    monkeypatch.setattr(limits, '_claude', lambda *_: None)
    def offline(*_):
        raise OSError()
    monkeypatch.setattr(limits, '_codex', offline)
    assert limits.weekly_limits() == {'claude': None, 'codex': None}
