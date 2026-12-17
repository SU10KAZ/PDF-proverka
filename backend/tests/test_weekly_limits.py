import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from backend.app.services.common import weekly_limits as limits


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat()


@pytest.mark.parametrize('slot', ['primary', 'secondary'])
def test_codex_week_only(tmp_path, slot, monkeypatch):
    from backend.app.services.stage_comparison.ai import gateway
    now = 1800000000
    monkeypatch.setenv('CODEX_HOME', str(tmp_path / 'login'))
    monkeypatch.setattr(gateway, '_resolve_codex_binary', lambda: '/bin/codex')
    quota = dict(limitId='codex', primary=dict(windowDurationMins=300, usedPercent=10, resetsAt=now+10))
    quota[slot] = dict(windowDurationMins=10080, usedPercent=6, resetsAt=now+1200)
    result = dict(rateLimitsByLimitId={'codex': quota}, rateLimits={'limitId': 'other'})

    def rpc(cli, args, **kwargs):
        assert cli.provider_env()['CODEX_HOME'] == str(tmp_path / 'login')
        assert args == ['app-server']
        assert [m['method'] for m in kwargs['messages']] == [
            'initialize', 'initialized', 'account/rateLimits/read']
        return SimpleNamespace(result_of=lambda i: result if i == 2 else None)

    monkeypatch.setattr(limits._PortalCodex, 'run_jsonrpc_stdio', rpc)
    assert limits._codex(tmp_path, now) == dict(remaining=94, observed_at=now, resets_at=now+1200)
    assert limits._codex(tmp_path, now+1201) is None
    result.clear()
    assert limits._codex(tmp_path, now) is None


def test_login_invalidates_cached_quota_even_during_measurement(monkeypatch, tmp_path):
    monkeypatch.setenv('CODEX_HOME', str(tmp_path))
    monkeypatch.setattr(limits, '_cache', {})
    monkeypatch.setattr(limits, '_agy', lambda *_: {})
    monkeypatch.setattr(limits, '_claude', lambda *_: None)
    auth = tmp_path / 'auth.json'
    calls = iter([35, 94, 90, 80])

    def read(home, now):
        left = next(calls)
        if left == 90:
            auth.unlink()
        return limits._reading(left, now, now+100, now)

    monkeypatch.setattr(limits, '_codex', read)
    assert limits.weekly_limits()['codex']['remaining'] == 35
    assert limits.weekly_limits()['codex']['remaining'] == 35
    auth.write_text('new')
    assert limits.weekly_limits()['codex']['remaining'] == 94
    replacement = tmp_path / 'replacement'
    replacement.write_text('next')
    replacement.replace(auth)
    assert limits.weekly_limits()['codex'] is None
    assert limits.weekly_limits()['codex']['remaining'] == 80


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


def test_agy_token_change_invalidates_cache(monkeypatch, tmp_path):
    import os

    monkeypatch.setattr(limits, '_cache', {})
    monkeypatch.setattr(limits.Path, 'home', lambda: tmp_path)
    monkeypatch.setattr(limits, '_claude', lambda *_: None)
    monkeypatch.setattr(limits, '_codex', lambda *_: None)
    cli_dir = tmp_path / '.gemini' / 'antigravity-cli'
    cli_dir.mkdir(parents=True)
    token = cli_dir / 'antigravity-oauth-token'
    token.write_text('account-1')
    calls = iter([1, 100, 95])

    def read(home, now):
        left = next(calls)
        if left == 100:
            # Simulates agy refreshing its own OAuth token during measurement.
            token.write_text('account-2-refreshed')
            os.utime(token, ns=(2_000_000_000, 2_000_000_000))
        return {'gemini': limits._reading(left, now, now + 300, now)}

    monkeypatch.setattr(limits, '_agy', read)
    assert limits.weekly_limits()['gemini']['remaining'] == 1
    assert limits.weekly_limits()['gemini']['remaining'] == 1
    replacement = cli_dir / 'antigravity-oauth-token.tmp'
    replacement.write_text('account-2')
    replacement.replace(token)
    assert limits.weekly_limits()['gemini']['remaining'] == 100
    assert limits.weekly_limits()['gemini']['remaining'] == 100


def test_agy_uses_clean_env(monkeypatch, tmp_path):
    monkeypatch.setenv('ANTIGRAVITY_LS_ADDRESS', '127.0.0.1:4444')
    now = 1800000000

    def usage(command, **kwargs):
        assert 'ANTIGRAVITY_LS_ADDRESS' not in kwargs['env']
        assert kwargs['env']['HOME'] == str(tmp_path)
        return SimpleNamespace(stdout=json.dumps(dict(status='SUCCESS', response='')))

    monkeypatch.setattr(limits.subprocess, 'run', usage)
    assert limits._agy(tmp_path, now) == {}


def test_weekly_limits_refresh_bypasses_cache(monkeypatch, tmp_path):
    monkeypatch.setattr(limits, '_cache', {})
    monkeypatch.setattr(limits.Path, 'home', lambda: tmp_path)
    claude_calls = iter([87, 99])
    codex_calls = iter([5, 80])
    agy_calls = iter([1, 100])
    monkeypatch.setattr(limits, '_claude', lambda home, now: limits._reading(next(claude_calls), now, now + 300, now))
    monkeypatch.setattr(limits, '_codex', lambda home, now: limits._reading(next(codex_calls), now, now + 300, now))
    monkeypatch.setattr(limits, '_agy', lambda home, now: {'gemini': limits._reading(next(agy_calls), now, now + 300, now)})

    first = limits.weekly_limits()
    assert first['claude']['remaining'] == 87
    assert first['codex']['remaining'] == 5
    assert first['gemini']['remaining'] == 1

    cached = limits.weekly_limits()
    assert cached['gemini']['remaining'] == 1

    refreshed = limits.weekly_limits(refresh=True)
    assert refreshed['claude']['remaining'] == 99
    assert refreshed['codex']['remaining'] == 80
    assert refreshed['gemini']['remaining'] == 100


def test_weekly_limits_router_forwards_refresh(monkeypatch):
    from backend.app.api.routers import usage

    seen = []
    monkeypatch.setattr(limits, 'weekly_limits', lambda refresh=False: seen.append(refresh) or {'ok': refresh})
    assert usage.get_weekly_limits() == {'ok': False}
    assert usage.get_weekly_limits(refresh=True) == {'ok': True}
    assert seen == [False, True]
