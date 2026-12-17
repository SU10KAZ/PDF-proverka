"""Weekly subscription readings for administrators. No inference or token estimates."""
from datetime import datetime
import json
import os
import tempfile
from pathlib import Path
import subprocess
import threading
import time

from audit_worker.providers.codex_adapter import CodexProviderAdapter
from audit_worker.providers.paths import ProviderHome
from audit_worker.providers.claude_local_usage import read_local_usage


def _reading(left, observed, reset, now):
    if not all(type(x) in (float, int) for x in (left, observed, reset)):
        return None
    if not (0 <= left <= 100 and 0 < observed <= now + 60 and now < reset <= now + 604860):
        return None
    return dict(remaining=round(left, 1), observed_at=int(observed), resets_at=int(reset))


def _claude(home, now):
    cache = read_local_usage(home_dir=home, now=now)
    week = cache.window('seven_day')
    return _reading(week.remaining_pct, cache.fetched_at, week.reset_at, now) if week else None


def _codex_home(home):
    return Path(os.environ.get('CODEX_HOME') or home / '.codex')


def _auth_stamp(home):
    # Invalidate on login/logout without reading credentials or caching account IDs.
    root = _codex_home(home)
    try:
        stat = (root / 'auth.json').stat()
        return root, stat.st_ino, stat.st_ctime_ns
    except OSError:
        return root, None


def _agy_auth_stamp(home):
    # Invalidate on login/logout without reading credentials or caching account IDs.
    tokens = (
        home / '.gemini' / 'antigravity-cli' / 'antigravity-oauth-token',
        home / '.gemini' / 'jetski-standalone-oauth-token-unified',
    )
    stamps = []
    for token in tokens:
        try:
            stat = token.stat()
            stamps.append((token, stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns))
        except OSError:
            stamps.append((token, None))
    return tuple(stamps)


class _PortalCodex(CodexProviderAdapter):
    def provider_env(self):
        return {**super().provider_env(), 'CODEX_HOME': str(_codex_home(self.home.home))}


def _codex(home, now):
    # Start a fresh CLI with the queue's login. Persisted sessions can belong
    # to other subscriptions, including sessions still writing new events.
    from backend.app.services.stage_comparison.ai.gateway import GatewayError, _resolve_codex_binary
    try:
        binary = _resolve_codex_binary()
    except GatewayError:
        return None
    with tempfile.TemporaryDirectory() as tmp:
        provider = ProviderHome('codex', Path(tmp), 'ambient_user', home)
        cli = _PortalCodex(provider, executable=Path(binary), timeout_sec=4)
        rpc = cli.run_jsonrpc_stdio(
            ['app-server'], timeout_sec=4, await_ids=[2],
            messages=[
                {'method': 'initialize', 'id': 1, 'params': {
                    'clientInfo': {'name': 'auditmanager', 'version': '1'}}},
                {'method': 'initialized'},
                {'method': 'account/rateLimits/read', 'id': 2},
            ],
        )
    result = rpc.result_of(2) or {}
    buckets = result.get('rateLimitsByLimitId')
    limits = buckets.get('codex') if buckets else result.get('rateLimits')
    if not limits or limits.get('limitId', 'codex') != 'codex':
        return None
    for key in ('primary', 'secondary'):
        window = limits.get(key) or {}
        used = window.get('usedPercent')
        if window.get('windowDurationMins') == 10080 and type(used) in (int, float):
            return _reading(100 - used, now, window.get('resetsAt'), now)
    return None


def _agy(home, now):
    from backend.app.services.common.antigravity_auth import clean_agy_env

    result = subprocess.run([str(home / '.gemini/bin/agy'), 'usage', '--json'],
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            timeout=10, check=True, cwd=home, env=clean_agy_env(home))
    report = json.loads(result.stdout)
    values = {}
    if report.get('status') != 'SUCCESS':
        return values
    for row in report['response'].splitlines():
        fields = row.split('\t')
        if len(fields) != 4 or fields[1] != 'Weekly Limit Remaining':
            continue
        key = {'Gemini Models': 'gemini', 'Claude and GPT models': 'claude_gpt'}.get(fields[0])
        if key and fields[2].endswith('%'):
            try:
                reset = datetime.fromisoformat(fields[3].replace('Z', '+00:00')).timestamp()
                values[key] = _reading(float(fields[2][:-1]), now, reset, now)
            except (ValueError, OverflowError, OSError):
                continue
    return values


_lock = threading.Lock()
_cache = {}


def weekly_limits(refresh: bool = False):
    """Share reads across tabs. Keep account files and CLI output off the wire."""
    with _lock:
        now = time.time()
        data = {}
        for name, read, ttl in [('claude', _claude, 60), ('codex', _codex, 60), ('antigravity', _agy, 600)]:
            home = Path.home()
            stamp = (_auth_stamp(home) if name == 'codex'
                     else _agy_auth_stamp(home) if name == 'antigravity' else None)
            expires, value, cached_stamp = _cache.get(name, (0, None, None))
            if refresh or expires <= now or stamp != cached_stamp:
                try:
                    value = read(home, now)
                except (OSError, ValueError, TypeError, AttributeError, KeyError, subprocess.SubprocessError):
                    value = None
                if name == 'codex' and stamp != _auth_stamp(home):
                    value = None
                if name == 'antigravity':
                    stamp = _agy_auth_stamp(home)
                _cache[name] = now + (ttl if value else 60), value, stamp
            if name == 'antigravity':
                data.update(value or {})
            else:
                data[name] = value
        return {key: item if item and item['resets_at'] > now else None for key, item in data.items()}
