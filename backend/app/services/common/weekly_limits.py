"""Weekly subscription readings for administrators. No inference or token estimates."""
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import subprocess
import threading
import time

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


def _codex(home, now):
    # Read only recent tails. Weekly quota may be the primary OR secondary window.
    root = home / '.codex' / 'sessions'
    day = datetime.fromtimestamp(now, timezone.utc)
    candidates = []
    for offset in range(-1, 8):
        folder = root / (day - timedelta(days=offset)).strftime('%Y/%m/%d')
        for path in folder.glob('*.jsonl'):
            try:
                candidates.append((path.stat().st_mtime, path))
            except OSError:
                continue
    latest = None
    for modified, path in sorted(candidates, reverse=True)[:16]:
        if latest and modified < latest['observed_at'] - 60:
            break
        try:
            with path.open('rb') as stream:
                stream.seek(max(0, path.stat().st_size - 512 * 1024))
                lines = stream.read(512 * 1024).splitlines()
        except OSError:
            continue
        for line in reversed(lines):
            if b'"rate_limits"' not in line:
                continue
            try:
                event = json.loads(line)
                payload = event['payload']
                limits = payload['rate_limits']
                if payload['type'] != 'token_count' or limits.get('limit_id') != 'codex':
                    continue
                observed = datetime.fromisoformat(event['timestamp'].replace('Z', '+00:00')).timestamp()
                for key in ('primary', 'secondary'):
                    window = limits.get(key) or {}
                    if window.get('window_minutes') != 10080:
                        continue
                    reading = _reading(100 - window['used_percent'], observed, window['resets_at'], now)
                    if reading and (not latest or observed > latest['observed_at']):
                        latest = reading
            except (KeyError, AttributeError, TypeError, ValueError, OverflowError, OSError):
                continue
            if latest and observed >= latest['observed_at']:
                break
    return latest


def _agy(home, now):
    result = subprocess.run([str(home / '.gemini/bin/agy'), 'usage', '--json'],
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            timeout=10, check=True, cwd=home)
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


def weekly_limits():
    """Share reads across tabs. Keep account files and CLI output off the wire."""
    with _lock:
        now = time.time()
        data = {}
        for name, read, ttl in [('claude', _claude, 60), ('codex', _codex, 60), ('antigravity', _agy, 600)]:
            expires, value = _cache.get(name, (0, None))
            if expires <= now:
                try:
                    value = read(Path.home(), now)
                except (OSError, ValueError, TypeError, AttributeError, KeyError, subprocess.SubprocessError):
                    value = None
                _cache[name] = now + (ttl if value else 60), value
            if name == 'antigravity':
                data.update(value or {})
            else:
                data[name] = value
        return {key: item if item and item['resets_at'] > now else None for key, item in data.items()}
