"""Manage Antigravity CLI (``agy``) OAuth account switching for administrators."""

import atexit
import os
from pathlib import Path
import re
import secrets
import subprocess
import threading
import time

_DEFAULT_PATH = '/home/coder/.local/bin:/usr/local/bin:/usr/bin:/bin'
_EMAIL_RE = re.compile(r'Signed in as\s+([^\s(]+)')
_AUTH_URL_RE = re.compile(r'(https://accounts\.google\.com/o/oauth2/auth\S+)')

_lock = threading.Lock()
_pending = None


def agy_binary(home: Path | None = None) -> Path:
    return (home or Path.home()) / '.gemini' / 'bin' / 'agy'


def clean_agy_env(home: Path | None = None) -> dict[str, str]:
    """Build a clean environment without desktop Antigravity session variables."""
    resolved = home or Path.home()
    env = {
        key: value
        for key, value in os.environ.items()
        if not (key.startswith('ANTIGRAVITY_') or key.startswith('AGY_'))
    }
    env['HOME'] = str(resolved)
    existing_path = env.get('PATH', '')
    parts = [part for part in existing_path.split(':') if part]
    for needed in _DEFAULT_PATH.split(':'):
        if needed not in parts:
            parts.append(needed)
    env['PATH'] = ':'.join(parts)
    return env


def parse_signed_in_email(text: str) -> str | None:
    match = _EMAIL_RE.search(text or '')
    return match.group(1) if match else None


def parse_auth_url(text: str) -> str | None:
    match = _AUTH_URL_RE.search(text or '')
    return match.group(1) if match else None


def _terminate_proc(proc) -> None:
    if proc is None:
        return
    for stream in (getattr(proc, 'stdin', None), getattr(proc, 'stdout', None)):
        if stream is not None:
            try:
                stream.close()
            except OSError:
                pass
    try:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
            proc.wait(timeout=2)
        except (OSError, subprocess.SubprocessError):
            pass
    except (OSError, subprocess.SubprocessError):
        pass


def _clear_pending_locked(expected_session_id: str | None = None) -> None:
    global _pending
    if not _pending:
        return
    if expected_session_id is not None and _pending.get('session_id') != expected_session_id:
        return
    timer = _pending.get('timer')
    if timer is not None:
        timer.cancel()
    proc = _pending.get('proc')
    _pending = None
    _terminate_proc(proc)


def _expire_session(session_id: str) -> None:
    with _lock:
        _clear_pending_locked(expected_session_id=session_id)


def _read_status_email(home: Path) -> str | None:
    try:
        result = subprocess.run(
            [str(agy_binary(home)), 'login', '--status'],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=10,
            env=clean_agy_env(home),
            cwd=home,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    return parse_signed_in_email(result.stdout)


def auth_status(home: Path | None = None) -> dict:
    """Return current CLI account email and any active OAuth switch session."""
    resolved = home or Path.home()
    now = time.time()
    with _lock:
        if _pending and _pending['expires_at'] <= now:
            _clear_pending_locked()
        if _pending:
            pending = True
            session_id = _pending['session_id']
            auth_url = _pending['auth_url']
            expires_at = _pending['expires_at']
        else:
            pending = False
            session_id = None
            auth_url = None
            expires_at = None
    email = _read_status_email(resolved)
    return {
        'signed_in': bool(email),
        'email': email,
        'pending': pending,
        'session_id': session_id,
        'auth_url': auth_url,
        'expires_at': expires_at,
    }


def start_login(home: Path | None = None, ttl_sec: int = 300) -> dict:
    """Start ``agy login --no-browser`` without logging out first and return its OAuth URL."""
    resolved = home or Path.home()
    with _lock:
        _clear_pending_locked()

    proc = subprocess.Popen(
        [str(agy_binary(resolved)), 'login', '--no-browser'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=clean_agy_env(resolved),
        cwd=resolved,
    )

    found = {'url': None}

    def _read_until_url():
        if proc.stdout is None:
            return
        for line in proc.stdout:
            url = parse_auth_url(line)
            if url:
                found['url'] = url
                break

    reader = threading.Thread(target=_read_until_url, daemon=True)
    reader.start()
    reader.join(timeout=10)

    auth_url = found['url']
    if not auth_url or proc.poll() is not None:
        _terminate_proc(proc)
        raise RuntimeError('Не удалось получить ссылку авторизации Antigravity.')

    session_id = secrets.token_hex(16)
    expires_at = int(time.time()) + ttl_sec
    timer = threading.Timer(ttl_sec, _expire_session, args=(session_id,))
    timer.daemon = True
    timer.start()

    with _lock:
        _clear_pending_locked()
        global _pending
        _pending = {
            'session_id': session_id,
            'proc': proc,
            'auth_url': auth_url,
            'expires_at': expires_at,
            'timer': timer,
        }

    return {
        'session_id': session_id,
        'auth_url': auth_url,
        'expires_at': expires_at,
    }


def complete_login(session_id: str, code: str, home: Path | None = None) -> dict:
    """Submit the pasted OAuth code/URL to the waiting ``agy login`` process."""
    global _pending
    cleaned = (code or '').strip()
    if not cleaned or '\r' in cleaned or '\n' in cleaned:
        raise ValueError('Введите корректный код авторизации или callback URL.')

    resolved = home or Path.home()
    now = time.time()
    with _lock:
        if not _pending or _pending['expires_at'] <= now:
            _clear_pending_locked()
            raise ValueError('Сессия входа не найдена или истекла. Нажмите «Сменить» ещё раз.')
        if _pending['session_id'] != session_id:
            raise ValueError('Сессия входа не найдена или истекла. Нажмите «Сменить» ещё раз.')
        entry = _pending
        _pending = None
        if entry.get('timer') is not None:
            entry['timer'].cancel()
        proc = entry['proc']

    out = ''
    try:
        if proc.stdin is None or proc.stdout is None:
            raise RuntimeError('Не удалось передать код процессу авторизации.')
        proc.stdin.write(cleaned + '\n')
        proc.stdin.flush()
        proc.stdin.close()
        out = proc.stdout.read()
        proc.wait(timeout=20)
    except subprocess.TimeoutExpired as exc:
        _terminate_proc(proc)
        raise RuntimeError('Истекло время ожидания ответа Google. Попробуйте ещё раз.') from exc
    except OSError as exc:
        _terminate_proc(proc)
        raise RuntimeError('Не удалось передать код авторизации Antigravity.') from exc
    finally:
        if proc.stdout is not None:
            try:
                proc.stdout.close()
            except OSError:
                pass

    if proc.returncode != 0:
        raise ValueError('Не удалось завершить вход. Проверьте код авторизации или начните заново.')

    email = parse_signed_in_email(out) or _read_status_email(resolved)
    from backend.app.services.common.weekly_limits import weekly_limits

    limits_data = weekly_limits(refresh=True)
    return {
        'status': 'ok',
        'signed_in': True,
        'email': email,
        'limits': limits_data,
    }


def cancel_login() -> dict:
    """Cancel any active OAuth switch session without disturbing current auth."""
    with _lock:
        _clear_pending_locked()
    return {'status': 'cancelled'}


atexit.register(cancel_login)
