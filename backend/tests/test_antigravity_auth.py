import io
from types import SimpleNamespace

from fastapi import HTTPException
import pytest

from backend.app.services.common import antigravity_auth as auth
from backend.app.services.common import weekly_limits as limits


def test_clean_agy_env_strips_desktop_vars(monkeypatch, tmp_path):
    monkeypatch.setenv('ANTIGRAVITY_LS_ADDRESS', '127.0.0.1:9999')
    monkeypatch.setenv('ANTIGRAVITY_CSRF_TOKEN', 'secret')
    monkeypatch.setenv('AGY_ENABLE_HUB', '1')
    monkeypatch.setenv('CUSTOM_VAR', 'keep-me')

    env = auth.clean_agy_env(tmp_path)
    assert 'ANTIGRAVITY_LS_ADDRESS' not in env
    assert 'ANTIGRAVITY_CSRF_TOKEN' not in env
    assert 'AGY_ENABLE_HUB' not in env
    assert env['CUSTOM_VAR'] == 'keep-me'
    assert env['HOME'] == str(tmp_path)
    assert '/usr/bin' in env['PATH']


def test_auth_status_parses_email_and_signed_out(monkeypatch, tmp_path):
    auth.cancel_login()

    def signed_in_run(cmd, **kwargs):
        assert cmd[1:] == ['login', '--status']
        assert 'ANTIGRAVITY_LS_ADDRESS' not in kwargs['env']
        return SimpleNamespace(returncode=0, stdout='Signed in as z7488030@gmail.com (Google OAuth).\n')

    monkeypatch.setenv('ANTIGRAVITY_LS_ADDRESS', '127.0.0.1:1234')
    monkeypatch.setattr(auth.subprocess, 'run', signed_in_run)
    status = auth.auth_status(tmp_path)
    assert status == {
        'signed_in': True,
        'email': 'z7488030@gmail.com',
        'pending': False,
        'session_id': None,
        'auth_url': None,
        'expires_at': None,
    }

    monkeypatch.setattr(
        auth.subprocess,
        'run',
        lambda *a, **kw: SimpleNamespace(returncode=1, stdout="Error: not signed in; run 'agy login'"),
    )
    signed_out = auth.auth_status(tmp_path)
    assert signed_out['signed_in'] is False
    assert signed_out['email'] is None


class _FakeLoginProc:
    def __init__(self, initial_lines, final_output='Signed in as new@gmail.com (Google AI Ultra).\n', returncode=0):
        self.stdout = io.StringIO(initial_lines)
        self.stdin = io.StringIO()
        self._final_output = final_output
        self._final_returncode = returncode
        self.returncode = None
        self.terminated = False
        self.written = ''

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        if self.returncode is None:
            self.returncode = self._final_returncode
        return self.returncode

    def terminate(self):
        self.terminated = True
        if self.returncode is None:
            self.returncode = -15

    def kill(self):
        self.terminated = True
        self.returncode = -9


class _SwappingStdin(io.StringIO):
    def __init__(self, proc):
        super().__init__()
        self._proc = proc

    def close(self):
        self._proc.written = self.getvalue()
        self._proc.stdout = io.StringIO(self._proc._final_output)
        super().close()


def test_start_and_complete_login_flow(monkeypatch, tmp_path):
    auth.cancel_login()
    url = 'https://accounts.google.com/o/oauth2/auth?client_id=abc&state=xyz'
    fake_proc = _FakeLoginProc(f'Open this URL:\n  {url}\nPaste code:\n')
    fake_proc.stdin = _SwappingStdin(fake_proc)

    monkeypatch.setattr(auth.subprocess, 'Popen', lambda *a, **kw: fake_proc)
    refreshed = []
    monkeypatch.setattr(
        limits,
        'weekly_limits',
        lambda refresh=False: refreshed.append(refresh) or {'gemini': {'remaining': 100}},
    )

    started = auth.start_login(tmp_path)
    assert started['auth_url'] == url
    assert len(started['session_id']) == 32

    monkeypatch.setattr(auth.subprocess, 'run', lambda *a, **kw: SimpleNamespace(returncode=1, stdout=''))
    during = auth.auth_status(tmp_path)
    assert during['pending'] is True
    assert during['auth_url'] == url
    assert during['session_id'] == started['session_id']

    done = auth.complete_login(started['session_id'], '  4/0A-auth-code  ', tmp_path)
    assert fake_proc.written == '4/0A-auth-code\n'
    assert refreshed == [True]
    assert done == {
        'status': 'ok',
        'signed_in': True,
        'email': 'new@gmail.com',
        'limits': {'gemini': {'remaining': 100}},
    }

    after = auth.auth_status(tmp_path)
    assert after['pending'] is False
    assert after['session_id'] is None


def test_complete_login_rejects_bad_code_and_wrong_session(monkeypatch, tmp_path):
    auth.cancel_login()
    url = 'https://accounts.google.com/o/oauth2/auth?state=1'
    fake_proc = _FakeLoginProc(f'{url}\n', final_output='Error: invalid code', returncode=1)
    fake_proc.stdin = _SwappingStdin(fake_proc)
    monkeypatch.setattr(auth.subprocess, 'Popen', lambda *a, **kw: fake_proc)

    started = auth.start_login(tmp_path)
    with pytest.raises(ValueError):
        auth.complete_login(started['session_id'], '   ', tmp_path)
    with pytest.raises(ValueError):
        auth.complete_login(started['session_id'], 'abc\ndef', tmp_path)
    with pytest.raises(ValueError):
        auth.complete_login('wrong-session-id', 'valid-code', tmp_path)

    with pytest.raises(ValueError):
        auth.complete_login(started['session_id'], 'bad-code', tmp_path)
    auth.cancel_login()


def test_cancel_login_terminates_process(monkeypatch, tmp_path):
    auth.cancel_login()
    url = 'https://accounts.google.com/o/oauth2/auth?state=cancel'
    fake_proc = _FakeLoginProc(f'{url}\n')
    monkeypatch.setattr(auth.subprocess, 'Popen', lambda *a, **kw: fake_proc)

    auth.start_login(tmp_path)
    assert auth.cancel_login() == {'status': 'cancelled'}
    assert fake_proc.terminated is True


def test_usage_router_antigravity_auth_endpoints(monkeypatch):
    from backend.app.api.routers import usage

    monkeypatch.setattr(auth, 'auth_status', lambda: {'signed_in': True, 'email': 'a@b.c', 'pending': False})
    monkeypatch.setattr(auth, 'start_login', lambda: {'session_id': 's1', 'auth_url': 'https://accounts.google.com/o/oauth2/auth?x=1'})
    monkeypatch.setattr(auth, 'complete_login', lambda sid, code: {'status': 'ok', 'email': 'new@b.c', 'limits': {}})
    monkeypatch.setattr(auth, 'cancel_login', lambda: {'status': 'cancelled'})

    assert usage.get_antigravity_auth_status()['email'] == 'a@b.c'
    assert usage.start_antigravity_auth()['session_id'] == 's1'
    assert usage.complete_antigravity_auth({'session_id': 's1', 'code': 'xyz'})['email'] == 'new@b.c'
    assert usage.cancel_antigravity_auth() == {'status': 'cancelled'}

    def bad_code(sid, code):
        raise ValueError('bad code')

    monkeypatch.setattr(auth, 'complete_login', bad_code)
    with pytest.raises(HTTPException) as exc:
        usage.complete_antigravity_auth({'session_id': 's1', 'code': 'bad'})
    assert exc.value.status_code == 400
