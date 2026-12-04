"""«Изменить выбранные проекты» открыто инженерам-viewer с просмотром результатов аудита.

Решение 04.12.2026: инженерам — только смена раздела и перенос в другой
объект. Слияние как версии, скрытие и удаление остаются у администратора.
"""
import json

import pytest
from fastapi.testclient import TestClient

from backend.app.core import access_policy
from backend.app.services.accounts import db, store as accounts
import backend.app.services.common.user_service as users
from backend.app.services.common import project_move_service, project_service

PID = "13АВ-РД-ЭМ-К1"


@pytest.fixture
def portal(tmp_path, monkeypatch):
    for key, value in {
        "PORTAL_AUTH_ENABLED": "true", "PORTAL_AUTH_MODE": "accounts",
        "PORTAL_ACCOUNTS_DB": str(tmp_path / "accounts.sqlite3"),
        "PORTAL_PASSWORD_ROUNDS": "1000", "PORTAL_COOKIE_SECURE": "false",
        "PORTAL_SESSION_SECRET": "edit-projects-secret-" + "s" * 40,
    }.items():
        monkeypatch.setenv(key, value)
    db.reset_for_tests()
    staff = tmp_path / "users.json"
    staff.write_text(json.dumps({"users": [
        {"id": "eng", "login": "engineer", "name": "Инженер И.И.", "role": "expert"},
    ], "current_id": "eng"}, ensure_ascii=False))
    monkeypatch.setattr(users, "USERS_FILE", staff)
    accounts.create_account(login="owner", display_name="Владелец", role="admin", password="owner-password-1")
    accounts.create_account(login="engineer", display_name="engineer", role="viewer",
                            password="viewer-password-1", staff_id="eng",
                            sections={"audit_results": {"view": True}})
    accounts.create_account(login="outsider", display_name="outsider", role="viewer",
                            password="viewer-password-1", sections={"stage_comparison": {"view": True}})
    calls = []

    def set_section(project_id, section):
        calls.append(("section", project_id, section))
        return {"section": section}

    def move(project_id, object_id, section=None):
        calls.append(("object", project_id, object_id, section))
        return {"project_id": project_id, "object_id": object_id}

    monkeypatch.setattr(project_service, "set_project_section", set_section)
    monkeypatch.setattr(project_move_service, "move_project_to_object", move)
    from backend.app.main import app

    def client(login):
        c = TestClient(app, headers={"X-Requested-With": "AuditManager"})
        assert c.post("/api/auth/login", json={"username": login, "password": "viewer-password-1"}).status_code == 200
        return c

    yield client, calls
    db.reset_for_tests()


@pytest.mark.parametrize("suffix", ["section", "object"])
def test_policy_is_edit_projects_for_audit_results(suffix):
    policy = access_policy.policy_for("PUT", "/api/projects/{project_id:path}/" + suffix)
    assert (policy.kind, policy.section) == ("EDIT_PROJECTS", "audit_results")


def test_engineer_changes_section(portal):
    client, calls = portal
    response = client("engineer").put(f"/api/projects/{PID}/section", json={"section": "EOM"})
    assert response.status_code == 200, response.text
    assert calls == [("section", PID, "EOM")]


def test_engineer_moves_project_to_object(portal):
    client, calls = portal
    response = client("engineer").put(f"/api/projects/{PID}/object", json={"object_id": "obj-2"})
    assert response.status_code == 200, response.text
    assert calls == [("object", PID, "obj-2", None)]


def test_viewer_without_audit_results_is_refused(portal):
    client, calls = portal
    response = client("outsider").put(f"/api/projects/{PID}/section", json={"section": "EOM"})
    assert response.status_code == 403
    assert response.json()["detail"]["code"] == "forbidden_section"
    assert calls == []


@pytest.mark.parametrize("method,path", [
    ("POST", f"/api/projects/{PID}/hide"),
    ("DELETE", f"/api/projects/{PID}"),
    ("POST", "/api/projects/versions/from-project"),
])
def test_engineer_cannot_hide_delete_or_merge(portal, method, path):
    client, _ = portal
    response = client("engineer").request(method, path, json={})
    assert response.status_code == 403
    assert response.json()["detail"]["code"] == "admin_only"
