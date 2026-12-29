"""REST and MCP must not report a transition config as saved when it is not."""

import json

import pytest

from backend import app_state, durable_json, mcp_server
from backend.pipeline_state import PipelineStateManager

URL = "/api/stacks/pipeline/app/transition/test_to_deploy"


@pytest.fixture
def manager(monkeypatch, tmp_path):
    manager = PipelineStateManager(str(tmp_path))
    manager.set_transition_config("app", "test_to_deploy", {"mode": "auto"})
    monkeypatch.setattr(app_state, "pipeline_state", manager)
    return manager


@pytest.fixture
def full_disk(manager, monkeypatch):
    def _full(*args, **kwargs):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(durable_json.os, "fsync", _full)


def _saved_mode(tmp_path):
    reloaded = PipelineStateManager(str(tmp_path))
    return reloaded.get_transition_config("app", "test_to_deploy")["mode"]


def test_rest_saves(client, auth_headers, manager, tmp_path):
    response = client.put(URL, headers=auth_headers, json={"mode": "manual"})
    assert response.status_code == 200
    assert response.json()["saved"] is True
    assert _saved_mode(tmp_path) == "manual"


def test_rest_reports_a_failed_save(client, auth_headers, manager, full_disk, tmp_path):
    response = client.put(URL, headers=auth_headers, json={"mode": "manual"})
    assert response.status_code == 500
    assert "not saved" in response.json()["error"]
    assert "saved" not in response.json()
    assert manager.get_transition_config("app", "test_to_deploy")["mode"] == "auto"
    assert _saved_mode(tmp_path) == "auto"


async def test_mcp_saves(manager, tmp_path):
    result = json.loads(await mcp_server.set_transition_config("app", "test_to_deploy", "manual"))
    assert result["saved"] is True
    assert _saved_mode(tmp_path) == "manual"


async def test_mcp_reports_a_failed_save(manager, full_disk, tmp_path):
    result = json.loads(await mcp_server.set_transition_config("app", "test_to_deploy", "manual"))
    assert "not saved" in result["error"]
    assert "saved" not in result
    assert _saved_mode(tmp_path) == "auto"
