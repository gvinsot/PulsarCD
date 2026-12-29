"""Admin chat command flow with a fake LLM, Docker inventory and a polling agent."""

import asyncio
import json
import time
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from backend import app_state
from backend.actions_queue import ActionsQueue, ActionStatus
from backend.auth import create_token
from backend.chat_commands import ChatRun, TOOL, OUTPUT_BYTES, resolve_container, run_on_agent
from backend.config import HostConfig
from backend.config_file import PulsarConfig
from backend.llm_agent import LLMAgent, _UNTRUSTED_BEGIN


def _agent(tmp_path, enabled=True):
    config = PulsarConfig(mcp_servers=[])
    config.error_handling.allow_chat_node_commands = enabled
    config.error_handling.allowed_tools = [TOOL]
    agent = LLMAgent(config, data_dir=str(tmp_path))
    return agent


def _reply(message):
    response = MagicMock(status=200)
    response.__aenter__.return_value = response
    response.json = AsyncMock(return_value={"choices": [{"message": message}]})
    return response


def _session():
    session = MagicMock()
    session.post.side_effect = [
        _reply({"tool_calls": [{"id": "c1", "function": {
            "name": TOOL, "arguments": json.dumps({"node": "worker", "command": "uptime"}),
        }}]}),
        _reply({"content": "Finished"}),
    ]
    return session


def _poll(client, url, headers, status):
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        reply = client.get(url, headers=headers)
        assert reply.status_code == 200
        data = reply.json()
        if data["status"] == status:
            return data
        time.sleep(0.01)
    raise AssertionError(data)


def _container(cid="123456789abc", image="registry:5000/pulsarcd-agent:latest@sha256:abc"):
    return SimpleNamespace(id=cid, name="stack_agent.1", host="worker", image=image, status="running")


def test_chat_command_round_trip(client, auth_headers, tmp_path, monkeypatch):
    agent = _agent(tmp_path)
    session = _session()
    agent._get_session = AsyncMock(return_value=session)
    manager = HostConfig(name="manager", mode="docker", swarm_manager=True)
    docker = MagicMock()
    docker.get_all_swarm_containers = AsyncMock(return_value={"worker": [_container()]})
    monkeypatch.setattr(app_state, "llm_agent", agent)
    monkeypatch.setattr(app_state, "actions_queue", ActionsQueue())
    monkeypatch.setattr(app_state.settings, "hosts", [manager])
    monkeypatch.setattr(app_state.collector, "clients", {"manager": docker})
    monkeypatch.setattr(app_state.settings.auth, "agent_keys", {"worker": "worker-key", "other": "other-key"})
    worker = {"Authorization": "Bearer worker-key"}
    other_worker = {"Authorization": "Bearer other-key"}
    poll = "/api/agent/actions?agent_id=worker"
    assert client.get(poll, headers=worker).json()["actions"] == []
    url = "/api/admin/llm-test"
    body = {"message": "Run uptime on worker", "background": True}
    secret = app_state.settings.auth.jwt_secret
    viewer = {"Authorization": "Bearer " + create_token("testuser", secret, 1, role="viewer")}
    for method, path in [("POST", url), ("GET", url + "/id"), ("POST", url + "/id/decision")]:
        assert client.request(method, path).status_code == 401
        assert client.request(method, path, headers=viewer).status_code == 403

    start = client.post(url, headers=auth_headers, json=body).json()
    url += "/" + start["id"]
    pending = _poll(client, url, auth_headers, "approval")
    assert pending["proposal"] == {"node": "worker", "command": "uptime",
                                    "destination": "container stack_agent.1 [123456789abc]"}
    tool = session.post.call_args.kwargs["json"]["tools"][0]["function"]
    prompt = session.post.call_args.kwargs["json"]["messages"][0]["content"]
    assert "Infrastructure-mutating tools" not in prompt
    assert "run_node_command" in prompt
    assert not agent._error_handling.allow_dangerous_tools
    assert tool["name"] == TOOL
    assert tool["parameters"]["properties"]["node"]["enum"] == ["worker"]
    assert not agent._tools_cache
    other = {"Authorization": "Bearer " + create_token(
        "boss@example.com", secret, 1, role="admin", auth_source="google")}
    assert client.get(url, headers=other).status_code == 404
    decision = url + "/decision"
    assert client.post(decision, headers=other, json={"approved": True}).status_code == 404
    for invalid in [{"approved": "false"}, {"approved": True, "command": "other"}]:
        assert client.post(decision, headers=auth_headers, json=invalid).status_code == 400
    assert client.get(poll, headers=worker).json()["actions"] == []
    assert client.post(decision, headers=auth_headers, json={"approved": True}).status_code == 200
    assert client.post(decision, headers=auth_headers, json={"approved": True}).status_code == 409
    assert client.get(poll, headers=other_worker).status_code == 401
    assert client.get("/api/agent/actions?agent_id=other", headers=other_worker).json()["actions"] == []
    action, = client.get(poll, headers=worker).json()["actions"]
    assert action["type"] == "exec" and action["agent_id"] == "worker"
    assert action["payload"]["container_id"] == "123456789abc"
    argv = action["payload"]["command"]
    assert argv[:2] == ["/bin/sh", "-c"] and argv[-2] == "uptime"
    assert client.get(poll, headers=worker).json()["actions"] == []
    result = {"agent_id": "other", "action_id": action["id"], "success": True,
              "output": "some output\n" + argv[-1] + "7"}
    assert client.post("/api/agent/result", headers=other_worker, json=result).status_code == 404
    assert client.get(url, headers=auth_headers).json()["status"] == "running"
    result["agent_id"] = "worker"
    assert client.post("/api/agent/result", headers=worker, json=result).status_code == 200
    done = _poll(client, url, auth_headers, "completed")
    assert done["command_result"]["exit_code"] == 7
    assert done["command_result"]["output"] == "some output"
    assert done["response"] == "Finished"
    final = session.post.call_args.kwargs["json"]
    assert "tools" not in final
    tool_message = next(m for m in final["messages"] if m.get("role") == "tool")
    assert _UNTRUSTED_BEGIN in tool_message["content"]
    assert "some output" in tool_message["content"]
    assert "some output" not in str(agent.get_history())
    docker.exec_command.assert_not_called()


async def test_no_command_for_unattended_or_disabled_chat(tmp_path):
    for enabled in (True, False):
        agent = _agent(tmp_path, enabled)
        session = _session()
        agent._get_session = AsyncMock(return_value=session)
        agent._call_tool = AsyncMock()
        chat = None if enabled else ChatRun("admin", {"worker"})
        await agent._run_agent("system", "start", chat=chat)
        assert "tools" not in session.post.call_args_list[0].kwargs["json"]
        agent._call_tool.assert_not_awaited()


async def test_declined_expired_or_revoked_approval_never_queues(tmp_path):
    args = {"node": "worker", "command": "uptime"}
    with patch("backend.chat_commands.resolve_container", return_value=_container()), \
            patch("backend.chat_commands.run_on_agent") as run:
        for case in ("decline", "expire", "revoke", "disable"):
            agent = _agent(tmp_path)
            chat = ChatRun("admin", {"worker"})
            if case == "expire":
                with patch("backend.chat_commands.APPROVAL_SECONDS", 0):
                    await chat.invoke(args, agent)
            else:
                pending = asyncio.create_task(chat.invoke(args, agent))
                for _ in range(10):
                    await asyncio.sleep(0)
                    if chat.decision is not None:
                        break
                if case == "revoke":
                    agent._error_handling.allowed_tools = ["list_computers"]
                if case == "disable":
                    agent._error_handling.allow_chat_node_commands = False
                assert chat.decide(case != "decline")
                await pending
            assert not chat.decide(True)
            assert "error" in chat.result
        run.assert_not_awaited()


async def test_only_online_nodes_and_printable_commands(tmp_path):
    chat = ChatRun("admin", {"worker"})
    agent = _agent(tmp_path)
    with patch("backend.chat_commands.resolve_container") as resolve:
        for node, cmd in [("unknown", "ls"), ("worker", "ls\nid"), ("worker", "x" * 513),
                          ("worker", "TOKEN=example"), ("worker", "")]:
            await chat.invoke({"node": node, "command": cmd}, agent)
            assert chat.decision is None
        resolve.assert_not_awaited()
    with patch.object(app_state, "actions_queue", ActionsQueue()):
        assert "offline" in (await run_on_agent("worker", "abc", "uptime"))["error"]


async def test_container_selection_is_exact_and_node_scoped():
    manager = HostConfig(name="manager", mode="docker", swarm_manager=True)
    docker = MagicMock()
    agent, app = _container(), _container("app", "registry/app:latest")
    inventory = {"worker": [agent, app], "other": []}
    docker.get_all_swarm_containers = AsyncMock(return_value=inventory)
    with patch.object(app_state, "settings", SimpleNamespace(hosts=[manager])), \
            patch.object(app_state, "collector", SimpleNamespace(clients={"manager": docker})):
        assert await resolve_container("worker", None) is agent
        assert await resolve_container("worker", "app") is app
        assert await resolve_container("other", "app") is None
        assert await resolve_container("worker", "missing") is None
        inventory["worker"].append(_container("duplicate"))
        assert await resolve_container("worker", None) is None


async def test_slow_command_is_delivered_once_without_persistence(tmp_path):
    queue = ActionsQueue()
    store = tmp_path / "queue.json"
    queue.enable_persistence(str(store))
    with patch.object(app_state, "actions_queue", queue):
        await queue.get_pending_actions("worker")
        pending = asyncio.create_task(run_on_agent("worker", "abc", "diagnostic"))
        await asyncio.sleep(0)
        assert "diagnostic" not in store.read_text()
        action, = await queue.get_pending_actions("worker")
        action.started_at -= timedelta(seconds=90)
        assert not await queue.get_pending_actions("worker")
        assert action.status == ActionStatus.IN_PROGRESS
        assert "diagnostic" not in store.read_text()
        marker = action.payload["command"][-1]
        await queue.complete_action(action.id, True, "TOKEN=hidden\n" + "a" * OUTPUT_BYTES +
                                    "\n" + marker + "0", agent_id="worker")
        result = await pending
        assert result["truncated"] and "hidden" not in result["output"]
        assert "[REDACTED]" in result["output"]
        assert result["exit_code"] == 0
        assert await queue.get_action(action.id) is None


async def test_timeout_removes_pending_command():
    queue = ActionsQueue()
    with patch.object(app_state, "actions_queue", queue), patch("backend.chat_commands.COMMAND_SECONDS", 0):
        await queue.get_pending_actions("worker")
        assert "timeout" in (await run_on_agent("worker", "abc", "uptime"))["error"]
        assert not await queue.get_pending_actions("worker")


def test_chat_setting_is_live_and_does_not_authorize_mcp(client, auth_headers, tmp_path, monkeypatch):
    agent = LLMAgent(PulsarConfig(mcp_servers=[]), data_dir=str(tmp_path))
    monkeypatch.setattr(app_state, "llm_agent", agent)
    monkeypatch.setattr(app_state.settings, "data_dir", str(tmp_path))
    monkeypatch.setattr(app_state.settings, "pulsar_config", PulsarConfig(mcp_servers=[]))
    assert agent.chat_command_denial()
    config = client.get("/api/admin/config", headers=auth_headers).json()
    config["error_handling"]["allow_chat_node_commands"] = True
    assert client.put("/api/admin/config", json=config, headers=auth_headers).status_code == 200
    assert agent.chat_command_denial() is None
    for name in (TOOL, "deploy_stack", "container_action", "run_command"):
        assert agent._tool_denial_reason(name)
    config["error_handling"]["allowed_tools"] = ["list_containers"]
    assert client.put("/api/admin/config", json=config, headers=auth_headers).status_code == 200
    assert "allowed_tools" in agent.chat_command_denial()


def test_existing_installations_retain_access_unless_explicitly_disabled(tmp_path):
    agent = LLMAgent(PulsarConfig(mcp_servers=[]), data_dir=str(tmp_path))
    agent._error_handling.allow_dangerous_tools = True
    assert agent.chat_command_denial() is None
    agent._error_handling.allow_chat_node_commands = False
    assert agent.chat_command_denial()


async def test_chat_explains_unavailable_commands(tmp_path):
    for enabled, nodes, expected in [(False, {"worker"}, "Instructions"), (True, set(), "online")]:
        agent = _agent(tmp_path, enabled)
        session = MagicMock()
        session.post.return_value = _reply({"content": "Answer"})
        agent._get_session = AsyncMock(return_value=session)
        chat = ChatRun("admin", nodes)
        await agent._run_agent("system", "start", chat=chat)
        assert expected in chat.snapshot()["command_notice"]
        payload = session.post.call_args.kwargs["json"]
        assert expected in payload["messages"][0]["content"]
        assert "tools" not in payload


async def test_model_rejecting_tools_surfaces_a_notice(tmp_path):
    agent = _agent(tmp_path)
    session = MagicMock()
    rejected = _reply({})
    rejected.status = 400
    rejected.text = AsyncMock(return_value="Bad request")
    session.post.side_effect = [rejected, _reply({"content": "Answer"})]
    agent._get_session = AsyncMock(return_value=session)
    chat = ChatRun("admin", {"worker"})
    await agent._run_agent("system", "start", chat=chat)
    assert "HTTP 400" in chat.snapshot()["command_notice"]
    payload = session.post.call_args.kwargs["json"]
    assert "tools" not in payload
    assert "call the built-in" not in payload["messages"][0]["content"]
    assert "HTTP 400" in payload["messages"][0]["content"]
