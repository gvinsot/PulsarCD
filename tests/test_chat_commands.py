"""Admin chat command flow with a fake LLM and SSH server."""

import asyncio
import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from backend import app_state
from backend.auth import create_token
from backend.chat_commands import ChatRun, TOOL, OUTPUT_BYTES, run_ssh, ssh_targets
from backend.config import GitHubConfig, HostConfig
from backend.config_file import PulsarConfig
from backend.llm_agent import LLMAgent, _UNTRUSTED_BEGIN


def _agent(tmp_path, enabled=True):
    config = PulsarConfig(mcp_servers=[])
    config.error_handling.allow_dangerous_tools = enabled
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


def test_chat_command_round_trip(client, auth_headers, tmp_path, monkeypatch):
    agent = _agent(tmp_path)
    session = _session()
    agent._get_session = AsyncMock(return_value=session)
    host = HostConfig(name="worker", hostname="worker.example", username="ops")
    monkeypatch.setattr(app_state, "llm_agent", agent)
    monkeypatch.setattr(app_state.settings, "hosts", [host])
    url = "/api/admin/llm-test"
    body = {"message": "Run uptime on worker", "background": True}
    secret = app_state.settings.auth.jwt_secret
    viewer = {"Authorization": "Bearer " + create_token("testuser", secret, 1, role="viewer")}
    for method, path in [("POST", url), ("GET", url + "/id"), ("POST", url + "/id/decision")]:
        assert client.request(method, path).status_code == 401
        assert client.request(method, path, headers=viewer).status_code == 403

    with patch("backend.chat_commands.run_ssh") as ssh:
        ssh.return_value = {"exit_code": 7, "output": "some output", "truncated": False}
        start = client.post(url, headers=auth_headers, json=body).json()
        url += "/" + start["id"]
        pending = _poll(client, url, auth_headers, "approval")
        assert pending["proposal"] == {"node": "worker", "command": "uptime",
                                        "destination": "ops@worker.example:22"}
        assert session.post.call_args.kwargs["json"]["tools"][0]["function"]["name"] == TOOL
        assert not agent._tools_cache
        other = {"Authorization": "Bearer " + create_token(
            "boss@example.com", secret, 1, role="admin", auth_source="google")}
        assert client.get(url, headers=other).status_code == 404
        decision = url + "/decision"
        assert client.post(decision, headers=other, json={"approved": True}).status_code == 404
        for invalid in [{"approved": "false"}, {"approved": True, "command": "other"}]:
            assert client.post(decision, headers=auth_headers, json=invalid).status_code == 400
        ssh.assert_not_awaited()
        assert client.post(decision, headers=auth_headers, json={"approved": True}).status_code == 200
        assert client.post(decision, headers=auth_headers, json={"approved": True}).status_code == 409
        done = _poll(client, url, auth_headers, "completed")
        ssh.assert_awaited_once_with(host, "uptime")
        assert done["command_result"]["exit_code"] == 7
        assert done["response"] == "Finished"
        final = session.post.call_args.kwargs["json"]
        assert "tools" not in final
        tool_message = next(m for m in final["messages"] if m.get("role") == "tool")
        assert _UNTRUSTED_BEGIN in tool_message["content"]
        assert "some output" in tool_message["content"]
        assert "some output" not in str(agent.get_history())


async def test_no_command_for_unattended_or_disabled_chat(tmp_path):
    for enabled in (True, False):
        agent = _agent(tmp_path, enabled)
        session = _session()
        agent._get_session = AsyncMock(return_value=session)
        agent._call_tool = AsyncMock()
        chat = None if enabled else ChatRun("admin", {"worker": HostConfig(name="worker")})
        await agent._run_agent("system", "start", chat=chat)
        assert "tools" not in session.post.call_args_list[0].kwargs["json"]
        agent._call_tool.assert_not_awaited()


async def test_declined_expired_or_revoked_approval_never_connects(tmp_path):
    args = {"node": "worker", "command": "uptime"}
    with patch("backend.chat_commands.run_ssh") as ssh:
        for case in ("decline", "expire", "revoke"):
            agent = _agent(tmp_path)
            chat = ChatRun("admin", {"worker": HostConfig(name="worker")})
            if case == "expire":
                with patch("backend.chat_commands.APPROVAL_SECONDS", 0):
                    await chat.invoke(args, agent)
            else:
                pending = asyncio.create_task(chat.invoke(args, agent))
                await asyncio.sleep(0)
                if case == "revoke":
                    agent._error_handling.allowed_tools = ["list_computers"]
                assert chat.decide(case != "decline")
                await pending
            assert not chat.decide(True)
            assert "error" in chat.result
        ssh.assert_not_awaited()


async def test_only_declared_ssh_nodes_and_printable_commands(tmp_path):
    targets = ssh_targets(SimpleNamespace(
        hosts=[HostConfig(name="proxy", mode="docker"), HostConfig(name="backend", mode="local")],
        github=GitHubConfig(ssh_host="primary", build_hosts="worker=worker.example"),
    ))
    assert set(targets) == {"primary", "worker"}
    assert targets["worker"].hostname == "worker.example"
    chat = ChatRun("admin", targets)
    agent = _agent(tmp_path)
    for node, cmd in [("proxy", "ls"), ("unknown", "ls"), ("worker", "ls\nid"),
                      ("worker", "x" * 513), ("worker", "TOKEN=example"), ("worker", "")]:
        await chat.invoke({"node": node, "command": cmd}, agent)
        assert chat.decision is None


async def test_ssh_output_is_bounded_and_scrubbed():
    with patch("backend.chat_commands.SSHClient") as factory:
        client = factory.return_value
        client.close = AsyncMock()
        conn = MagicMock()
        client.connect = AsyncMock(return_value=conn)
        proc = conn.create_process.return_value.__aenter__.return_value
        proc.stdin.write_eof = MagicMock()
        proc.stdout.read = AsyncMock(side_effect=[b"TOKEN=hidden\n", b"a" * OUTPUT_BYTES, b""])
        proc.exit_status = 0
        proc.wait_closed = AsyncMock()
        result = await run_ssh(HostConfig(name="worker"), "diagnostic")
        assert result["truncated"] and "hidden" not in result["output"]
        assert "[REDACTED]" in result["output"]
        client.close.assert_awaited_once()


async def test_ssh_timeout_does_not_retry(tmp_path):
    agent = _agent(tmp_path)
    chat = ChatRun("admin", {"worker": HostConfig(name="worker")})
    with patch("backend.chat_commands.run_ssh", side_effect=asyncio.TimeoutError) as ssh:
        pending = asyncio.create_task(chat.invoke({"node": "worker", "command": "uptime"}, agent))
        await asyncio.sleep(0)
        assert chat.decide(True)
        assert "timeout" in await pending
        ssh.assert_awaited_once()
