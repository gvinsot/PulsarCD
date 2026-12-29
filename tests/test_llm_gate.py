"""LLMAgent.evaluate_gate: only an explicit approval opens a pipeline gate."""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from backend import llm_agent
from backend.config_file import PulsarConfig
from backend.llm_agent import LLMAgent

APPROVE = '{"approve": true, "reason": "ok"}'


class FakeResponse:
    def __init__(self, status=200, message=None, body="", finish_reason="stop"):
        self.status = status
        self._body = body
        self._data = {"choices": [{"message": message or {}, "finish_reason": finish_reason}]}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def text(self):
        return self._body

    async def json(self):
        return self._data


@pytest.fixture
def agent(monkeypatch):
    agent = LLMAgent(PulsarConfig())
    agent.session = MagicMock()
    monkeypatch.setattr(agent, "_discover_tools", AsyncMock(return_value=[]))
    monkeypatch.setattr(agent, "_get_session", AsyncMock(return_value=agent.session))
    monkeypatch.setattr(agent, "_call_tool", AsyncMock(return_value="tool output"))
    monkeypatch.setattr(agent, "_record", MagicMock())
    monkeypatch.setattr(agent, "_report_system_error", MagicMock())
    return agent


async def _evaluate(agent):
    return await agent.evaluate_gate("version_to_build", "app", "", "New head commit: abc")


@pytest.mark.parametrize("response,expected", [
    (APPROVE, True),
    (f"Commits reviewed.\n{APPROVE}\n", True),
    (f"```json\n{APPROVE}\n```", True),
    (json.dumps({"approve": True, "reason": "handles {braces}"}, indent=2), True),
    (f'{APPROVE}\n{{"approve": false, "reason": "no"}}', False),
    ('{"approve": false, "reason": "no"}', False),
    ("", False),
    ("  \n", False),
    (None, False),
    ("Looks good, approved.", False),
    ('{"approve": true, "reason": "cut of', False),
    ('{"approve": "true"}', False),
    ('{"approve": 1}', False),
    ('{"reason": "ok"}', False),
    ('{"result": {"approve": true}}', False),
    ('{"approve": false, "approve": true, "reason": "ok"}', False),
    ('{"approve": true, "approve": true}', False),
    (f'{{"approve": false, "reason": "no"}}\n{APPROVE}', False),
    (f'Decision: {{"approve": false}}\n{APPROVE}', False),
    (f'{{"approve": false, "reason": "cut\n{APPROVE}', False),
    # Escaped keys: json decodes them to "approve"
    (f'{{"app\\u0072ove": false, "reason": "no"}}\n{APPROVE}', False),
    (f'{{"\\u0061\\u0070\\u0070\\u0072\\u006F\\u0076\\u0065" : false}}\n{APPROVE}', False),
    (f'{{"app\\u0072ove": false, "reason": "cut\n{APPROVE}', False),
    ('{"app\\u0072ove": false, "approve": true}', False),
    ('{"app\\u0072ove": true, "reason": "ok"}', True),
    # Other spellings of an earlier decision
    (f"{{'approve': false}}\n{APPROVE}", False),
    (f"**Approve**: false\n{APPROVE}", False),
    # Contradiction inside the final object
    ('{"approve": true, "details": {"approve": false}}', False),
    ('{"approve": true, "steps": [{"app\\u0072ove": false}]}', False),
    ('{"approve": true, "Approve": false}', False),
    # Mentions that are not a decision
    (f"I approve this change; auto-approve: off.\n{{}}\n{APPROVE}", True),
    (f"{APPROVE}\nOnly if the migration is reverted first.", False),
])
def test_parse_gate_decision(response, expected):
    approved, reason = LLMAgent._parse_gate_decision(response)
    assert approved is expected
    assert reason


async def test_final_approval_passes(agent):
    agent.session.post.return_value = FakeResponse(message={"content": APPROVE})
    assert await _evaluate(agent) == (True, "ok")


@pytest.mark.parametrize("finish_reason", ["length", "content_filter", None])
async def test_incomplete_answer_is_not_a_decision(agent, finish_reason):
    agent.session.post.return_value = FakeResponse(
        message={"content": APPROVE}, finish_reason=finish_reason)
    approved, reason = await _evaluate(agent)
    assert approved is False
    assert repr(finish_reason) in reason


async def test_missing_finish_reason_is_not_a_decision(agent):
    response = FakeResponse(message={"content": APPROVE})
    del response._data["choices"][0]["finish_reason"]
    agent.session.post.return_value = response
    assert (await _evaluate(agent))[0] is False


async def test_other_callers_still_get_a_truncated_answer(agent):
    agent.session.post.return_value = FakeResponse(
        message={"content": "partial analysis"}, finish_reason="length")
    assert await agent._run_agent("system", "user") == "partial analysis"


async def test_escaped_refusal_before_an_approval_blocks(agent):
    refusal = '{"app\\u0072ove": false, "reason": "no"}'
    assert json.loads(refusal)["approve"] is False
    agent.session.post.return_value = FakeResponse(message={"content": f"{refusal}\n{APPROVE}"})
    approved, reason = await _evaluate(agent)
    assert approved is False
    assert "Several decisions" in reason


async def test_api_error_body_is_not_a_decision(agent):
    """An error body echoing the request must not be parsed as an approval."""
    agent.session.post.return_value = FakeResponse(status=500, body=f"bad prompt:\n{APPROVE}")
    approved, reason = await _evaluate(agent)
    assert approved is False
    assert "500" in reason
    assert agent._record.call_args.args == ("gate_error",)


async def test_connection_failure_blocks(agent):
    agent.session.post.side_effect = OSError("connection refused")
    approved, reason = await _evaluate(agent)
    assert approved is False
    assert "connection refused" in reason


async def test_step_limit_does_not_reuse_an_interim_answer(agent, monkeypatch):
    monkeypatch.setattr(llm_agent, "_MAX_ITERATIONS", 4)
    agent.session.post.return_value = FakeResponse(finish_reason="tool_calls", message={
        "role": "assistant", "content": APPROVE,
        "tool_calls": [{"id": "1", "function": {"name": "git_log", "arguments": "{}"}}]})
    approved, reason = await _evaluate(agent)
    assert approved is False
    assert "maximum iterations" in reason


async def test_other_callers_still_get_the_error_text(agent):
    agent.session.post.return_value = FakeResponse(status=500, body="boom")
    assert await agent._run_agent("system", "user") == "LLM API error (status 500): boom"
