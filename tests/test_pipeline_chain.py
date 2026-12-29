"""Tests for the build -> test -> (qa) -> deploy pipeline in backend/pipeline_runner.py.

The deployer, GitHub service and LLM agent are replaced by in-memory doubles;
the pipeline state is the real PipelineStateManager on a temporary directory,
so every assertion is made on what the UI and a restart would actually see.
"""

import asyncio
import types
from unittest.mock import AsyncMock, MagicMock

import pytest

from backend import app_state, background_actions, pipeline_runner
from backend.config_file import PulsarConfig
from backend.llm_agent import LLMAgent
from backend.pipeline_state import PipelineStateManager

SSH = "git@github.com:owner/app.git"


# ---------------------------------------------------------------------------
# Doubles
# ---------------------------------------------------------------------------

class FakeDeployer:
    """Records every stage call and answers with configurable results."""

    def __init__(self, *, buildable=True, build_ok=True, test_ok=True, qa_ok=True,
                 deploy_ok=True, build_output=None, test_error=None, hold_build=None,
                 cancel_test=False, cancel_qa=False):
        self.buildable = buildable
        self.build_ok = build_ok
        self.test_ok = test_ok
        self.qa_ok = qa_ok
        self.deploy_ok = deploy_ok
        self.build_output = build_output if build_output is not None else ["building", "Version: 1.0.5 (tag: v1.0.5)"]
        self.test_error = test_error
        self.hold_build = hold_build  # asyncio.Event the build waits on
        self.cancel_test = cancel_test
        self.cancel_qa = cancel_qa
        self.calls = []

    def stages(self):
        return [c[0] for c in self.calls if c[0] != "clone"]

    def call(self, name):
        return next(c[1] for c in self.calls if c[0] == name)

    async def _ensure_repo_cloned(self, repo_name, ssh_url):
        self.calls.append(("clone", {"repo": repo_name}))
        return True, "Repository updated"

    async def has_build_config(self, repo_name):
        return self.buildable

    async def build(self, repo_name, ssh_url, version="1.0", tag=None,
                    output_callback=None, cancel_event=None):
        self.calls.append(("build", {"version": version, "tag": tag}))
        if self.hold_build is not None:
            await self.hold_build.wait()
        for line in self.build_output:
            output_callback(line)
        return {"success": self.build_ok, "output": "\n".join(self.build_output)}

    async def test(self, repo_name, ssh_url, tag=None, output_callback=None, cancel_event=None,
                   branch=None, commit=None):
        self.calls.append(("test", {"tag": tag}))
        if self.test_error:
            raise self.test_error
        output_callback("tests ran")
        if self.cancel_test:
            cancel_event.set()
        return {"success": self.test_ok, "output": "tests ran"}

    async def deploy(self, repo_name, ssh_url, version="1.0", tag=None, qa=False,
                     output_callback=None, cancel_event=None):
        stage = "qa" if qa else "deploy"
        self.calls.append((stage, {"version": version, "tag": tag, "qa": qa}))
        output_callback(f"{stage} done")
        if qa and self.cancel_qa:
            cancel_event.set()
            return {"success": False, "output": "Command cancelled"}
        ok = self.qa_ok if qa else self.deploy_ok
        return {"success": ok, "output": f"{stage} output"}


@pytest.fixture
def env(monkeypatch, tmp_path):
    """Isolated pipeline module state; returns a namespace to configure."""
    mgr = PipelineStateManager(data_dir=str(tmp_path))
    monkeypatch.setattr(app_state, "pipeline_state", mgr)
    monkeypatch.setattr(app_state, "_auto_build_state", {})
    monkeypatch.setattr(app_state, "_background_actions", {})
    monkeypatch.setattr(app_state, "_buildable_cache", {})

    llm = MagicMock()
    llm.evaluate_gate = AsyncMock(return_value=(True, "looks good"))
    llm.handle_failure = AsyncMock()
    monkeypatch.setattr(app_state, "llm_agent", llm)

    ns = types.SimpleNamespace(state=mgr, llm=llm, deployer=FakeDeployer(), tmp_path=tmp_path)
    monkeypatch.setattr(pipeline_runner, "_get_deployer_and_host", lambda: (ns.deployer, "manager-1"))
    return ns


async def _run(repo="app", version="1.0.5", tag="v1.0.5", ssh_url=SSH):
    """Trigger a pipeline and wait for its background task to finish."""
    before = asyncio.all_tasks()
    started = await pipeline_runner._trigger_pipeline(repo, ssh_url, version=version, tag=tag)
    pending = asyncio.all_tasks() - before
    if pending:
        await asyncio.wait_for(asyncio.gather(*pending), timeout=30)
    return started


def _legacy(env, repo="app"):
    return env.state.get_legacy(repo)


def _actions_by_type():
    return {a.action_type: a for a in app_state._background_actions.values()}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

class TestHelpers:
    @pytest.mark.parametrize("lines,expected", [
        (["noise", "Version: 1.2.3 (tag: v1.2.3)"], "1.2.3"),
        (["Version: 1.0"], None),
        (["nothing here"], None),
        ([], None),
        (["Version: 2.0.0", "Version: 3.0.0"], "2.0.0"),
    ])
    def test_extract_version_from_output(self, lines, expected):
        assert pipeline_runner._extract_version_from_output(lines) == expected

    def test_build_lock_is_exclusive(self, env):
        assert pipeline_runner._acquire_build_lock("app") is True
        assert pipeline_runner._acquire_build_lock("app") is False
        pipeline_runner._release_build_lock("app")
        assert pipeline_runner._acquire_build_lock("app") is True

    def test_build_lock_does_not_invent_poller_fields(self, env):
        pipeline_runner._acquire_build_lock("app")
        assert app_state._auto_build_state["app"] == {"building": True}

    def test_release_unknown_repo_is_a_noop(self, env):
        pipeline_runner._release_build_lock("ghost")
        assert "ghost" not in app_state._auto_build_state


# ---------------------------------------------------------------------------
# Happy paths
# ---------------------------------------------------------------------------

class TestSuccessPath:
    async def test_full_chain(self, env):
        assert await _run() is True

        assert env.deployer.stages() == ["build", "test", "deploy"]
        assert env.deployer.call("build") == {"version": "1.0.5", "tag": "v1.0.5"}
        assert env.deployer.call("test") == {"tag": "v1.0.5"}
        assert env.deployer.call("deploy") == {"version": "1.0.5", "tag": "v1.0.5", "qa": False}

        legacy = _legacy(env)
        assert (legacy["stage"], legacy["status"]) == ("done", "success")
        assert legacy["deployed_version"] == "1.0.5"
        assert legacy["skip_build"] is False
        assert legacy["project_name"] == "app" and legacy["stack_name"] == "app"
        assert legacy["last_deployed_at"]
        assert legacy["qa_action_id"] is None
        for stage in ("build", "test", "deploy"):
            assert legacy["stages"][stage]["current_version"] == "1.0.5"

        actions = _actions_by_type()
        assert set(actions) == {"build", "test", "deploy"}
        assert all(a.status == "completed" for a in actions.values())
        assert legacy["build_action_id"] == actions["build"].id
        assert legacy["test_action_id"] == actions["test"].id
        assert legacy["deploy_action_id"] == actions["deploy"].id

        # Logs survive a restart, the lock is free again, nobody was paged
        reloaded = PipelineStateManager(data_dir=str(env.tmp_path))
        assert reloaded.get("app").stages["build"].last_log[-1].startswith("Version: 1.0.5")
        assert app_state._auto_build_state["app"]["building"] is False
        env.llm.handle_failure.assert_not_awaited()
        env.llm.evaluate_gate.assert_not_awaited()
        assert app_state._buildable_cache["app"] is True

    async def test_successful_deploy_log_survives_restart(self, env, client, auth_headers):
        """/actions/{id}/logs falls back to the persisted log after a restart."""
        await _run()
        deploy_id = _legacy(env)["deploy_action_id"]
        reloaded = PipelineStateManager(data_dir=str(env.tmp_path))
        assert reloaded.get("app").stages["deploy"].last_log == ["deploy done"]

        app_state._background_actions.clear()  # what a restart does to live actions
        resp = client.get(f"/api/stacks/actions/{deploy_id}/logs", headers=auth_headers)
        assert resp.status_code == 200, resp.text
        assert resp.json()["lines"] == ["deploy done"]
        assert resp.json()["restored"] is True

    async def test_version_comes_from_build_output(self, env):
        """Auto-increment builds ("1.0") learn their version from the script."""
        env.deployer.build_output = ["Version: 1.0.42 (tag: v1.0.42)"]
        await _run(version=None, tag=None)
        assert env.deployer.call("build") == {"version": "1.0", "tag": None}
        assert env.deployer.call("test") == {"tag": "v1.0.42"}
        assert env.deployer.call("deploy")["tag"] == "v1.0.42"
        assert _legacy(env)["deployed_version"] == "1.0.42"

    async def test_unbuildable_repo_skips_build(self, env):
        env.deployer.buildable = False
        await _run()
        assert env.deployer.stages() == ["test", "deploy"]
        assert env.deployer.call("test") == {"tag": "v1.0.5"}
        legacy = _legacy(env)
        assert legacy["skip_build"] is True
        assert legacy["status"] == "success"
        assert legacy["build_action_id"] is None
        assert app_state._buildable_cache["app"] is False

    async def test_previous_gates_are_cleared(self, env):
        env.state.get_or_create("app")
        env.state.record_gate("app", "test_to_deploy", False, "old rejection")
        await _run()
        assert _legacy(env)["gates"] == []

    @pytest.mark.parametrize("mode", ["auto", "auto_with_success"])
    async def test_auto_modes_need_no_agent(self, env, mode):
        env.state.set_transition_config("app", "build_to_test", {"mode": mode})
        env.state.set_transition_config("app", "test_to_deploy", {"mode": mode})
        await _run()
        assert env.deployer.stages() == ["build", "test", "deploy"]
        env.llm.evaluate_gate.assert_not_awaited()


# ---------------------------------------------------------------------------
# Failure at each stage
# ---------------------------------------------------------------------------

class TestFailures:
    async def test_no_host_available(self, env, monkeypatch):
        def _no_host():
            raise RuntimeError("No host clients available")

        monkeypatch.setattr(pipeline_runner, "_get_deployer_and_host", _no_host)
        assert await _run() is False
        assert (_legacy(env)["stage"], _legacy(env)["status"]) == ("build", "failed")
        assert app_state._auto_build_state["app"]["building"] is False

    async def test_build_failure_stops_the_chain(self, env):
        env.deployer.build_ok = False
        await _run()
        assert env.deployer.stages() == ["build"]
        legacy = _legacy(env)
        assert (legacy["stage"], legacy["status"]) == ("build", "failed")
        assert legacy["deployed_version"] is None
        assert _actions_by_type()["build"].status == "failed"
        env.llm.handle_failure.assert_awaited_once()
        assert env.llm.handle_failure.await_args.args[:3] == ("build", "app", "1.0.5")
        assert app_state._auto_build_state["app"]["building"] is False
        assert env.state.get("app").stages["build"].last_log[-1].startswith("Version")

    async def test_test_failure_stops_before_deploy(self, env):
        env.deployer.test_ok = False
        await _run()
        assert env.deployer.stages() == ["build", "test"]
        legacy = _legacy(env)
        assert (legacy["stage"], legacy["status"]) == ("test", "failed")
        assert legacy["stages"]["build"]["status"] == "success"
        assert _actions_by_type()["test"].status == "failed"
        assert env.llm.handle_failure.await_args.args[0] == "test"
        assert env.state.get("app").stages["test"].last_log == ["tests ran"]

    async def test_cancelled_test_is_not_reported_as_an_incident(self, env):
        env.deployer.cancel_test = True
        await _run()
        assert env.deployer.stages() == ["build", "test"]
        assert _legacy(env)["status"] == "failed"
        assert _actions_by_type()["test"].status == "cancelled"
        env.llm.handle_failure.assert_not_awaited()

    async def test_deploy_failure(self, env):
        env.deployer.deploy_ok = False
        await _run()
        legacy = _legacy(env)
        assert (legacy["stage"], legacy["status"]) == ("deploy", "failed")
        assert legacy["deployed_version"] is None
        assert legacy["last_deployed_at"] is None
        assert _actions_by_type()["deploy"].status == "failed"
        assert env.llm.handle_failure.await_args.args[0] == "deploy"

    async def test_unexpected_exception_marks_current_stage_failed(self, env):
        env.deployer.test_error = RuntimeError("ssh exploded")
        await _run()
        legacy = _legacy(env)
        assert (legacy["stage"], legacy["status"]) == ("test", "failed")
        assert app_state._auto_build_state["app"]["building"] is False

    async def test_failure_notification_errors_do_not_break_the_pipeline(self, env):
        env.deployer.deploy_ok = False
        env.llm.handle_failure = AsyncMock(side_effect=RuntimeError("LLM down"))
        await _run()
        assert _legacy(env)["status"] == "failed"
        env.llm._report_system_error.assert_called_once()
        assert app_state._auto_build_state["app"]["building"] is False

    async def test_clone_error_before_build_check_is_tolerated(self, env):
        env.deployer._ensure_repo_cloned = AsyncMock(side_effect=OSError("ssh down"))
        await _run()
        assert _legacy(env)["status"] == "success"

    async def test_build_config_error_assumes_buildable(self, env):
        env.deployer.has_build_config = AsyncMock(side_effect=OSError("ssh down"))
        await _run()
        assert env.deployer.stages()[0] == "build"


# ---------------------------------------------------------------------------
# De-duplication
# ---------------------------------------------------------------------------

class TestDeduplication:
    async def test_concurrent_trigger_is_refused_while_running(self, env):
        release = asyncio.Event()
        env.deployer.hold_build = release
        before = asyncio.all_tasks()
        assert await pipeline_runner._trigger_pipeline("app", SSH, version="1.0.5", tag="v1.0.5") is True
        await asyncio.sleep(0)  # let the build start and block
        assert _legacy(env)["status"] == "running"

        assert await pipeline_runner._trigger_pipeline("app", SSH, version="1.0.6", tag="v1.0.6") is False
        # Another repository is independent
        assert pipeline_runner._acquire_build_lock("other") is True
        pipeline_runner._release_build_lock("other")

        release.set()
        await asyncio.wait_for(asyncio.gather(*(asyncio.all_tasks() - before)), timeout=30)
        assert [c for c in env.deployer.calls if c[0] == "build"] == [
            ("build", {"version": "1.0.5", "tag": "v1.0.5"})
        ]
        assert _legacy(env)["deployed_version"] == "1.0.5"

        # Once finished, the next trigger goes through
        env.deployer.hold_build = None
        env.deployer.build_output = ["Version: 1.0.6 (tag: v1.0.6)"]
        assert await _run(version="1.0.6", tag="v1.0.6") is True
        assert _legacy(env)["deployed_version"] == "1.0.6"

    async def test_lock_is_released_after_gate_stop(self, env):
        env.state.set_transition_config("app", "build_to_test", {"mode": "manual"})
        await _run()
        assert app_state._auto_build_state["app"]["building"] is False
        assert await _run() is True


# ---------------------------------------------------------------------------
# Gates
# ---------------------------------------------------------------------------

def _gate(env, transition, repo="app"):
    gates = [g for g in env.state.get(repo).gates if g.transition == transition]
    return gates


class TestBuildToTestGate:
    async def test_manual_stops_after_build(self, env):
        env.state.set_transition_config("app", "build_to_test", {"mode": "manual"})
        await _run()
        assert env.deployer.stages() == ["build"]
        legacy = _legacy(env)
        assert (legacy["stage"], legacy["status"]) == ("build", "gate_rejected")
        assert legacy["stages"]["build"]["current_version"] == "1.0.5"
        [gate] = _gate(env, "build_to_test")
        assert gate.approved is False and "Manual" in gate.reason
        assert gate.version == "1.0.5"

    async def test_agent_rejects(self, env):
        env.state.set_transition_config("app", "build_to_test", {"mode": "agent"})
        env.llm.evaluate_gate.return_value = (False, "warnings in build log")
        await _run()
        assert env.deployer.stages() == ["build"]
        assert _legacy(env)["status"] == "gate_rejected"
        assert env.llm.evaluate_gate.await_args.args[:3] == ("build_to_test", "app", "1.0.5")
        [gate] = _gate(env, "build_to_test")
        assert (gate.approved, gate.reason) == (False, "warnings in build log")

    async def test_agent_approves(self, env):
        env.state.set_transition_config("app", "build_to_test", {"mode": "agent"})
        await _run()
        assert env.deployer.stages() == ["build", "test", "deploy"]
        [gate] = _gate(env, "build_to_test")
        assert gate.approved is True

    async def test_agent_mode_without_llm_rejects(self, env, monkeypatch):
        monkeypatch.setattr(app_state, "llm_agent", None)
        env.state.set_transition_config("app", "build_to_test", {"mode": "agent"})
        await _run()
        assert env.deployer.stages() == ["build"]
        assert _legacy(env)["status"] == "gate_rejected"
        [gate] = _gate(env, "build_to_test")
        assert "no LLM configured" in gate.reason

    async def test_gate_is_skipped_when_build_is_skipped(self, env):
        env.deployer.buildable = False
        env.state.set_transition_config("app", "build_to_test", {"mode": "manual"})
        await _run()
        assert env.deployer.stages() == ["test", "deploy"]


class TestTestToDeployGate:
    async def test_manual_stops_after_test(self, env):
        env.state.set_transition_config("app", "test_to_deploy", {"mode": "manual"})
        await _run()
        assert env.deployer.stages() == ["build", "test"]
        legacy = _legacy(env)
        assert (legacy["stage"], legacy["status"]) == ("test", "gate_rejected")
        assert legacy["stages"]["test"]["current_version"] == "1.0.5"
        assert len(_gate(env, "test_to_deploy")) == 1

    @pytest.mark.parametrize("config", [{"mode": None}, {"mode": "manul"}, {"qa_enabled": False}, []])
    async def test_invalid_live_gate_cannot_authorize_deploy(self, env, config):
        env.state.get_or_create("app").transition_configs["test_to_deploy"] = config
        await _run()
        assert env.deployer.stages() == ["build", "test"]
        assert _legacy(env)["status"] == "gate_rejected"
        [gate] = _gate(env, "test_to_deploy")
        assert gate.approved is False

    async def test_agent_rejects_with_test_output(self, env):
        env.state.set_transition_config("app", "test_to_deploy", {"mode": "agent"})
        env.llm.evaluate_gate.return_value = (False, "coverage dropped")
        await _run()
        assert env.deployer.stages() == ["build", "test"]
        assert env.llm.evaluate_gate.await_args.args == ("test_to_deploy", "app", "1.0.5", "tests ran")
        assert _legacy(env)["status"] == "gate_rejected"

    async def test_agent_mode_without_llm_rejects(self, env, monkeypatch):
        monkeypatch.setattr(app_state, "llm_agent", None)
        env.state.set_transition_config("app", "test_to_deploy", {"mode": "agent"})
        await _run()
        assert env.deployer.stages() == ["build", "test"]
        assert _legacy(env)["status"] == "gate_rejected"


class TestQaStage:
    def _enable_qa(self, env, td_mode="auto", qd_mode=None):
        env.state.set_transition_config("app", "test_to_deploy", {"mode": td_mode, "qa_enabled": True})
        if qd_mode:
            env.state.set_transition_config("app", "qa_to_deploy", {"mode": qd_mode})

    async def test_qa_disabled_by_default(self, env):
        await _run()
        assert "qa" not in env.deployer.stages()
        assert _legacy(env)["stages"]["qa"]["status"] == "idle"

    async def test_qa_to_deploy_defaults_to_manual(self, env):
        self._enable_qa(env)
        await _run()
        assert env.deployer.stages() == ["build", "test", "qa"]
        assert env.deployer.call("qa") == {"version": "1.0.5", "tag": "v1.0.5", "qa": True}
        legacy = _legacy(env)
        assert (legacy["stage"], legacy["status"]) == ("qa", "gate_rejected")
        assert legacy["stages"]["qa"]["current_version"] == "1.0.5"
        assert legacy["qa_action_id"] == _actions_by_type()["qa-deploy"].id
        assert legacy["deployed_version"] is None
        [gate] = _gate(env, "qa_to_deploy")
        assert gate.approved is False and "after QA" in gate.reason

    async def test_qa_then_auto_production_deploy(self, env):
        self._enable_qa(env, qd_mode="auto")
        await _run()
        assert env.deployer.stages() == ["build", "test", "qa", "deploy"]
        assert env.deployer.call("deploy")["qa"] is False
        legacy = _legacy(env)
        assert (legacy["stage"], legacy["status"]) == ("done", "success")
        assert legacy["qa_action_id"] == _actions_by_type()["qa-deploy"].id
        assert legacy["deployed_version"] == "1.0.5"

    async def test_qa_failure_never_reaches_production(self, env):
        self._enable_qa(env, qd_mode="auto")
        env.deployer.qa_ok = False
        await _run()
        assert env.deployer.stages() == ["build", "test", "qa"]
        legacy = _legacy(env)
        assert (legacy["stage"], legacy["status"]) == ("qa", "failed")
        assert env.llm.handle_failure.await_args.args[0] == "qa"
        assert _actions_by_type()["qa-deploy"].status == "failed"

    async def test_cancelled_qa_is_not_reported_as_an_incident(self, env):
        self._enable_qa(env, qd_mode="auto")
        env.deployer.cancel_qa = True
        await _run()
        assert env.deployer.stages() == ["build", "test", "qa"]
        assert (_legacy(env)["stage"], _legacy(env)["status"]) == ("qa", "failed")
        assert _actions_by_type()["qa-deploy"].status == "cancelled"
        env.llm.handle_failure.assert_not_awaited()

    async def test_agent_rejects_after_qa_records_one_decision(self, env):
        self._enable_qa(env, qd_mode="agent")
        env.llm.evaluate_gate.return_value = (False, "QA smoke test failed")
        await _run()
        assert env.deployer.stages() == ["build", "test", "qa"]
        assert env.llm.evaluate_gate.await_args.args == ("qa_to_deploy", "app", "1.0.5", "qa output")
        [gate] = _gate(env, "qa_to_deploy")
        assert (gate.approved, gate.reason) == (False, "QA smoke test failed")
        assert _legacy(env)["status"] == "gate_rejected"

    async def test_agent_approves_after_qa(self, env):
        self._enable_qa(env, qd_mode="agent")
        await _run()
        assert env.deployer.stages() == ["build", "test", "qa", "deploy"]
        assert _legacy(env)["status"] == "success"

    async def test_agent_mode_without_llm_stops_after_qa(self, env, monkeypatch):
        monkeypatch.setattr(app_state, "llm_agent", None)
        self._enable_qa(env, qd_mode="agent")
        await _run()
        assert env.deployer.stages() == ["build", "test", "qa"]
        [gate] = _gate(env, "qa_to_deploy")
        assert "no LLM configured" in gate.reason

    async def test_manual_test_gate_wins_over_qa(self, env):
        self._enable_qa(env, td_mode="manual", qd_mode="auto")
        await _run()
        assert env.deployer.stages() == ["build", "test"]


class TestAgentGateAlwaysAsksTheLlm:
    """Runs the real evaluate_gate: only the model's answer is faked."""

    @pytest.mark.parametrize("answer,passes", [
        ({"side_effect": RuntimeError("LLM unavailable")}, False),
        ({"return_value": ""}, False),
        ({"return_value": '{"approve": false, "reason": "no"}'}, False),
        ({"return_value": '{"approve": true, "reason": "ok"}'}, True),
    ], ids=["exception", "empty", "refusal", "approval"])
    @pytest.mark.parametrize("transition,stages_before", [
        ("build_to_test", ["build"]),
        ("test_to_deploy", ["build", "test"]),
        ("qa_to_deploy", ["build", "test", "qa"]),
    ])
    # The second config is an older config.yml with the removed global switches.
    @pytest.mark.parametrize("gates", [{}, {"build_to_test": False, "test_to_deploy": False}],
                             ids=["default", "legacy-switches-off"])
    async def test_agent_mode(self, env, monkeypatch, gates, transition, stages_before, answer, passes):
        qa = transition == "qa_to_deploy"
        if qa:
            env.state.set_transition_config("app", "test_to_deploy", {"mode": "auto", "qa_enabled": True})
        env.state.set_transition_config("app", transition, {"mode": "agent"})
        agent = LLMAgent(PulsarConfig(pipeline_gates=gates))
        run_agent = AsyncMock(**answer)
        monkeypatch.setattr(agent, "_run_agent", run_agent)
        monkeypatch.setattr(app_state, "llm_agent", agent)

        await _run()

        run_agent.assert_awaited_once()
        complete = ["build", "test", "qa", "deploy"] if qa else ["build", "test", "deploy"]
        assert env.deployer.stages() == (complete if passes else stages_before)
        [gate] = _gate(env, transition)
        assert gate.approved is passes
        assert _legacy(env)["status"] == ("success" if passes else "gate_rejected")


# ---------------------------------------------------------------------------
# HTTP endpoints around the pipeline
# ---------------------------------------------------------------------------

@pytest.fixture
def gh_mock(monkeypatch):
    m = MagicMock()
    m.is_configured = MagicMock(return_value=True)
    m.get_next_version = AsyncMock(return_value="1.0.8")
    m.create_tag = AsyncMock(return_value={"success": True})
    monkeypatch.setattr(app_state, "github_service", m)
    return m


@pytest.fixture
def trigger_mock(monkeypatch):
    m = AsyncMock(return_value=True)
    monkeypatch.setattr(pipeline_runner, "_trigger_pipeline", m)
    return m


class TestTriggerEndpoint:
    URL = "/api/stacks/pipeline"

    def test_tag_flow(self, client, auth_headers, env, gh_mock, trigger_mock):
        resp = client.post(self.URL, params={"repo_name": "app", "ssh_url": SSH, "tag": "v1.2.3"},
                           headers=auth_headers)
        assert resp.status_code == 200, resp.text
        assert resp.json() == {"status": "started", "repo": "app", "tag": "v1.2.3", "version": "1.2.3"}
        trigger_mock.assert_awaited_once_with("app", SSH, version="1.2.3", tag="v1.2.3")

    def test_commit_flow_auto_tags(self, client, auth_headers, env, gh_mock, trigger_mock):
        sha = "a" * 40
        resp = client.post(self.URL, params={"repo_name": "app", "ssh_url": SSH, "commit": sha},
                           headers=auth_headers)
        assert resp.status_code == 200, resp.text
        assert resp.json()["auto_tagged"] is True
        gh_mock.get_next_version.assert_awaited_once_with("owner", "app")
        gh_mock.create_tag.assert_awaited_once_with("owner", "app", "v1.0.8", sha)
        trigger_mock.assert_awaited_once_with("app", SSH, version="1.0.8", tag="v1.0.8")

    def test_tag_creation_failure(self, client, auth_headers, env, gh_mock, trigger_mock):
        gh_mock.create_tag.return_value = {"success": False, "error": "exists"}
        resp = client.post(self.URL, params={"repo_name": "app", "ssh_url": SSH, "commit": "abc1234"},
                           headers=auth_headers)
        assert resp.status_code == 500
        trigger_mock.assert_not_awaited()

    @pytest.mark.parametrize("params,status", [
        ({}, 400),
        ({"tag": "latest"}, 400),
        ({"tag": "v1.2.3.4"}, 400),
    ])
    def test_bad_requests(self, client, auth_headers, env, gh_mock, trigger_mock, params, status):
        resp = client.post(self.URL, params={"repo_name": "app", "ssh_url": SSH, **params},
                           headers=auth_headers)
        assert resp.status_code == status
        trigger_mock.assert_not_awaited()

    def test_unparseable_owner(self, client, auth_headers, env, gh_mock, trigger_mock):
        resp = client.post(self.URL, params={"repo_name": "app", "ssh_url": "nonsense", "commit": "abc1234"},
                           headers=auth_headers)
        assert resp.status_code == 400

    def test_github_not_configured(self, client, auth_headers, env, gh_mock, trigger_mock):
        gh_mock.is_configured.return_value = False
        resp = client.post(self.URL, params={"repo_name": "app", "ssh_url": SSH, "tag": "v1.0.0"},
                           headers=auth_headers)
        assert resp.status_code == 400

    def test_running_pipeline_conflicts(self, client, auth_headers, env, gh_mock, trigger_mock):
        env.state.set_pipeline("app", "test", "running", "1.0.0")
        resp = client.post(self.URL, params={"repo_name": "app", "ssh_url": SSH, "tag": "v1.0.1"},
                           headers=auth_headers)
        assert resp.status_code == 409
        trigger_mock.assert_not_awaited()

    def test_held_build_lock_conflicts(self, client, auth_headers, env, gh_mock, trigger_mock):
        trigger_mock.return_value = False
        resp = client.post(self.URL, params={"repo_name": "app", "ssh_url": SSH, "tag": "v1.0.1"},
                           headers=auth_headers)
        assert resp.status_code == 409


class TestTransitionEndpoints:
    def _url(self, transition, repo="app"):
        return f"/api/stacks/pipeline/{repo}/transition/{transition}"

    def test_put_and_get_round_trip(self, client, auth_headers, env):
        resp = client.put(self._url("test_to_deploy"), json={"mode": "agent", "qa_enabled": True},
                          headers=auth_headers)
        assert resp.status_code == 200, resp.text
        assert resp.json() == {"saved": True, "repo": "app", "transition": "test_to_deploy",
                               "mode": "agent", "qa_enabled": True}
        got = client.get(self._url("test_to_deploy"), headers=auth_headers).json()
        assert got["config"] == {"mode": "agent", "qa_enabled": True}
        assert got["last_decision"] is None

    def test_get_returns_last_decision_for_that_transition(self, client, auth_headers, env):
        env.state.get_or_create("app")
        env.state.record_gate("app", "qa_to_deploy", False, "first")
        env.state.record_gate("app", "build_to_test", True, "other")
        env.state.record_gate("app", "qa_to_deploy", True, "second")
        got = client.get(self._url("qa_to_deploy"), headers=auth_headers).json()
        assert got["last_decision"]["reason"] == "second"
        assert got["config"] == {}

    def test_converge_timeout_round_trip(self, client, auth_headers, env):
        resp = client.put(self._url("qa_to_deploy"), json={"mode": "auto", "converge_timeout": 2400},
                          headers=auth_headers)
        assert resp.status_code == 200, resp.text
        assert resp.json()["converge_timeout"] == 2400
        assert env.state.get_transition_config("app", "qa_to_deploy") == {
            "mode": "auto", "converge_timeout": 2400}
        # Saving without the field restores the default.
        client.put(self._url("qa_to_deploy"), json={"mode": "auto"}, headers=auth_headers)
        assert env.state.get_transition_config("app", "qa_to_deploy") == {"mode": "auto"}

    @pytest.mark.parametrize("value", [0, -1, "abc", 1.5])
    def test_rejects_invalid_converge_timeout(self, client, auth_headers, env, value):
        resp = client.put(self._url("test_to_deploy"), json={"mode": "auto", "converge_timeout": value},
                          headers=auth_headers)
        assert resp.status_code == 400

    def test_qa_to_deploy_is_configurable(self, client, auth_headers, env):
        resp = client.put(self._url("qa_to_deploy"), json={"mode": "auto"}, headers=auth_headers)
        assert resp.status_code == 200
        assert env.state.get_transition_config("app", "qa_to_deploy") == {"mode": "auto"}

    @pytest.mark.parametrize("transition,body", [
        ("deploy_to_moon", {"mode": "auto"}),
        ("build_to_test", {"mode": "yolo"}),
    ])
    def test_rejects_invalid(self, client, auth_headers, env, transition, body):
        resp = client.put(self._url(transition), json=body, headers=auth_headers)
        assert resp.status_code == 400
        assert env.state.get("app") is None

    def test_get_rejects_invalid_transition(self, client, auth_headers, env):
        assert client.get(self._url("nope"), headers=auth_headers).status_code == 400

    def test_reset_endpoint_clears_statuses(self, client, auth_headers, env):
        env.state.set_transition_config("app", "build_to_test", {"mode": "manual"})
        env.state.set_pipeline("app", "build", "failed", "1.0.0")
        resp = client.post("/api/stacks/pipeline/app/reset", headers=auth_headers)
        assert resp.status_code == 200, resp.text
        assert resp.json() == {"success": True, "repo": "app"}
        entry = env.state.get("app")
        assert entry.overall_status == "idle"
        assert all(s.status == "idle" for s in entry.stages.values())
        assert env.state.get_transition_config("app", "build_to_test") == {"mode": "manual"}

    def test_reset_endpoint_creates_state_for_unknown_repo(self, client, auth_headers, env):
        resp = client.post("/api/stacks/pipeline/fresh/reset", headers=auth_headers)
        assert resp.status_code == 200, resp.text
        assert env.state.get("fresh").overall_status == "idle"

    def test_reset_endpoint_refuses_running_pipeline(self, client, auth_headers, env):
        env.state.set_pipeline("app", "build", "running", "1.0.0")
        resp = client.post("/api/stacks/pipeline/app/reset", headers=auth_headers)
        assert resp.status_code == 409
        assert env.state.get("app").stages["build"].status == "running"

    def test_status_endpoint_lists_pipelines(self, client, auth_headers, env):
        env.state.set_pipeline("app", "build", "running", "1.0.0")
        data = client.get("/api/stacks/pipeline/status", headers=auth_headers).json()
        assert data["pipelines"]["app"]["status"] == "running"


# ---------------------------------------------------------------------------
# auto_build_poller
# ---------------------------------------------------------------------------

class _StopPoller(Exception):
    """Raised from the patched sleep to leave the poller's infinite loop."""


class World:
    """What GitHub looks like to the poller; tests mutate it between polls."""

    def __init__(self):
        self.pushed_at = "t0"
        self.sha = "sha0"
        self.untagged = 0
        self.latest_tag = {"name": "v1.0.5", "sha": "sha0"}
        self.fail_commits = False
        self.empty = False
        self.repo_calls = 0

    def service(self):
        m = MagicMock()
        m.is_configured = MagicMock(return_value=True)

        async def starred():
            return [{"name": "app", "owner": "owner", "ssh_url": SSH, "pushed_at": self.pushed_at}]

        async def commits(owner, name, per_page=1):
            self.repo_calls += 1
            if self.fail_commits:
                raise OSError("GitHub unreachable")
            if self.empty:
                return {"commits": [], "has_more": False}
            return {"commits": [{"sha": self.sha}], "has_more": False}

        async def untagged(owner, name, limit=20):
            return {
                "untagged_commits": [{"sha": f"u{i}"} for i in range(self.untagged)],
                "latest_tag": self.latest_tag,
            }

        m.get_starred_repos = AsyncMock(side_effect=starred)
        m.get_repo_commits = AsyncMock(side_effect=commits)
        m.get_untagged_commits = AsyncMock(side_effect=untagged)
        m.get_next_version = AsyncMock(return_value="1.0.6")
        m.create_tag = AsyncMock(return_value={"success": True})
        return m


@pytest.fixture
def poller(env, monkeypatch):
    """Run auto_build_poller for a fixed number of polls.

    ``asyncio`` is swapped, in backend.pipeline_runner only, for a proxy whose sleep()
    returns at once and calls ``between(poll_index)`` after each poll.
    """
    world = World()
    gh = world.service()
    monkeypatch.setattr(app_state, "github_service", gh)
    trigger = AsyncMock(return_value=True)
    monkeypatch.setattr(pipeline_runner, "_trigger_pipeline", trigger)
    real_sleep = asyncio.sleep

    async def run(polls, between=None):
        calls = {"n": 0}

        async def fake_sleep(delay, *args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                return  # initial start-up delay
            done = calls["n"] - 1  # polls completed so far
            if done >= polls:
                raise _StopPoller()
            if between:
                between(done - 1)
            await real_sleep(0)

        proxy = types.SimpleNamespace(**{n: getattr(asyncio, n) for n in dir(asyncio) if not n.startswith("__")})
        proxy.sleep = fake_sleep
        monkeypatch.setattr(pipeline_runner, "asyncio", proxy)
        try:
            with pytest.raises(_StopPoller):
                await pipeline_runner.auto_build_poller()
        finally:
            monkeypatch.setattr(pipeline_runner, "asyncio", asyncio)

    return types.SimpleNamespace(run=run, world=world, gh=gh, trigger=trigger, env=env)


class TestAutoBuildPoller:
    async def test_first_observation_only_records(self, poller):
        poller.world.untagged = 3
        await poller.run(polls=1)
        poller.trigger.assert_not_awaited()
        assert app_state._auto_build_state["app"] == {"last_sha": "sha0", "building": False, "untagged_commits": 3}

    async def test_new_untagged_commit_is_tagged_then_built(self, poller):
        w = poller.world

        def push(i):
            w.pushed_at, w.sha, w.untagged = "t1", "sha1", 1

        await poller.run(polls=2, between=push)
        poller.gh.create_tag.assert_awaited_once_with("owner", "app", "v1.0.6", "sha1")
        poller.trigger.assert_awaited_once_with("app", SSH, version="1.0.6", tag="v1.0.6")
        assert app_state._auto_build_state["app"]["last_sha"] == "sha1"

    async def test_new_tagged_commit_builds_latest_tag(self, poller):
        w = poller.world

        def push(i):
            w.pushed_at, w.sha = "t1", "sha1"
            w.latest_tag = {"name": "v2.0.0", "sha": "sha1"}

        await poller.run(polls=2, between=push)
        poller.gh.create_tag.assert_not_awaited()
        poller.trigger.assert_awaited_once_with("app", SSH, version="2.0.0", tag="v2.0.0")

    async def test_repo_without_tags_builds_with_auto_version(self, poller):
        w = poller.world
        w.latest_tag = None

        def push(i):
            w.pushed_at, w.sha = "t1", "sha1"

        await poller.run(polls=2, between=push)
        poller.trigger.assert_awaited_once_with("app", SSH)

    async def test_failed_auto_tag_does_not_build(self, poller):
        w = poller.world
        poller.gh.create_tag.return_value = {"success": False, "error": "exists"}

        def push(i):
            w.pushed_at, w.sha, w.untagged = "t1", "sha1", 1

        await poller.run(polls=2, between=push)
        poller.trigger.assert_not_awaited()

    async def test_manual_version_to_build_skips(self, poller):
        w = poller.world
        poller.env.state.set_transition_config("app", "version_to_build", {"mode": "manual"})

        def push(i):
            w.pushed_at, w.sha = "t1", "sha1"

        await poller.run(polls=3, between=push)
        poller.trigger.assert_not_awaited()
        assert app_state._auto_build_state["app"]["last_sha"] == "sha1"

    @staticmethod
    def _push(world):
        def push(i):
            world.pushed_at, world.sha, world.untagged = "t1", "sha1", 1
        return push

    async def test_agent_version_to_build_approval_builds(self, poller):
        poller.env.state.set_transition_config("app", "version_to_build", {"mode": "agent"})
        await poller.run(polls=3, between=self._push(poller.world))
        poller.env.llm.evaluate_gate.assert_awaited_once()
        transition, repo, _version, commits = poller.env.llm.evaluate_gate.await_args.args
        assert (transition, repo) == ("version_to_build", "app")
        assert "sha1" in commits
        poller.trigger.assert_awaited_once_with("app", SSH, version="1.0.6", tag="v1.0.6")

    async def test_agent_version_to_build_rejection_neither_tags_nor_builds(self, poller):
        poller.env.state.set_transition_config("app", "version_to_build", {"mode": "agent"})
        poller.env.llm.evaluate_gate.return_value = (False, "unreviewed commit")
        await poller.run(polls=3, between=self._push(poller.world))
        # Decided once, not on every poll
        poller.env.llm.evaluate_gate.assert_awaited_once()
        poller.gh.create_tag.assert_not_awaited()
        poller.trigger.assert_not_awaited()
        gate = poller.env.state.get("app").gates[-1]
        assert (gate.transition, gate.approved, gate.reason) == (
            "version_to_build", False, "unreviewed commit")

    async def test_agent_version_to_build_without_llm_does_not_build(self, poller, monkeypatch):
        poller.env.state.set_transition_config("app", "version_to_build", {"mode": "agent"})
        monkeypatch.setattr(app_state, "llm_agent", None)
        await poller.run(polls=2, between=self._push(poller.world))
        poller.gh.create_tag.assert_not_awaited()
        poller.trigger.assert_not_awaited()

    @pytest.mark.parametrize("answer,builds", [
        ({"side_effect": RuntimeError("LLM unavailable")}, False),
        ({"return_value": ""}, False),
        ({"return_value": "Looks fine to me, go ahead."}, False),
        ({"return_value": '{"approve": true, "reason": "ok"}'}, True),
    ], ids=["exception", "empty", "unreadable", "approval"])
    async def test_agent_version_to_build_needs_an_explicit_approval(
            self, poller, monkeypatch, answer, builds):
        """Runs the real evaluate_gate: only the model's answer is faked."""
        poller.env.state.set_transition_config("app", "version_to_build", {"mode": "agent"})
        agent = LLMAgent(PulsarConfig())
        monkeypatch.setattr(agent, "_run_agent", AsyncMock(**answer))
        monkeypatch.setattr(app_state, "llm_agent", agent)
        await poller.run(polls=2, between=self._push(poller.world))
        assert poller.gh.create_tag.await_count == int(builds)
        assert poller.trigger.await_count == int(builds)
        assert poller.env.state.get("app").gates[-1].approved is builds

    @pytest.mark.parametrize("config", [{"mode": "invalid"}, {"mode": None}, {"multi_arch": True}, [], None])
    async def test_invalid_version_to_build_policy_does_not_build(self, poller, config):
        poller.env.state.get_or_create("app").transition_configs["version_to_build"] = config
        await poller.run(polls=2, between=self._push(poller.world))
        poller.env.llm.evaluate_gate.assert_not_awaited()
        poller.gh.create_tag.assert_not_awaited()
        poller.trigger.assert_not_awaited()

    async def test_commit_superseded_during_the_gate_is_not_built(self, poller):
        poller.env.state.set_transition_config("app", "version_to_build", {"mode": "agent"})

        async def decide(*args):
            pipeline_runner._advance_last_sha(app_state._auto_build_state["app"], "sha2")
            return True, "ok"

        poller.env.llm.evaluate_gate.side_effect = decide
        await poller.run(polls=2, between=self._push(poller.world))
        poller.gh.create_tag.assert_not_awaited()
        poller.trigger.assert_not_awaited()

    async def test_build_started_during_the_gate_defers_the_commit(self, poller):
        poller.env.state.set_transition_config("app", "version_to_build", {"mode": "agent"})
        push = self._push(poller.world)

        async def decide(*args):
            if poller.env.llm.evaluate_gate.await_count == 1:
                app_state._auto_build_state["app"]["building"] = True
            return True, "ok"

        def step(i):
            if i == 0:
                push(i)
            elif i == 1:  # nothing was tagged while the other build ran
                poller.gh.create_tag.assert_not_awaited()
                app_state._auto_build_state["app"]["building"] = False

        poller.env.llm.evaluate_gate.side_effect = decide
        await poller.run(polls=3, between=step)
        poller.trigger.assert_awaited_once_with("app", SSH, version="1.0.6", tag="v1.0.6")

    async def test_unchanged_pushed_at_skips_per_repo_calls(self, poller):
        await poller.run(polls=4)
        assert poller.world.repo_calls == 1
        poller.trigger.assert_not_awaited()

    async def test_manual_trigger_lock_counts_as_first_observation(self, poller):
        """A manual build before the first poll must not look like a new commit."""
        pipeline_runner._acquire_build_lock("app")
        pipeline_runner._release_build_lock("app")
        await poller.run(polls=1)
        poller.trigger.assert_not_awaited()
        assert app_state._auto_build_state["app"]["last_sha"] == "sha0"

    async def test_commit_pushed_during_a_build_is_built_afterwards(self, poller):
        """The poller must come back to a commit it had to skip while building."""
        w = poller.world

        def step(i):
            if i == 0:   # a build is running when the next commit lands
                app_state._auto_build_state["app"]["building"] = True
                w.pushed_at, w.sha = "t1", "sha1"
            elif i == 1:  # build finished; no further push happens
                app_state._auto_build_state["app"]["building"] = False

        await poller.run(polls=3, between=step)
        poller.trigger.assert_awaited_once_with("app", SSH, version="1.0.5", tag="v1.0.5")

    async def test_commit_seen_during_a_github_outage_is_built_afterwards(self, poller):
        w = poller.world

        def step(i):
            if i == 0:
                w.pushed_at, w.sha, w.fail_commits = "t1", "sha1", True
            elif i == 1:
                w.fail_commits = False

        await poller.run(polls=3, between=step)
        poller.trigger.assert_awaited_once()

    async def test_empty_repo_is_not_rechecked_every_poll(self, poller):
        poller.world.empty = True
        await poller.run(polls=3)
        assert poller.world.repo_calls == 1

    @pytest.mark.parametrize("error", [
        "GitHub API error 409: Git Repository is empty.",
        "Permission denied: token lacks Contents: Read",
    ])
    async def test_persistent_api_errors_are_not_rechecked_every_poll(self, poller, error):
        """GitHub answers 409 for an empty repo; such errors must not be polled every 10s."""
        calls = []

        async def failing(owner, name, per_page=1):
            calls.append(name)
            return {"commits": [], "has_more": False, "error": error}

        poller.gh.get_repo_commits = AsyncMock(side_effect=failing)
        await poller.run(polls=3)
        assert len(calls) == 1

    async def test_rate_limited_commit_listing_is_retried(self, poller):
        calls = []

        async def limited(owner, name, per_page=1):
            calls.append(name)
            return {"commits": [], "has_more": False, "error": "Rate limited by GitHub API"}

        poller.gh.get_repo_commits = AsyncMock(side_effect=limited)
        await poller.run(polls=3)
        assert len(calls) == 3

    async def test_poller_survives_repo_listing_errors(self, poller):
        poller.gh.get_starred_repos = AsyncMock(side_effect=RuntimeError("boom"))
        await poller.run(polls=2)
        poller.trigger.assert_not_awaited()

    async def test_unconfigured_github_does_nothing(self, poller):
        poller.gh.is_configured.return_value = False
        await poller.run(polls=2)
        poller.gh.get_starred_repos.assert_not_awaited()


# ---------------------------------------------------------------------------
# Cancellation endpoint
# ---------------------------------------------------------------------------

class TestCancelAction:
    @pytest.mark.parametrize("action_type,stage,id_key", [
        ("build", "build", "build_action_id"),
        ("test", "test", "test_action_id"),
        ("deploy", "deploy", "deploy_action_id"),
        ("qa-deploy", "qa", "qa_action_id"),
    ])
    def test_cancel_marks_the_matching_stage_failed(self, client, auth_headers, env,
                                                    action_type, stage, id_key):
        action = background_actions.BackgroundAction("act12345", action_type, "app")
        app_state._background_actions[action.id] = action
        env.state.set_pipeline("app", stage, "running", "1.0.0")

        resp = client.post(f"/api/stacks/actions/{action.id}/cancel", headers=auth_headers)
        assert resp.status_code == 200, resp.text
        assert action.cancel_event.is_set()
        assert action.status == "cancelled"

        legacy = _legacy(env)
        assert (legacy["stage"], legacy["status"]) == (stage, "failed")
        assert legacy["stages"][stage]["status"] == "failed"
        assert legacy[id_key] == action.id

    async def test_cancelled_standalone_test_is_not_reported_as_an_incident(self, env, monkeypatch):
        from backend.routes import actions
        monkeypatch.setattr(app_state, "github_service", MagicMock(is_configured=MagicMock(return_value=True)))
        env.deployer.cancel_test = True
        env.deployer.test_ok = False
        resp = await actions.test_stack(repo_name="app", ssh_url="", branch=None, tag=None, commit=None)
        action = app_state._background_actions[resp["action_id"]]
        await asyncio.wait_for(action.task, timeout=30)

        assert action.status == "cancelled"
        assert _legacy(env)["stages"]["test"]["status"] == "failed"
        env.llm.handle_failure.assert_not_awaited()

    async def test_cancelled_mcp_test_is_not_reported_as_an_incident(self, env, monkeypatch):
        import json
        from backend import mcp_server
        monkeypatch.setattr(app_state, "github_service", MagicMock(is_configured=MagicMock(return_value=True)))
        monkeypatch.setattr(mcp_server, "_resolve_repo", AsyncMock(return_value=("owner", "git@x:owner/app.git")))
        monkeypatch.setattr(mcp_server, "_get_deployer_and_host", lambda: (env.deployer, "manager-1"))
        env.deployer.cancel_test = True
        env.deployer.test_ok = False
        resp = json.loads(await mcp_server.test_stack(repo_name="app"))
        action = app_state._background_actions[resp["action_id"]]
        await asyncio.wait_for(action.task, timeout=30)

        assert action.status == "cancelled"
        assert _legacy(env)["stages"]["test"]["status"] == "failed"
        env.llm.handle_failure.assert_not_awaited()

    def test_cancel_finished_action_is_refused(self, client, auth_headers, env):
        action = background_actions.BackgroundAction("done1234", "build", "app")
        action.status = "completed"
        app_state._background_actions[action.id] = action
        resp = client.post(f"/api/stacks/actions/{action.id}/cancel", headers=auth_headers)
        assert resp.json()["success"] is False
        assert env.state.get("app") is None
