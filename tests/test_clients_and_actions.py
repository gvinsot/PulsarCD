"""Regression tests for the host clients, background tasks and stage runners."""

import asyncio
import base64
import json
import subprocess
import sys
import time
from unittest.mock import AsyncMock, MagicMock

import pytest

from backend import app_state, docker_client, local_shell, pipeline_runner
from backend.background_actions import (
    MAX_FINISHED_ACTIONS, BackgroundAction, register_action,
)
from backend.background_tasks import TaskSet
from backend.collector import Collector
from backend.config import HostConfig
from backend.docker_client import DockerAPIClient, iter_log_lines, registry_auth_headers
from backend.error_detector import RecurringErrorDetector
from backend.host_client import SwarmProxyClient
from backend.pipeline_state import PipelineStateManager
from backend.ssh_client import SSHClient
from backend.utils import split_docker_timestamp, split_image_repository
from shared.clock import utcnow


def _docker_client(responses=None):
    client = DockerAPIClient(HostConfig(name="mgr", hostname="mgr", docker_url="tcp://mgr:2375"))
    client.requests = []

    async def request(method, endpoint, **kwargs):
        client.requests.append((method, endpoint, kwargs))
        return (responses or {}).get((method, endpoint.split("?")[0]), (None, 404))

    client._request = request
    return client


def _service(image):
    return {"Version": {"Index": 7}, "Spec": {"TaskTemplate": {"ContainerSpec": {"Image": image}}}}


@pytest.fixture
def docker_login(monkeypatch, tmp_path):
    """A `docker login` whose encoding differs between the two base64 alphabets."""
    monkeypatch.setenv("HOME", str(tmp_path))
    (tmp_path / ".docker").mkdir()
    auth = base64.b64encode("bot:p?>~~ÿ:x".encode()).decode()
    (tmp_path / ".docker" / "config.json").write_text(
        json.dumps({"auths": {"registry.local:5000": {"auth": auth}}}))


# ---- Images and registry credentials ------------------------------------------

@pytest.mark.parametrize("image,expected", [
    ("app", "app"),
    ("app:1.0", "app"),
    ("org/app:1.0@sha256:abc", "org/app"),
    ("registry.local:5000/app", "registry.local:5000/app"),
    ("registry.local:5000/org/app:1.0", "registry.local:5000/org/app"),
])
def test_image_repository(image, expected):
    assert split_image_repository(image) == expected


def test_registry_header_is_the_auth_config_the_daemon_decodes(docker_login):
    header = registry_auth_headers("registry.local:5000/app:1.0")["X-Registry-Auth"]
    assert not set(header) & {"+", "/"}
    assert json.loads(base64.urlsafe_b64decode(header)) == {
        "username": "bot", "password": "p?>~~ÿ:x", "serveraddress": "registry.local:5000"}
    assert registry_auth_headers("other.local/app:1.0") == {}


async def test_restart_and_image_update_send_the_same_credentials(docker_login):
    image = "registry.local:5000/app"
    client = _docker_client({
        ("GET", "/services/s_app"): (_service(image), 200),
        ("POST", "/services/s_app/update"): ({}, 200),
    })
    assert (await client.force_update_service("s_app"))[0]
    assert (await client.update_service_image("s_app", "v2.0"))[0]
    restart, update = [kwargs for method, _, kwargs in client.requests if method == "POST"]
    assert restart["headers"] == update["headers"] == registry_auth_headers(image)
    assert update["json"]["TaskTemplate"]["ContainerSpec"]["Image"] == f"{image}:2.0"


# ---- Log streams ---------------------------------------------------------------

def _frame(kind, text):
    payload = text.encode()
    return bytes([kind, 0, 0, 0]) + len(payload).to_bytes(4, "big") + payload


def test_log_lines_from_multiplexed_plain_and_truncated_streams():
    raw = _frame(1, "out\n") + _frame(1, "\n") + _frame(2, "err\n")
    assert list(iter_log_lines(raw)) == [("stdout", "out"), ("stderr", "err")]
    assert list(iter_log_lines(raw + _frame(1, "cut")[:-1])) == [("stdout", "out"), ("stderr", "err")]
    assert list(iter_log_lines(_frame(1, "\n"))) == []
    assert list(iter_log_lines(b"plain one\n\nplain two\n")) == [
        ("stdout", "plain one"), ("stdout", "plain two")]


def test_docker_timestamp_is_split_and_indentation_kept():
    stamp = "2026-01-02T03:04:05.123456789Z"
    assert split_docker_timestamp(f"{stamp}   at foo()") == (stamp, "  at foo()")
    assert split_docker_timestamp("2026 was a good year for logs, really") == (
        None, "2026 was a good year for logs, really")


# ---- Swarm stacks and worker proxy ----------------------------------------------

async def test_stacks_come_from_the_service_labels():
    def service(name, stack=None):
        labels = {"com.docker.stack.namespace": stack} if stack else {}
        return {"ID": name, "Spec": {"Name": name, "Labels": labels}}

    client = _docker_client({("GET", "/services"): (
        [service("a_web", "a"), service("a_db", "a"), service("b_web", "b"), service("alone")], 200)})
    assert await client.get_swarm_stacks() == {"a": ["a_web", "a_db"], "b": ["b_web"]}


async def test_ssh_stack_services_use_a_valid_go_template():
    client = SSHClient(HostConfig(name="h", hostname="h", mode="ssh"))
    commands = []

    async def run(command):
        commands.append(command)
        return ("a\n" if " ls " in command else "a_web\n"), "", 0

    client.run_command = run
    assert await client.get_swarm_stacks() == {"a": ["a_web"]}
    assert all("'{{.Name}}'" in command for command in commands)


async def test_worker_proxy_delegates_image_updates():
    manager = _docker_client()
    manager.update_service_image = AsyncMock(return_value=(True, "updated"))
    proxy = SwarmProxyClient(manager, "node-id-123456", "worker-1")
    assert await proxy.update_service_image("s_app", "1.0") == (True, "updated")


# ---- Local commands -------------------------------------------------------------

async def test_run_exec_kills_a_program_that_outlives_its_timeout():
    started = time.monotonic()
    with pytest.raises(asyncio.TimeoutError):
        await local_shell.run_exec("sleep", "30", timeout=0.1)
    assert time.monotonic() - started < 10
    assert await local_shell.run_exec("sh", "-c", "echo out; echo err >&2; exit 3", timeout=10) == (
        3, "out\n", "err\n")


async def test_gpu_probe_does_not_block_the_event_loop(monkeypatch):
    async def slow(*args, timeout):
        await asyncio.sleep(0)
        raise FileNotFoundError(args[0])

    monkeypatch.setattr(docker_client, "run_exec", slow)
    assert await _docker_client()._get_gpu_metrics() == (None, None, None)


async def test_streaming_accepts_lines_over_the_asyncio_default_limit():
    lines = []
    command = f"{sys.executable} -c \"print('x' * 200000); print('end')\""
    ok, output = await local_shell.run_shell_streaming(command, lines.append)
    assert ok and [len(line) for line in lines] == [200000, 3]
    assert output.endswith("end")


async def test_streaming_stops_on_cancel():
    cancel = asyncio.Event()
    ok, output = await local_shell.run_shell_streaming(
        "echo ready; exec sleep 30", lambda line: cancel.set(), cancel)
    assert not ok
    assert output == f"ready\n{local_shell.CANCELLED_LINE}"


# ---- Background tasks -----------------------------------------------------------

async def test_task_set_forgets_finished_tasks_and_cancels_the_others():
    tasks = TaskSet()
    await tasks.spawn(asyncio.sleep(0))
    await asyncio.sleep(0)
    assert len(tasks) == 0
    task = tasks.spawn(asyncio.sleep(60))
    await tasks.cancel_all()
    assert task.cancelled() and len(tasks) == 0


async def test_error_detector_stop_ends_its_loop(monkeypatch):
    detector = RecurringErrorDetector(logstore=MagicMock())
    monkeypatch.setattr(detector, "_init_zvec", lambda: None)
    await detector.start()
    assert len(detector._tasks) == 1
    await detector.stop()
    assert len(detector._tasks) == 0


async def test_collector_stop_ends_its_loops_before_closing_the_clients():
    collector = Collector.__new__(Collector)
    collector._running = True
    collector._tasks = TaskSet()
    loop_task = collector._tasks.spawn(collector._node_discovery_loop())
    await asyncio.sleep(0)
    client = MagicMock()

    async def close():
        assert loop_task.done()

    client.close = AsyncMock(side_effect=close)
    collector.clients = {"h": client}
    await collector.stop()
    client.close.assert_awaited_once()


def test_registry_drops_the_oldest_finished_actions_only():
    registry = {}
    running = BackgroundAction("running", "build", "app")
    register_action(registry, running)
    for index in range(MAX_FINISHED_ACTIONS + 5):
        action = BackgroundAction(f"a{index}", "build", "app")
        action.status = "completed"
        register_action(registry, action)
    assert len(registry) == MAX_FINISHED_ACTIONS + 1
    assert "running" in registry and "a4" not in registry and "a5" in registry


def test_utcnow_is_naive_utc():
    assert utcnow().tzinfo is None


# ---- Stage runners ----------------------------------------------------------------

@pytest.fixture
def stages(monkeypatch, tmp_path):
    state = PipelineStateManager(data_dir=str(tmp_path))
    llm = MagicMock(handle_failure=AsyncMock())
    monkeypatch.setattr(app_state, "pipeline_state", state)
    monkeypatch.setattr(app_state, "_background_actions", {})
    monkeypatch.setattr(app_state, "_auto_build_state", {})
    monkeypatch.setattr(app_state, "_buildable_cache", {})
    monkeypatch.setattr(app_state, "llm_agent", llm)
    return state, llm


async def _cancelled_build(*args, cancel_event=None, **kwargs):
    cancel_event.set()
    return {"success": False, "output": "cancelled"}


async def test_cancelled_manual_build_is_not_an_incident(stages):
    from backend.stack_actions import start_build
    state, llm = stages
    action = start_build(MagicMock(build=_cancelled_build), "h", "app", "git@x:o/app.git", "1.0")
    await asyncio.wait_for(action.task, timeout=30)
    assert action.status == "cancelled"
    assert state.get_legacy("app")["status"] == "failed"
    llm.handle_failure.assert_not_awaited()


async def test_crashed_manual_build_is_reported(stages):
    from backend.stack_actions import start_build
    state, llm = stages
    deployer = MagicMock(build=AsyncMock(side_effect=RuntimeError("boom")))
    action = start_build(deployer, "h", "app", "git@x:o/app.git", "1.0")
    await asyncio.wait_for(action.task, timeout=30)
    assert action.status == "failed"
    assert action.output_lines == ["RuntimeError: boom"]
    assert state.get_legacy("app")["status"] == "failed"
    llm.handle_failure.assert_awaited_once_with("build", "app", "1.0", "RuntimeError: boom")


async def _run_pipeline(monkeypatch, **stages):
    async def ok(*args, **kwargs):
        return {"success": True, "output": ""}

    deployer = MagicMock(**{"build": ok, "test": ok, "deploy": ok, **stages},
                         _ensure_repo_cloned=AsyncMock(), has_build_config=AsyncMock(return_value=True))
    monkeypatch.setattr(pipeline_runner, "_get_deployer_and_host", lambda: (deployer, "h"))
    before = asyncio.all_tasks()
    assert await pipeline_runner._trigger_pipeline("app", "git@x:o/app.git", version="1.0.0")
    await asyncio.wait_for(asyncio.gather(*(asyncio.all_tasks() - before)), timeout=30)
    return {action.action_type: action for action in app_state._background_actions.values()}


async def test_cancelled_pipeline_build_stops_the_chain_without_an_incident(stages, monkeypatch):
    state, llm = stages
    actions = await _run_pipeline(monkeypatch, build=_cancelled_build)
    assert list(actions) == ["build"]  # no test after it
    assert actions["build"].status == "cancelled"
    assert actions["build"].task is not None  # what the cancel endpoint waits for
    llm.handle_failure.assert_not_awaited()
    assert state.get_legacy("app")["status"] == "failed"


async def test_deploy_that_succeeded_despite_a_late_cancel_is_recorded_as_live(stages, monkeypatch):
    async def deploy(*args, cancel_event=None, **kwargs):
        cancel_event.set()
        return {"success": True, "output": ""}

    state, _ = stages
    actions = await _run_pipeline(monkeypatch, deploy=deploy)
    assert actions["deploy"].status == "completed"
    assert state.get_legacy("app")["deployed_version"] == "1.0.0"


async def test_crashed_pipeline_stage_does_not_stay_running(stages, monkeypatch):
    actions = await _run_pipeline(monkeypatch, test=AsyncMock(side_effect=RuntimeError("boom")))
    assert actions["build"].status == "completed"
    assert actions["test"].status == "failed"
    assert actions["test"].output_lines == ["RuntimeError: boom"]


@pytest.mark.parametrize("module", [
    "backend.stack_actions", "backend.pipeline_runner", "backend.main", "backend.app_state",
    "backend.lifespan", "backend.mcp_server", "backend.routes.stacks"])
def test_modules_around_the_api_can_be_imported_first(module):
    done = subprocess.run([sys.executable, "-c", f"import {module}"], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
