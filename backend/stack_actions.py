"""Manual build, test and deploy actions, shared by the REST routes and MCP.

Both callers validate their own input and pick the deployer; what happens next
(the BackgroundAction, the pipeline state, the failure notification) is here so
the two cannot drift apart. Each start_* function returns the running action.
"""

import asyncio
import traceback
import uuid
from typing import Any, Awaitable, Callable, Dict, Optional

import structlog

from .background_actions import BackgroundAction, register_action
from .deploy_rollback import deploy_stage_with_rollback
from .pipeline_runner import _notify_agent_failure, _set_pipeline

logger = structlog.get_logger()

QA_MANUAL_GATE_REASON = "Manual transition — waiting for user approval after QA"


def _new_action(action_type: str, repo_name: str, host: Optional[str] = None) -> BackgroundAction:
    action = BackgroundAction(str(uuid.uuid4())[:8], action_type, repo_name)
    action.host = host
    register_action(api._background_actions, action)
    return action


async def _run(
    action: BackgroundAction,
    stage: str,
    version: str,
    host_name: str,
    operation: Callable[[], Awaitable[Dict[str, Any]]],
    stage_ids: Dict[str, Optional[str]],
    on_success: Callable[[], None],
) -> None:
    """Run ``operation`` and record its outcome on the action and the pipeline.

    ``stage_ids`` are the action ids written along with a failure.
    """
    repo_name = action.repo_name
    try:
        result = await operation()
        result["host"] = host_name
        action.result = result
        success = bool(result.get("success"))
        cancelled = action.cancel_event.is_set()
        action.status = "cancelled" if cancelled else ("completed" if success else "failed")
        if success:
            on_success()
            return
        error_output = result.get("output", "")
        _set_pipeline(repo_name, stage, "failed", version, log_lines=action.output_lines, **stage_ids)
        # A cancelled action is the operator's doing, not an incident to investigate.
        if cancelled:
            return
    except Exception as e:
        error_output = f"{type(e).__name__}: {e}"
        logger.exception("Background action failed", action_type=action.action_type, repo=repo_name,
                         error=str(e), traceback=traceback.format_exc())
        action.append_output(error_output)
        action.result = {"success": False, "output": error_output,
                         "action": action.action_type, "repo": repo_name}
        action.status = "failed"
        _set_pipeline(repo_name, stage, "failed", version, log_lines=action.output_lines, **stage_ids)
    await _notify_agent_failure(stage, repo_name, version, error_output)


def start_build(
    deployer, host_name: str, repo_name: str, ssh_url: str, version: str,
    branch: Optional[str] = None, tag: Optional[str] = None,
    commit: Optional[str] = None, no_cache: bool = False,
) -> BackgroundAction:
    """Build ``version`` of a stack in the background."""
    action = _new_action("build", repo_name, host_name)
    ids: Dict[str, Optional[str]] = {"build_id": action.id}
    _set_pipeline(repo_name, "build", "running", version, **ids)

    def on_success() -> None:
        _set_pipeline(repo_name, "build", "success", version, log_lines=action.output_lines, **ids)

    action.task = asyncio.create_task(_run(
        action, "build", version, host_name,
        lambda: deployer.build(
            repo_name, ssh_url, version, branch=branch, tag=tag, commit=commit,
            no_cache=no_cache,
            output_callback=action.append_output, cancel_event=action.cancel_event,
        ),
        ids, on_success,
    ))
    return action


def start_test(
    deployer, host_name: str, repo_name: str, ssh_url: str, version: str,
    branch: Optional[str] = None, tag: Optional[str] = None, commit: Optional[str] = None,
) -> BackgroundAction:
    """Run a stack's tests in the background; ``version`` is only for display."""
    action = _new_action("test", repo_name, host_name)
    ids: Dict[str, Optional[str]] = {"test_id": action.id}
    _set_pipeline(repo_name, "test", "running", version, **ids)

    def on_success() -> None:
        _set_pipeline(repo_name, "test", "success", version, log_lines=action.output_lines, **ids)

    action.task = asyncio.create_task(_run(
        action, "test", version, host_name,
        lambda: deployer.test(
            repo_name, ssh_url, branch=branch, tag=tag, commit=commit,
            output_callback=action.append_output, cancel_event=action.cancel_event,
        ),
        ids, on_success,
    ))
    return action


def start_deploy(
    deployer, host_name: str, repo_name: str, ssh_url: str, version: str,
    tag: Optional[str] = None, qa: bool = False,
) -> BackgroundAction:
    """Deploy a stack in the background, to production or to its QA environment.

    A QA deploy occupies the "qa" stage and must not claim the deploy slot,
    otherwise the UI shows production as updated while only the qa- stack moved.
    """
    action = _new_action("qa-deploy" if qa else "deploy", repo_name)
    stage = "qa" if qa else "deploy"
    own_id: Dict[str, Optional[str]] = {f"{stage}_id": action.id}
    # A tag names the version to show, and has no build of its own to link to.
    shown_version = tag.lstrip("v") if tag else version
    build_id = None if tag else api.pipeline_state.get_legacy(repo_name).get("build_action_id")
    _set_pipeline(repo_name, stage, "running", shown_version, build_id=build_id, **own_id)

    def on_success() -> None:
        log = action.output_lines
        if not qa:
            _set_pipeline(repo_name, "done", "success", shown_version, log_lines=log, **own_id)
            return
        # Mark QA success first so current_version is updated, then apply the
        # always-manual gate before the production deploy.
        _set_pipeline(repo_name, "qa", "success", shown_version, log_lines=log, **own_id)
        api.pipeline_state.record_gate(repo_name, "qa_to_deploy", False,
                                       QA_MANUAL_GATE_REASON, version=shown_version)
        _set_pipeline(repo_name, "qa", "gate_rejected", shown_version, log_lines=log, **own_id)

    action.task = asyncio.create_task(_run(
        action, stage, shown_version, host_name,
        # Rolls back to the last good version if post-deploy verification fails
        lambda: deploy_stage_with_rollback(
            deployer, api.pipeline_state, repo_name, ssh_url, version=version, tag=tag, qa=qa,
            output_callback=action.append_output, cancel_event=action.cancel_event,
        ),
        {"deploy_id": None, "qa_id": None, **own_id}, on_success,
    ))
    return action


# Imported last, like pipeline_runner: backend.api is only used at call time.
from . import api  # noqa: E402
