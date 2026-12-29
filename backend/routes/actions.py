"""Manual build, test and deploy actions: start, status, logs and cancellation.

/api/stacks/build|deploy|test and /api/stacks/actions/*.  The status, log and
cancel routes serve every BackgroundAction, pipeline and preview ones too.

App state is read from backend.app_state at call time, as ``app_state.<name>``
(see backend/routes/__init__.py).
"""

import asyncio
import json
import re
from typing import Any, Dict, Optional

import structlog
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import StreamingResponse

from shared.clock import utcnow

from .. import run_history
from ..background_actions import BackgroundAction
from ..pipeline_runner import _get_build_deployer, _set_pipeline
from .. import stack_actions
from .. import app_state, pipeline_runner

logger = structlog.get_logger()

router = APIRouter()


def _started(action: BackgroundAction) -> Dict[str, Any]:
    return {"action_id": action.id, "action_type": action.action_type, "repo": action.repo_name}


async def _validate_refs(repo_name: str, ssh_url: str, branch: Optional[str], commit: Optional[str]) -> None:
    """Refuse (400) a branch or commit that GitHub does not know."""
    match = re.search(r'[:/]([^/]+)/[^/]+\.git$', ssh_url or "")
    if not match:
        return
    owner = match.group(1)
    if branch:
        is_valid, error_msg = await app_state.github_service.validate_branch(owner, repo_name, branch)
        if not is_valid:
            raise HTTPException(status_code=400, detail=error_msg)
    if commit:
        if not re.match(r'^[a-fA-F0-9]{7,40}$', commit):
            raise HTTPException(status_code=400, detail=f"Invalid commit hash format: '{commit}'. Expected 7-40 hexadecimal characters.")
        is_valid, error_msg = await app_state.github_service.validate_commit(owner, repo_name, commit)
        if not is_valid:
            raise HTTPException(status_code=400, detail=error_msg)


@router.post("/api/stacks/build")
async def build_stack(
    repo_name: str = Query(..., description="Repository name"),
    ssh_url: str = Query(..., description="SSH URL for cloning"),
    version: str = Query(default="1.0", description="Version tag"),
    branch: str = Query(default=None, description="Branch name to build from"),
    tag: str = Query(default=None, description="Git tag to build from (e.g., v1.0.5)"),
    commit: str = Query(default=None, description="Specific commit hash to build from"),
    no_cache: bool = Query(default=False, description="Force fresh build without Docker cache"),
):
    """Build a stack from a GitHub repository. Runs in background, returns action ID."""
    if not app_state.github_service.is_configured():
        raise HTTPException(status_code=400, detail="GitHub integration not configured")

    # If tag is provided, derive version from it
    if tag:
        if not re.match(r'^v?\d+(\.\d+){1,2}$', tag):
            raise HTTPException(status_code=400, detail=f"Invalid tag format: '{tag}'. Expected format: vX.X.X")
        version = tag.lstrip('v')

    await _validate_refs(repo_name, ssh_url, branch, commit)

    deployer, host_name = await _get_build_deployer(repo_name)

    run_history.set_commit(commit)
    action = stack_actions.start_build(deployer, host_name, repo_name, ssh_url, version,
                                       branch=branch, tag=tag, commit=commit, no_cache=no_cache)
    return _started(action)


@router.post("/api/stacks/deploy")
async def deploy_stack(
    repo_name: str = Query(..., description="Repository name"),
    ssh_url: str = Query(..., description="SSH URL for cloning"),
    version: str = Query(default="1.0", description="Version tag"),
    tag: str = Query(default=None, description="Specific tag to deploy (format: vX.X.X)"),
    qa: bool = Query(default=False, description="Deploy to the isolated QA environment (stack prefixed 'qa-')"),
):
    """Deploy a stack from a GitHub repository. Runs in background, returns action ID."""
    if not app_state.github_service.is_configured():
        raise HTTPException(status_code=400, detail="GitHub integration not configured")

    if tag:
        if not re.match(r'^v?\d+(\.\d+){0,2}$', tag):
            raise HTTPException(
                status_code=400,
                detail=f"Invalid tag format: '{tag}'. Expected format: vX.X.X (e.g., v1.0.5) or X.X.X"
            )

    deployer, host_name = pipeline_runner._get_deployer_and_host()

    action = stack_actions.start_deploy(deployer, host_name, repo_name, ssh_url, version, tag=tag, qa=qa)
    return _started(action)


@router.post("/api/stacks/test")
async def test_stack(
    repo_name: str = Query(..., description="Repository name"),
    ssh_url: str = Query(..., description="SSH URL for cloning"),
    branch: str = Query(default=None, description="Branch name to test from"),
    tag: str = Query(default=None, description="Git tag to test from (e.g., v1.0.5)"),
    commit: str = Query(default=None, description="Specific commit hash to test from"),
):
    """Run tests for a stack. Runs in background, returns action ID."""
    if not app_state.github_service.is_configured():
        raise HTTPException(status_code=400, detail="GitHub integration not configured")

    if tag:
        if not re.match(r'^v?\d+(\.\d+){1,2}$', tag):
            raise HTTPException(status_code=400, detail=f"Invalid tag format: '{tag}'. Expected format: vX.X.X")

    await _validate_refs(repo_name, ssh_url, branch, commit)

    deployer, host_name = await _get_build_deployer(repo_name)

    # Use tag version if provided, otherwise keep previous version
    version = tag.lstrip('v') if tag else app_state.pipeline_state.get_legacy(repo_name).get("version", "")
    action = stack_actions.start_test(deployer, host_name, repo_name, ssh_url, version,
                                      branch=branch, tag=tag, commit=commit)
    return _started(action)


@router.get("/api/stacks/actions/{action_id}/status")
async def get_action_status(action_id: str) -> Dict[str, Any]:
    """Get the status of a background build/deploy/test action."""
    action = app_state._background_actions.get(action_id)
    if action:
        response = {
            "action_id": action.id,
            "action_type": action.action_type,
            "repo": action.repo_name,
            "status": action.status,
            "started_at": action.started_at.isoformat(),
            "elapsed_seconds": (utcnow() - action.started_at).total_seconds(),
        }
        if action.result:
            response["result"] = action.result
        return response

    # Fallback: reconstruct minimal status from persisted pipeline state
    if app_state.pipeline_state:
        for repo_name, entry in app_state.pipeline_state.items():
            for stage_name, stage in entry.stages.items():
                if stage.action_id == action_id:
                    return {
                        "action_id": action_id,
                        "action_type": stage_name,
                        "repo": repo_name,
                        "status": stage.status if stage.status and stage.status != "idle" else "unknown",
                        "restored": True,
                    }

    raise HTTPException(status_code=404, detail="Action not found")


@router.get("/api/stacks/actions/{action_id}/logs")
async def get_action_logs(
    action_id: str,
    offset: int = Query(default=0, ge=0, description="Line offset to start from"),
) -> Dict[str, Any]:
    """Get the streaming logs of a background build/deploy action.

    Falls back to persisted pipeline state logs when the action is no
    longer in memory (e.g. after a server restart).
    """
    action = app_state._background_actions.get(action_id)
    if action:
        lines = action.output_lines[offset:]
        return {
            "action_id": action.id,
            "status": action.status,
            "lines": lines,
            "offset": offset,
            "total_lines": len(action.output_lines),
        }

    # Fallback: look up the action_id in persisted pipeline state
    if app_state.pipeline_state:
        for repo_name, entry in app_state.pipeline_state.items():
            for stage_name, stage in entry.stages.items():
                if stage.action_id == action_id and stage.last_log:
                    lines = stage.last_log[offset:]
                    return {
                        "action_id": action_id,
                        "status": stage.status or "completed",
                        "lines": lines,
                        "offset": offset,
                        "total_lines": len(stage.last_log),
                        "restored": True,
                    }

    raise HTTPException(status_code=404, detail="Action not found")


@router.post("/api/stacks/actions/{action_id}/logs/themes")
async def group_action_test_themes(action_id: str, request: Request) -> Dict[str, Any]:
    """Suggest themes for parsed test metadata using the configured LLM."""
    from ..test_log_themes import MAX_THEME_PAYLOAD_BYTES, ThemeGroupingError, group_test_themes

    action = await get_action_status(action_id)
    if action["action_type"] != "test":
        raise HTTPException(status_code=400, detail="Themes are only available for test actions")

    # Allow JSON escaping overhead while bounding the request before parsing it.
    raw = bytearray()
    async for chunk in request.stream():
        raw.extend(chunk)
        if len(raw) > MAX_THEME_PAYLOAD_BYTES * 6 + 4096:
            raise HTTPException(status_code=400, detail="Test metadata is too large to group at once")
    try:
        body = json.loads(raw)
    except (ValueError, RecursionError):
        raise HTTPException(status_code=400, detail="A valid JSON object with entries is required")
    if not isinstance(body, dict) or "entries" not in body:
        raise HTTPException(status_code=400, detail="A JSON object with entries is required")

    try:
        return await group_test_themes(body["entries"])
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except ThemeGroupingError:
        raise HTTPException(status_code=503, detail="Test theme grouping is unavailable. Try again later.")


@router.get("/api/stacks/actions/{action_id}/logs/stream")
async def stream_action_logs(
    action_id: str,
    offset: int = Query(default=0, ge=0, description="Line offset to start from"),
):
    """Stream logs of a background action via Server-Sent Events."""
    action = app_state._background_actions.get(action_id)
    if not action:
        raise HTTPException(status_code=404, detail="Action not found")

    # One frame per line, deliberately: a cached older frontend only knows the
    # "line" type, and batching would make it silently drop every log line.
    # The client batches the DOM writes instead. Yield to the event loop every
    # _YIELD_EVERY lines so dumping a large backlog does not stall the server.
    _YIELD_EVERY = 500

    async def event_generator():
        cursor = offset
        while True:
            # Send any new lines
            if cursor < len(action.output_lines):
                pending = action.output_lines[cursor:]
                cursor += len(pending)
                for index, line in enumerate(pending, start=1):
                    data = json.dumps({"type": "line", "line": line})
                    yield f"data: {data}\n\n"
                    if index % _YIELD_EVERY == 0:
                        await asyncio.sleep(0)

            # If action is done, send final status and close
            if action.status != "running":
                data = json.dumps({"type": "done", "status": action.status})
                yield f"data: {data}\n\n"
                return

            # Clear before waiting; re-check after clear to avoid race
            action.new_line_event.clear()
            if cursor < len(action.output_lines) or action.status != "running":
                continue
            try:
                await asyncio.wait_for(action.new_line_event.wait(), timeout=15.0)
            except asyncio.TimeoutError:
                yield ": keepalive\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.post("/api/stacks/actions/{action_id}/cancel")
async def cancel_action(action_id: str) -> Dict[str, Any]:
    """Cancel a running background build/deploy action."""
    action = app_state._background_actions.get(action_id)
    if not action:
        raise HTTPException(status_code=404, detail="Action not found")
    
    if action.status != "running":
        return {"success": False, "message": f"Action is already {action.status}"}
    
    action.cancel_event.set()
    action.append_output("[Cancellation requested...]")
    
    # Wait briefly for the task to acknowledge cancellation
    try:
        if action.task is not None:
            await asyncio.wait_for(asyncio.shield(action.task), timeout=5)
    except (asyncio.TimeoutError, asyncio.CancelledError):
        pass
    except Exception as e:
        logger.warning("Error while waiting for action cancellation",
                       action_id=action_id, error=str(e))

    if action.status == "running":
        action.status = "cancelled"

    # Update pipeline state so UI reflects cancellation immediately.
    # A QA deployment runs as a "qa-deploy" action but is the "qa" pipeline stage.
    stage = "qa" if action.action_type == "qa-deploy" else action.action_type
    kwargs = {f"{stage}_id": action_id} if stage in ("build", "test", "qa", "deploy") else {}
    _set_pipeline(
        action.repo_name,
        stage,
        "failed",
        app_state.pipeline_state.get_legacy(action.repo_name).get("version", ""),
        log_lines=action.output_lines,
        **kwargs,
    )

    return {"success": True, "message": "Action cancelled"}
