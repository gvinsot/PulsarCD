"""Optional MCP servers: their import, mounts and session managers.

PulsarCD still runs when the MCP servers cannot be imported: ``available`` is
then False and ``import_error`` says why.
"""

from contextlib import asynccontextmanager

from fastapi import FastAPI

try:
    from .mcp_server import mcp_read, mcp_actions, get_mcp_read_app, get_mcp_actions_app
    from .mcp_auth import MCPAuthMiddleware
    available = True
    import_error = ""
except Exception as exc:
    # Python unbinds an "except ... as" name when the block ends, so the
    # lifespan hook could not read it later: keep the message in its own name.
    available = False
    import_error = str(exc)


# Mount MCP servers with authentication middleware
# Read MCP: /ai/mcp (stacks, containers, hosts, logs, tags, pipeline state,
#                    action status/logs, health summary)
# Actions MCP: /ai/actions/mcp (trigger_pipeline, build/test/deploy_stack,
#                    set_transition_config, cancel_action, get/set_stack_env,
#                    container_action, update_service_image, remove_service,
#                    remove_stack). Every tool added here must also be listed in
#                    config_file.DANGEROUS_TOOL_NAMES.
def mount(app: FastAPI) -> None:
    """Mount the MCP servers; /ai/actions first, since /ai matches it too."""
    if available:
        app.mount("/ai/actions", MCPAuthMiddleware(get_mcp_actions_app(), require_admin=True))
        app.mount("/ai", MCPAuthMiddleware(get_mcp_read_app(), require_admin=False))


@asynccontextmanager
async def run_sessions():
    """Run both MCP session managers for the duration of the context."""
    async with mcp_read.session_manager.run(), mcp_actions.session_manager.run():
        yield
