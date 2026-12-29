"""YAML configuration file loader for PulsarCD.

Loads /data/config.yml with auto-creation of defaults on first boot.
Environment variables override file values when set.
"""

import os
from pathlib import Path
from typing import List, Optional

import structlog
import yaml
from pydantic import BaseModel

logger = structlog.get_logger()


class LLMConfig(BaseModel):
    """LLM provider settings."""
    url: str = "http://vllm-dev-service:8000"
    model: str = "txn545/Qwen3.5-122B-A10B-NVFP4"
    api_key: str = ""
    context_tokens: int = 128000
    max_output_tokens: int = 16384


class MCPServerConfig(BaseModel):
    """MCP server endpoint configuration."""
    name: str = "TicketManager"
    url: str = "http://team-api:3001/api/swarm/mcp"
    api_key: str = ""


# ---------------------------------------------------------------------------
# MCP tool safety policy
# ---------------------------------------------------------------------------

# Tools that are always considered dangerous: they execute commands or mutate
# infrastructure.  They are refused unless ``allow_dangerous_tools`` is set,
# even when listed explicitly in ``allowed_tools``.
#
# This list must cover EVERY tool registered on the privileged MCP server
# (``mcp_actions`` in backend/mcp_server.py, mounted at /ai/actions): each of
# them reaches the Swarm manager over SSH, so a tool missing here is a path to
# arbitrary code execution that prompt injection can steer the agent onto.
# tests/test_security.py pins the two lists together -- add the new tool here
# whenever one is registered on mcp_actions.  DANGEROUS_TOOL_KEYWORDS below is
# no safety net here: "trigger_pipeline", "cancel_action", "container_action",
# "set_transition_config" and "*_stack_env" match none of them.
DANGEROUS_TOOL_NAMES: List[str] = [
    # Node exec is only available to interactive, confirmed admin chats.
    "run_node_command",
    # PulsarCD no longer exposes an MCP shell, but the name stays denied: the
    # agent also talks to MCP servers this repository does not control, and
    # "run_command" is what such a tool is called.
    "run_command",
    "build_stack",
    "deploy_stack",
    # test_stack clones an attacker-suppliable repository on the Swarm manager
    # and runs `bash test.sh`, i.e. the repository's own docker compose "test"
    # target: it is a shell, and no keyword below matches its name.
    "test_stack",
    # Runs the whole build -> test -> deploy chain, so it is a superset of the
    # three tools above.
    "trigger_pipeline",
    # Mutates the git history the pipeline builds from. Retired from the MCP
    # surface (trigger_pipeline tags what it ships) -- kept denied for the same
    # reason as run_command.
    "create_tag",
    # Rewrites the approval gates: switching a transition to "auto" is how an
    # injected instruction would remove the human from the loop.
    "set_transition_config",
    # Aborts a running build or deploy, potentially mid-rollout.
    "cancel_action",
    # Runtime operations on what is already deployed. They no longer go through
    # a shell, but they take a service down or change the image it runs, which
    # is exactly what an injected instruction would ask for. "container_action"
    # matches no keyword below; the other three do, and are named here anyway so
    # an allowlist cannot re-enable them.
    "container_action",
    "place_service_on_node",
    "update_service_image",
    "remove_service",
    "remove_stack",
    # Stack .env access. get_stack_env no longer returns values, but the key
    # names alone map the deployment, and set_stack_env changes what the next
    # deploy runs with.
    "get_stack_env",
    "set_stack_env",
]

# Any tool whose name contains one of these fragments is treated as dangerous.
# Unlike DANGEROUS_TOOL_NAMES, a keyword match can be overridden by naming the
# tool explicitly in ``allowed_tools`` (escape hatch for read-only tools whose
# name happens to contain one of these words).
DANGEROUS_TOOL_KEYWORDS: List[str] = [
    "exec",
    "deploy",
    "build",
    "remove",
    "delete",
    "restart",
]


def is_critical_tool(tool_name: str) -> bool:
    """Return True for tools that can never be reached without an explicit opt-in."""
    name = (tool_name or "").strip().lower()
    if not name:
        return False
    return any(dangerous in name for dangerous in DANGEROUS_TOOL_NAMES)


def is_dangerous_tool(tool_name: str) -> bool:
    """Return True when a tool name looks like a command/mutation tool."""
    name = (tool_name or "").strip().lower()
    if not name:
        return False
    if is_critical_tool(name):
        return True
    return any(keyword in name for keyword in DANGEROUS_TOOL_KEYWORDS)


def tool_denial_reason(
    tool_name: str,
    allowed_tools: Optional[List[str]] = None,
    allow_dangerous_tools: bool = False,
) -> Optional[str]:
    """Evaluate the tool policy for a tool name.

    Args:
        tool_name: Name advertised by the MCP server (or requested by the LLM).
        allowed_tools: Explicit allowlist.  Empty means "every non-dangerous tool".
        allow_dangerous_tools: Master switch for command/mutation tools.

    Returns:
        None when the tool may be used, otherwise a human-readable denial reason.
    """
    name = (tool_name or "").strip()
    if not name:
        return "empty tool name"

    allowlist = {t.strip() for t in (allowed_tools or []) if t and t.strip()}
    explicitly_allowed = name in allowlist

    if allowlist and not explicitly_allowed:
        return "tool is not listed in error_handling.allowed_tools"

    if is_critical_tool(name) and not allow_dangerous_tools:
        return ("tool executes commands or mutates infrastructure and "
                "error_handling.allow_dangerous_tools is disabled")

    if is_dangerous_tool(name) and not allow_dangerous_tools and not explicitly_allowed:
        return ("tool name matches a dangerous-operation keyword "
                "(exec/deploy/build/remove/delete/restart) and "
                "error_handling.allow_dangerous_tools is disabled")

    return None


class ErrorHandlingConfig(BaseModel):
    """LLM error handling instructions."""
    enabled: bool = True
    # MCP tool policy for the LLM agent.  Empty allowed_tools means "every
    # discovered tool that is not dangerous"; dangerous tools additionally
    # require allow_dangerous_tools.  Both fields are optional so existing
    # config.yml files keep loading with safe defaults.
    allowed_tools: List[str] = []
    allow_dangerous_tools: bool = False
    # The built-in, human-confirmed tool has a separate chat-only opt-in.
    # Unset preserves the existing policy on upgrades.
    allow_chat_node_commands: Optional[bool] = None
    instructions: str = (
        "You are a DevOps agent for PulsarCD. You MUST use the available MCP "
        "tools to investigate errors.\n"
        "Investigation tools (PulsarCD):\n"
        "- search_logs: search for errors in recent logs\n"
        "- list_containers: check container status\n"
        "- list_computers: check node health\n"
        "- get_action_status: check the status of a previous action\n\n"
        "IMPORTANT: NEVER call build_stack or deploy_stack directly. "
    )
    on_build_failure: str = (
        "A Docker build has failed. Steps:\n"
        "1. Call search_logs with the project name to find the build logs\n"
        "2. Identify the root cause (code error, Dockerfile, dependency, infra)\n"
        "3. Check the error-handling history below (if present) for prior reports "
        "of the same or similar issue\n"
        "4. If this error was NOT already reported, create a PulsarTeam task "
        "with the diagnosis and corrective actions via the create_task tool\n"
        "5. If a task already exists for this error, do NOT create a duplicate — "
        "instead summarize the current status and whether the issue persists"
    )
    on_test_failure: str = (
        "Tests have failed. Steps:\n"
        "1. Call search_logs to find the specific test errors\n"
        "2. Identify which tests failed and why\n"
        "3. Determine if it is a regression, a flaky test, or an environment issue\n"
        "4. Check the error-handling history below for prior reports of the same issue\n"
        "5. If this error was NOT already reported, create a PulsarTeam task "
        "with the diagnosis and affected tests via the create_task tool\n"
        "6. If a task already exists for this error, do NOT create a duplicate — "
        "summarize the current status instead"
    )
    on_deploy_failure: str = (
        "A deployment has failed. Steps:\n"
        "1. Call list_containers to check the service container status\n"
        "2. Call search_logs to find recent service errors\n"
        "3. Verify the Docker image exists and is accessible\n"
        "4. Check the error-handling history below for prior reports of the same issue\n"
        "5. If this error was NOT already reported, create a PulsarTeam task "
        "with the diagnosis and recommended actions via the create_task tool\n"
        "6. If a task already exists for this error, do NOT create a duplicate — "
        "summarize the current status instead"
    )
    on_recurring_error: str = (
        "A recurring error has been detected. Steps:\n"
        "1. Call search_logs with the error message to determine the scope\n"
        "2. Call list_containers to check the affected services\n"
        "3. Determine if the issue is systemic or isolated to one service\n"
        "4. Check the error-handling history below for prior reports of the same "
        "or similar error pattern\n"
        "5. If this error was NOT already reported, create a PulsarTeam task "
        "with the root cause and severity via the create_task tool\n"
        "6. If a task already exists for this error, do NOT create a duplicate. "
        "If the error appears to no longer be recurring, note that the issue "
        "seems resolved and skip task creation"
    )


class PipelineGatesConfig(BaseModel):
    """LLM instructions for the pipeline transitions in "agent" mode.

    The mode of each project transition alone decides whether the LLM is asked.
    The former ``build_to_test``/``test_to_deploy`` switches are ignored when
    an older config.yml still holds them.
    """
    instructions: str = (
        "You are a DevOps agent that validates CI/CD pipeline transitions. "
        "Analyze the logs from the previous stage and the version to determine "
        "whether it is safe to proceed to the next stage. "
        "You can use MCP tools (including git) to review the code changes "
        "that are about to be deployed. "
        "Respond ONLY with JSON: {\"approve\": true/false, \"reason\": \"...\"}"
    )
    on_build_to_test: str = (
        "The build succeeded. Check the build logs for critical warnings, "
        "review recent code changes via git, and determine whether tests "
        "can be launched safely."
    )
    on_test_to_deploy: str = (
        "Tests have passed. Review the test results, code changes via git, "
        "and determine whether the deployment can proceed safely. "
        "Be especially vigilant about database migrations and API changes."
    )


class TagCleanupConfig(BaseModel):
    """Automatic cleanup of old git tags and Docker registry images."""
    enabled: bool = False
    max_age_days: int = 30
    interval_hours: int = 24
    dry_run: bool = True
    keep_latest_n: int = 5


class PulsarConfig(BaseModel):
    """Top-level configuration loaded from config.yml."""
    llm: LLMConfig = LLMConfig()
    mcp_servers: List[MCPServerConfig] = [
        MCPServerConfig(),
        MCPServerConfig(name="pulsarteam", url="http://team-api:3001/api/swarm/mcp"),
    ]
    error_handling: ErrorHandlingConfig = ErrorHandlingConfig()
    pipeline_gates: PipelineGatesConfig = PipelineGatesConfig()
    tag_cleanup: TagCleanupConfig = TagCleanupConfig()


def _apply_env_overrides(config: PulsarConfig) -> PulsarConfig:
    """Override config file values with environment variables when set."""
    vllm_url = os.environ.get("PULSARCD_VLLM_URL")
    if vllm_url:
        config.llm.url = vllm_url

    ai_model = os.environ.get("PULSARCD_AI__MODEL")
    if ai_model:
        config.llm.model = ai_model

    llm_context = os.environ.get("PULSARCD_LLM__CONTEXT_TOKENS")
    if llm_context:
        try:
            config.llm.context_tokens = int(llm_context)
        except ValueError:
            logger.warning("Invalid PULSARCD_LLM__CONTEXT_TOKENS", value=llm_context)

    llm_max_output = os.environ.get("PULSARCD_LLM__MAX_OUTPUT_TOKENS")
    if llm_max_output:
        try:
            config.llm.max_output_tokens = int(llm_max_output)
        except ValueError:
            logger.warning("Invalid PULSARCD_LLM__MAX_OUTPUT_TOKENS", value=llm_max_output)

    # Tag cleanup overrides
    tag_cleanup_enabled = os.environ.get("PULSARCD_TAG_CLEANUP_ENABLED")
    if tag_cleanup_enabled is not None:
        config.tag_cleanup.enabled = tag_cleanup_enabled.lower() in ("1", "true", "yes")

    tag_cleanup_dry_run = os.environ.get("PULSARCD_TAG_CLEANUP_DRY_RUN")
    if tag_cleanup_dry_run is not None:
        config.tag_cleanup.dry_run = tag_cleanup_dry_run.lower() in ("1", "true", "yes")

    tag_cleanup_max_age = os.environ.get("PULSARCD_TAG_CLEANUP_MAX_AGE_DAYS")
    if tag_cleanup_max_age:
        try:
            config.tag_cleanup.max_age_days = int(tag_cleanup_max_age)
        except ValueError:
            logger.warning("Invalid PULSARCD_TAG_CLEANUP_MAX_AGE_DAYS", value=tag_cleanup_max_age)

    tag_cleanup_interval = os.environ.get("PULSARCD_TAG_CLEANUP_INTERVAL_HOURS")
    if tag_cleanup_interval:
        try:
            config.tag_cleanup.interval_hours = int(tag_cleanup_interval)
        except ValueError:
            logger.warning("Invalid PULSARCD_TAG_CLEANUP_INTERVAL_HOURS", value=tag_cleanup_interval)

    tag_cleanup_keep = os.environ.get("PULSARCD_TAG_CLEANUP_KEEP_LATEST_N")
    if tag_cleanup_keep:
        try:
            config.tag_cleanup.keep_latest_n = int(tag_cleanup_keep)
        except ValueError:
            logger.warning("Invalid PULSARCD_TAG_CLEANUP_KEEP_LATEST_N", value=tag_cleanup_keep)

    return config


def load_config_file(data_dir: str = "/data") -> PulsarConfig:
    """Load configuration from YAML file, creating defaults if absent.

    Environment variable overrides are only applied on first boot (when no
    config.yml exists yet) to seed sensible defaults.  Once the file has been
    saved — either automatically on first boot or explicitly through the UI —
    its values are the source of truth so that user changes persist across
    container restarts.

    Args:
        data_dir: Directory containing config.yml

    Returns:
        Parsed PulsarConfig (env-overridden only on first boot)
    """
    config_path = Path(data_dir) / "config.yml"

    if config_path.exists():
        try:
            raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
            config = PulsarConfig(**raw)
            logger.info("Config file loaded", path=str(config_path))
        except Exception as e:
            logger.error("Failed to parse config file, using defaults",
                         path=str(config_path), error=str(e))
            config = PulsarConfig()
        # Existing file → respect saved values, no env overrides
        return config
    else:
        # First boot: apply env overrides to seed the initial config,
        # then persist so future restarts use the file as source of truth.
        config = _apply_env_overrides(PulsarConfig())
        try:
            config_path.parent.mkdir(parents=True, exist_ok=True)
            config_path.write_text(
                yaml.dump(config.model_dump(), default_flow_style=False, allow_unicode=True, sort_keys=False),
                encoding="utf-8",
            )
            logger.info("Default config file created", path=str(config_path))
        except Exception as e:
            logger.warning("Could not write default config file",
                           path=str(config_path), error=str(e))

    return config


def save_config_file(config: PulsarConfig, data_dir: str = "/data") -> None:
    """Save configuration to YAML file.

    Args:
        config: Configuration to save
        data_dir: Directory containing config.yml
    """
    config_path = Path(data_dir) / "config.yml"
    try:
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(
            yaml.dump(config.model_dump(), default_flow_style=False, allow_unicode=True, sort_keys=False),
            encoding="utf-8",
        )
        logger.info("Config file saved", path=str(config_path))
    except Exception as e:
        logger.error("Failed to save config file", path=str(config_path), error=str(e))
        raise
