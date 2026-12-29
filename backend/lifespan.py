"""Startup and shutdown of the application: builds the services in app_state."""

import asyncio
import os
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI

from . import app_state, mcp_mount, notifier, run_history
from .actions_queue import actions_queue
from .allowlist import EmailAllowlist
from .auto_ban import AutoBanWorker
from .collector import Collector
from .config import load_config
from .github_service import GitHubService, close_shared_ssh_clients
from .google_auth import GoogleIdTokenVerifier
from .ip_blocklist import IpBlocklist
from .log_store import LogStore
from .pipeline_runner import (
    _auto_build_poll_interval,
    _github_webhook_secret,
    _run_history_log_source,
    auto_build_poller,
)
from .pipeline_state import PipelineStateManager

logger = structlog.get_logger()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan handler."""
    # Startup
    logger.info("Starting PulsarCD API")

    app_state.settings = load_config()
    if not app_state.settings.auth.agent_keys:
        logger.warning(
            "No per-agent keys configured: the whole fleet shares a single "
            "agent key, so compromising one agent grants access to every "
            "agent endpoint. Set PULSARCD_AUTH__AGENT_KEYS to a JSON object "
            "mapping each agent_id to its own key."
        )
    app_state.logstore = LogStore(app_state.settings.victorialogs)

    # Initialize persistent pipeline state
    app_state.pipeline_state = PipelineStateManager.get_instance(app_state.settings.data_dir)
    logger.info("Pipeline state manager initialized", data_dir=app_state.settings.data_dir)
    # Survive restarts: reload queued agent actions, fail interrupted ones.
    actions_queue.enable_persistence(f"{app_state.settings.data_dir}/actions_queue.json")

    # Google sign-in: who Google says you are, then whether you are allowed in.
    app_state.google_verifier = GoogleIdTokenVerifier(app_state.settings.auth.google_client_id)
    app_state.email_allowlist = EmailAllowlist(
        path=f"{app_state.settings.data_dir}/allowed_emails.json",
        admins=app_state.settings.auth.google_admins,
        viewers=app_state.settings.auth.google_viewers,
    )
    # Addresses refused by the edge proxy (Security > Blocked at the edge).
    app_state.ip_blocklist = IpBlocklist(path=f"{app_state.settings.data_dir}/blocked_ips.json")
    if not app_state.settings.auth.edge_key:
        logger.warning(
            "PULSARCD_AUTH__EDGE_KEY is not set: the edge cannot poll the IP "
            "blocklist, so blocking an address from the Security view has no "
            "effect. Set the same value here and in the edge's "
            "providers.http.headers."
        )
    elif app_state.ip_blocklist.targets():
        logger.info("Edge blocklist enforced", count=len(app_state.ip_blocklist.targets()))

    if not app_state.google_verifier.enabled:
        logger.warning(
            "PULSARCD_AUTH__GOOGLE_CLIENT_ID is not set: Google sign-in is "
            "disabled and only the break-glass administrator can sign in."
        )
    elif not app_state.email_allowlist.admin_count():
        logger.warning(
            "Google sign-in is configured but no address has the admin role: "
            "set PULSARCD_AUTH__GOOGLE_ADMINS, or nobody will be able to "
            "administer the deployment through Google."
        )

    # Break-glass local administrator (usually absent, see user_manager).
    from .user_manager import UserManager
    app_state.user_manager = UserManager(path=f"{app_state.settings.data_dir}/users.json")
    if not app_state.user_manager.enabled and not app_state.google_verifier.enabled:
        logger.error(
            "No sign-in method is available: set PULSARCD_AUTH__GOOGLE_CLIENT_ID "
            "(plus PULSARCD_AUTH__GOOGLE_ADMINS) or PULSARCD_AUTH__PASSWORD."
        )

    # Wait for VictoriaLogs (DNS / service start) before anything reads it
    max_retries = 30
    retry_delay = 2
    for attempt in range(max_retries):
        try:
            await app_state.logstore.initialize()
            break
        except Exception as e:
            if attempt < max_retries - 1:
                logger.warning(
                    "VictoriaLogs not ready, retrying...",
                    attempt=attempt + 1,
                    max_retries=max_retries,
                    error=str(e),
                )
                await asyncio.sleep(retry_delay)
            else:
                logger.error("Failed to connect to VictoriaLogs after retries", error=str(e))
                raise

    app_state.collector = Collector(app_state.settings, app_state.logstore)
    await app_state.collector.start()

    await run_history.recorder.attach(app_state.logstore, app_state.settings, log_source=_run_history_log_source)
    # Outbound notifications (ntfy / webhook / e-mail); a no-op when unset.
    notifier.configure(getattr(app_state.settings, "notify", None))

    if app_state.settings.autoban.enabled and app_state.settings.auth.edge_key:
        app_state.auto_ban_worker = AutoBanWorker(
            app_state.logstore, app_state.ip_blocklist, app_state.settings.autoban,
            checkpoint_path=f"{app_state.settings.data_dir}/autoban_checkpoint.json")
        if app_state.auto_ban_worker.start():
            logger.info("Automatic edge bans enabled", duration_seconds=app_state.settings.autoban.duration_seconds)
        else:
            app_state.auto_ban_worker = None
    elif app_state.settings.autoban.enabled:
        logger.warning("Automatic edge bans disabled: PULSARCD_AUTH__EDGE_KEY is missing")

    # Initialize GitHub service
    app_state.github_service = GitHubService(app_state.settings.github)

    # Reconcile existing .env files and SSH material immediately, then every
    # minute. Editor writes are backed up synchronously before replacement.
    recovery_task = None
    if os.environ.get("PULSARCD_BACKUP__ENABLED", "false").lower() == "true":
        from .recovery import monitor, status as recovery_status
        recovery_status["enabled"] = True
        recovery_task = asyncio.create_task(monitor(app_state.settings.github))

    # Initialize LLM agent for error handling (replaces Swarm API notifications)
    if app_state.settings.pulsar_config:
        try:
            from .llm_agent import LLMAgent
            app_state.llm_agent = LLMAgent(
                config=app_state.settings.pulsar_config,
                mcp_api_key=app_state.settings.mcp.api_key,
                data_dir=app_state.settings.data_dir,
            )
            logger.info("LLM agent initialized for error handling")
        except Exception as e:
            logger.warning("Failed to initialize LLM agent", error=str(e))

    # Start recurring error detector (always — LLM agent notifications are optional
    # but the detection and history still run)
    from .error_detector import RecurringErrorDetector
    app_state.error_detector = RecurringErrorDetector(
        logstore=app_state.logstore,
        llm_agent=app_state.llm_agent,
        github_service=app_state.github_service,
        pipeline_state=app_state.pipeline_state,
    )
    await app_state.error_detector.start()
    logger.info("Recurring error detector started")

    # Start auto-build poller
    auto_build_task = None
    if app_state.github_service.is_configured():
        auto_build_task = asyncio.create_task(auto_build_poller())
        logger.info("Auto-build poller started", interval=f"{_auto_build_poll_interval()}s",
                    webhook=bool(_github_webhook_secret()))

    # Start tag cleanup background task
    if app_state.settings.pulsar_config and app_state.github_service.is_configured():
        from .tag_cleanup import TagCleaner
        app_state.tag_cleaner = TagCleaner(
            cleanup_config=app_state.settings.pulsar_config.tag_cleanup,
            github_service=app_state.github_service,
            registry_url=app_state.settings.github.registry_url or "",
            registry_username=app_state.settings.github.registry_username or "",
            registry_password=app_state.settings.github.registry_password or "",
        )
        app_state.tag_cleaner.start()

    # Preview environments: TTL cleanup of stale branch previews
    from .preview_routes import start_cleanup as _start_preview_cleanup
    _start_preview_cleanup()

    # Log MCP API key for configuration
    if mcp_mount.available and app_state.settings.mcp.enabled:
        logger.info("MCP server enabled")
        async with mcp_mount.run_sessions():
            yield
    else:
        if not mcp_mount.available:
            logger.warning("MCP server not available", error=mcp_mount.import_error)
        yield

    # Shutdown
    logger.info("Shutting down PulsarCD API")
    if app_state.auto_ban_worker:
        await app_state.auto_ban_worker.stop()
        app_state.auto_ban_worker = None
    if recovery_task:
        recovery_task.cancel()
        try:
            await recovery_task
        except asyncio.CancelledError:
            pass
    if app_state.tag_cleaner:
        await app_state.tag_cleaner.stop()
    from .preview_routes import stop_cleanup as _stop_preview_cleanup
    await _stop_preview_cleanup()
    if app_state.error_detector:
        await app_state.error_detector.stop()
    if auto_build_task:
        auto_build_task.cancel()
        try:
            await auto_build_task
        except asyncio.CancelledError:
            pass
    await notifier.get_notifier().close()
    await app_state.collector.stop()
    try:
        # Flush pending run-history writes before the client closes.
        await asyncio.wait_for(run_history.recorder.drain(), timeout=10)
    except Exception as e:
        logger.warning("Pipeline run history: pending writes not flushed", error=str(e))
    await app_state.logstore.close()
    await app_state.github_service.close()
    await close_shared_ssh_clients()
    if app_state.llm_agent:
        await app_state.llm_agent.close()
