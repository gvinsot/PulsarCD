"""Shared application state: the service instances, registries and caches.

lifespan.py fills the instances in at startup.  Everybody else imports this
module and reads ``app_state.<name>`` at call time: a value bound earlier, with
a module-level ``from .app_state import settings``, would stay None.  Tests
replace the state the same way, by patching backend.app_state.

This module only imports leaf modules (the service classes for type checking
only), so any module can import it without creating a cycle.  Keep it so.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, Optional

from .actions_queue import actions_queue as actions_queue  # queued agent actions
from .background_actions import BackgroundAction

if TYPE_CHECKING:
    from .allowlist import EmailAllowlist
    from .auto_ban import AutoBanWorker
    from .collector import Collector
    from .config import Settings
    from .error_detector import RecurringErrorDetector
    from .github_service import GitHubService
    from .google_auth import GoogleIdTokenVerifier
    from .ip_blocklist import IpBlocklist
    from .llm_agent import LLMAgent
    from .log_store import LogStore
    from .pipeline_state import PipelineStateManager
    from .tag_cleanup import TagCleaner
    from .user_manager import UserManager

# Configuration and services, None until the lifespan hook has run.
settings: Settings = None
logstore: LogStore = None
collector: Collector = None
github_service: GitHubService = None
error_detector: Optional[RecurringErrorDetector] = None
user_manager: Optional[UserManager] = None
email_allowlist: Optional[EmailAllowlist] = None
ip_blocklist: Optional[IpBlocklist] = None
auto_ban_worker: Optional[AutoBanWorker] = None
google_verifier: Optional[GoogleIdTokenVerifier] = None
llm_agent: Optional[LLMAgent] = None
pipeline_state: Optional[PipelineStateManager] = None
tag_cleaner: Optional[TagCleaner] = None

# Running and recent background actions, by action id
_background_actions: Dict[str, BackgroundAction] = {}

# Build config detection (GET /api/stacks/buildable, the pipeline chain)
_buildable_cache: Dict[str, bool] = {}  # {repo_name: has_build_config}

# Pipeline (Auto Build → Test → Deploy)
# {repo_name: {"last_sha": str, "building": bool, "untagged_commits": int}}
_auto_build_state: Dict[str, Dict[str, Any]] = {}
