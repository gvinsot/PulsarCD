"""Persistent pipeline state singleton for PulsarCD.

Tracks each pipeline step's state, desired version, current version,
and last log per repository. State is persisted to a JSON file on the
data volume alongside settings.

Pipeline runs themselves are asyncio tasks inside the backend process, so they
do not survive a restart.  On load, any stage still marked ``running`` is
therefore marked ``failed`` with a ``status_reason`` explaining that the run was
interrupted, instead of showing a spinner forever.

Only a missing file starts an empty state.  A corrupt or unreadable one raises
a PipelineStateError, which stops the backend from starting: carrying on empty
would drop the "manual" gates holding production deploys back, and the next
save would overwrite the file.

A failed save of run progress is only logged. A failed save of a transition
config raises PipelineStateWriteError and leaves the previous config in place:
reporting an unsaved "manual" gate as saved would let the next restart bring
automatic deploys back.
"""

import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import structlog

from .durable_json import atomic_write_json, unique_object

logger = structlog.get_logger()

# Maximum log lines stored per stage (persisted to disk for post-restart access)
_MAX_LOG_LINES = 500

# Sentinel for set_pipeline's optional IDs
_UNSET = object()

# Transitions followed by a deploy, whose convergence wait can be tuned.
CONVERGE_TIMEOUT_TRANSITIONS = frozenset({"test_to_deploy", "qa_to_deploy"})
# Upper bound for a custom convergence timeout: one day.
MAX_CONVERGE_TIMEOUT = 86400

_TRANSITION_MODES = ("auto", "auto_with_success", "agent", "manual")
_TRANSITION_OPTIONS: Dict[str, Dict[str, type]] = {
    "version_to_build": {"multi_arch": bool, "platforms": str},
    "build_to_test": {},
    "test_to_deploy": {"qa_enabled": bool, "converge_timeout": int},
    "qa_to_deploy": {"converge_timeout": int},
}


def _validate_transition_configs(configs: Any) -> None:
    """Only unconfigured transitions may inherit the runner's default mode."""
    if not isinstance(configs, dict):
        raise ValueError("transition_configs must be an object")
    for transition, config in configs.items():
        if transition not in _TRANSITION_OPTIONS:
            raise ValueError("unknown transition in transition_configs")
        path = f"transition_configs.{transition}"
        if not isinstance(config, dict) or config.get("mode") not in _TRANSITION_MODES:
            raise ValueError(f"{path} requires a valid mode")
        for key, value in config.items():
            if key == "mode":
                continue
            # Older files retain unused review settings on these transitions.
            if transition in ("build_to_test", "test_to_deploy") and key.startswith("swiftproof_"):
                continue
            expected = _TRANSITION_OPTIONS[transition].get(key)
            if expected is None:
                raise ValueError(f"unknown option in {path}")
            # bool is an int subclass but is never a valid timeout.
            if type(value) is not expected:
                raise ValueError(f"{path}.{key} must be a {expected.__name__}")
            if key == "converge_timeout" and not 1 <= value <= MAX_CONVERGE_TIMEOUT:
                raise ValueError(f"{path}.{key} is out of range")


def _reject_json_constant(value: str) -> None:
    # Python's JSON decoder also accepts NaN and infinities by default.
    raise ValueError(f"invalid JSON number: {value}")


def normalize_converge_timeout(value: Any) -> Optional[int]:
    """Return a valid convergence timeout in seconds, or None for the default.

    Accepts ints and digit strings; empty, zero, negative, non-numeric or
    boolean values mean "use the default". Values above MAX_CONVERGE_TIMEOUT
    are clamped.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str):
        value = value.strip()
        if not value.isdigit():
            return None
    elif isinstance(value, float) and not value.is_integer():
        return None
    try:
        seconds = int(value)
    except (TypeError, ValueError):
        return None
    if seconds <= 0:
        return None
    return min(seconds, MAX_CONVERGE_TIMEOUT)

# Recorded on a run the backend found "running" at startup (see module doc).
INTERRUPTED_REASON = (
    "Interrupted: the PulsarCD backend restarted while this stage was running"
)


class PipelineStateError(RuntimeError):
    """The pipeline state file could not be loaded or saved."""


class PipelineStateCorruptError(PipelineStateError):
    """The file was read, but does not hold a valid pipeline state."""


class PipelineStateReadError(PipelineStateError):
    """The file could not be read (permissions, failing volume, ...)."""


class PipelineStateWriteError(PipelineStateError):
    """The state could not be written; the previous file is intact."""


class StageState:
    """State for a single pipeline stage (build / test / deploy)."""

    __slots__ = (
        "status", "desired_version", "current_version",
        "last_log", "action_id", "updated_at",
    )

    def __init__(
        self,
        status: str = "idle",
        desired_version: Optional[str] = None,
        current_version: Optional[str] = None,
        last_log: Optional[List[str]] = None,
        action_id: Optional[str] = None,
        updated_at: Optional[str] = None,
    ):
        self.status = status
        self.desired_version = desired_version
        self.current_version = current_version
        self.last_log = last_log or []
        self.action_id = action_id
        self.updated_at = updated_at or datetime.now(timezone.utc).isoformat()

    def to_dict(self) -> dict:
        return {
            "status": self.status,
            "desired_version": self.desired_version,
            "current_version": self.current_version,
            "last_log": self.last_log,
            "action_id": self.action_id,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "StageState":
        last_log = data.get("last_log", [])
        if not isinstance(last_log, list) or not all(isinstance(line, str) for line in last_log):
            raise ValueError("stage last_log must be a list of strings")
        return cls(
            status=data.get("status", "idle"),
            desired_version=data.get("desired_version"),
            current_version=data.get("current_version"),
            last_log=last_log,
            action_id=data.get("action_id"),
            updated_at=data.get("updated_at"),
        )


class GateDecision:
    """Record of a single gate evaluation."""

    __slots__ = ("transition", "approved", "reason", "timestamp", "version")

    def __init__(
        self,
        transition: str,
        approved: bool,
        reason: str,
        timestamp: Optional[str] = None,
        version: Optional[str] = None,
    ):
        self.transition = transition
        self.approved = approved
        self.reason = reason
        self.timestamp = timestamp or datetime.now(timezone.utc).isoformat()
        self.version = version

    def to_dict(self) -> dict:
        return {
            "transition": self.transition,
            "approved": self.approved,
            "reason": self.reason,
            "timestamp": self.timestamp,
            "version": self.version,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "GateDecision":
        return cls(
            transition=data.get("transition", ""),
            approved=data.get("approved", True),
            reason=data.get("reason", ""),
            timestamp=data.get("timestamp"),
            version=data.get("version"),
        )


# Maximum gate decisions kept per pipeline entry
_MAX_GATE_DECISIONS = 10


class PipelineEntry:
    """Pipeline state for a single repository."""

    # The "qa" stage is optional and only used when the test_to_deploy transition
    # has qa_enabled=true. It always exists in state but stays idle when disabled.
    STAGES = ("build", "test", "qa", "deploy")

    def __init__(self):
        self.stages: Dict[str, StageState] = {
            stage: StageState() for stage in self.STAGES
        }
        # Overall pipeline info
        self.current_stage: Optional[str] = None
        self.overall_status: str = "idle"  # idle / running / success / failed / gate_rejected
        self.skip_build: bool = False
        # Project / stack metadata
        self.project_name: Optional[str] = None
        self.stack_name: Optional[str] = None
        # Gate decisions log (most recent last)
        self.gates: List[GateDecision] = []
        # Timestamp of the last successful deployment
        self.last_deployed_at: Optional[str] = None
        # Per-project transition configs: {"build_to_test": {"mode": "...", ...}, "test_to_deploy": {...}}
        # mode: "auto" (no gate), "auto_with_success" (auto if prev succeeded), "agent" (LLM gate), "manual"
        self.transition_configs: Dict[str, Dict[str, Any]] = {}
        # Why the pipeline ended in its current status when the backend, not
        # the run itself, decided it (e.g. interrupted by a restart).
        self.status_reason: Optional[str] = None
        # Last automatic rollback after a deploy failed post-deploy
        # verification (see deploy_rollback.py), or None.
        self.last_rollback: Optional[Dict[str, Any]] = None

    def to_dict(self) -> dict:
        return {
            "stages": {name: s.to_dict() for name, s in self.stages.items()},
            "current_stage": self.current_stage,
            "overall_status": self.overall_status,
            "skip_build": self.skip_build,
            "project_name": self.project_name,
            "stack_name": self.stack_name,
            "gates": [g.to_dict() for g in self.gates],
            "last_deployed_at": self.last_deployed_at,
            "transition_configs": self.transition_configs,
            "status_reason": self.status_reason,
            "last_rollback": self.last_rollback,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "PipelineEntry":
        entry = cls()
        stages_data = data.get("stages", {})
        if not isinstance(stages_data, dict):
            raise ValueError("stages must be an object")
        for stage_name in cls.STAGES:
            if stage_name in stages_data:
                entry.stages[stage_name] = StageState.from_dict(stages_data[stage_name])
        entry.current_stage = data.get("current_stage")
        entry.overall_status = data.get("overall_status", "idle")
        entry.skip_build = data.get("skip_build", False)
        entry.project_name = data.get("project_name")
        entry.stack_name = data.get("stack_name")
        gates = data.get("gates", [])
        if not isinstance(gates, list):
            raise ValueError("gates must be a list")
        entry.gates = [GateDecision.from_dict(g) for g in gates]
        entry.last_deployed_at = data.get("last_deployed_at")
        configs = data.get("transition_configs", {})
        _validate_transition_configs(configs)
        entry.transition_configs = configs
        entry.status_reason = data.get("status_reason")
        entry.last_rollback = data.get("last_rollback")
        return entry

    def mark_interrupted(self, now: str) -> bool:
        """Fail every stage left ``running`` by a previous backend process.

        Returns True when anything changed.
        """
        changed = False
        for stage in self.stages.values():
            if stage.status == "running":
                stage.status = "failed"
                stage.updated_at = now
                stage.last_log = (stage.last_log + [f"[PulsarCD] {INTERRUPTED_REASON}"])[-_MAX_LOG_LINES:]
                changed = True
        if self.overall_status == "running":
            self.overall_status = "failed"
            changed = True
        if changed:
            self.status_reason = INTERRUPTED_REASON
        return changed

    # ── Convenience for backward-compatible API response ──

    def to_legacy_dict(self) -> dict:
        """Return a dict compatible with the old _pipeline_state format."""
        # Find version: use the current stage's desired_version first,
        # then fall back to the most recent stage with a desired_version.
        version = None
        if self.current_stage and self.current_stage in self.stages:
            version = self.stages[self.current_stage].desired_version
        if not version:
            for stage_name in reversed(self.STAGES):
                s = self.stages[stage_name]
                if s.desired_version:
                    version = s.desired_version
                    break

        return {
            "stage": self.current_stage or "idle",
            "status": self.overall_status,
            "version": version,
            "deployed_version": self.stages["deploy"].current_version,
            "build_action_id": self.stages["build"].action_id,
            "test_action_id": self.stages["test"].action_id,
            "qa_action_id": self.stages["qa"].action_id,
            "deploy_action_id": self.stages["deploy"].action_id,
            "skip_build": self.skip_build,
            "project_name": self.project_name,
            "stack_name": self.stack_name,
            "gates": [g.to_dict() for g in self.gates],
            "last_deployed_at": self.last_deployed_at,
            "transition_configs": self.transition_configs,
            "status_reason": self.status_reason,
            "last_rollback": self.last_rollback,
            # Enriched per-stage data. ``last_log`` is deliberately left out:
            # the UI polls this every couple of seconds and only reads statuses
            # and versions, while the log tail would make the payload change on
            # every poll of a running build (forcing a full re-render) and add
            # up to _MAX_LOG_LINES lines per stage to it. Logs are served by
            # the dedicated /actions/{id}/logs endpoints.
            "stages": {
                name: {k: v for k, v in s.to_dict().items() if k != "last_log"}
                for name, s in self.stages.items()
            },
        }


class PipelineStateManager:
    """Singleton managing persistent pipeline state for all repos."""

    _instance: Optional["PipelineStateManager"] = None
    _lock = threading.Lock()

    def __init__(self, data_dir: str = "/data"):
        self._path = Path(data_dir) / "pipeline_state.json"
        self._state: Dict[str, PipelineEntry] = {}
        self._load()

    @classmethod
    def get_instance(cls, data_dir: str = "/data") -> "PipelineStateManager":
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = cls(data_dir)
        return cls._instance

    @classmethod
    def reset_instance(cls):
        """Reset singleton (for tests)."""
        cls._instance = None

    # ── Persistence ──

    def _load(self):
        """Load the state file; only a missing file means an empty state.

        Raises:
            PipelineStateCorruptError: the content is not a valid state.
            PipelineStateReadError: the file could not be read.
        """
        try:
            # No exists() check first: it can hide an I/O error as "absent".
            content = self._path.read_bytes()
        except FileNotFoundError:
            logger.info("No pipeline state file, starting fresh", path=str(self._path))
            return
        except OSError as e:
            logger.error("Cannot read pipeline state", path=str(self._path), error=str(e))
            raise PipelineStateReadError(
                f"Cannot read pipeline state {self._path}: {e}. "
                "Check the data volume and its permissions, then restart."
            ) from e

        try:
            # UnicodeDecodeError and JSONDecodeError are both ValueErrors.
            raw = json.loads(
                content.decode("utf-8"),
                object_pairs_hook=unique_object,
                parse_constant=_reject_json_constant,
            )
            if not isinstance(raw, dict):
                raise ValueError(f"expected a JSON object, got {type(raw).__name__}")
            state = {repo: PipelineEntry.from_dict(data) for repo, data in raw.items()}
        except (ValueError, TypeError, AttributeError, RecursionError) as e:
            logger.error("Pipeline state file is corrupt", path=str(self._path), error=str(e))
            raise PipelineStateCorruptError(
                f"Pipeline state {self._path} is corrupt: {e}. The file was left "
                "untouched: repair or restore it, or move it away to start from an "
                "empty state (manual gates included), then restart."
            ) from e

        self._state = state
        logger.info("Pipeline state loaded", path=str(self._path), repos=len(self._state))
        self._mark_interrupted_runs()

    def _mark_interrupted_runs(self):
        """Fail runs that were in flight when the previous process stopped.

        Loading only happens once per process (singleton), so every ``running``
        stage found here belongs to an asyncio task that no longer exists.
        """
        now = datetime.now(timezone.utc).isoformat()
        interrupted = [repo for repo, entry in self._state.items() if entry.mark_interrupted(now)]
        if interrupted:
            logger.warning("Pipeline runs interrupted by a backend restart marked failed",
                           repos=interrupted)
            self._save()

    def _write(self):
        """Write the state atomically, or raise PipelineStateWriteError.

        Without the atomic replace, a crash or full disk mid-write would leave
        a truncated file, which _load refuses.
        """
        try:
            payload = {repo: entry.to_dict() for repo, entry in self._state.items()}
            atomic_write_json(self._path, payload)
        except Exception as e:
            logger.error("Failed to save pipeline state", path=str(self._path), error=str(e))
            raise PipelineStateWriteError(f"Cannot save pipeline state: {e}") from e

    def _save(self):
        """Best-effort save of run progress, which must not break the pipeline.

        The previous file stays intact and the state in memory is written again
        by the next save.
        """
        try:
            self._write()
        except PipelineStateWriteError:
            pass  # logged by _write

    # ── Public API ──

    def get(self, repo_name: str) -> Optional[PipelineEntry]:
        return self._state.get(repo_name)

    def get_or_create(self, repo_name: str) -> PipelineEntry:
        if repo_name not in self._state:
            self._state[repo_name] = PipelineEntry()
        return self._state[repo_name]

    def set_stage(
        self,
        repo_name: str,
        stage: str,
        status: str,
        version: str,
        action_id: Optional[str] = None,
        log_lines: Optional[List[str]] = None,
    ):
        """Update a specific stage and the overall pipeline status.

        Args:
            repo_name: Repository name
            stage: Pipeline stage (build / test / deploy / done)
            status: Stage status (running / success / failed / gate_rejected)
            version: Desired version for this pipeline run
            action_id: Optional action ID for this stage
            log_lines: Optional last log lines for this stage
        """
        entry = self.get_or_create(repo_name)
        now = datetime.now(timezone.utc).isoformat()
        entry.status_reason = None

        if stage == "done":
            # Pipeline completed successfully — mark deploy as success
            entry.current_stage = "done"
            entry.overall_status = "success"
            entry.last_deployed_at = now
            deploy_s = entry.stages["deploy"]
            deploy_s.status = "success"
            deploy_s.current_version = version
            deploy_s.updated_at = now
            if action_id is not None:
                deploy_s.action_id = action_id
            if log_lines is not None:
                deploy_s.last_log = log_lines[-_MAX_LOG_LINES:]
        elif stage in PipelineEntry.STAGES:
            stage_obj = entry.stages[stage]
            stage_obj.status = status
            stage_obj.desired_version = version
            stage_obj.updated_at = now
            if action_id is not None:
                stage_obj.action_id = action_id
            if log_lines is not None:
                stage_obj.last_log = log_lines[-_MAX_LOG_LINES:]
            if status == "success":
                stage_obj.current_version = version

            entry.current_stage = stage
            entry.overall_status = status

        self._save()

    def set_pipeline(
        self,
        repo_name: str,
        stage: str,
        status: str,
        version: str,
        build_id=_UNSET,
        test_id=_UNSET,
        qa_id=_UNSET,
        deploy_id=_UNSET,
    ):
        """Backward-compatible wrapper matching the old _set_pipeline signature.

        Uses a sentinel to distinguish 'not provided' from 'explicitly set to None'.
        """
        entry = self.get_or_create(repo_name)
        now = datetime.now(timezone.utc).isoformat()
        entry.status_reason = None

        # Update action IDs only if explicitly provided
        if build_id is not _UNSET:
            entry.stages["build"].action_id = build_id
        if test_id is not _UNSET:
            entry.stages["test"].action_id = test_id
        if qa_id is not _UNSET:
            entry.stages["qa"].action_id = qa_id
        if deploy_id is not _UNSET:
            entry.stages["deploy"].action_id = deploy_id

        # Update versions on relevant stages
        if stage in PipelineEntry.STAGES:
            entry.stages[stage].desired_version = version
            entry.stages[stage].status = status
            entry.stages[stage].updated_at = now
            if status == "success":
                entry.stages[stage].current_version = version
            # When a stage starts running, set desired_version on all stages
            # so the version badge always reflects the current pipeline run
            if status == "running":
                for s in PipelineEntry.STAGES:
                    entry.stages[s].desired_version = version
        elif stage == "done":
            entry.stages["deploy"].current_version = version
            entry.stages["deploy"].status = "success"
            entry.stages["deploy"].updated_at = now
            entry.last_deployed_at = now

        entry.current_stage = stage
        entry.overall_status = status

        self._save()

    def record_rollback(self, repo_name: str, stage: str, rollback: Dict[str, Any]):
        """Record the outcome of an automatic rollback (see deploy_rollback.py).

        The failed stage keeps its "failed" status: the requested version did
        not deploy. After a successful rollback the stage's current_version is
        the version that was restored, so the UI shows what actually runs.
        """
        if stage not in ("deploy", "qa"):
            return
        entry = self.get_or_create(repo_name)
        entry.last_rollback = {**rollback, "stage": stage}
        if rollback.get("attempted") and rollback.get("success") and rollback.get("to_version"):
            entry.stages[stage].current_version = rollback["to_version"]
        self._save()
        logger.info("Pipeline rollback recorded", repo=repo_name, stage=stage,
                    from_version=rollback.get("from_version"),
                    to_version=rollback.get("to_version"),
                    attempted=rollback.get("attempted"), success=rollback.get("success"))

    def update_log(self, repo_name: str, stage: str, log_lines: List[str]):
        """Append/replace last log for a stage."""
        entry = self.get(repo_name)
        if entry and stage in entry.stages:
            entry.stages[stage].last_log = log_lines[-_MAX_LOG_LINES:]
            self._save()

    def set_skip_build(self, repo_name: str, skip: bool):
        entry = self.get_or_create(repo_name)
        entry.skip_build = skip
        self._save()

    def set_project_info(self, repo_name: str, project_name: str, stack_name: str):
        """Set project and stack name metadata for a pipeline entry."""
        entry = self.get_or_create(repo_name)
        entry.project_name = project_name
        entry.stack_name = stack_name
        self._save()

    def record_gate(self, repo_name: str, transition: str, approved: bool, reason: str, version: Optional[str] = None):
        """Record a gate decision (LLM reasoning) for a pipeline entry."""
        entry = self.get(repo_name)
        if not entry:
            return
        decision = GateDecision(transition=transition, approved=approved, reason=reason, version=version)
        entry.gates.append(decision)
        # Keep only the most recent decisions
        if len(entry.gates) > _MAX_GATE_DECISIONS:
            entry.gates = entry.gates[-_MAX_GATE_DECISIONS:]
        self._save()

    def clear_gates(self, repo_name: str):
        """Clear gate decisions when starting a new pipeline run."""
        entry = self.get(repo_name)
        if entry:
            entry.gates = []
            self._save()

    def update_version(self, repo_name: str, stage: str, version: str):
        """Update the version for a stage (e.g., after extracting from build output)."""
        entry = self.get(repo_name)
        if entry and stage in entry.stages:
            entry.stages[stage].desired_version = version
            self._save()

    def set_transition_config(self, repo_name: str, transition: str, config: Dict[str, Any]):
        """Set per-project transition configuration.

        Args:
            repo_name: Repository name
            transition: "version_to_build", "build_to_test", "test_to_deploy" or
                        "qa_to_deploy" (only used when QA is enabled; default manual)
            config: {"mode": "auto"|"auto_with_success"|"agent"|"manual",
                     "qa_enabled": bool (test_to_deploy only),
                     "multi_arch": bool (version_to_build only),
                     "platforms": str (version_to_build only, e.g. "linux/amd64,linux/arm64"),
                     "converge_timeout": int seconds (test_to_deploy / qa_to_deploy
                                         only, see resolve_converge_timeout)}

        Raises:
            PipelineStateWriteError: the config could not be saved; the
                previous one stays in effect.
        """
        if transition not in _TRANSITION_OPTIONS:
            return
        mode = config.get("mode", "auto_with_success")
        if mode not in _TRANSITION_MODES:
            return
        new_config: Dict[str, Any] = {"mode": mode}
        # test_to_deploy supports an optional QA-pre-deploy step
        if transition == "test_to_deploy":
            new_config["qa_enabled"] = bool(config.get("qa_enabled", False))
        # version_to_build supports an optional multi-arch build (uses the
        # heavier docker-container buildx driver, with QEMU emulation when
        # cross-building). Single-arch builds use the host docker engine.
        if transition == "version_to_build":
            new_config["multi_arch"] = bool(config.get("multi_arch", False))
            platforms = config.get("platforms")
            if platforms and isinstance(platforms, str):
                new_config["platforms"] = platforms.strip()
        # Transitions that lead to a deploy accept a custom convergence timeout
        # (e.g. a first deploy that downloads large model weights).
        if transition in CONVERGE_TIMEOUT_TRANSITIONS:
            timeout = normalize_converge_timeout(config.get("converge_timeout"))
            if timeout is not None:
                new_config["converge_timeout"] = timeout
        created = repo_name not in self._state
        entry = self.get_or_create(repo_name)
        previous = entry.transition_configs
        entry.transition_configs = {**previous, transition: new_config}
        try:
            self._write()
        except PipelineStateWriteError:
            # Memory must match the file: a later save would otherwise apply a
            # change the caller was told had failed.
            entry.transition_configs = previous
            if created:
                del self._state[repo_name]
            raise

    def get_transition_config(self, repo_name: str, transition: str) -> Dict[str, Any]:
        """Get per-project transition config, or empty dict if not set."""
        entry = self.get(repo_name)
        if entry and transition in entry.transition_configs:
            return entry.transition_configs[transition]
        return {}

    def resolve_converge_timeout(self, repo_name: str, qa: bool) -> Optional[int]:
        """Convergence timeout (seconds) for a QA or production deploy of a repo.

        The QA deploy follows the test_to_deploy transition. The production
        deploy follows qa_to_deploy when QA is enabled (falling back to the
        test_to_deploy value), test_to_deploy otherwise. ``None`` keeps the
        default of scripts/verify-deploy.sh.
        """
        test_cfg = self.get_transition_config(repo_name, "test_to_deploy")
        test_timeout = test_cfg.get("converge_timeout")
        if qa or not test_cfg.get("qa_enabled"):
            return test_timeout
        qa_timeout = self.get_transition_config(repo_name, "qa_to_deploy").get("converge_timeout")
        return qa_timeout if qa_timeout is not None else test_timeout

    def get_all_legacy(self) -> Dict[str, dict]:
        """Return all pipelines in legacy format for the API."""
        return {repo: entry.to_legacy_dict() for repo, entry in self._state.items()}

    def get_legacy(self, repo_name: str) -> dict:
        """Return a single pipeline in legacy format."""
        entry = self._state.get(repo_name)
        if entry:
            return entry.to_legacy_dict()
        return {}

    def reset(self, repo_name: str):
        """Reset pipeline state for a repo (e.g. after stack removal).

        Clears all stage statuses, versions, logs, and gates so the
        stack appears as undeployed in the UI.
        """
        if repo_name in self._state:
            self._state[repo_name] = PipelineEntry()
            self._save()
            logger.info("Pipeline state reset", repo=repo_name)

    def reset_after_stack_removal(self, repo_name: str):
        """Clear runtime results while retaining the build and project settings.

        Removing services does not remove built images or change transition
        policies. Historical test/deploy results must no longer describe the
        current stack, including after a backend restart.
        """
        entry = self.get(repo_name)
        if entry is None:
            return
        for stage in ("test", "qa", "deploy"):
            entry.stages[stage] = StageState()
        entry.current_stage = None
        entry.overall_status = "idle"
        entry.gates = []
        entry.last_deployed_at = None
        entry.status_reason = None
        entry.last_rollback = None
        self._save()

    def reset_stage_statuses(self, repo_name: str) -> None:
        """Clear every stage result (build included) of an undeployed stack.

        Unlike :meth:`reset`, project settings survive: transition configs,
        ``skip_build`` and the project/stack names. A repo without state gets
        an idle entry: the UI shows untagged commits of a repo that never ran
        as pending steps, and only an explicit idle entry turns them grey.
        """
        entry = self.get_or_create(repo_name)
        for stage in entry.STAGES:
            entry.stages[stage] = StageState()
        entry.current_stage = None
        entry.overall_status = "idle"
        entry.gates = []
        entry.last_deployed_at = None
        entry.status_reason = None
        entry.last_rollback = None
        self._save()
        logger.info("Pipeline stage statuses reset", repo=repo_name)

    def find_repo_by_stack(self, stack_name: str) -> Optional[str]:
        """Reverse-lookup: find repo_name from a Docker stack name."""
        for repo_name, entry in self._state.items():
            if entry.stack_name and entry.stack_name.lower() == stack_name.lower():
                return repo_name
        return None

    def items(self):
        return self._state.items()

    def __contains__(self, repo_name: str) -> bool:
        return repo_name in self._state
