"""In-memory record of a background build, test or deploy action.

The registry of running and recent actions (``_background_actions``) is app
state and lives in backend.app_state.
"""

import asyncio
from typing import Any, Dict, List, Optional

from shared.clock import utcnow

# Finished actions kept in memory with their whole output. Older ones are still
# served from the persisted pipeline state and the run history.
MAX_FINISHED_ACTIONS = 200


class BackgroundAction:
    """Tracks a background build or deploy action."""
    
    def __init__(self, action_id: str, action_type: str, repo_name: str):
        self.id = action_id
        self.action_type = action_type  # "build" or "deploy"
        self.repo_name = repo_name
        # Label of the build host running it (builds and tests; see build_hosts.py)
        self.host: Optional[str] = None
        self._status = "running"  # running, completed, failed, cancelled
        self.output_lines: List[str] = []
        self.result: Optional[Dict[str, Any]] = None
        self.started_at = utcnow()
        self.cancel_event = asyncio.Event()
        self.task: Optional[asyncio.Task] = None
        self.new_line_event = asyncio.Event()

    @property
    def status(self):
        return self._status

    @status.setter
    def status(self, value):
        self._status = value
        self.new_line_event.set()

    def append_output(self, line: str):
        self.output_lines.append(line)
        self.new_line_event.set()
    
    def get_output(self) -> str:
        return "\n".join(self.output_lines)


def register_action(registry: Dict[str, BackgroundAction], action: BackgroundAction) -> None:
    """Add ``action`` to ``registry``, dropping the oldest finished ones.

    Running actions are never dropped: they are what cancellation, the build
    host load count and the log streams look up.
    """
    registry[action.id] = action
    # Dicts keep insertion order, so the first finished ones are the oldest.
    finished = [key for key, known in registry.items() if known.status != "running"]
    for key in finished[:max(0, len(finished) - MAX_FINISHED_ACTIONS)]:
        del registry[key]
