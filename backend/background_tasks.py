"""Ownership of fire-and-forget asyncio tasks.

The event loop only keeps weak references to its tasks: one whose result of
``asyncio.create_task`` is dropped can be garbage-collected while it runs, and
nothing can cancel it at shutdown. A TaskSet holds the reference until the task
ends and cancels what is left on request.
"""

import asyncio
from typing import Any, Coroutine, Optional, Set


class TaskSet:
    """Strong references to the running background tasks of one owner."""

    def __init__(self) -> None:
        self._tasks: Set[asyncio.Task] = set()

    def __len__(self) -> int:
        return len(self._tasks)

    def spawn(self, coro: Coroutine[Any, Any, Any], name: Optional[str] = None) -> asyncio.Task:
        """Start ``coro`` as a task and keep it referenced until it ends."""
        task = asyncio.create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def cancel_all(self) -> None:
        """Cancel the running tasks and wait for them to stop."""
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        # Their errors are the loops' own business, already logged there.
        await asyncio.gather(*tasks, return_exceptions=True)
