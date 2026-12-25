"""Commands run on the backend's own machine without blocking the event loop."""

import asyncio
from typing import Callable, List, Optional, Tuple

from .config import wrap_command_for_user

CANCELLED_LINE = "[Cancelled by user]"
# Ends the output of a command whose SSH channel closed without an exit status
CONNECTION_LOST_LINE = "[PulsarCD] SSH connection closed before the command finished: outcome unknown"

# asyncio's default of 64 KiB makes readline() raise on longer lines, which
# minified bundles and JSON dumps in a build log do reach.
_MAX_LINE_BYTES = 8 * 1024 * 1024
_TERMINATE_GRACE_SECONDS = 5


async def _stop(proc: asyncio.subprocess.Process) -> None:
    """Terminate ``proc``, then kill it if it does not exit in time."""
    try:
        proc.terminate()
        await asyncio.wait_for(proc.wait(), timeout=_TERMINATE_GRACE_SECONDS)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
    except ProcessLookupError:
        pass  # already gone


async def run_exec(*args: str, timeout: float) -> Tuple[int, str, str]:
    """Run a program (no shell) and return (exit code, stdout, stderr).

    Raises FileNotFoundError when the program is missing and
    asyncio.TimeoutError, after killing it, when it outlives ``timeout``.
    """
    proc = await asyncio.create_subprocess_exec(
        *args,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except (asyncio.TimeoutError, asyncio.CancelledError):
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
        raise
    return (
        proc.returncode or 0,
        stdout.decode("utf-8", errors="replace"),
        stderr.decode("utf-8", errors="replace"),
    )


async def run_shell_streaming(
    command: str,
    output_callback: Optional[Callable[[str], None]] = None,
    cancel_event: Optional[asyncio.Event] = None,
) -> Tuple[bool, str]:
    """Run a shell command as the configured user, streaming its output.

    stderr is merged into stdout and output_callback receives each line as it
    arrives. Setting cancel_event stops the command. Returns (success, output).
    """
    lines: List[str] = []

    def emit(line: str) -> None:
        lines.append(line)
        if output_callback:
            output_callback(line)

    proc = await asyncio.create_subprocess_shell(
        wrap_command_for_user(command),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
        limit=_MAX_LINE_BYTES,
    )
    assert proc.stdout is not None
    try:
        while True:
            if cancel_event and cancel_event.is_set():
                await _stop(proc)
                emit(CANCELLED_LINE)
                return False, "\n".join(lines)
            try:
                raw = await asyncio.wait_for(proc.stdout.readline(), timeout=1.0)
            except asyncio.TimeoutError:
                continue  # nothing printed: look at cancel_event again
            if not raw:
                break
            emit(raw.decode("utf-8", errors="replace").rstrip("\r\n"))
        return await proc.wait() == 0, "\n".join(lines).strip()
    except BaseException:
        if proc.returncode is None:
            proc.terminate()
        raise
