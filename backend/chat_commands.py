"""One approval per admin chat turn. No shell is registered on either MCP server."""

from __future__ import annotations

import asyncio
import json
import secrets
from typing import TYPE_CHECKING

import structlog

from .background_tasks import TaskSet
from .build_hosts import parse_build_hosts
from .config import HostConfig
from .run_history import redact_secrets, strip_ansi
from .ssh_client import SSHClient

if TYPE_CHECKING:
    from .llm_agent import LLMAgent

logger = structlog.get_logger()
TOOL = "run_node_command"
APPROVAL_SECONDS = 120
COMMAND_SECONDS = 600
OUTPUT_BYTES = 32768


def ssh_targets(settings) -> dict[str, HostConfig]:
    """Only operator-configured SSH endpoints. A Docker client runs shells locally."""
    targets = {h.name: h for h in settings.hosts if h.mode == "ssh"}
    github = settings.github
    endpoints = parse_build_hosts(github.build_hosts)
    if github.ssh_host:
        endpoints.insert(0, (github.ssh_host, github.ssh_host))
    for label, address in endpoints:
        targets.setdefault(label, HostConfig(
            name=label, hostname=address, username=github.ssh_user,
            port=github.ssh_port, ssh_key_path=github.ssh_key_path,
            ssh_known_hosts_path=github.ssh_known_hosts_path,
        ))
    return targets


async def run_ssh(target: HostConfig, command: str) -> dict:
    """One dedicated channel. Drain both streams without buffering unlimited output."""
    import asyncssh

    client = SSHClient(target)
    try:
        conn = await client.connect()
        if conn is None:
            raise RuntimeError("SSH required")
        async with conn.create_process(command, encoding=None, stderr=asyncssh.STDOUT) as proc:
            proc.stdin.write_eof()
            output = bytearray()
            truncated = False
            try:
                while data := await proc.stdout.read(8192):
                    room = OUTPUT_BYTES - len(output)
                    output.extend(data[:room])
                    truncated |= len(data) > room
                await proc.wait_closed()
            except asyncio.CancelledError:
                proc.terminate()
                raise
            return {
                "exit_code": proc.exit_status,
                "output": redact_secrets(strip_ansi(output.decode("utf-8", "replace"))),
                "truncated": truncated,
            }
    finally:
        await client.close()


class ChatRun:
    """Transient, owner-scoped state. The browser only decides on a stored proposal."""

    def __init__(self, owner: str, targets: dict[str, HostConfig]):
        self.owner = owner
        self.targets = targets
        self.id = secrets.token_urlsafe(24)
        self.tools: list[str] = []
        self.status = "thinking"
        self.proposal: dict | None = None
        self.decision: asyncio.Future[bool] | None = None
        self.result: dict | None = None
        self.response = ""

    def snapshot(self) -> dict:
        data: dict = {"id": self.id, "status": self.status}
        if self.status == "approval":
            data["proposal"] = self.proposal
        if self.status == "completed":
            data["response"] = self.response
        if self.result is not None:
            data["command_result"] = self.result
        return data

    def tool(self) -> dict:
        return {"type": "function", "function": {
            "name": TOOL,
            "description": (
                "Propose one non-interactive SSH command only when the admin explicitly "
                "requests it on a specific node. Never guess a node or substitute another. "
                "The admin must confirm. Wait for the result, then report the exit code "
                "and summarize the output. Do not request secrets or bypass pipeline gates."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "node": {"type": "string", "enum": sorted(self.targets)},
                    "command": {"type": "string", "maxLength": 512},
                },
                "required": ["node", "command"],
            },
        }}

    def decide(self, approved: bool) -> bool:
        if self.decision is None or self.decision.done():
            return False
        self.decision.set_result(approved)
        self.status = "running" if approved else "thinking"
        return True

    async def invoke(self, args: dict, agent: LLMAgent) -> str:
        if self.decision is not None or agent._tool_denial_reason(TOOL):
            return "Command refused. Do not retry."
        if not isinstance(args, dict) or set(args) != {"node", "command"}:
            return "Expected node and command only."
        node, command = args["node"], args["command"]
        if not isinstance(node, str) or node not in self.targets:
            return "Unknown SSH node. Ask for a configured node, never substitute another."
        if (not isinstance(command, str) or not command.strip() or len(command) > 512
                or not command.isprintable() or command != redact_secrets(command)):
            return "Expected one printable command without credentials (max 512 characters)."

        target = self.targets[node]
        destination = f"{target.username}@{target.hostname}:{target.port}"
        self.proposal = {"node": node, "destination": destination, "command": command}
        self.decision = asyncio.get_running_loop().create_future()
        self.status = "approval"
        try:
            approved = await asyncio.wait_for(self.decision, APPROVAL_SECONDS)
        except asyncio.TimeoutError:
            approved = False
        finally:
            self.proposal = None
        if not approved or agent._tool_denial_reason(TOOL):
            self.result = {"node": node, "error": "Not approved or no longer permitted. Nothing ran."}
        else:
            logger.info("Chat command approved", actor=self.owner, node=node, chat=self.id)
            try:
                result = await asyncio.wait_for(run_ssh(target, command), COMMAND_SECONDS)
            except asyncio.TimeoutError:
                result = {"error": "SSH timeout. Remote outcome unknown. Do not retry."}
            except Exception as exc:
                result = {"error": f"SSH failed ({type(exc).__name__}). Outcome unknown. Do not retry."}
            self.result = {"node": node, **result}
        self.status = "thinking"
        logger.info("Chat command finished", actor=self.owner, node=node, chat=self.id,
                    exit_code=self.result.get("exit_code"), error=self.result.get("error"))
        return json.dumps(self.result, ensure_ascii=False)


class ChatRuns:
    """Owned by LLMAgent. Keep private results separate from public action logs."""

    def __init__(self):
        self.tasks = TaskSet()
        self.runs: dict[str, ChatRun] = {}

    def start(self, agent: LLMAgent, chat: ChatRun, prompt: str, message: str) -> None:
        self.runs[chat.id] = chat
        self.tasks.spawn(self._run(agent, chat, prompt, message))

    async def _run(self, agent: LLMAgent, chat: ChatRun, prompt: str, message: str) -> None:
        try:
            chat.response = await asyncio.wait_for(
                agent._run_agent(prompt, message, chat=chat), timeout=1200)
            chat.status = "completed"
            # Do not persist the requested command or its output in agent history.
            if TOOL in chat.tools:
                agent._record("chat", message="Node command", tools_called=chat.tools,
                              actor=chat.owner, node=(chat.result or {}).get("node"))
            else:
                agent._record("chat", message=redact_secrets(message)[:200],
                              response=redact_secrets(chat.response)[:500], tools_called=chat.tools)
        except Exception as exc:
            logger.warning("Admin chat failed", chat=chat.id, error_type=type(exc).__name__)
            chat.status = "failed"
        finally:
            asyncio.get_running_loop().call_later(300, self.runs.pop, chat.id, None)

    async def close(self) -> None:
        await self.tasks.cancel_all()
        self.runs.clear()
