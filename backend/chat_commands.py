"""One approval per admin chat turn. No shell is registered on either MCP server."""

from __future__ import annotations

import asyncio
import json
import secrets
from typing import TYPE_CHECKING

import structlog

from . import app_state
from .actions_queue import ActionStatus
from .background_tasks import TaskSet
from .config import find_swarm_manager
from .models import ContainerInfo, ContainerStatus
from .run_history import redact_secrets, strip_ansi

if TYPE_CHECKING:
    from .llm_agent import LLMAgent

logger = structlog.get_logger()
TOOL = "run_node_command"
APPROVAL_SECONDS = 120
COMMAND_SECONDS = 600
OUTPUT_BYTES = 32768
MAX_CHAT_TURNS = 8


async def online_nodes() -> set[str]:
    queue = app_state.actions_queue
    return {a.agent_id for a in await queue.get_agents() if await queue.is_agent_online(a.agent_id)}


async def resolve_container(node: str, container_id: str | None) -> ContainerInfo | None:
    """Read Docker inventory only. Never route a command through the manager."""
    manager = find_swarm_manager(app_state.settings.hosts)
    if manager and manager.mode == "docker":
        client = app_state.collector.clients.get(manager.name)
        if client is None or not hasattr(client, "get_all_swarm_containers"):
            return None
        containers = (await client.get_all_swarm_containers()).get(node, [])
    else:
        client = app_state.collector.clients.get(node)
        if not client or client.config.mode != "docker":
            return None
        containers = await client.get_containers()

    matches = []
    for container in containers:
        if container.host != node or container.status != ContainerStatus.RUNNING:
            continue
        if container_id is not None:
            if container.id == container_id:
                matches.append(container)
        elif container.image.rsplit("/", 1)[-1].split("@")[0].split(":")[0] == "pulsarcd-agent":
            matches.append(container)
    return matches[0] if len(matches) == 1 else None


async def run_on_agent(node: str, container_id: str, command: str) -> dict:
    queue = app_state.actions_queue
    if not await queue.is_agent_online(node):
        return {"error": "Node agent offline. Nothing ran."}
    # The existing exec protocol reports Docker transport success, not the
    # process exit code. Keep the approved command as one positional argument.
    marker = "PULSARCD_EXIT_" + secrets.token_hex(16) + "="
    argv = ["/bin/sh", "-c", '/bin/sh -c "$1" 2>&1; printf "\\n%s%d" "$2" "$?"',
            "chat", command, marker]
    action = await queue.interactive_exec(node, container_id, argv, timeout=COMMAND_SECONDS)
    if not action or action.status in (ActionStatus.PENDING, ActionStatus.IN_PROGRESS):
        return {"error": "Agent timeout. Outcome unknown. Do not retry."}
    if action.reason:
        return {"error": action.reason}
    raw = action.result or ""
    if not action.success:
        return {"error": "Agent exec failed: " + redact_secrets(strip_ansi(raw[:1024]))}
    output, sep, code = raw.rpartition("\n" + marker)
    # The Go client trims leading whitespace, including our newline on empty output.
    if not sep and raw.startswith(marker):
        output, sep, code = raw.partition(marker)
    known = bool(sep and code.isascii() and code.isdigit() and len(code) <= 3)
    data = (output if known else raw).encode("utf-8")
    return {
        "exit_code": int(code) if known else None,
        "output": redact_secrets(strip_ansi(data[:OUTPUT_BYTES].decode("utf-8", "replace"))),
        "truncated": not known or len(data) > OUTPUT_BYTES,
    }


class ChatRun:
    """Transient, owner-scoped state. The browser only decides on a stored proposal."""

    def __init__(self, owner: str, targets: set[str]):
        self.owner = owner
        self.targets = targets
        self.id = secrets.token_urlsafe(24)
        self.tools: list[str] = []
        self.command_notice: str | None = None
        self.status = "thinking"
        self.proposal: dict | None = None
        self.decision: asyncio.Future[bool] | None = None
        self.result: dict | None = None
        self.response = ""
        self.history: list[tuple[str, str]] = []
        self.command_context = ""

    def remember(self, message: str) -> None:
        """Keep bounded text for a same-owner follow-up, never raw exec results or approvals."""
        user = redact_secrets(message)[:1500]
        answer = self.command_context + redact_secrets(self.response)[:1000]
        self.history = [*self.history, (user, answer)][-MAX_CHAT_TURNS:]

    def snapshot(self) -> dict:
        data: dict = {"id": self.id, "status": self.status}
        if self.command_notice:
            data["command_notice"] = self.command_notice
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
                "Propose one non-interactive /bin/sh command only when the admin explicitly "
                "requests it on a specific node. Never guess a node or substitute another. "
                "Runs in the PulsarCD agent container by default. Its Docker CLI uses "
                "the selected node's Docker socket. Other shell commands see the container. "
                "For Docker disk usage use docker system df. For an explicit dangling-image "
                "prune request propose docker image prune --force for human review. "
                "Never expand that request to all unused images, volumes or system prune. "
                "Only specify container_id for an explicitly requested container on that node. "
                "The admin must confirm. Wait for the result, then report the exit code "
                "and summarize the output. Do not request secrets or bypass pipeline gates."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "node": {"type": "string", "enum": sorted(self.targets)},
                    "container_id": {"type": "string", "description": "Optional exact ID from list_containers"},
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
        if self.decision is not None or agent.chat_command_denial():
            return "Command refused. Do not retry."
        if not isinstance(args, dict) or set(args) - {"container_id"} != {"node", "command"}:
            return "Expected node, command and optionally container_id."
        node, command = args["node"], args["command"]
        if not isinstance(node, str) or node not in self.targets:
            return "Unknown or offline agent. Never substitute another node."
        if (not isinstance(command, str) or not command.strip() or len(command) > 512
                or not command.isprintable() or command != redact_secrets(command)):
            return "Expected one printable command without credentials (max 512 characters)."

        container_id = args.get("container_id")
        if "container_id" in args and (not isinstance(container_id, str) or not container_id):
            return "Expected an exact container ID."
        try:
            target = await asyncio.wait_for(resolve_container(node, container_id), timeout=20)
        except Exception:
            return "Docker inventory unavailable. Nothing ran."
        if target is None:
            return "No unique running container on that node. Ask for an exact ID from list_containers."
        # Docker cannot ask for interactive input on this exec channel. Show
        # the exact non-interactive form BEFORE approval, never rewrite it after.
        if container_id is None and command.strip() == "docker image prune":
            command = "docker image prune --force"
        destination = f"container {target.name} [{target.id}]"
        self.proposal = {"node": node, "destination": destination, "command": command}
        if command.strip() in ("docker image prune --force", "docker image prune -f"):
            self.proposal["warning"] = (
                "This removes dangling images on the node. Docker will not ask again."
            )
        self.decision = asyncio.get_running_loop().create_future()
        self.status = "approval"
        try:
            approved = await asyncio.wait_for(self.decision, APPROVAL_SECONDS)
        except asyncio.TimeoutError:
            approved = False
        finally:
            self.proposal = None
        if not approved or agent.chat_command_denial():
            self.result = {"node": node, "error": "Not approved or no longer permitted. Nothing ran."}
        else:
            logger.info("Chat command approved", actor=self.owner, node=node, container=target.id, chat=self.id)
            try:
                result = await run_on_agent(node, target.id, command)
            except Exception as exc:
                result = {"error": f"Agent request failed ({type(exc).__name__}). Outcome unknown. Do not retry."}
            self.result = {"node": node, "container_id": target.id, **result}
            if (container_id is None and result.get("exit_code") == 127
                    and "docker: not found" in result.get("output", "")):
                self.command_notice = (
                    f"The agent container on {node} lacks the Docker CLI. "
                    "Rebuild and redeploy the pulsarcd-agent image on that node."
                )
            self.command_context = (
                f"Previous attempt on {node} in {target.id}, exit {result.get('exit_code', 'unknown')}: "
                f"{command}\n"
            )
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
            chat.remember(message)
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
