"""Conditional placement through the configured manager's Docker CLI."""
import json
import re
import shlex

from .docker_client import DockerAPIClient

_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,252}")
_PIN = re.compile(r"(node\.id|node\.hostname)\s*==\s*(.+)")


async def place_service(client, service: str, target: str) -> str:
    if not _NAME.fullmatch(service) or not _NAME.fullmatch(target):
        raise ValueError("Expected a service name and a Swarm node hostname")
    if not client or not hasattr(client, "run_shell_command"):
        raise RuntimeError("Swarm manager unavailable")
    cli = ["docker"]
    if isinstance(client, DockerAPIClient) and client.config.docker_url:
        cli += ["--host", client.config.docker_url.replace("http://", "tcp://")]

    async def docker(*args):
        ok, output = await client.run_shell_command(shlex.join([*cli, *args]))
        if not ok:
            raise RuntimeError(output or "Docker manager request failed")
        return output.strip()

    # Request only scheduling metadata. Service inspect also contains the environment.
    spec = json.loads(await docker("service", "inspect", "--format",
        '{"mode":{{json .Spec.Mode}},"placement":{{json .Spec.TaskTemplate.Placement}},'
        '"id":{{json .ID}},"labels":{{json .Spec.Labels}}}', service))
    if spec["mode"].get("Replicated", {}).get("Replicas") != 1:
        raise ValueError("Placement requires a replicated service with exactly one replica")
    node = json.loads(await docker("node", "inspect", "--format",
        '{"id":{{json .ID}},"state":{{json .Status.State}},"spec":{{json .Spec}},'
        '"description":{{json .Description}}}', target))
    hostname = node["description"]["Hostname"]
    if hostname != target:
        raise ValueError("Use the exact Swarm hostname")
    tasks = await docker("service", "ps", "--no-trunc", "--filter", "desired-state=running",
                         "--format", "{{json .}}", spec["id"])
    live = [json.loads(line) for line in tasks.splitlines() if line]
    if len(live) == 1 and live[0]["Node"] == hostname and live[0]["CurrentState"].split()[0] == "Running":
        return "already_running"
    if (spec["labels"] or {}).get("io.pulsarteam.runner-node", hostname) != hostname:
        raise ValueError("This runner is dedicated to another node")
    if node["state"] != "ready" or node["spec"]["Availability"] != "active":
        raise ValueError("Target node must be ready and active")

    # Replace only positive hostname / ID pins. Retain exclusions and resource labels.
    constraints = (spec["placement"] or {}).get("Constraints") or []
    pins = [c for c in constraints if _PIN.fullmatch(c.strip())]
    attrs = {"node.hostname": hostname, "node.id": node["id"], "node.role": node["spec"]["Role"],
             "node.platform.os": node["description"]["Platform"]["OS"],
             "node.platform.arch": node["description"]["Platform"]["Architecture"]}
    attrs.update({"node.labels." + k: v for k, v in (node["spec"].get("Labels") or {}).items()})
    attrs.update({"engine.labels." + k: v for k, v in
                  (node["description"].get("Engine", {}).get("Labels") or {}).items()})
    for constraint in constraints:
        if constraint in pins:
            continue
        match = re.fullmatch(r"([^!=]+?)\s*(==|!=)\s*(.+)", constraint.strip())
        if not match or ((attrs.get(match[1].strip(), "") == match[3].strip()) != (match[2] == "==")):
            raise ValueError(f"Target does not satisfy {constraint}")
    if pins and all(c.split("==", 1)[1].strip() ==
                    attrs[c.split("==", 1)[0].strip()] for c in pins):
        return "placement_pending"

    args = ["service", "update", "--detach=true"]
    for pin in pins:
        args += ["--constraint-rm", pin]
    await docker(*args, "--constraint-add", f"node.id=={node['id']}", spec["id"])
    return "move_requested"
