import json
import shlex

import pytest

from backend.swarm_placement import place_service


class Manager:
    def __init__(self, node="server-a", constraints=(), replicas=1):
        self.node = node
        self.constraints = list(constraints)
        self.replicas = replicas
        self.updates = []

    async def run_shell_command(self, command):
        args = shlex.split(command)
        if args[1:3] == ["service", "inspect"]:
            data = {"id": "service-id", "mode": {"Replicated": {"Replicas": self.replicas}},
                    "labels": {}, "placement": {"Constraints": self.constraints}}
        elif args[1:3] == ["node", "inspect"]:
            data = {"id": "target-id", "description": {"Hostname": "server-b",
                    "Platform": {"Architecture": "x86_64", "OS": "linux"}},
                    "state": "ready", "spec": {"Availability": "active", "Role": "worker",
                                                "Labels": {"gpu": "none"}}}
        elif args[1:3] == ["service", "ps"]:
            assert "desired-state=running" in args
            data = {"Node": self.node, "CurrentState": "Running 2 hours ago"}
        elif args[1:3] == ["service", "update"]:
            self.updates.append(args)
            return True, "service-id"
        else:
            raise AssertionError(args)
        return True, json.dumps(data)


async def test_running_on_target_is_a_read_only_noop_even_without_a_pin():
    manager = Manager(node="server-b")
    assert await place_service(manager, "stack_runner", "server-b") == "already_running"
    assert manager.updates == []


async def test_only_replace_old_host_pin_and_let_swarm_converge():
    manager = Manager(constraints=["node.hostname == server-a", "node.labels.gpu == none"])
    assert await place_service(manager, "stack_runner", "server-b") == "move_requested"
    assert manager.updates == [["docker", "service", "update", "--detach=true", "--constraint-rm",
                                "node.hostname == server-a", "--constraint-add", "node.id==target-id", "service-id"]]
    manager.constraints = ["node.id==target-id"]
    assert await place_service(manager, "stack_runner", "server-b") == "placement_pending"
    manager.node = "server-b"
    assert await place_service(manager, "stack_runner", "server-b") == "already_running"
    assert len(manager.updates) == 1


@pytest.mark.parametrize("manager", [Manager(replicas=2), Manager(constraints=["node.labels.gpu==amd"])])
async def test_refuse_ineligible_service_or_node(manager):
    with pytest.raises(ValueError):
        await place_service(manager, "stack_runner", "server-b")
    assert manager.updates == []
