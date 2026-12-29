"""Host metrics are found under every name a host is displayed with.

Agents report as their node hostname (AGENT_AGENT_ID={{.Node.Hostname}}). For
the Swarm manager that differs from its configured name, and the Computers view
used to look the manager up only by the configured name: its disk never showed.
"""

from unittest.mock import AsyncMock

from backend.collector import Collector


def _collector(manager="swarm-manager", manager_hostname="server-b", nodes=("server-d",)):
    collector = Collector.__new__(Collector)
    collector._swarm_manager_host = manager
    collector._swarm_manager_hostname = manager_hostname
    collector.clients = {name: object() for name in (manager, *nodes)}
    return collector


def test_manager_is_looked_up_by_its_node_hostname_first():
    assert _collector().metrics_host_names() == {
        "swarm-manager": ["server-b", "swarm-manager"],
        "server-b": ["server-b", "swarm-manager"],
        "server-d": ["server-d"],
    }


def test_names_are_unchanged_when_the_manager_hostname_is_unknown_or_identical():
    assert _collector(manager_hostname=None).metrics_host_names() == {
        "swarm-manager": ["swarm-manager"], "server-d": ["server-d"]}
    assert _collector(manager="server-b").metrics_host_names() == {
        "server-b": ["server-b"], "server-d": ["server-d"]}


def _serve(monkeypatch, rows, failing=()):
    from backend import app_state

    async def latest(name):
        if name in failing:
            raise RuntimeError("VictoriaLogs unavailable")
        return rows.get(name)

    # Fresh doubles: patching the session-wide AsyncMock would leave the
    # attribute deleted for the next test once monkeypatch undoes it.
    monkeypatch.setattr(app_state, "collector", _collector(nodes=("server-c", "server-d")))
    monkeypatch.setattr(app_state, "logstore", AsyncMock(get_latest_host_metrics=AsyncMock(side_effect=latest)))


def test_metrics_endpoint_returns_the_manager_disk_under_both_names(client, auth_headers, monkeypatch):
    agent_b = {"disk_total_gb": 936.8, "disk_used_gb": 300.0, "disk_percent": 32.0}
    agent_d = {"disk_total_gb": 936.8, "disk_used_gb": 345.0, "disk_percent": 36.9}
    # The agent's row wins over the backend collector's (which has no disk).
    _serve(monkeypatch, {"server-b": agent_b, "swarm-manager": {"disk_total_gb": 0.0},
                         "server-d": agent_d}, failing={"server-c"})

    response = client.get("/api/hosts/metrics", headers=auth_headers)

    assert response.status_code == 200
    # server-c failing does not hide the hosts queried after it.
    assert response.json() == {"swarm-manager": agent_b, "server-b": agent_b, "server-d": agent_d}


def test_metrics_endpoint_falls_back_to_the_configured_name(client, auth_headers, monkeypatch):
    backend_row = {"cpu_percent": 4.0, "disk_total_gb": 0.0}
    _serve(monkeypatch, {"swarm-manager": backend_row})

    response = client.get("/api/hosts/metrics", headers=auth_headers)

    assert response.json() == {"swarm-manager": backend_row, "server-b": backend_row}
