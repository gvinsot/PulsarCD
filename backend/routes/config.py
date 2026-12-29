"""Configuration overview and connectivity test (/api/config, /api/config/test).

App state is read from backend.app_state at call time, as ``app_state.<name>``
(see backend/routes/__init__.py).
"""

from typing import Any, Dict

from fastapi import APIRouter

from .. import app_state

router = APIRouter()


# ============== Configuration ==============

@router.get("/api/config")
async def get_config() -> Dict[str, Any]:
    """Get current configuration (for debugging).

    Returns the loaded configuration including hosts, VictoriaLogs settings,
    and collector settings. Useful for verifying environment variables
    are being parsed correctly.
    """
    # Get list of configured hosts
    configured_hosts = [
        {
            "name": h.name,
            "hostname": h.hostname,
            "mode": h.mode,
            "docker_url": h.docker_url,
            "swarm_manager": h.swarm_manager,
            "swarm_routing": h.swarm_routing,
            "swarm_autodiscover": h.swarm_autodiscover,
        }
        for h in app_state.settings.hosts
    ]

    # Get list of active clients (including discovered nodes)
    active_clients = [
        {
            "name": name,
            "mode": client.config.mode,
            "hostname": client.config.hostname,
        }
        for name, client in app_state.collector.clients.items()
    ]

    return {
        "hosts": {
            "configured": configured_hosts,
            "active_clients": active_clients,
            "discovered_nodes": list(app_state.collector._discovered_nodes.keys()) if hasattr(app_state.collector, '_discovered_nodes') else [],
        },
        "victorialogs": {
            "url": app_state.settings.victorialogs.url,
            "has_auth": bool(app_state.settings.victorialogs.username),
        },
        "collector": {
            "log_interval_seconds": app_state.settings.collector.log_interval_seconds,
            "metrics_interval_seconds": app_state.settings.collector.metrics_interval_seconds,
            "log_lines_per_fetch": app_state.settings.collector.log_lines_per_fetch,
        },
        "ai": {
            "model": app_state.settings.pulsar_config.llm.model if app_state.settings.pulsar_config else app_state.settings.ai.model,
            "url": app_state.settings.pulsar_config.llm.url if app_state.settings.pulsar_config else "",
        },
        "swarm": {
            "manager_host": app_state.collector._swarm_manager_host if hasattr(app_state.collector, '_swarm_manager_host') else None,
            "routing_enabled": app_state.collector._swarm_routing_enabled if hasattr(app_state.collector, '_swarm_routing_enabled') else False,
            "autodiscover_enabled": app_state.collector._swarm_autodiscover_enabled if hasattr(app_state.collector, '_swarm_autodiscover_enabled') else False,
        }
    }


@router.get("/api/config/test")
async def test_config() -> Dict[str, Any]:
    """Test configuration by checking connectivity to all hosts.

    Returns status of each configured host including:
    - Connection status
    - Number of containers found
    - Any errors encountered
    """
    results = []

    for name, client in app_state.collector.clients.items():
        result = {
            "name": name,
            "mode": client.config.mode,
            "status": "unknown",
            "containers": 0,
            "error": None,
        }

        try:
            containers = await client.get_containers()
            result["status"] = "connected"
            result["containers"] = len(containers)
        except Exception as e:
            result["status"] = "error"
            result["error"] = str(e)

        results.append(result)

    return {
        "hosts": results,
        "total_hosts": len(results),
        "connected": sum(1 for r in results if r["status"] == "connected"),
        "errors": sum(1 for r in results if r["status"] == "error"),
    }
