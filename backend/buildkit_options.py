"""BuildKit builder options passed from ``settings.github`` to build-push.sh.

The multi-arch ``docker-container`` builder is created by
``scripts/build-push.sh``; its creation options come from environment variables
so that the script stays usable standalone. Only configured values are
exported: an empty prefix keeps the script's defaults (BuildKit GC defaults,
bridge network).
"""

import shlex
from typing import Any, Dict


def buildkit_env(config: Any) -> Dict[str, str]:
    """Environment variables for the builder options set in ``config``."""
    env: Dict[str, str] = {}
    keep = (getattr(config, "buildkit_gc_keep_storage", None) or "").strip()
    if keep:
        env["BUILDKIT_GC_KEEP_STORAGE"] = keep
    path = (getattr(config, "buildkit_config", None) or "").strip()
    if path:
        env["BUILDKIT_CONFIG"] = path
    if getattr(config, "buildkit_network_host", False):
        env["BUILDKIT_NETWORK_HOST"] = "true"
    if getattr(config, "buildkit_recreate_builder", False):
        env["BUILDKIT_RECREATE_BUILDER"] = "true"
    return env


def buildkit_env_prefix(config: Any) -> str:
    """Shell assignments to place directly before ``bash build-push.sh``."""
    return "".join(f"{name}={shlex.quote(value)} " for name, value in buildkit_env(config).items())
