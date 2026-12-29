"""FastAPI routers, one module per API domain.

backend.api includes them in order: keep that order in mind when adding a
route whose path can overlap another one.

App state (settings, the service clients, the action registries, ...) lives in
backend.app_state and is read as ``app_state.<name>`` at call time, so the
lifespan hook and tests patching backend.app_state reach this code too.
"""
