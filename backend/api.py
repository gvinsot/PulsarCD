"""Assembly of the PulsarCD FastAPI application.

create_app() registers, in order, the exception handler, the middlewares, the
routers and the mounts.  Everything else has its own module:

  * app_state.py       the service instances, registries and caches;
  * lifespan.py        the startup and shutdown that fill and close them;
  * error_handling.py  the handler of uncaught exceptions;
  * mcp_mount.py       the optional MCP servers;
  * routes/            the endpoints, one APIRouter per domain.

Only main.py (and the tests that need the app) import this module.  Nothing
the app is made of may import it back: that would be an import cycle.
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

from . import mcp_mount
from .auth_middleware import auth_middleware
from .error_handling import unhandled_exception_handler
from .lifespan import lifespan
from .notifications_api import router as notifications_router
from .preview_routes import router as preview_router
from .routes import (
    actions as actions_routes,
    admin as admin_routes,
    agents as agents_routes,
    auth as auth_routes,
    config as config_routes,
    containers as containers_routes,
    dashboard as dashboard_routes,
    frontend as frontend_routes,
    health as health_routes,
    hosts as hosts_routes,
    logs as logs_routes,
    pipeline as pipeline_routes,
    recovery as recovery_routes,
    security as security_routes,
    stacks as stacks_routes,
    tag_cleanup as tag_cleanup_routes,
    terminal as terminal_routes,
    usage as usage_routes,
    webhooks as webhooks_routes,
)
from .run_history_api import router as run_history_router
from .security_headers import security_headers_middleware


def create_app() -> FastAPI:
    """Build the application; its state is process-wide, in app_state."""
    app = FastAPI(
        title="PulsarCD API",
        description="Docker container log aggregation and monitoring",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.add_exception_handler(Exception, unhandled_exception_handler)

    # ============== Middlewares ==============
    # Each one registered wraps the previous ones: security_headers_middleware is
    # the outermost, so its headers are also on auth_middleware's 401/403s.

    # CORS middleware - restricted to same-origin; only needed for dev/proxy setups
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[],
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT", "DELETE"],
        allow_headers=["Authorization", "Content-Type"],
    )
    app.middleware("http")(auth_middleware)
    app.middleware("http")(security_headers_middleware)

    # ============== Routes ==============
    # Registration order is matching order. Where two paths can match the same
    # request (/api/previews/plan vs /api/previews/{stack}, /api/pipeline/runs/repos
    # vs /api/pipeline/runs/{run_id}, /api/stacks/test-permissions/{owner}/{repo}
    # vs /api/stacks/{owner}/{repo}/tags, the /ai mounts), the first one wins, so
    # keep the relative order of such routes when moving things around.

    # Per-branch preview environments (backend/preview_routes.py)
    app.include_router(preview_router)
    # Pipeline run history (backend/run_history_api.py)
    app.include_router(run_history_router)

    mcp_mount.mount(app)

    app.include_router(auth_routes.router)
    app.include_router(admin_routes.router)
    # GET /api/admin/notifications and POST /api/admin/notifications/test
    app.include_router(notifications_router)
    app.include_router(dashboard_routes.router)
    app.include_router(security_routes.router)
    app.include_router(usage_routes.router)
    app.include_router(containers_routes.router)
    app.include_router(logs_routes.router)
    app.include_router(hosts_routes.router)
    app.include_router(health_routes.router)
    app.include_router(stacks_routes.router)
    app.include_router(config_routes.router)
    app.include_router(actions_routes.router)
    app.include_router(recovery_routes.router)
    app.include_router(tag_cleanup_routes.router)
    app.include_router(pipeline_routes.router)
    app.include_router(webhooks_routes.router)
    app.include_router(agents_routes.router)
    app.include_router(terminal_routes.router)

    # Serve static files (frontend)
    app.mount("/static", StaticFiles(directory="frontend/static"), name="static")
    app.include_router(frontend_routes.router)

    return app


app = create_app()
