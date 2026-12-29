"""How the application is put together: no import cycle through backend.api."""

import ast
import subprocess
import sys
from pathlib import Path

BACKEND = Path(__file__).resolve().parent.parent / "backend"


def _imported_modules(path: Path):
    """Absolute names of everything ``path`` imports, at any nesting level."""
    package = ("backend",) + path.relative_to(BACKEND).parent.parts
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = package[:len(package) - node.level + 1] if node.level else ()
            module = ".".join(base + ((node.module,) if node.module else ()))
            yield module
            yield from (f"{module}.{alias.name}" for alias in node.names)


def test_no_backend_module_imports_the_assembled_app():
    offenders = [str(path.relative_to(BACKEND)) for path in BACKEND.rglob("*.py")
                 if "backend.api" in _imported_modules(path)]
    assert offenders == []


def test_app_state_loads_no_service():
    """app_state must stay importable from anywhere without creating a cycle."""
    code = ("import sys, backend.app_state; "
            "print(*sorted(m for m in sys.modules if m.startswith('backend.')))")
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                          cwd=BACKEND.parent)
    assert done.returncode == 0, done.stderr
    assert done.stdout.split() == [
        "backend.actions_queue", "backend.app_state",
        "backend.background_actions", "backend.durable_json",
    ]


def test_create_app_builds_independent_apps():
    from backend.api import app, create_app

    other = create_app()
    assert other is not app
    assert [getattr(r, "path", None) for r in other.routes] == [
        getattr(r, "path", None) for r in app.routes]
