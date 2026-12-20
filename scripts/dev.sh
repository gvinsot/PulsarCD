#!/bin/bash
# Local, non-interactive development commands. Never checks out or deploys code.
set -euo pipefail
cd "$(dirname "$0")/.."

usage() {
    cat <<'EOF'
Usage: bash scripts/dev.sh <command> [arguments]
  setup       Create .venv and install requirements-dev.txt (network required)
  check       Run static checks, shell syntax, Python and JavaScript tests
  test        Run Python and JavaScript tests
  python      Run pytest; remaining arguments select tests/options
  frontend    Run node --test; remaining arguments select tests/options
  agent       Run gofmt, go vet and go test for the Go host agent (agent/);
              remaining arguments are passed to go test (default ./...)
  static      Run ruff, mypy and the advisory dependency audit
  help        Show this message

Uses .venv automatically when present. PULSARCD_PYTHON overrides the interpreter.
PULSARCD_SKIP_AUDIT=1 disables the advisory network audit for offline checks.
Storage tests need a VictoriaLogs binary or VL_TEST_URL (disposable instance).
check and test run the agent suite when Go is installed and report it as skipped
otherwise (Dockerfile.agent always runs it during the agent image build).
EOF
}

PYTHON="${PULSARCD_PYTHON:-python3}"
if [[ -z "${PULSARCD_PYTHON:-}" && -x .venv/bin/python ]]; then
    PYTHON="$PWD/.venv/bin/python"
fi
# static-checks.sh resolves tools from PATH; keep them in the same environment.
if [[ "$PYTHON" == */* ]]; then
    export PATH="$(dirname "$PYTHON"):$PATH"
fi

python_tests() {
    if [[ $# -eq 0 ]]; then
        "$PYTHON" -m pytest tests/ -q -ra
    else
        "$PYTHON" -m pytest "$@"
    fi
}

frontend_tests() {
    if ! command -v node >/dev/null 2>&1; then
        echo 'Node.js is required for frontend tests; install it before running check.' >&2
        return 1
    fi
    if [[ $# -eq 0 ]]; then
        node --test tests/test_*.cjs
    else
        node --test "$@"
    fi
}

agent_tests() {
    if ! command -v go >/dev/null 2>&1; then
        echo 'Go is required for the agent tests; install the version of agent/go.mod.' >&2
        return 1
    fi
    (
        cd agent || exit 1
        local unformatted
        unformatted="$(gofmt -l .)"
        if [[ -n "$unformatted" ]]; then
            echo "gofmt needed:" >&2
            echo "$unformatted" >&2
            exit 1
        fi
        go vet ./... || exit 1
        if [[ $# -eq 0 ]]; then
            go test ./...
        else
            go test "$@"
        fi
    )
}

# The Go agent suite runs inside check/test only when Go is present: the test
# image has no Go toolchain, the agent image build runs the suite instead.
optional_agent_tests() {
    if [[ ! -f agent/go.mod ]]; then
        return 0
    fi
    if ! command -v go >/dev/null 2>&1; then
        echo "--> agent: SKIPPED (Go not installed; Dockerfile.agent runs these tests)" >&2
        return 0
    fi
    run_check agent agent_tests
}

shell_checks() {
    local file
    for file in scripts/*.sh; do
        bash -n "$file" || return 1
    done
}

# Keep independent checks running to report all failures in one agent iteration.
FAILED=()
run_check() {
    local name="$1"
    shift
    echo "==> $name"
    if "$@"; then
        echo "--> $name: passed"
    else
        FAILED+=("$name")
        echo "--> $name: FAILED"
    fi
}

COMMAND="${1:-help}"
if [[ $# -gt 0 ]]; then shift; fi
case "$COMMAND" in
    help|--help|-h) usage ;;
    setup|check|test|static)
        if [[ $# -gt 0 ]]; then
            echo "$COMMAND does not accept arguments; use python or frontend to select tests." >&2
            exit 2
        fi
        case "$COMMAND" in
            setup)
                "$PYTHON" -m venv .venv
                .venv/bin/python -m pip install -r requirements-dev.txt
                .venv/bin/python -m pip check
                ;;
            check|test)
                if [[ "$COMMAND" == check ]]; then
                    run_check static bash scripts/static-checks.sh
                    run_check shell shell_checks
                fi
                run_check python python_tests
                run_check frontend frontend_tests
                optional_agent_tests
                if [[ ${#FAILED[@]} -gt 0 ]]; then
                    echo "Checks failed: ${FAILED[*]}" >&2
                    exit 1
                fi
                ;;
            static) bash scripts/static-checks.sh ;;
        esac
        ;;
    python) python_tests "$@" ;;
    frontend) frontend_tests "$@" ;;
    agent) agent_tests "$@" ;;
    *) usage >&2; exit 2 ;;
esac
