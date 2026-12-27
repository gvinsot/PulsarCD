# ============================================================================
# Stage: base - Common dependencies
# ============================================================================
# CVE-2026-115557: 3.11.18 rejects compromised eMudhra intermediate CA keys.
# Pin the patched release so a cached 3.11 image cannot retain the vulnerable SSL module.
FROM python:3.11.18-slim-trixie AS base

WORKDIR /app

# Install system dependencies including Docker CLI for build/deploy scripts
# CVE-2026-111497: require Debian's Brotli security backport (also used by curl).
RUN apt-get update && apt-get install -y \
    curl \
    libbrotli1 \
    git \
    openssh-client \
    ca-certificates \
    gnupg \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' libbrotli1)" ge '1.1.0-2+deb13u1' \
    && install -m 0755 -d /etc/apt/keyrings \
    && curl -fsSL https://download.docker.com/linux/debian/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg \
    && chmod a+r /etc/apt/keyrings/docker.gpg \
    && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/debian $(. /etc/os-release && echo "$VERSION_CODENAME") stable" > /etc/apt/sources.list.d/docker.list \
    && apt-get update \
    && apt-get install -y docker-ce-cli \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first for better caching
COPY requirements.txt security-constraints.txt ./
ENV PIP_CONSTRAINT=/app/security-constraints.txt
COPY scripts/check_brotli.py ./scripts/check_brotli.py
RUN pip install --no-cache-dir -r requirements.txt
RUN python scripts/check_brotli.py
# Validate runtime compatibility too: package metadata does not catch MCP's
# dependency on private Pydantic APIs. Fail the build before publishing images.
RUN pip check && python -c "from mcp.server.fastmcp import FastMCP"

# Copy application code
COPY shared/ ./shared/
COPY backend/ ./backend/
COPY frontend/ ./frontend/

# ============================================================================
# Stage: test - Run tests then exit
# ============================================================================
FROM base AS test

# The build-script tests execute Bash and its text-processing tools; git and
# Docker are stubbed, but envsubst and awk run for real.
RUN apt-get update && apt-get install -y --no-install-recommends bash gawk gettext-base libstdc++6 libatomic1 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=node:26.15.0-trixie-slim /usr/local/bin/node /usr/local/bin/node
RUN node --version

# A real VictoriaLogs for the storage integration tests (tests/conftest.py
# starts it on a temporary directory). Same version as the stack file.
COPY --from=victoriametrics/victoria-logs:v1.53.0 /victoria-logs-prod /usr/local/bin/victoria-logs

# Use the same dependency set as local agent workspaces.
COPY requirements-dev.txt ./
RUN pip install --no-cache-dir -r requirements-dev.txt
RUN python scripts/check_brotli.py

# pytest.ini carries asyncio_mode=auto (async tests are collected but not run
# without it, they fail as "async def not natively supported") and
# xfail_strict. Without this copy the image silently runs a different, weaker
# configuration than a developer machine.
COPY pytest.ini ./

# Copy test files. The Go host agent is tested by its own image build
# (Dockerfile.agent runs go vet and go test).
COPY tests/ ./tests/
# The build, deploy, verify and test scripts and their Python helpers are all
# exercised by the tests (with stubbed docker/git commands).
COPY scripts/ ./scripts/
# Security and settings tests check the swarm compose file's hardening and
# defaults (.env files are excluded by .dockerignore).
COPY devops/docker-compose.swarm.yml ./devops/docker-compose.swarm.yml
# Build contexts may come from a Windows checkout, while these tests run Bash
# on Linux. Match the scripts' Linux line endings and validate them at build time.
RUN sed -i 's/\r$//' scripts/*.sh scripts/*.py \
    && for f in scripts/*.sh; do bash -n "$f" || exit 1; done

# Static checks: ruff and mypy fail the build on likely bugs (undefined names,
# unknown attributes, bad calls); pip-audit only warns. pyproject.toml holds
# their configuration and scripts/static-checks.sh explains each choice.
COPY pyproject.toml ./
# Keep build-wiring regression tests active inside the test image too.
COPY Dockerfile ./
RUN bash scripts/static-checks.sh

# Run tests on container start
CMD ["bash", "scripts/dev.sh", "test"]

# ============================================================================
# Stage: geoip - city database (city and country in the Security view)
# ============================================================================
FROM base AS geoip

COPY scripts/fetch_geolite2.py ./scripts/fetch_geolite2.py
# Changes on every build (build-push.sh exports PULSARCD_BUILD_ID, the compose
# file passes it), so the layer cache never serves an old database. The echo
# makes the RUN depend on it.
ARG GEOIP_REFRESH=
# Without credentials the script falls back to DB-IP City Lite; when every
# download fails it only warns.
RUN --mount=type=secret,id=maxmind_account_id \
    --mount=type=secret,id=maxmind_license_key \
    echo "City database refresh: ${GEOIP_REFRESH:-none}" && python scripts/fetch_geolite2.py /geoip

# ============================================================================
# Stage: production (default) - Run the application
# ============================================================================
FROM base AS production

# Create non-root user
RUN useradd -m -s /bin/bash appuser && chown -R appuser:appuser /app
# Empty when the database could not be downloaded.
COPY --from=geoip /geoip/ ./geoip/
USER appuser

# Expose port
EXPOSE 8000

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/api/health')"

# Run the application
CMD ["python", "-m", "backend.main"]
