#!/bin/bash
#
# Build and Push Docker Images
# ============================
# Builds Docker images from other repositories and pushes them to the registry
# named by $REGISTRY (default: registry.methodinfo.fr)
#
# Usage:
#   ./build-push.sh <folder> <version> [branch] [commit]
#
# Arguments:
#   folder  - Repository folder name (e.g., "Art Retrainer") or full path
#   version - Major.minor version (e.g., "1.0", "2.3"). Build number is auto-incremented as patch.
#             A preview tag "pv-<slug>" (see shared/preview_naming.py) builds a
#             per-branch preview instead: images are published under that tag
#             only (never the compose tag, never a release tag), the registry
#             skip check is bypassed because the tag moves with the branch, and
#             no git tag is created.
#   branch  - (Optional) Branch name to build from. If not specified, uses current branch
#   commit  - (Optional) Specific commit hash to checkout
#
# Examples:
#   ./build-push.sh "Art Retrainer" 1.0                # Build v1.0.1, v1.0.2, etc.
#   ./build-push.sh "Art Retrainer" 1.0 main           # Build from main branch
#   ./build-push.sh "Art Retrainer" 2.0 develop abc123 # Build specific commit
#
# The script will:
#   1. Update repository (checkout branch/commit if specified, or pull latest on current branch)
#   2. Build missing images together with buildx bake --push
#   3. Publish version and commit aliases, then tag the git repo when applicable
#      When services share an image repository with different source tags,
#      release tags include that variant (e.g. cuda-arm64-1.0.42, rocm-1.0.42).
#

set -e

# ============================================================================
# Configuration
# ============================================================================
# Registry host the images are pushed to / pulled from (no scheme). PulsarCD
# passes its configured registry (PULSARCD_GITHUB__REGISTRY_URL) as REGISTRY;
# the default keeps standalone runs working as before.
REGISTRY="${REGISTRY:-registry.methodinfo.fr}"
REGISTRY="${REGISTRY#http://}"
REGISTRY="${REGISTRY#https://}"
REGISTRY="${REGISTRY%/}"
DEVOPS_FOLDER="devops"
COMPOSE_FILE="docker-compose.swarm.yml"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# ============================================================================
# Functions
# ============================================================================

log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Timed phase markers, parsed by PulsarCD's run history (backend/run_history.py,
# parse_phase_markers) to break a build's duration down by step. BuildKit's
# own progress output carries no timestamps. One line per event:
#   ##pulsarcd-phase <name> start|end <epoch seconds>
# Names contain no spaces. Only one phase is open at a time: starting a phase
# closes the previous one. A phase left open (the script died in it) is
# closed by the parser at the end of the run.
PULSARCD_PHASE_OPEN=""

_phase_now() {
    # Bash 5 gives microseconds without a fork; older shells fall back to date.
    local now="${EPOCHREALTIME:-}"
    [ -n "$now" ] || now=$(date +%s)
    printf '%s' "${now/,/.}"
}

phase_start() {
    phase_end
    PULSARCD_PHASE_OPEN="${1// /_}"
    echo "##pulsarcd-phase $PULSARCD_PHASE_OPEN start $(_phase_now)"
}

phase_end() {
    if [ -n "$PULSARCD_PHASE_OPEN" ]; then
        echo "##pulsarcd-phase $PULSARCD_PHASE_OPEN end $(_phase_now)"
        PULSARCD_PHASE_OPEN=""
    fi
    return 0
}

show_usage() {
    echo "Usage: $0 <folder> <version> [branch] [commit]"
    echo ""
    echo "Arguments:"
    echo "  folder  - Repository folder name (sibling to this repo) or full path"
    echo "  version - Major.minor version (e.g., 1.0, 2.3). Patch is auto-incremented."
    echo "  branch  - (Optional) Branch name to build from. If not specified, uses current branch"
    echo "  commit  - (Optional) Specific commit hash to checkout"
    echo ""
    echo "Examples:"
    echo "  $0 \"Art Retrainer\" 1.0                # Build v1.0.1, v1.0.2, etc."
    echo "  $0 \"Art Retrainer\" 1.0 main           # Build from main branch"
    echo "  $0 \"Art Retrainer\" 2.0 develop abc123 # Build specific commit"
    exit 1
}

# Backup .env files before git operations
backup_env_files() {
    local repo_path="$1"
    ENV_BACKUP_DIR=$(mktemp -d)
    
    # Find and backup all .env files (and the .env.build build secrets)
    while IFS= read -r -d '' env_file; do
        local rel_path="${env_file#$repo_path/}"
        local backup_path="$ENV_BACKUP_DIR/$rel_path"
        mkdir -p "$(dirname "$backup_path")"
        cp "$env_file" "$backup_path"
        log_info "Backed up: $rel_path"
    done < <(find "$repo_path" \( -name ".env" -o -name ".env.build" \) -type f -print0 2>/dev/null)
}

# Restore .env files after git operations
restore_env_files() {
    local repo_path="$1"
    
    if [ -n "$ENV_BACKUP_DIR" ] && [ -d "$ENV_BACKUP_DIR" ]; then
        while IFS= read -r -d '' backup_file; do
            local rel_path="${backup_file#$ENV_BACKUP_DIR/}"
            local target_path="$repo_path/$rel_path"
            mkdir -p "$(dirname "$target_path")"
            cp "$backup_file" "$target_path"
            log_info "Restored: $rel_path"
        done < <(find "$ENV_BACKUP_DIR" \( -name ".env" -o -name ".env.build" \) -type f -print0 2>/dev/null)
        
        # Cleanup backup directory
        rm -rf "$ENV_BACKUP_DIR"
    fi
}

# Get the next patch number for a given major.minor version
get_next_patch_number() {
    local repo_path="$1"
    local version="$2"
    local current_max=0
    
    # Fetch all tags
    git -C "$repo_path" fetch --tags 2>/dev/null || true
    
    # Find the highest patch number for this version (format: v1.0.X)
    local tags=$(git -C "$repo_path" tag -l "v${version}.*" 2>/dev/null)
    
    for tag in $tags; do
        # Extract the patch number from vX.Y.Z
        local patch="${tag##*.}"
        if [[ "$patch" =~ ^[0-9]+$ ]] && [ "$patch" -gt "$current_max" ]; then
            current_max=$patch
        fi
    done
    
    echo $((current_max + 1))
}

# Keep each image paired with the service that actually builds it. A service
# without a build section may reference the same image but is not a Bake target.
get_build_services() {
    awk '
    function emit() {
        if (has_build && image != "")
            print service "|" image "|" platforms
    }
    /^[[:space:]]{2}[^[:space:]#][^:]*:/ {
        emit()
        service = $0
        sub(/:.*/, "", service)
        gsub(/[[:space:]"\047]/, "", service)
        # Bake converts dots in Compose service names to underscores.
        gsub(/\./, "_", service)
        image = platforms = ""
        has_build = 0
    }
    /^[[:space:]]{4}(image|x-platforms):[[:space:]]*/ {
        key = $1
        sub(/^[[:space:]]+(image|x-platforms):[[:space:]]*/, "")
        sub(/[[:space:]]*$/, "")
        gsub(/["\047]/, "")
        if (key == "image:") image = $0
        else platforms = $0
    }
    /^[[:space:]]{4}build:/ { has_build = 1 }
    END { emit() }
    ' "$1" | envsubst
}

# Distinct builds in one repository (e.g. :rocm and :cuda-arm64) must not
# overwrite each other's release tags or satisfy each other's skip check.
image_version_tag() {
    local image="$1" version="$2" other
    for other in "${IMAGES[@]}"; do
        if [ "${other%:*}" = "${image%:*}" ] && [ "$other" != "$image" ]; then
            printf '%s:%s-%s\n' "${image%:*}" "${image##*:}" "$version"
            return
        fi
    done
    printf '%s:%s\n' "${image%:*}" "$version"
}

# ============================================================================
# Main Script
# ============================================================================

# Check arguments
if [ $# -lt 2 ]; then
    log_error "Missing required arguments"
    show_usage
fi

REPO_FOLDER="$1"
VERSION="$2"
BRANCH="${3:-}"
COMMIT="${4:-}"
NO_CACHE="${5:-}"

# Validate version format (major.minor, major.minor.patch or a preview tag)
FULL_VERSION_PROVIDED=false
PREVIEW_BUILD=false
if [[ "$VERSION" =~ ^pv-[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$ ]]; then
    # Preview build: the tag is the whole version, there is no release.
    PREVIEW_BUILD=true
elif [[ "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    # Full version provided (e.g., 1.0.5) - skip auto-increment and git tagging
    FULL_VERSION_PROVIDED=true
elif [[ "$VERSION" =~ ^[0-9]+\.[0-9]+$ ]]; then
    # Major.minor provided (e.g., 1.0) - will auto-increment patch
    :
else
    log_error "Invalid version format: $VERSION"
    log_error "Version must be major.minor (e.g., 1.0), major.minor.patch (e.g., 1.0.5) or a preview tag (pv-<slug>)"
    exit 1
fi

# Get the script's directory and the parent of the parent (where repositories are)
# Script is in: PulsarCD/scripts/
# Repos are in: parent of PulsarCD/ (e.g., ~/repos/)
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPOS_DIR="$(dirname "$(dirname "$SCRIPT_DIR")")"

# Resolve absolute path
if [[ "$REPO_FOLDER" = /* ]]; then
    # Absolute path
    REPO_PATH="$REPO_FOLDER"
elif [[ "$REPO_FOLDER" = ./* ]] || [[ "$REPO_FOLDER" = ../* ]]; then
    # Relative path starting with ./ or ../
    REPO_PATH="$(cd "$SCRIPT_DIR" && cd "$REPO_FOLDER" && pwd)"
else
    # Just a folder name - look in parent directory (sibling repos)
    REPO_PATH="$REPOS_DIR/$REPO_FOLDER"
fi

# Define devops folder path (after REPO_PATH is set)
# Safety: if REPO_PATH already ends with /devops, don't append it again
if [[ "$REPO_PATH" == */devops ]]; then
    DEVOPS_PATH="$REPO_PATH"
    REPO_PATH="$(dirname "$REPO_PATH")"
else
    DEVOPS_PATH="$REPO_PATH/$DEVOPS_FOLDER"
fi
COMPOSE_PATH="$DEVOPS_PATH/$COMPOSE_FILE"

# Validate repository exists
if [ ! -d "$REPO_PATH" ]; then
    log_error "Repository folder not found: $REPO_FOLDER"
    exit 1
fi

# Validate it's a git repository
if [ ! -d "$REPO_PATH/.git" ]; then
    log_error "Not a git repository: $REPO_PATH"
    exit 1
fi


echo ""
echo "=============================================="
echo "  Build and Push Docker Images"
echo "=============================================="
echo ""
log_info "Repository: $REPO_PATH"
log_info "DevOps folder: $DEVOPS_PATH"
log_info "Version: $VERSION.x (patch auto-incremented)"
[ -n "$BRANCH" ] && log_info "Branch: $BRANCH" || log_info "Branch: (current)"
[ -n "$COMMIT" ] && log_info "Commit: $COMMIT"
log_info "Compose file: $DEVOPS_FOLDER/$COMPOSE_FILE"
log_info "Registry: $REGISTRY"
echo ""

# ============================================================================
# Step 1: Update repository (checkout branch/commit or pull latest)
# ============================================================================
cd "$REPO_PATH"

# Backup .env files before any git operations
backup_env_files "$REPO_PATH"

# Save current state
ORIGINAL_BRANCH=$(git rev-parse --abbrev-ref HEAD 2>/dev/null || echo "")
ORIGINAL_COMMIT=$(git rev-parse HEAD 2>/dev/null || echo "")

# Stash any local changes
if ! git diff --quiet HEAD 2>/dev/null; then
    log_warning "Stashing local changes..."
    git stash push -m "build-push-script-autostash-$(date +%Y%m%d%H%M%S)"
    STASHED=true
else
    STASHED=false
fi

# Fetch latest changes
phase_start git-checkout
log_info "Fetching latest changes from remote..."
git fetch --all --prune

if [ -n "$BRANCH" ]; then
    # Branch specified - checkout that branch
    log_info "Checking out branch: $BRANCH"
    
    # Check if branch exists locally
    if git show-ref --verify --quiet "refs/heads/$BRANCH"; then
        # Local branch exists - checkout
        git checkout "$BRANCH" || {
            log_error "Failed to checkout branch: $BRANCH"
            exit 1
        }
    elif git show-ref --verify --quiet "refs/remotes/origin/$BRANCH"; then
        # Branch exists on remote but not locally - create tracking branch
        log_info "Creating local tracking branch for origin/$BRANCH"
        git checkout -b "$BRANCH" "origin/$BRANCH" || {
            log_error "Failed to checkout remote branch: origin/$BRANCH"
            exit 1
        }
    elif git show-ref --verify --quiet "refs/tags/$BRANCH"; then
        # It's a tag - checkout in detached HEAD
        log_info "Checking out tag: $BRANCH"
        git checkout "refs/tags/$BRANCH" || {
            log_error "Failed to checkout tag: $BRANCH"
            exit 1
        }
    else
        # Branch/tag doesn't exist locally or remotely
        log_error "Branch or tag not found: $BRANCH (checked locally and on origin)"
        exit 1
    fi

    # Pull latest if no specific commit (and not in detached HEAD)
    if [ -z "$COMMIT" ]; then
        log_info "Pulling latest changes..."
        git pull origin "$BRANCH" || log_warning "Could not pull (may be a local-only branch or a tag)"
    else
        # Checkout specific commit
        log_info "Checking out commit: $COMMIT"
        git checkout "$COMMIT" || {
            log_error "Failed to checkout commit: $COMMIT"
            exit 1
        }
    fi
else
    # No branch specified - use current branch
    if [ -z "$ORIGINAL_BRANCH" ] || [ "$ORIGINAL_BRANCH" = "HEAD" ]; then
        log_warning "Currently in detached HEAD state"
        if [ -n "$COMMIT" ]; then
            # Checkout specific commit
            log_info "Checking out commit: $COMMIT"
            git checkout "$COMMIT" || {
                log_error "Failed to checkout commit: $COMMIT"
                exit 1
            }
        else
            log_warning "Staying in detached HEAD state - consider specifying a branch"
        fi
        BRANCH="detached"
    else
        # We're on a branch
        BRANCH="$ORIGINAL_BRANCH"
        log_info "Using current branch: $BRANCH"
        
        if [ -n "$COMMIT" ]; then
            # Checkout specific commit
            log_info "Checking out commit: $COMMIT"
            git checkout "$COMMIT" || {
                log_error "Failed to checkout commit: $COMMIT"
                exit 1
            }
        else
            # Pull latest on current branch
            log_info "Pulling latest changes for branch: $BRANCH"
            git pull origin "$BRANCH" 2>/dev/null || log_warning "Could not pull (may be a local-only branch)"
        fi
    fi
fi

# Get the current commit hash
CURRENT_COMMIT=$(git rev-parse HEAD)
CURRENT_COMMIT_SHORT=$(git rev-parse --short HEAD)
log_success "Checked out: $CURRENT_COMMIT_SHORT"
phase_end

# Restore .env files after git operations
restore_env_files "$REPO_PATH"

# ============================================================================
# Step 2: Get version (major.minor.patch)
# ============================================================================
if [ "$PREVIEW_BUILD" = true ]; then
    FULL_VERSION="$VERSION"
    VERSION_TAG=""
    log_info "Preview build: images tagged $FULL_VERSION, no release version, no git tag"
elif [ "$FULL_VERSION_PROVIDED" = true ]; then
    FULL_VERSION="$VERSION"
    VERSION_TAG="v${FULL_VERSION}"
    log_info "Version: $FULL_VERSION (tag: $VERSION_TAG) [exact version, no auto-increment]"
else
    PATCH_NUMBER=$(get_next_patch_number "$REPO_PATH" "$VERSION")
    FULL_VERSION="${VERSION}.${PATCH_NUMBER}"
    VERSION_TAG="v${FULL_VERSION}"
    log_info "Version: $FULL_VERSION (tag: $VERSION_TAG)"
fi

# ============================================================================
# Step 3: Get images to build
# ============================================================================
log_info "Analyzing $COMPOSE_FILE..."

# Validate devops folder exists
if [ ! -d "$DEVOPS_PATH" ]; then
    log_error "DevOps folder not found: $DEVOPS_PATH"
    log_error "Expected folder structure: <repo>/devops/docker-compose.swarm.yml"
    exit 1
fi

# Validate docker-compose.swarm.yml exists
if [ ! -f "$COMPOSE_PATH" ]; then
    log_error "Compose file not found: $COMPOSE_PATH"
    exit 1
fi

# Save script arguments before sourcing .env (which might override VERSION, etc.)
SCRIPT_VERSION="$VERSION"
SCRIPT_REPO_FOLDER="$REPO_FOLDER"

# Load environment variables from .env BEFORE reading compose file
# so that variable substitution (e.g., ${REGISTRY_URL}) works correctly
if [ -f "$DEVOPS_PATH/.env" ]; then
    log_info "Loading environment variables from devops/.env..."
    set -a
    source "$DEVOPS_PATH/.env"
    set +a
elif [ -f "$REPO_PATH/.env" ]; then
    log_info "Loading environment variables from .env..."
    set -a
    source "$REPO_PATH/.env"
    set +a
fi

# Restore script arguments (they take priority over .env values)
VERSION="$SCRIPT_VERSION"

# Export build-time variables so envsubst/compose can resolve them
export REGISTRY_URL="${REGISTRY_URL:-$REGISTRY}"
export REGISTRY
export REPO_NAME="${REPO_NAME:-$(basename "$REPO_PATH")}"
export VERSION="${VERSION}"
export DOCKER_REGISTRY_URL="${DOCKER_REGISTRY_URL:-$REGISTRY}"
# Unique per run: a compose build arg set to it reruns, on every build, the
# Dockerfile steps that depend on it (e.g. downloading data that changes).
export PULSARCD_BUILD_ID="$(date +%s)-$$"

log_info "REGISTRY_URL=$REGISTRY_URL"
log_info "REPO_NAME=$REPO_NAME"

# Build-time secrets (BuildKit): every KEY of devops/.env.build (the "Build"
# tab of the .env editor; parsed, never sourced) and every BUILD_SECRET_<ID>
# of devops/.env becomes a secret of every service with a build section,
# through a compose override used for this build only (never deployed). The
# whole .env.build is also the secret build_env. See build_secrets.py.
BAKE_ARGS=(-f "$COMPOSE_PATH")
BUILD_ENV_FILE=""
[ -f "$DEVOPS_PATH/.env.build" ] && BUILD_ENV_FILE="$DEVOPS_PATH/.env.build"
if [ -n "$BUILD_ENV_FILE" ] || env | grep -q '^BUILD_SECRET_'; then
    BUILD_SECRETS_DIR=$(mktemp -d)
    chmod 700 "$BUILD_SECRETS_DIR"
    trap 'rm -rf "$BUILD_SECRETS_DIR"' EXIT
    BUILD_SECRETS_OVERRIDE="$BUILD_SECRETS_DIR/compose.build-secrets.yml"
    if ! BUILD_SECRET_IDS=$(python3 "$SCRIPT_DIR/build_secrets.py" "$COMPOSE_PATH" "$BUILD_SECRETS_DIR" "$BUILD_SECRETS_OVERRIDE" ${BUILD_ENV_FILE:+"$BUILD_ENV_FILE"}); then
        log_error "Invalid build secrets (devops/.env.build or BUILD_SECRET_* in devops/.env)"
        exit 1
    fi
    if [ -f "$BUILD_SECRETS_OVERRIDE" ]; then
        # Bake checks file-backed secrets outside the repository as well.
        BAKE_ARGS+=(-f "$BUILD_SECRETS_OVERRIDE" "--allow=fs.read=$BUILD_SECRETS_DIR")
        log_info "Build secrets: $BUILD_SECRET_IDS"
    fi
fi

log_info "Reading images from compose file..."
IMAGES=()
declare -A IMAGE_SERVICES IMAGE_PLATFORMS
while IFS='|' read -r service img platforms; do
    # envsubst leaves Compose defaults such as ${VAR:-default} intact.
    if [[ "$img" == *'${'* ]]; then
        img=$(printf '%s' "$img" | sed -E 's/\$\{([^:}]+):-([^}]+)\}/\2/g')
    fi
    if [[ ! "$service" =~ ^[a-zA-Z0-9_][a-zA-Z0-9_-]*$ ]] || [ -z "$img" ]; then
        log_error "Cannot resolve build service and image in $COMPOSE_FILE"
        exit 1
    fi
    # Several services can share the same resolved image. Build it once.
    [ -z "${IMAGE_SERVICES[$img]}" ] || continue
    IMAGES+=("$img")
    IMAGE_SERVICES["$img"]="$service"
    IMAGE_PLATFORMS["$img"]="$platforms"
done < <(get_build_services "$COMPOSE_PATH")

if [ "${#IMAGES[@]}" -eq 0 ]; then
    log_error "No services with 'build:' section found in $COMPOSE_FILE"
    echo ""
    log_error "The script looks for services that have:"
    log_error "  1. A 'build:' section (to build the image)"
    log_error "  2. An 'image:' line"
    echo ""
    log_info "Checking compose file for debugging..."
    
    # Check if file has any services
    if ! grep -qE "^\s+[a-zA-Z0-9_-]+:" "$COMPOSE_PATH" 2>/dev/null; then
        log_warning "  - No services found in the compose file"
    else
        log_info "  - Services found in compose file:"
        grep -E "^\s+[a-zA-Z0-9_-]+:" "$COMPOSE_PATH" 2>/dev/null | sed 's/^/    /' || true
    fi
    
    # Check for build sections
    if ! grep -qE "^\s+build:" "$COMPOSE_PATH" 2>/dev/null; then
        log_warning "  - No 'build:' sections found"
    else
        log_info "  - Services with 'build:' section found:"
        # Find services that have build section
        awk '/^[[:space:]]*[a-zA-Z0-9_-]+:[[:space:]]*$/{service=$0; gsub(/[[:space:]]*:|[[:space:]]*$/, "", service)} /^[[:space:]]+build:/{print "    - " service}' "$COMPOSE_PATH" 2>/dev/null || true
    fi
    
    # Check for images with registry
    if ! grep -qE "^\s+image:.*${REGISTRY}" "$COMPOSE_PATH" 2>/dev/null; then
        log_warning "  - No 'image:' lines found starting with $REGISTRY/"
    else
        log_info "  - Images found starting with $REGISTRY/:"
        grep -E "^\s+image:.*${REGISTRY}" "$COMPOSE_PATH" 2>/dev/null | sed 's/^/    /' || true
    fi
    
    echo ""
    log_info "Example of correct configuration:"
    echo "  services:"
    echo "    my-service:"
    echo "      image: $REGISTRY/my-project/my-service:latest"
    echo "      build:"
    echo "        context: .."
    echo "        dockerfile: my-service/Dockerfile"
    echo ""
    exit 1
fi

echo ""
log_info "Images to build:"
for img in "${IMAGES[@]}"; do
    echo "  - $img"
done
echo ""

# ============================================================================
# Step 3b: Detect per-service and global multi-arch build requirements
# ============================================================================
# Global fallback for services without an explicit x-platforms value.
BUILD_PLATFORMS="${BUILD_PLATFORMS:-}"

# Check for global x-build-platforms in compose file
if [ -z "$BUILD_PLATFORMS" ]; then
    COMPOSE_PLATFORMS=$(awk '/^x-build-platforms:/{gsub(/^x-build-platforms:[[:space:]]*/, ""); gsub(/[[:space:]]*$/, ""); gsub(/"/, ""); gsub(/\047/, ""); print}' "$COMPOSE_PATH" 2>/dev/null)
    if [ -n "$COMPOSE_PLATFORMS" ]; then
        BUILD_PLATFORMS="$COMPOSE_PLATFORMS"
        log_info "Global multi-arch platforms from compose: $BUILD_PLATFORMS"
    fi
fi

# ============================================================================
# Step 4a: Check which images already exist in registry
# ============================================================================
phase_start registry-check
IMAGES_TO_BUILD=()
IMAGES_SKIPPED=()

for img in "${IMAGES[@]}"; do
    TARGET_TAG=$(image_version_tag "$img" "$FULL_VERSION")

    # New releases are normally absent. Listing tags avoids asking the registry
    # for a missing manifest, which Distribution logs as an error. Verify any
    # listed tag with Docker as before; auth/network/pagination failures also
    # fall back to Docker instead of trusting an incomplete list.
    TAG_STATUS=2
    if [ "$PREVIEW_BUILD" = true ]; then
        # A preview tag follows its branch: an existing image is an older
        # commit, never a reason to skip. The layer cache keeps it cheap.
        IMAGES_TO_BUILD+=("$img")
        continue
    fi
    if [ "$NO_CACHE" != "--no-cache" ]; then
        if python3 "$SCRIPT_DIR/registry_tag_exists.py" "$TARGET_TAG"; then
            TAG_STATUS=0
        else
            TAG_STATUS=$?
        fi
    fi
    if [ "$NO_CACHE" != "--no-cache" ] && [ "$TAG_STATUS" -ne 3 ] && docker manifest inspect "$TARGET_TAG" >/dev/null 2>&1; then
        log_success "Image $TARGET_TAG already exists in registry — skipping build"
        IMAGES_SKIPPED+=("$img")
    else
        IMAGES_TO_BUILD+=("$img")
    fi
done
phase_end

if [ "${#IMAGES_TO_BUILD[@]}" -eq 0 ]; then
    log_success "All images already exist in registry for version $FULL_VERSION — nothing to build"
    # Restore original state
    if [ -n "$ORIGINAL_BRANCH" ] && [ "$ORIGINAL_BRANCH" != "HEAD" ]; then
        CURRENT_BRANCH=$(git rev-parse --abbrev-ref HEAD 2>/dev/null || echo "HEAD")
        if [ "$CURRENT_BRANCH" != "$ORIGINAL_BRANCH" ]; then
            git checkout "$ORIGINAL_BRANCH" 2>/dev/null || true
        fi
    fi
    if [ "$STASHED" = true ]; then
        git stash pop 2>/dev/null || true
    fi
    echo ""
    echo "=============================================="
    echo "  Build Skipped (images already exist)"
    echo "=============================================="
    echo ""
    log_success "Version: $FULL_VERSION"
    log_info "All images for this version are already in the registry."
    log_info "Use --no-cache to force a rebuild."
    echo ""
    echo "--- COMPLETED ---"
    exit 0
fi

if [ "${#IMAGES_SKIPPED[@]}" -gt 0 ]; then
    log_info "Images to build (new): ${IMAGES_TO_BUILD[*]}"
    log_info "Images skipped (already exist): ${IMAGES_SKIPPED[*]}"
fi

# ============================================================================
# Step 4b: Build and push all selected services in one Bake invocation
# ============================================================================
abort_build() {
    if [ -n "$ORIGINAL_BRANCH" ]; then
        git checkout "$ORIGINAL_BRANCH" 2>/dev/null || true
    fi
    if [ "$STASHED" = true ]; then
        git stash pop 2>/dev/null || true
    fi
    exit 1
}

# Share the multi-arch builder across mixed batches so BuildKit can reuse
# common stages. Only the platforms of targets still to build are required.
BUILDER_NAME=default
BAKE_TARGETS=()
BAKE_ARGS+=("--allow=fs.read=$REPO_PATH" --push)
REQUESTED_PLATFORMS=()
PUSH_TAGS=()
if [ "$NO_CACHE" = "--no-cache" ]; then
    BAKE_ARGS+=(--no-cache)
    log_info "Building with --no-cache (forced fresh build)"
fi

for img in "${IMAGES_TO_BUILD[@]}"; do
    service="${IMAGE_SERVICES[$img]}"
    # Bake expands "default" to the full group even for a service named default.
    if [ "$service" = default ]; then
        log_error "Cannot target service 'default' without building the entire Bake group"
        abort_build
    fi
    platforms="${IMAGE_PLATFORMS[$img]:-$BUILD_PLATFORMS}"
    if [ -n "$platforms" ]; then
        BUILDER_NAME=pulsarcd-multiarch
    else
        platforms="${DOCKER_DEFAULT_PLATFORM:-linux/amd64}"
    fi
    platforms="${platforms//[[:space:]]/}"
    # Previews must never overwrite the Compose tag used by production.
    push_tag="$img"
    if [ "$PREVIEW_BUILD" = true ]; then
        push_tag=$(image_version_tag "$img" "$FULL_VERSION")
    fi
    BAKE_TARGETS+=("$service")
    BAKE_ARGS+=(--set "$service.platform=$platforms" --set "$service.tags=$push_tag")
    REQUESTED_PLATFORMS+=("$platforms")
    PUSH_TAGS+=("$push_tag")
    log_info "Building $service: $push_tag ($platforms)"
done

# Creation options of the docker-container builder, exported by PulsarCD from
# its github.* settings (see README "BuildKit builder options"):
#   BUILDKIT_GC_KEEP_STORAGE  cache kept by the builder's GC, e.g. "150GB".
#                             BuildKit's default (10% of the disk) evicts the
#                             whole cache between two builds of heavy images.
#   BUILDKIT_CONFIG           path of a complete buildkitd.toml on the build
#                             host; takes precedence over the generated one.
#   BUILDKIT_NETWORK_HOST     "true": --driver-opt network=host, so buildkitd
#                             uses the host's network stack (DNS, MTU) instead
#                             of a bridge that can be orders of magnitude slower.
#   BUILDKIT_RECREATE_BUILDER "true": consent to remove and recreate an existing
#                             builder whose creation options differ (its cache
#                             and appended nodes are lost).
# Options apply at creation only: a builder created with other options is
# reported, never silently recreated.
BUILDER_STATE_DIR="${PULSARCD_BUILDER_STATE_DIR:-${HOME:-/root}/.docker/buildx/pulsarcd}"

_is_true() {
    case "$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')" in
        1|true|yes|on) return 0 ;;
    esac
    return 1
}

# buildkitd.toml for BUILDKIT_GC_KEEP_STORAGE: transient source/cache mounts
# go first after 48h, then everything above the kept size.
_buildkitd_gc_config() {
    local keep="$1"
    cat <<TOML
# Generated by PulsarCD build-push.sh (BUILDKIT_GC_KEEP_STORAGE=$keep)
[worker.oci]
  gc = true
  gckeepstorage = "$keep"

  [[worker.oci.gcpolicy]]
    filters = ["type==source.local", "type==exec.cachemount", "type==source.git.checkout"]
    keepDuration = "48h"

  [[worker.oci.gcpolicy]]
    all = true
    keepBytes = "$keep"
TOML
}

# Fills BUILDER_CREATE_CMD (the full `docker buildx create` command) and
# BUILDER_FINGERPRINT (what the options produce, to spot a builder created
# with different ones). Writes the generated config to BUILDKITD_CONFIG_TMP.
_prepare_builder_options() {
    local name="$1" config_desc="none"
    BUILDER_CREATE_CMD=(docker buildx create --name "$name" --driver docker-container)
    BUILDKITD_CONFIG_TMP=""
    if [ -n "${BUILDKIT_CONFIG:-}" ]; then
        if [ ! -f "$BUILDKIT_CONFIG" ]; then
            log_error "BUILDKIT_CONFIG points to a missing file: $BUILDKIT_CONFIG"
            return 1
        fi
        BUILDER_CREATE_CMD+=(--buildkitd-config "$BUILDKIT_CONFIG")
        config_desc="file:$(sha256sum < "$BUILDKIT_CONFIG" | cut -c1-16)"
    elif [ -n "${BUILDKIT_GC_KEEP_STORAGE:-}" ]; then
        if ! [[ "$BUILDKIT_GC_KEEP_STORAGE" =~ ^[0-9]+(\.[0-9]+)?([KMGT]i?B|B)?$ ]]; then
            log_error "Invalid BUILDKIT_GC_KEEP_STORAGE '$BUILDKIT_GC_KEEP_STORAGE' (expected e.g. 150GB, 500GiB or a byte count)"
            return 1
        fi
        BUILDKITD_CONFIG_TMP=$(mktemp "${TMPDIR:-/tmp}/pulsarcd-buildkitd.XXXXXX")
        _buildkitd_gc_config "$BUILDKIT_GC_KEEP_STORAGE" > "$BUILDKITD_CONFIG_TMP"
        BUILDER_CREATE_CMD+=(--buildkitd-config "$BUILDKITD_CONFIG_TMP")
        config_desc="gc:$BUILDKIT_GC_KEEP_STORAGE"
    fi
    local network="bridge"
    if _is_true "${BUILDKIT_NETWORK_HOST:-}"; then
        BUILDER_CREATE_CMD+=(--driver-opt network=host)
        network="host"
    fi
    BUILDER_CREATE_CMD+=(--use)
    BUILDER_FINGERPRINT="config=$config_desc network=$network"
}

_create_builder() {
    log_info "Creating buildx builder: $BUILDER_NAME ($BUILDER_FINGERPRINT)"
    "${BUILDER_CREATE_CMD[@]}"
    mkdir -p "$BUILDER_STATE_DIR" 2>/dev/null &&
        printf '%s\n' "$BUILDER_FINGERPRINT" > "$BUILDER_STATE_DIR/$BUILDER_NAME.options" 2>/dev/null ||
        log_warning "Could not record the builder options in $BUILDER_STATE_DIR"
}

phase_start builder-setup
if [ "$BUILDER_NAME" != default ]; then
    _prepare_builder_options "$BUILDER_NAME" || abort_build
    if ! docker buildx inspect "$BUILDER_NAME" >/dev/null 2>&1; then
        _create_builder
    else
        # Builders created before options were recorded carry BuildKit's
        # defaults: bridge network, default GC.
        RECORDED_OPTIONS=$(cat "$BUILDER_STATE_DIR/$BUILDER_NAME.options" 2>/dev/null || echo "config=none network=bridge")
        if [ "$RECORDED_OPTIONS" != "$BUILDER_FINGERPRINT" ]; then
            if _is_true "${BUILDKIT_RECREATE_BUILDER:-}"; then
                log_warning "Recreating builder '$BUILDER_NAME' (BUILDKIT_RECREATE_BUILDER): $RECORDED_OPTIONS -> $BUILDER_FINGERPRINT"
                docker buildx rm "$BUILDER_NAME"
                _create_builder
            else
                log_warning "Builder '$BUILDER_NAME' was created with other options than requested"
                log_warning "  current:   $RECORDED_OPTIONS"
                log_warning "  requested: $BUILDER_FINGERPRINT"
                log_warning "  Keeping it as is. To apply the new options (drops its cache and appended nodes):"
                log_warning "    docker buildx rm $BUILDER_NAME   # then rebuild, or set BUILDKIT_RECREATE_BUILDER=true"
                docker buildx use "$BUILDER_NAME"
            fi
        else
            docker buildx use "$BUILDER_NAME"
        fi
    fi
    [ -n "$BUILDKITD_CONFIG_TMP" ] && rm -f "$BUILDKITD_CONFIG_TMP"
fi

# Keep the host cache baseline alongside the dedicated builder's usage.
_log_builder_cache_usage() {
    local builder usage
    local builders=(default)
    [ "$BUILDER_NAME" = default ] || builders+=("$BUILDER_NAME")
    for builder in "${builders[@]}"; do
        usage=$(docker buildx du --builder "$builder" 2>/dev/null |
            grep -E '^(Shared|Private|Reclaimable|Total):' | tr -s ' \t' ' ' | paste -sd ';' -) || true
        log_info "Build cache [$builder]: ${usage:-unavailable}"
    done
}

# Fail before pulling base images if the builder cannot run a requested platform.
_normalize_platforms() {
    # One platform per line, trimmed. The trailing star marks a node's
    # native platform ("linux/arm64*") and is decoration, not part of the
    # name: keeping it rejects the architecture that is best supported.
    tr ',' '\n' | sed 's/^[[:space:]]*//; s/[[:space:]]*$//; s/\*$//' | grep -v '^$' | sort -u
}

WANTED_PLATFORMS=$(printf '%s\n' "${REQUESTED_PLATFORMS[@]}" | _normalize_platforms)
if ! BUILDER_DETAILS=$(docker buildx inspect --bootstrap "$BUILDER_NAME"); then
    log_error "Could not inspect builder '$BUILDER_NAME'"
    abort_build
fi
AVAILABLE_PLATFORMS=$(printf '%s\n' "$BUILDER_DETAILS" |
    sed -n 's/^[[:space:]]*Platforms:[[:space:]]*//p' | _normalize_platforms)

MISSING_PLATFORMS=""
for plat in $WANTED_PLATFORMS; do
    printf '%s\n' "$AVAILABLE_PLATFORMS" | grep -Fqx -- "$plat" || MISSING_PLATFORMS="$MISSING_PLATFORMS $plat"
done

if [ -n "$MISSING_PLATFORMS" ]; then
    log_error "Builder '$BUILDER_NAME' cannot build:$MISSING_PLATFORMS"
    log_info "It offers: $(echo $AVAILABLE_PLATFORMS | tr '\n' ' ')"
    log_info ""
    if [ "$BUILDER_NAME" != default ]; then
        log_info "Add a native node of that architecture to the builder:"
        log_info "  docker context create <node> --docker host=ssh://<user>@<host>"
        log_info "  docker buildx create --append --name $BUILDER_NAME --node <node-name> --platform <platform> <node>"
    fi
    log_info ""
    log_info "Emulation on this host is slower and lost on reboot:"
    log_info "  docker run --privileged --rm tonistiigi/binfmt --install <arch>"
    abort_build
fi

log_success "Builder '$BUILDER_NAME' covers: $(echo $WANTED_PLATFORMS | tr '\n' ' ')"

phase_end

# Never invoke Bake without explicit targets: that would build the whole file.
log_info "Building Docker images with $BUILDER_NAME: ${BAKE_TARGETS[*]}"
phase_start bake
BAKE_STATUS=0
(cd "$DEVOPS_PATH" && docker buildx bake --builder "$BUILDER_NAME" "${BAKE_ARGS[@]}" "${BAKE_TARGETS[@]}") || BAKE_STATUS=$?
phase_end
if [ "$BAKE_STATUS" -ne 0 ]; then
    log_error "Bake failed for: ${BAKE_TARGETS[*]}"
    # Registry metadata is fetched by buildkitd itself, before any
    # Dockerfile RUN. Show its resolver separately from the host's;
    # a long-lived builder can retain obsolete DNS servers.
    log_info "Build host DNS servers:"
    awk '$1 == "nameserver" { print }' /etc/resolv.conf || true
    printf '%s\n' "$BUILDER_DETAILS"
    while IFS= read -r node; do
        [ -n "$node" ] || continue
        container="buildx_buildkit_${node}"
        if docker container inspect "$container" >/dev/null 2>&1; then
            log_info "Local builder $node DNS servers:"
            docker exec "$container" cat /etc/resolv.conf 2>/dev/null |
                awk '$1 == "nameserver" { print }' || true
        fi
    done < <(printf '%s\n' "$BUILDER_DETAILS" |
        awk '/^Nodes:/ { nodes = 1 } nodes && /^Name:/ { print $2 }')
    _log_builder_cache_usage
    abort_build
fi
log_success "All images built and pushed successfully!"
_log_builder_cache_usage

# ============================================================================
# Step 5: Publish additional tags in the registry
# ============================================================================
publish_aliases() {
    local primary="$1" alias
    shift
    for alias in "$@"; do
        docker buildx imagetools create -t "$alias" "$primary"
        log_success "Published: $alias"
    done
}

# Wait for every worker even if one fails. A bare wait loses their exit codes.
wait_for_publications() {
    local pid failed=0
    for pid in "$@"; do
        wait "$pid" || failed=1
    done
    if [ "$failed" -ne 0 ]; then
        log_error "Image publication failed!"
        return 1
    fi
}

phase_start push-tags
MAX_PARALLEL_IMAGES=4
PUBLISH_PIDS=()
PUBLISHED_TAGS=()
for img in "${PUSH_TAGS[@]}"; do
    PUBLISHED_TAGS+=("$img")
    [ "$PREVIEW_BUILD" = true ] && continue

    aliases=()
    declare -A seen_tags=(["$img"]=1)
    for tag_version in "$FULL_VERSION" "$VERSION" "$CURRENT_COMMIT_SHORT"; do
        target=$(image_version_tag "$img" "$tag_version")
        if [ -z "${seen_tags[$target]}" ]; then
            aliases+=("$target")
            seen_tags["$target"]=1
        fi
    done
    PUBLISHED_TAGS+=("${aliases[@]}")
    publish_aliases "$img" "${aliases[@]}" &
    PUBLISH_PIDS+=("$!")
    if [ "${#PUBLISH_PIDS[@]}" -ge "$MAX_PARALLEL_IMAGES" ]; then
        wait_for_publications "${PUBLISH_PIDS[@]}"
        PUBLISH_PIDS=()
    fi
done
wait_for_publications "${PUBLISH_PIDS[@]}"

phase_end
log_success "All images tagged and pushed!"

# ============================================================================
# Step 7: Tag git repository with version (skip if full version was provided)
# ============================================================================
if [ "$PREVIEW_BUILD" = true ]; then
    log_info "Skipping git tagging (preview build)"
elif [ "$FULL_VERSION_PROVIDED" = true ]; then
    log_info "Skipping git tagging (exact version $FULL_VERSION provided, tag already exists)"
else
    phase_start git-tag
    log_info "Creating git tag: $VERSION_TAG"

    # Create annotated tag
    git tag -a "$VERSION_TAG" -m "Version $FULL_VERSION from branch $BRANCH (commit $CURRENT_COMMIT_SHORT)"

    # Push tag to remote
    log_info "Pushing tag to remote..."
    git push origin "$VERSION_TAG" || log_warning "Could not push tag (check remote permissions)"

    log_success "Git tag created: $VERSION_TAG"
    phase_end
fi

# ============================================================================
# Step 8: Restore original state (optional)
# ============================================================================
# Go back to original branch/commit if different
if [ -n "$ORIGINAL_BRANCH" ] && [ "$ORIGINAL_BRANCH" != "HEAD" ]; then
    # We were on a real branch, not detached HEAD
    CURRENT_BRANCH=$(git rev-parse --abbrev-ref HEAD 2>/dev/null || echo "HEAD")
    if [ "$CURRENT_BRANCH" != "$ORIGINAL_BRANCH" ]; then
        log_info "Restoring original branch: $ORIGINAL_BRANCH"
        git checkout "$ORIGINAL_BRANCH" 2>/dev/null || log_warning "Could not restore original branch"
    fi
elif [ -n "$ORIGINAL_COMMIT" ] && [ "$ORIGINAL_BRANCH" = "HEAD" ]; then
    # We were in detached HEAD state, restore the commit
    CURRENT_COMMIT_CHECK=$(git rev-parse HEAD 2>/dev/null || echo "")
    if [ "$CURRENT_COMMIT_CHECK" != "$ORIGINAL_COMMIT" ]; then
        log_info "Restoring original detached HEAD state: ${ORIGINAL_COMMIT:0:7}"
        git checkout "$ORIGINAL_COMMIT" 2>/dev/null || log_warning "Could not restore original commit"
    fi
fi

# Restore stashed changes
if [ "$STASHED" = true ]; then
    log_info "Restoring stashed changes..."
    git stash pop 2>/dev/null || log_warning "Could not restore stash"
fi

# ============================================================================
# Summary
# ============================================================================
echo ""
echo "=============================================="
echo "  Build Complete!"
echo "=============================================="
echo ""
log_success "Repository: $REPO_PATH"
log_success "Branch: $BRANCH"
log_success "Commit: $CURRENT_COMMIT_SHORT"
log_success "Version: $FULL_VERSION"
log_success "Git Tag: $VERSION_TAG"
echo ""
log_info "Images pushed:"
printf '  - %s\n' "${PUBLISHED_TAGS[@]}"
echo ""
