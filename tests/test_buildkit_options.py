"""settings.github BuildKit options become env assignments for build-push.sh."""

import shlex
import subprocess

from backend.buildkit_options import buildkit_env, buildkit_env_prefix
from backend.config import GitHubConfig


def test_defaults_export_nothing():
    assert buildkit_env_prefix(GitHubConfig()) == ""


def test_configured_options_are_exported():
    config = GitHubConfig(buildkit_gc_keep_storage=" 150GB ", buildkit_network_host=True,
                          buildkit_config="/etc/buildkit/buildkitd.toml",
                          buildkit_recreate_builder=True)
    assert buildkit_env(config) == {
        "BUILDKIT_GC_KEEP_STORAGE": "150GB",
        "BUILDKIT_CONFIG": "/etc/buildkit/buildkitd.toml",
        "BUILDKIT_NETWORK_HOST": "true",
        "BUILDKIT_RECREATE_BUILDER": "true",
    }


def test_prefix_is_shell_safe(tmp_path):
    config = GitHubConfig(buildkit_config="/tmp/a b; touch pwned")
    script = tmp_path / "show.sh"
    script.write_text('printf "%s" "$BUILDKIT_CONFIG"\n')
    cmd = f"cd {shlex.quote(tmp_path.as_posix())} && {buildkit_env_prefix(config)}bash show.sh"
    out = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, check=True).stdout
    assert out == "/tmp/a b; touch pwned"
    assert not (tmp_path / "pwned").exists()
