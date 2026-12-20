"""Run the build script with fake git/Docker commands, without a registry or daemon.

Also runnable directly: python tests/test_build_push.py
"""

import base64
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import yaml


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build-push.sh"
GIT_BASH = Path("C:/Program Files/Git/bin/bash.exe")
BASH = str(GIT_BASH) if GIT_BASH.exists() else shutil.which("bash")


@unittest.skipUnless(BASH, "Bash is required")
class BuildPushTests(unittest.TestCase):
    def run_build(self, *, existing="", failure="", platforms="", no_cache=False, tag_status=2,
                  registry=None, version="1.2.3", extra_env=None, secrets_copy=None, build_env=None,
                  compose=None, no_builder=False, recorded_options=None, artifacts=None):
        self.assertTrue(SCRIPT.is_file(), f"Build script missing from test environment: {SCRIPT}")
        with tempfile.TemporaryDirectory(prefix="build push ") as directory:
            root = Path(directory)
            repo = root / "repo"
            (repo / ".git").mkdir(parents=True)
            (repo / "devops").mkdir()
            if build_env is not None:
                (repo / "devops" / ".env.build").write_bytes(build_env.encode())
            (repo / "devops" / "docker-compose.swarm.yml").write_text(compose or '''services:
  stt-server:
    image: ${REGISTRY}/speech:rocm
    build:
      context: ../speech
  tts-server:
    image: ${REGISTRY}/speech:cuda-arm64
    x-platforms: linux/arm64
    build:
      context: ../speech
      args:
        BASE_IMAGE: cuda-base
        TORCH_INDEX_URL: ""
  web:
    image: ${REGISTRY}/web:${WEB_TAG}
    build:
      context: ../web
''')
            bin_dir = root / "bin"
            bin_dir.mkdir()
            git = bin_dir / "git"
            git.write_text('''#!/bin/bash
case "$*" in
  "rev-parse --abbrev-ref HEAD") echo main ;;
  "rev-parse --short HEAD") echo abc123 ;;
  "rev-parse HEAD") echo abc123456 ;;
esac
exit 0
''', newline="\n")
            docker = bin_dir / "docker"
            docker.write_text('''#!/bin/bash
# Append the entire invocation at once, even when publishers run concurrently.
printf -v args '%s\t' "$@"
printf '%s\n' "$args" >> "$DOCKER_LOG"
case "$*" in
  "buildx inspect pulsarcd-multiarch")
    [ -z "$NO_BUILDER" ] || [ -f "$DOCKER_LOG.created" ] || exit 1
    printf '%s\\n' 'Name: pulsarcd-multiarch' 'Nodes:' \\
      'Name: pulsarcd-multiarch0' 'Platforms: linux/amd64, linux/arm64*' ;;
  "buildx create "*)
    touch "$DOCKER_LOG.created"
    prev=""
    for arg in "$@"; do
      [ "$prev" = "--buildkitd-config" ] && cp "$arg" "$DOCKER_LOG.toml"
      prev="$arg"
    done ;;
  "buildx du --builder "*)
    printf '%s\\n' 'ID  RECLAIMABLE SIZE LAST ACCESSED' 'abc true 1GB' \\
      'Shared:\t\t1.5GB' 'Private:\t\t20GB' 'Reclaimable:\t21.5GB' 'Total:\t\t21.5GB' ;;
  "buildx inspect"*)
    printf '%s\\n' 'Name: pulsarcd-multiarch' 'Nodes:' \\
      'Name: pulsarcd-multiarch0' 'Platforms: linux/amd64, linux/arm64*' ;;
  "exec buildx_buildkit_pulsarcd-multiarch0 cat /etc/resolv.conf")
    echo 'nameserver 192.0.2.53' ;;
  "manifest inspect "*) [ "$3" = "$EXISTING_IMAGE" ]; exit $? ;;
  "buildx bake "*)
    allowed=false
    for arg in "$@"; do
      [ "$arg" = "--allow=fs.read=$(cd .. && pwd)" ] && allowed=true
      if [[ "$arg" = */compose.build-secrets.yml ]] && [ -n "$SECRETS_COPY" ]; then
        cp -r "$(dirname "$arg")" "$SECRETS_COPY"
      fi
    done
    if [ "$allowed" != true ]; then
      echo 'ERROR: additional privileges requested: Read access to path ..' >&2
      exit 1
    fi
    [ "$FAIL_COMMAND" != bake ]; exit $? ;;
  "buildx imagetools create "*)
    if [ "$FAIL_COMMAND" = tag ] && [[ "$5" = */speech:rocm-1.2.3 ]]; then exit 1; fi
    if [ "$TRACE_ALIASES" = 1 ]; then
      sleep 0.1
      printf 'alias-done\t%s\n' "$5" >> "$DOCKER_LOG"
    fi ;;
  "push "*|"tag "*|"compose "*) echo "Unexpected local image operation: $1" >&2; exit 1 ;;
esac
exit 0
''', newline="\n")
            git.chmod(0o755)
            docker.chmod(0o755)
            # Keep registry-list probes local to this script integration test.
            # HTTP/auth/pagination behavior is tested against a real local server
            # in test_registry_tag_exists.py.
            python = bin_dir / "python3"
            python.write_text('''#!/bin/bash
case "$1" in
  */build_secrets.py) exec "$REAL_PYTHON" "$@" ;;
  */registry_tag_exists.py)
    printf 'tag-check\t%s\t\n' "$2" >> "$DOCKER_LOG"
    exit "$STUB_TAG_STATUS" ;;
esac
exit 0
''', newline="\n")
            python.chmod(0o755)
            log = root / "docker.log"
            env = os.environ.copy()
            env.update(DOCKER_LOG=log.as_posix(), EXISTING_IMAGE=existing,
                       FAIL_COMMAND=failure, BUILD_PLATFORMS=platforms,
                       STUB_TAG_STATUS=str(tag_status), WEB_TAG="latest", TRACE_ALIASES="", DOCKER_DEFAULT_PLATFORM="",
                       REAL_PYTHON=Path(sys.executable).as_posix(),
                       SECRETS_COPY=secrets_copy or "")
            for name in [n for n in env if n.startswith("BUILD_SECRET_")]:
                env.pop(name)
            state_dir = root / "builder state"
            if recorded_options is not None:
                state_dir.mkdir()
                (state_dir / "pulsarcd-multiarch.options").write_text(recorded_options + "\n")
            env.update(NO_BUILDER="1" if no_builder else "",
                       PULSARCD_BUILDER_STATE_DIR=state_dir.as_posix())
            for name in [n for n in env if n.startswith("BUILDKIT_")]:
                env.pop(name)
            env.update(extra_env or {})
            # The registry comes from the environment (PulsarCD exports it);
            # without it the script must keep its historical default.
            for name in ("REGISTRY", "REGISTRY_URL", "DOCKER_REGISTRY_URL"):
                env.pop(name, None)
            if registry is not None:
                env["REGISTRY"] = registry
            # Add stubs inside Bash so Git Bash receives a POSIX PATH.
            command = 'export PATH="$(cd "$1" && pwd):$PATH"; cd "$2"; bash "$3" "$PWD" "$5" "" "" "$4"'
            result = subprocess.run(
                [BASH, "-c", command, "test", bin_dir.as_posix(), repo.as_posix(),
                 SCRIPT.as_posix(), "--no-cache" if no_cache else "", version],
                env=env, capture_output=True, text=True, timeout=30,
            )
            calls = [line.rstrip("\t").split("\t") for line in log.read_text().splitlines()] if log.exists() else []
            if artifacts is not None:
                toml = Path(str(log) + ".toml")
                artifacts["toml"] = toml.read_text() if toml.exists() else None
                options = state_dir / "pulsarcd-multiarch.options"
                artifacts["options"] = options.read_text().strip() if options.exists() else None
            return result, calls

    def single_bake(self, calls):
        self.assertFalse(any(c[0] in ("compose", "tag", "push") for c in calls))
        bake, = [c for c in calls if c[:2] == ["buildx", "bake"]]
        self.assertEqual(bake.count("--push"), 1)
        self.assertNotIn("--load", bake)
        return bake

    def test_build_secrets_reach_every_build_through_a_build_only_override(self):
        keystore = bytes(range(256))
        with tempfile.TemporaryDirectory() as copy_root:
            copy = Path(copy_root) / "secrets"
            result, calls = self.run_build(
                extra_env={
                    "BUILD_SECRET_KEYSTORE_B64": base64.b64encode(keystore).decode(),
                    "BUILD_SECRET_KEYSTORE_ENV": "KEY_ALIAS=release",
                },
                secrets_copy=copy.as_posix(),
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("Build secrets: keystore,keystore_env", result.stdout)
            self.assertNotIn("KEY_ALIAS=release", result.stdout + result.stderr)
            bake = self.single_bake(calls)
            files = [bake[i + 1] for i, arg in enumerate(bake) if arg == "-f"]
            self.assertEqual(len(files), 2)
            self.assertTrue(files[0].endswith("docker-compose.swarm.yml"))
            self.assertTrue(files[1].endswith("compose.build-secrets.yml"))
            self.assertIn("--allow=fs.read=" + files[1].rsplit("/", 1)[0], bake)
            override = yaml.safe_load((copy / "compose.build-secrets.yml").read_text())
            self.assertEqual(set(override["services"]), {"stt-server", "tts-server", "web"})
            self.assertEqual(override["services"]["web"]["build"]["secrets"], ["keystore", "keystore_env"])
            self.assertEqual((copy / "keystore").read_bytes(), keystore)
            self.assertEqual((copy / "keystore_env").read_text(), "KEY_ALIAS=release")

    def test_env_build_file_becomes_build_secrets_without_being_sourced(self):
        keystore = bytes(range(256))
        build_env = (
            "# build secrets\n"
            "NPM_TOKEN=npm-secret-value\n"
            f"export KEYSTORE_B64=\"{base64.b64encode(keystore).decode()}\"\n"
            "EMPTY=\n"
        )
        with tempfile.TemporaryDirectory() as copy_root:
            copy = Path(copy_root) / "secrets"
            result, calls = self.run_build(
                build_env=build_env,
                extra_env={"BUILD_SECRET_LEGACY": "from-dotenv"},
                secrets_copy=copy.as_posix(),
            )
            output = result.stdout + result.stderr
            self.assertEqual(result.returncode, 0, output)
            self.assertIn("Build secrets: build_env,keystore,legacy,npm_token", result.stdout)
            self.assertNotIn("npm-secret-value", output)
            override = yaml.safe_load((copy / "compose.build-secrets.yml").read_text())
            self.assertEqual(override["services"]["web"]["build"]["secrets"],
                             ["build_env", "keystore", "legacy", "npm_token"])
            self.assertEqual((copy / "npm_token").read_text(), "npm-secret-value")
            self.assertEqual((copy / "keystore").read_bytes(), keystore)
            self.assertEqual((copy / "legacy").read_text(), "from-dotenv")
            self.assertEqual((copy / "build_env").read_text(), build_env)
            self.assertFalse((copy / "empty").exists())

    def test_invalid_env_build_line_fails_the_build_without_echoing_it(self):
        result, calls = self.run_build(build_env="NPM_TOKEN=ok\nnot an assignment secret-value\n")
        output = result.stdout + result.stderr
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(".env.build line 2", output)
        self.assertNotIn("secret-value", output)
        self.assertFalse(any(c[:2] == ["buildx", "bake"] for c in calls))

    def test_no_build_secret_keeps_the_single_compose_file(self):
        result, calls = self.run_build()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.single_bake(calls).count("-f"), 1)

    def test_invalid_base64_build_secret_fails_the_build(self):
        result, calls = self.run_build(extra_env={"BUILD_SECRET_KEYSTORE_B64": "not base64!"})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Invalid build secrets", result.stdout + result.stderr)
        self.assertFalse(any(c[:2] == ["buildx", "bake"] for c in calls))

    def test_one_bake_pushes_only_named_build_targets_with_their_own_platforms_and_tags(self):
        result, calls = self.run_build()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        bake = self.single_bake(calls)
        self.assertEqual(bake[bake.index("--builder") + 1], "pulsarcd-multiarch")
        self.assertIn(["buildx", "inspect", "--bootstrap", "pulsarcd-multiarch"], calls)
        self.assertTrue(bake[bake.index("-f") + 1].endswith("devops/docker-compose.swarm.yml"))
        self.assertEqual(bake[-3:], ["stt-server", "tts-server", "web"])
        self.assertCountEqual([bake[i + 1] for i, arg in enumerate(bake) if arg == "--set"], [
            "stt-server.platform=linux/amd64", "stt-server.tags=registry.methodinfo.fr/speech:rocm",
            "tts-server.platform=linux/arm64", "tts-server.tags=registry.methodinfo.fr/speech:cuda-arm64",
            "web.platform=linux/amd64", "web.tags=registry.methodinfo.fr/web:latest",
        ])

    def test_shared_dockerfile_and_multiple_multiarch_targets_use_one_bake(self):
        compose = """services:
  consumer:
    image: registry.example.com/worker:latest
  worker:
    image: registry.example.com/worker:latest
    build: ../runner
  runner-a:
    image: registry.example.com/a:latest
    x-platforms: "linux/amd64, linux/arm64"
    build: ../runner
  runner-b:
    image: registry.example.com/b:latest
    build: ../runner
    x-platforms: linux/amd64,linux/arm64
"""
        result, calls = self.run_build(compose=compose)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        bake = self.single_bake(calls)
        self.assertNotIn("consumer", bake)
        self.assertEqual(bake[-3:], ["worker", "runner-a", "runner-b"])
        self.assertIn("worker.platform=linux/amd64", bake)
        for service in ("runner-a", "runner-b"):
            self.assertIn(f"{service}.platform=linux/amd64,linux/arm64", bake)

    def test_reserved_default_group_never_builds_the_whole_file(self):
        compose = """services:
  default:
    image: registry.example.com/worker:latest
    build: ..
  other:
    image: registry.example.com/other:latest
    build: ..
"""
        result, calls = self.run_build(compose=compose, version="pv-x")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("Cannot target service 'default'", result.stdout)
        self.assertFalse(any(c[:2] == ["buildx", "bake"] for c in calls))

    def test_release_publishes_each_tag_once_from_the_pushed_image(self):
        result, calls = self.run_build()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        rocm = "registry.methodinfo.fr/speech:rocm"
        arm = "registry.methodinfo.fr/speech:cuda-arm64"
        web = "registry.methodinfo.fr/web:latest"
        bake = self.single_bake(calls)
        self.assertCountEqual([arg.split("=", 1)[1] for arg in bake if ".tags=" in arg], [rocm, arm, web])
        aliases = [c for c in calls if c[:3] == ["buildx", "imagetools", "create"]]
        self.assertCountEqual(aliases, [
            ["buildx", "imagetools", "create", "-t", prefix + version, source]
            for source, prefix in ((rocm, rocm + "-"), (arm, arm + "-"), (web, "registry.methodinfo.fr/web:"))
            for version in ("1.2.3", "abc123")
        ])
        for alias in aliases:
            self.assertLess(calls.index(bake), calls.index(alias))

    def test_compose_tag_matching_release_or_commit_is_not_republished(self):
        for web_tag, version, expected in (("1.2.3", "1.2.3", ["abc123"]),
                                           ("abc123", "1.2", ["1.2.1", "1.2"])):
            with self.subTest(web_tag=web_tag):
                result, calls = self.run_build(extra_env={"WEB_TAG": web_tag}, version=version)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                web = "registry.methodinfo.fr/web:"
                self.assertEqual(self.single_bake(calls).count("web.tags=" + web + web_tag), 1)
                self.assertCountEqual(
                    [c[4] for c in calls if c[:3] == ["buildx", "imagetools", "create"] and c[-1] == web + web_tag],
                    [web + tag for tag in expected],
                )

    def test_alias_creation_overlaps_across_images_with_bounded_concurrency(self):
        # Two services share the first image, which must still be published once.
        compose = "services:\n" + "".join(
            f"  service{i}:\n    image: registry.example.com/app{i % 13}:latest\n    build: ..\n"
            for i in range(14)
        )
        result, calls = self.run_build(compose=compose, extra_env={"TRACE_ALIASES": "1"})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        bake = self.single_bake(calls)
        self.assertEqual(bake[bake.index("--builder") + 1], "default")
        self.assertCountEqual([arg for arg in bake if ".tags=" in arg],
                              [f"service{i}.tags=registry.example.com/app{i}:latest" for i in range(13)])
        active = peak = 0
        for call in calls:
            if call[:3] == ["buildx", "imagetools", "create"]:
                active += 1
                peak = max(peak, active)
            elif call[0] == "alias-done":
                active -= 1
        self.assertEqual(active, 0)
        self.assertGreater(peak, 1)
        self.assertLessEqual(peak, 4)

    def test_registry_from_environment_replaces_default(self):
        result, calls = self.run_build(registry="https://registry.example.com:5000/")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Registry: registry.example.com:5000", result.stdout)
        bake = self.single_bake(calls)
        self.assertIn("tts-server.tags=registry.example.com:5000/speech:cuda-arm64", bake)
        self.assertIn(["buildx", "imagetools", "create", "-t", "registry.example.com:5000/web:1.2.3",
                       "registry.example.com:5000/web:latest"], calls)
        self.assertFalse(any("registry.methodinfo.fr" in arg for c in calls for arg in c))

    def test_existing_rocm_release_does_not_skip_arm(self):
        result, calls = self.run_build(existing="registry.methodinfo.fr/speech:rocm-1.2.3")
        self.assertEqual(result.returncode, 0, result.stderr)
        bake = self.single_bake(calls)
        self.assertEqual(bake[-2:], ["tts-server", "web"])
        self.assertFalse(any(arg.startswith("stt-server") for arg in bake))
        self.assertFalse(any("speech:rocm" in arg for c in calls if c[:2] == ["buildx", "imagetools"] for arg in c))

    def test_skipped_arm_target_does_not_require_a_multiarch_builder(self):
        result, calls = self.run_build(existing="registry.methodinfo.fr/speech:cuda-arm64-1.2.3",
                                       extra_env={"DOCKER_DEFAULT_PLATFORM": "linux/arm64"})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        bake = self.single_bake(calls)
        self.assertEqual(bake[bake.index("--builder") + 1], "default")
        self.assertEqual(bake[-2:], ["stt-server", "web"])
        self.assertEqual([c for c in calls if c[:2] == ["buildx", "du"]], [["buildx", "du", "--builder", "default"]])
        self.assertIn("web.platform=linux/arm64", bake)
        self.assertFalse(any(arg.startswith("tts-server") for arg in bake))

    def test_all_existing_skips_bake_and_builder_setup(self):
        compose = "services:\n  web:\n    image: registry.example.com/web:latest\n    build: ..\n"
        result, calls = self.run_build(compose=compose, existing="registry.example.com/web:1.2.3")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(any(c[0] == "buildx" for c in calls))

    def test_absent_tag_builds_without_missing_manifest_probe(self):
        result, calls = self.run_build(tag_status=3)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(any(c[:2] == ["manifest", "inspect"] for c in calls))
        self.assertEqual(self.single_bake(calls)[-3:], ["stt-server", "tts-server", "web"])

    def test_listed_tag_still_requires_valid_manifest(self):
        result, calls = self.run_build(tag_status=0, existing="registry.methodinfo.fr/speech:rocm-1.2.3")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(len([c for c in calls if c[:2] == ["manifest", "inspect"]]), 3)
        bake = self.single_bake(calls)
        self.assertNotIn("stt-server", bake)
        self.assertIn("web", bake)  # Listed but unavailable manifests must build.

    def test_inconclusive_or_broken_tag_helper_falls_back_to_docker(self):
        for status in (1, 2, 42, 127):
            with self.subTest(status=status):
                result, calls = self.run_build(tag_status=status, existing="registry.methodinfo.fr/speech:rocm-1.2.3")
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(len([c for c in calls if c[:2] == ["manifest", "inspect"]]), 3)
                self.assertNotIn("stt-server", self.single_bake(calls))

    def test_bake_can_read_parent_context_with_spaces(self):
        result, calls = self.run_build()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        bake = self.single_bake(calls)
        compose_path = bake[bake.index("-f") + 1]
        repo_path = compose_path.rsplit("/devops/", 1)[0]
        self.assertIn(" ", repo_path)
        self.assertEqual([arg for arg in bake if arg.startswith("--allow")],
                         [f"--allow=fs.read={repo_path}"])

    def test_per_service_arm_platform_overrides_global(self):
        result, calls = self.run_build(platforms="linux/amd64,linux/arm64")
        self.assertEqual(result.returncode, 0, result.stderr)
        bake = self.single_bake(calls)
        self.assertIn("tts-server.platform=linux/arm64", bake)
        self.assertIn("web.platform=linux/amd64,linux/arm64", bake)
        self.assertIn("stt-server.platform=linux/amd64,linux/arm64", bake)

    def test_missing_platform_fails_before_bake_including_single_arch_targets(self):
        result, calls = self.run_build(extra_env={"DOCKER_DEFAULT_PLATFORM": "linux/s390x"})
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("cannot build: linux/s390x", result.stdout)
        self.assertFalse(any(c[:2] == ["buildx", "bake"] for c in calls))

    def test_no_cache_forces_existing_image_to_build(self):
        result, calls = self.run_build(existing="registry.methodinfo.fr/speech:cuda-arm64-1.2.3", no_cache=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        bake = self.single_bake(calls)
        self.assertIn("--no-cache", bake)
        self.assertFalse(any(c[0] == "tag-check" or c[:2] == ["manifest", "inspect"] for c in calls))

    def test_build_or_publication_failures_cannot_report_success(self):
        for failure in ("bake", "tag"):
            with self.subTest(failure=failure):
                result, _ = self.run_build(failure=failure)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertNotIn("Build Complete!", result.stdout)

    def test_phase_markers_time_every_step(self):
        """Each step prints parsable start/end markers the run history turns into phases."""
        sys.path.insert(0, str(SCRIPT.parents[1]))
        from backend.run_history import parse_phase_markers

        # A major.minor version gets a patch number, then a git tag.
        result, _ = self.run_build(no_cache=True, version="1.2")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        markers = [line for line in result.stdout.splitlines() if line.startswith("##pulsarcd-phase ")]
        self.assertTrue(markers)
        for line in markers:
            self.assertRegex(line, r"^##pulsarcd-phase \S+ (start|end) \d+(\.\d+)?$")
        phases = parse_phase_markers(result.stdout.splitlines())
        self.assertEqual([p["name"] for p in phases], [
            "git-checkout", "registry-check", "builder-setup", "bake", "push-tags", "git-tag"])
        self.assertFalse(any(p.get("incomplete") for p in phases))

    def test_failed_bake_closes_its_phase(self):
        result, _ = self.run_build(failure="bake")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        events = [line.split()[1:3] for line in result.stdout.splitlines()
                  if line.startswith("##pulsarcd-phase ")]
        self.assertIn(["bake", "end"], events)
        self.assertNotIn(["push-tags", "start"], events)

    def test_failed_bake_reports_builder_dns_without_masking_failure(self):
        result, calls = self.run_build(failure="bake")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertFalse(any(c[:2] == ["buildx", "imagetools"] for c in calls))
        self.assertIn("nameserver 192.0.2.53", result.stdout)
        self.assertIn(["exec", "buildx_buildkit_pulsarcd-multiarch0",
                       "cat", "/etc/resolv.conf"], calls)
        self.assertFalse(any("--format" in c for c in calls if c[:2] == ["buildx", "inspect"]))

    def test_preview_build_publishes_only_the_preview_tag(self):
        """A branch preview must never push a compose or release tag production uses."""
        result, calls = self.run_build(version="pv-feature-x", tag_status=0,
                                       existing="registry.methodinfo.fr/web:pv-feature-x")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        # The preview tag moves with the branch: an existing image never skips the build
        self.assertFalse(any(c[0] == "tag-check" or c[:2] == ["manifest", "inspect"] for c in calls))
        bake = self.single_bake(calls)
        self.assertCountEqual([arg for arg in bake if ".tags=" in arg], [
            "tts-server.tags=registry.methodinfo.fr/speech:cuda-arm64-pv-feature-x",
            "stt-server.tags=registry.methodinfo.fr/speech:rocm-pv-feature-x",
            "web.tags=registry.methodinfo.fr/web:pv-feature-x",
        ])
        self.assertFalse(any(c[:3] == ["buildx", "imagetools", "create"] for c in calls))
        self.assertIn("Skipping git tagging (preview build)", result.stdout)
        self.assertNotIn("Creating git tag", result.stdout)

    def test_malformed_preview_tag_is_refused(self):
        for version in ("pv-", "pv-Feature", "pv-x;id", "pv--"):
            with self.subTest(version=version):
                result, calls = self.run_build(version=version)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertFalse(any(c[:2] == ["buildx", "bake"] for c in calls))


    # ── BuildKit builder creation options ──

    def _create(self, calls):
        creates = [c for c in calls if c[:2] == ["buildx", "create"]]
        return creates

    def test_new_builder_defaults_to_plain_docker_container(self):
        artifacts = {}
        result, calls = self.run_build(no_builder=True, artifacts=artifacts)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        create, = self._create(calls)
        self.assertEqual(create, ["buildx", "create", "--name", "pulsarcd-multiarch",
                                  "--driver", "docker-container", "--use"])
        self.assertEqual(artifacts["options"], "config=none network=bridge")

    def test_new_builder_gets_gc_config_and_host_network(self):
        artifacts = {}
        result, calls = self.run_build(no_builder=True, artifacts=artifacts, extra_env={
            "BUILDKIT_GC_KEEP_STORAGE": "150GB", "BUILDKIT_NETWORK_HOST": "true"})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        create, = self._create(calls)
        self.assertEqual(create[:6], ["buildx", "create", "--name", "pulsarcd-multiarch",
                                      "--driver", "docker-container"])
        self.assertEqual(create[6], "--buildkitd-config")
        self.assertEqual(create[8:], ["--driver-opt", "network=host", "--use"])
        config = artifacts["toml"]
        self.assertIn('gckeepstorage = "150GB"', config)
        self.assertIn("[[worker.oci.gcpolicy]]", config)
        self.assertIn('keepBytes = "150GB"', config)
        self.assertFalse(Path(create[7]).exists(), "generated config must be removed")
        self.assertEqual(artifacts["options"], "config=gc:150GB network=host")

    def test_explicit_buildkitd_config_file_wins(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "buildkitd.toml"
            config.write_text("[worker.oci]\n  gc = true\n")
            result, calls = self.run_build(no_builder=True, extra_env={
                "BUILDKIT_CONFIG": config.as_posix(), "BUILDKIT_GC_KEEP_STORAGE": "150GB"})
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            create, = self._create(calls)
            self.assertEqual(create[6:], ["--buildkitd-config", config.as_posix(), "--use"])

    def test_invalid_keep_storage_is_refused_before_building(self):
        result, calls = self.run_build(no_builder=True, extra_env={"BUILDKIT_GC_KEEP_STORAGE": "lots; rm"})
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("Invalid BUILDKIT_GC_KEEP_STORAGE", result.stdout + result.stderr)
        self.assertFalse(self._create(calls))
        self.assertFalse(any(c[:2] == ["buildx", "bake"] for c in calls))

    def test_existing_builder_with_old_options_is_reported_not_recreated(self):
        result, calls = self.run_build(extra_env={"BUILDKIT_NETWORK_HOST": "true"})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("created with other options", result.stdout)
        self.assertIn("current:   config=none network=bridge", result.stdout)
        self.assertIn("requested: config=none network=host", result.stdout)
        self.assertFalse(self._create(calls))
        self.assertFalse(any(c[:2] == ["buildx", "rm"] for c in calls))
        self.assertIn(["buildx", "use", "pulsarcd-multiarch"], calls)

    def test_existing_builder_with_matching_options_is_silent(self):
        result, calls = self.run_build(recorded_options="config=gc:150GB network=bridge",
                                       extra_env={"BUILDKIT_GC_KEEP_STORAGE": "150GB"})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn("other options", result.stdout)
        self.assertFalse(self._create(calls))

    def test_consent_recreates_builder_with_new_options(self):
        artifacts = {}
        result, calls = self.run_build(artifacts=artifacts, extra_env={
            "BUILDKIT_NETWORK_HOST": "true", "BUILDKIT_RECREATE_BUILDER": "true"})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        rm_index = calls.index(["buildx", "rm", "pulsarcd-multiarch"])
        create, = self._create(calls)
        self.assertGreater(calls.index(create), rm_index)
        self.assertIn("network=host", create)
        self.assertEqual(artifacts["options"], "config=none network=host")

    def test_build_logs_cache_usage_per_builder(self):
        for failure in ("", "bake"):
            with self.subTest(failure=failure):
                result, calls = self.run_build(failure=failure)
                self.assertIn(["buildx", "du", "--builder", "default"], calls)
                self.assertIn(["buildx", "du", "--builder", "pulsarcd-multiarch"], calls)
                self.assertIn("Build cache [pulsarcd-multiarch]: Shared: 1.5GB;Private: 20GB;"
                              "Reclaimable: 21.5GB;Total: 21.5GB", result.stdout)


if __name__ == "__main__":
    unittest.main()
