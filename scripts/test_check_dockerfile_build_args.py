"""验证构建参数门禁只检查本仓，并能拦截本仓缺少参数的构建镜像。

每个用例在临时目录里搭一个最小的多仓布局，经 FLARE_DOCKERFILE_SCAN_ROOT 指给门禁，
不读也不改真实工作区里的文件。
"""

import os
import pathlib
import shutil
import subprocess
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts/check_dockerfile_build_args.sh"

GOOD = """FROM rust:1 AS build
ARG APT_MIRROR
ARG CARGO_REGISTRY_MIRROR
ARG CARGO_BUILD_JOBS
ENV RUST_MIN_STACK=16777216
RUN cargo build --release
"""

BAD = """FROM rust:1 AS build
RUN cargo build --release
"""

RUNTIME_ONLY = """FROM debian:bookworm-slim
COPY app /usr/local/bin/app
"""


class DockerfileBuildArgsGateTest(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp(prefix="dockerfile-gate-"))
        self.addCleanup(shutil.rmtree, self.tmp)

    def write(self, rel, text):
        path = self.tmp / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def run_gate(self):
        env = dict(os.environ)
        env["FLARE_DOCKERFILE_SCAN_ROOT"] = str(self.tmp)
        return subprocess.run(
            ["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=60
        )

    def test_default_root_ignores_sibling_repos(self):
        script = self.tmp / "core/scripts/check_dockerfile_build_args.sh"
        script.parent.mkdir(parents=True)
        shutil.copyfile(SCRIPT, script)
        self.write("core/deploy/Dockerfile", GOOD)
        self.write("sibling/deploy/Dockerfile", BAD)
        result = subprocess.run(
            ["bash", str(script)], cwd=self.tmp,
            env={k: v for k, v in os.environ.items() if k != "FLARE_DOCKERFILE_SCAN_ROOT"},
            capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("1 个源码构建 Dockerfile", result.stdout)

    def test_nested_build_is_checked(self):
        self.write("vendor/nested/Dockerfile", BAD)
        result = self.run_gate()
        self.assertEqual(result.returncode, 1)
        self.assertIn("vendor/nested/Dockerfile", result.stderr)

    def test_each_missing_item_is_named(self):
        self.write(
            "deploy/Dockerfile.bundle",
            GOOD.replace("ARG CARGO_BUILD_JOBS\n", "").replace(
                "ENV RUST_MIN_STACK=16777216\n", ""
            ),
        )
        result = self.run_gate()
        self.assertEqual(result.returncode, 1)
        self.assertIn("缺少 CARGO_BUILD_JOBS, RUST_MIN_STACK", result.stderr)

    def test_runtime_only_and_build_dirs_are_skipped(self):
        self.write("deploy/Dockerfile.runtime", RUNTIME_ONLY)
        self.write("target/debug/Dockerfile", BAD)
        self.write("deploy/Dockerfile", GOOD)
        result = self.run_gate()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("1 个源码构建 Dockerfile", result.stdout)

    def test_real_core_repo_passes(self):
        result = subprocess.run(
            ["bash", str(SCRIPT)],
            env={k: v for k, v in os.environ.items() if k != "FLARE_DOCKERFILE_SCAN_ROOT"},
            capture_output=True,
            text=True,
            timeout=120,
        )
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
