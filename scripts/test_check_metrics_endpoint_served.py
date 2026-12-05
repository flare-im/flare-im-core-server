import pathlib
import shutil
import subprocess
import tempfile
import unittest


SCRIPT = pathlib.Path(__file__).with_name("check_metrics_endpoint_served.sh")


class MetricsEndpointGateTest(unittest.TestCase):
    def check_gate(self, wiring, listen='metrics = { listen = "0.0.0.0:19180" }'):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            script = root / "scripts" / SCRIPT.name
            script.parent.mkdir()
            shutil.copyfile(SCRIPT, script)
            src = root / "service/src"
            src.mkdir(parents=True)
            (src.parent / "Cargo.toml").touch()
            (src / "main.rs").write_text(f"fn main() {{ Metrics::new(); {wiring} }}")
            config = root / "config/services"
            config.mkdir(parents=True)
            (config / "service.toml").write_text(f"[services.example]\n{listen}\n")
            (root / "deploy").mkdir()
            (root / "deploy/prometheus.yml").write_text("targets: ['example:19180']\n")
            return subprocess.run(["bash", script], text=True, capture_output=True, check=False)

    def test_configured_foreground_and_background_runtimes(self):
        for wiring in (
            "let plan = ImServiceRuntimePlan::for_service::<config::Section,>"
            "(tree, config.listen, config.metrics.as_ref()); plan.service_runtime();",
            "background_runtime_for::<config::Section>(config.metrics.as_ref());",
        ):
            with self.subTest(wiring=wiring):
                result = self.check_gate(wiring)
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_unstarted_or_disabled_runtime_cannot_satisfy_gate(self):
        for wiring in (
            "let plan = ImServiceRuntimePlan::for_service::<Section>"
            "(tree, config.listen, config.metrics.as_ref()); other.service_runtime();",
            "background_runtime_for::<Section>(None);",
        ):
            with self.subTest(wiring=wiring):
                self.assertNotEqual(self.check_gate(wiring).returncode, 0)

    def test_retired_port_field_cannot_satisfy_gate(self):
        result = self.check_gate("serve_prometheus_metrics(config, shutdown);", "metrics_port = 19180")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("example", result.stderr)
