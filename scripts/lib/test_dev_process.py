"""Local launcher regression tests; uses a synthetic credential only."""
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import unittest


LIB = Path(__file__).resolve().parent


class DevProcessTest(unittest.TestCase):
    def test_credential_is_inherited_but_absent_from_wrapper_argv(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            child = root / "child"
            child.write_text(
                '#!/bin/bash\n'
                'test "$TEST_SECRET" = "fixture-secret" || exit 2\n'
                'test "$TEST_ENDPOINT" = "http://127.0.0.1:50062" || exit 3\n'
                'echo ready\nexec sleep 30\n'
            )
            child.chmod(0o700)
            env = dict(os.environ, PROJECT_ROOT=directory,
                       LOG_PYTHON=os.sys.executable,
                       ROTATING_SERVICE=str(LIB / "rotating_service.py"))
            pid = int(subprocess.check_output([
                'bash', '-c',
                'source "$1"; start_detached_process test "$2" "$3" '
                '"TEST_SECRET=fixture-secret" "TEST_ENDPOINT=http://127.0.0.1:50062"; '
                'echo "$DETACHED_PID"',
                'test', str(LIB / "dev_process.sh"), str(root / "out.log"), str(child),
            ], env=env, text=True))
            try:
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    log = root / "out.log"
                    if log.exists() and 'ready' in log.read_text():
                        break
                    time.sleep(0.02)
                else:
                    self.fail('child did not receive environment')
                argv = subprocess.check_output(['ps', '-p', str(pid), '-o', 'args='], text=True)
                self.assertIn('rotating_service.py', argv)
                self.assertNotIn('fixture-secret', argv)
                self.assertNotIn('TEST_SECRET', argv)
                self.assertNotIn('/usr/bin/env', argv)
            finally:
                os.kill(pid, signal.SIGTERM)


def stack_shell(command, *args):
    return subprocess.run(['bash', '-c', f'source "$0"; {command} "$@"', str(LIB / "dev_process.sh"), *args],
                          capture_output=True, text=True)


class StackProcessScopeTest(unittest.TestCase):
    """Stacks share target/; only the --config path tells this stack's processes apart."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name) / "w.tree" / "target"
        self.mine = str(Path(directory.name) / "core-server" / "config")
        self.binary = str(self.root / "debug" / "flare-capability")

    def spawn(self, config):
        # bash under the binary's name, blocked in a builtin read: argv is "<binary> ... --config <config>".
        process = subprocess.Popen([self.binary, '-c', 'read -t 60', 'stack', '--config', config],
                                   executable='/bin/bash', stdin=subprocess.PIPE, start_new_session=True)
        def stop():
            if process.poll() is None:
                process.kill()
            process.wait()
            process.stdin.close()
        self.addCleanup(stop)
        return process

    def test_pattern_matches_only_this_stacks_config(self):
        pattern = stack_shell('stack_process_pattern', str(self.root), 'flare-[a-z-]+', self.mine).stdout
        lines = {
            f'{self.binary} --config {self.mine}': True,
            f'{self.binary} --config {self.mine} --env development': True,
            f'{self.root}/release/flare-orchestrator --config {self.mine}': True,
            f'{self.binary} --config /Users/x/.flare-livesmoke/config/core': False,
            f'{self.binary} --config {self.mine}-other': False,
            f'{self.binary}': False,
        }
        for line, owned in lines.items():
            matched = subprocess.run(['grep', '-Eq', pattern], input=line, text=True).returncode == 0
            self.assertEqual(matched, owned, line)

    def test_stop_leaves_the_same_binary_with_another_config_running(self):
        other = self.spawn('/Users/x/.flare-livesmoke/config/core')
        mine = self.spawn(self.mine)
        time.sleep(0.2)
        self.assertEqual(stack_shell('stop_stack_processes', str(self.root), 'flare-capability', self.mine)
                         .returncode, 0)
        mine.wait(timeout=5)
        self.assertIsNone(other.poll(), 'another stack lost its process')
        self.assertEqual(stack_shell('stop_stack_processes', str(self.root), 'flare-capability', self.mine)
                         .returncode, 1)
        self.assertIsNone(other.poll(), 'another stack lost its process')


if __name__ == '__main__':
    unittest.main()
