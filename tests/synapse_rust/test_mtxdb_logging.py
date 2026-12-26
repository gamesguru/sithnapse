#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#
"""Tests that problems mtxdb reports reach Python's log.

mtxdb's messages are queued and written by a separate thread (see
`rust/src/logging/log_queue.rs`). Each test runs its own process, because they
check what happens to waiting messages when a process forks or exits.
"""

import os
import subprocess
import sys
import tempfile

from tests import unittest

# The handler is slow, so a message is still waiting when the process forks or
# exits. It is lost unless something waits for it.
_SETUP = """
import logging, os, sys, time

class SlowHandler(logging.StreamHandler):
    def emit(self, record):
        time.sleep(0.5)
        super().emit(record)

handler = SlowHandler(sys.stdout)
handler.setFormatter(logging.Formatter("%(levelname)s %(name)s %(message)s"))
logging.getLogger("mtxdb").addHandler(handler)

from synapse.synapse_rust import mtxdb_engine

def open_with_damaged_wal(path):
    mtxdb_engine.open_client(path)
    mtxdb_engine.close_client()
    with open(os.path.join(path, "wal.bin"), "ab") as wal:
        wal.write(b"incomplete")
    mtxdb_engine.open_client(path)
"""


class MtxdbLoggingTestCase(unittest.TestCase):
    def _run_script(self, script: str, *args: str, exit_code: int = 0) -> list[str]:
        result = subprocess.run(
            [sys.executable, "-c", _SETUP + script, *args],
            env=dict(os.environ, SYNAPSE_MTXDB_WAL="1"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=120,
        )
        self.assertEqual(result.returncode, exit_code, result.stderr)
        # mtxdb's own fallback, or a message that came too late for Python.
        self.assertNotIn("WAL tail", result.stderr)
        return result.stdout.splitlines()

    def _make_dir(self) -> str:
        directory = tempfile.TemporaryDirectory(prefix="test-mtxdb-logging-")
        self.addCleanup(directory.cleanup)
        return directory.name

    def _assert_reported(self, lines: list[str], path: str) -> None:
        """Assert that the damaged WAL in `path` was reported exactly once."""
        found = [line for line in lines if path in line and "WAL tail" in line]
        self.assertEqual(len(found), 1, lines)
        self.assertTrue(found[0].startswith("WARNING mtxdb."), found[0])

    def test_message_is_written_before_exit(self) -> None:
        path = self._make_dir()
        lines = self._run_script("open_with_damaged_wal(sys.argv[1])", path)
        self._assert_reported(lines, path)

    def _check_failed_start(self, error: str) -> None:
        # Two, so that one is still in the queue while the other is being written.
        paths = [self._make_dir(), self._make_dir()]
        lines = self._run_script(
            f"""
from unittest.mock import Mock
from synapse.app._base import register_start

async def start():
    for path in sys.argv[1:]:
        open_with_damaged_wal(path)
        mtxdb_engine.close_client()
    raise {error}

hs = Mock()
hs.get_clock.return_value.call_when_running = lambda callback: callback()
register_start(hs, start)
""",
            *paths,
            exit_code=1,
        )
        for path in paths:
            self._assert_reported(lines, path)

    def test_message_is_written_when_startup_fails(self) -> None:
        """A failed start leaves without running the exit functions."""
        self._check_failed_start("Exception('failed to start')")

    def test_message_is_written_when_startup_quits(self) -> None:
        """As for an exception, but through `quit_with_error`."""
        self._check_failed_start("SystemExit(1)")

    def test_messages_from_both_sides_of_a_fork_are_written(self) -> None:
        """As when Synapse daemonizes: the parent leaves straight after the fork,
        without running its exit functions, and the child carries on."""
        parent_path, child_path = self._make_dir(), self._make_dir()
        lines = self._run_script(
            """
open_with_damaged_wal(sys.argv[1])
mtxdb_engine.close_client()
if os.fork() != 0:
    os._exit(0)
open_with_damaged_wal(sys.argv[2])
mtxdb_engine.close_client()
print("child finished", flush=True)
""",
            parent_path,
            child_path,
        )
        self._assert_reported(lines, parent_path)
        self._assert_reported(lines, child_path)
        self.assertIn("child finished", lines)
