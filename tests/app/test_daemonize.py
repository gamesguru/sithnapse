#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#
"""Tests that a daemonized process can use mtxdb.

Synapse opens mtxdb during setup and forks afterwards. The fork does not copy
mtxdb's threads, so the child must open mtxdb again.
"""

import json
import os
import subprocess
import sys
import tempfile
import time

from tests import unittest

# Opens mtxdb as the store does, then daemonizes through the function that both the
# main process and the workers use. The child's output goes to /dev/null, so it
# leaves its results in a file.
_SCRIPT = """
import json, logging, os, signal, sys, time

from synapse.app._base import start_reactor
from synapse.logging.context import LoggingContext
from synapse.storage.databases.main import embedded_common
from synapse.synapse_rust import mtxdb_engine

role, path, result_file = sys.argv[1:]

def count_commits():
    stats = mtxdb_engine.stats()
    return sum(
        stats[name]["durability"]["commits"]
        for name in ("state", "event_dag", "server_info")
    )

def committer_is_running():
    # Nothing waits for this commit, so only the group committer can make it.
    before = count_commits()
    mtxdb_engine.batch_put([(b"last", b"value")])
    embedded_common.request_durable()
    deadline = time.monotonic() + 10
    while count_commits() == before and time.monotonic() < deadline:
        time.sleep(0.05)
    return count_commits() > before

def use_mtxdb(result):
    if role == "writer":
        for i in range(200):
            mtxdb_engine.batch_put([(b"key%d" % i, b"value")])
            embedded_common.request_durable()
        result["committer"] = committer_is_running()
    result["read"] = len(mtxdb_engine.batch_get([b"before", b"key199"]))

def child():
    # Kills the process if mtxdb waits for a thread that does not exist.
    signal.alarm(20)
    result = {"parent": parent, "child": os.getpid(), "error": None}
    try:
        use_mtxdb(result)
    except Exception as e:
        result["error"] = repr(e)
    with open(result_file + ".tmp", "w") as f:
        json.dump(result, f)
    os.rename(result_file + ".tmp", result_file)

embedded_common._set_engine_configured()
embedded_common.configure_sync(
    no_sync=False, mode=embedded_common.SyncMode.INTERVAL
)
if role == "reader":
    # The database has to exist before it can be opened for reading.
    mtxdb_engine.open_client(path)
    mtxdb_engine.batch_put([(b"before", b"value")])
    mtxdb_engine.close_client()
embedded_common.open_engine("mtxdb", path, role == "writer", 0.05)
if role == "writer":
    mtxdb_engine.batch_put([(b"before", b"value")])

parent = os.getpid()
with LoggingContext(name="main", server_name="test"):
    start_reactor(
        "test",
        soft_file_limit=0,
        gc_thresholds=None,
        pid_file=result_file + ".pid",
        daemonize=True,
        print_pidfile=False,
        logger=logging.getLogger("test"),
        run_command=child,
    )
"""


class DaemonizeTestCase(unittest.TestCase):
    def _daemonize(self, role: str) -> dict:
        directory = tempfile.TemporaryDirectory(prefix="test-daemonize-")
        self.addCleanup(directory.cleanup)
        result_file = os.path.join(directory.name, "result.json")
        environment = dict(os.environ, SYNAPSE_MTXDB_WAL="1")
        environment["PYTHONPATH"] = os.pathsep.join(sys.path)
        subprocess.run(
            # The path is relative, because a daemon changes its directory.
            [sys.executable, "-c", _SCRIPT, role, "mtxdb", result_file],
            cwd=directory.name,
            env=environment,
            check=True,
            timeout=60,
        )

        # The parent has exited, and the child is still working.
        deadline = time.monotonic() + 30
        while not os.path.exists(result_file):
            self.assertLess(time.monotonic(), deadline, "the daemon never finished")
            time.sleep(0.05)
        # Wait for it to exit as well, before its directory is deleted.
        while os.path.exists(result_file + ".pid"):
            self.assertLess(time.monotonic(), deadline, "the daemon never exited")
            time.sleep(0.05)

        with open(result_file) as f:
            result = json.load(f)
        self.assertIsNone(result["error"])
        self.assertNotEqual(result["parent"], result["child"])
        return result

    def test_writer_can_write_after_daemonizing(self) -> None:
        result = self._daemonize("writer")
        self.assertTrue(result["committer"], "the group committer is not running")
        self.assertEqual(result["read"], 2)

    def test_read_only_worker_can_read_after_daemonizing(self) -> None:
        result = self._daemonize("reader")
        self.assertEqual(result["read"], 1)
