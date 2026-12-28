#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#
"""mtxdb owns periodic pool maintenance, and keeps its shared WAL within the cap."""

import json
import os
import subprocess
import sys
import tempfile
from typing import Any
from unittest import TestCase, mock

from tests.unittest import HomeserverTestCase

# Uses the real engine, in a subprocess because mtxdb's binding owns
# process-global pools. The WAL's reclaim trigger is 64 MiB and its cap 256 MiB.
# mtxdb must shrink it by itself: the server only flushes the WAL, which does not.
# On a disk slower than the writer the WAL does reach the cap, and the write that
# finds it full must checkpoint and go through rather than fail or hang.
_SCRIPT = """
import json, os, sys
from synapse.storage.databases.main import embedded_common as c
from synapse.synapse_rust import mtxdb_engine as m
from synapse.util.clock import Clock
from tests.server import ThreadedMemoryReactorClock

store = sys.argv[1]
c.configure_sync(no_sync=False, mode=c.SyncMode.INTERVAL)
m.open_client(store)
c._set_engine_configured()
c.start_background_commit(0.05)
reactor = ThreadedMemoryReactorClock()
coalescer = c._FlushCoalescer(Clock(reactor, server_name="test"), 0.05)
wal = os.path.join(store, "wal.bin")
out = {"peak": 0, "shrank": 0}
last = 0
for i in range(320):
    m.batch_put([(f"event_json:{i}".encode(), os.urandom(1 << 20))])
    coalescer.mark_dirty(c.Pool.EVENT_DAG)
    reactor.advance(0.1)
    size = os.path.getsize(wal)
    out["peak"] = max(out["peak"], size)
    out["shrank"] += size < last
    last = size
c.stop_background_commit()
coalescer.close()
print(json.dumps(out))
"""


class WalReclaimTestCase(TestCase):
    def test_the_running_engine_shrinks_the_wal(self) -> None:
        """320 MiB of writes, which do not fit in the WAL, all succeed."""
        with tempfile.TemporaryDirectory(prefix="test-mtxdb-wal-reclaim-") as store:
            result = subprocess.run(
                [sys.executable, "-c", _SCRIPT, store],
                capture_output=True,
                text=True,
                # Trial runs in its own directory, where `tests` may not import.
                env=dict(
                    os.environ,
                    PYTHONPATH=os.pathsep.join(p for p in sys.path if p),
                ),
                timeout=120,
            )
        self.assertEqual(result.returncode, 0, result.stderr[-2000:])
        out: dict[str, Any] = json.loads(result.stdout.strip().splitlines()[-1])
        self.assertGreaterEqual(out["shrank"], 1, out)
        self.assertLessEqual(out["peak"], 256 << 20, out)


class PoolMaintenanceOwnershipTestCase(HomeserverTestCase):
    def test_no_python_pool_sync_timer(self) -> None:
        state = self.hs.get_datastores().state
        self.assertFalse(hasattr(state, "_embedded_pool_sync_call"))
        self.assertFalse(hasattr(state, "_sync_embedded_pools"))

    def test_shutdown_closes_the_coalescer(self) -> None:
        state = self.hs.get_datastores().state
        coalescer = state._flush_coalescer
        with mock.patch.object(coalescer, "close") as close:
            state._close_embedded_flush_coalescer()
        close.assert_called_once_with()
