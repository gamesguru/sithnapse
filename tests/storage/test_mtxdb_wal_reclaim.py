#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#
"""The periodic pool sync keeps mtxdb's shared WAL below its cap."""

import json
import os
import subprocess
import sys
import tempfile
from typing import Any
from unittest import TestCase, mock

from synapse.storage.databases.main.embedded_common import Pool
from synapse.storage.databases.state import store as state_store

from tests.unittest import HomeserverTestCase

# Uses the real engine, in a subprocess because mtxdb's binding owns
# process-global pools. The WAL's reclaim trigger is 64 MiB and its cap 256 MiB.
# At the cap writes are refused or block, so the case without pool syncs stops
# well before it.
_SCRIPT = """
import json, os, sys
from synapse.storage.databases.main import embedded_common as c
from synapse.synapse_rust import mtxdb_engine as m
from synapse.util.clock import Clock
from tests.server import ThreadedMemoryReactorClock

store, writes, pool_syncs = sys.argv[1], int(sys.argv[2]), sys.argv[3] == "True"
c.configure_sync(no_sync=False, mode=c.SyncMode.INTERVAL)
m.open_client(store)
c._set_engine_configured()
c.start_background_commit(0.05)
reactor = ThreadedMemoryReactorClock()
coalescer = c._FlushCoalescer(Clock(reactor, server_name="test"), 0.05)
wal = os.path.join(store, "wal.bin")
out = {"peak": 0, "shrank": 0}
last = 0
for i in range(writes):
    m.batch_put([(f"event_json:{i}".encode(), os.urandom(1 << 20))])
    coalescer.mark_dirty(c.Pool.EVENT_DAG)
    reactor.advance(0.1)
    if pool_syncs and i % 64 == 63:
        coalescer.sync_now([c.Pool.STATE, c.Pool.EVENT_DAG])
    size = os.path.getsize(wal)
    out["peak"] = max(out["peak"], size)
    out["shrank"] += size < last
    last = size
c.stop_background_commit()
coalescer.close()
print(json.dumps(out))
"""


class WalReclaimTestCase(TestCase):
    def _run_engine(self, writes: int, pool_syncs: bool) -> dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="test-mtxdb-wal-reclaim-") as store:
            result = subprocess.run(
                [sys.executable, "-c", _SCRIPT, store, str(writes), str(pool_syncs)],
                capture_output=True,
                text=True,
                # Trial runs in its own directory, where `tests` may not import.
                env=dict(
                    os.environ,
                    SYNAPSE_MTXDB_WAL="1",
                    PYTHONPATH=os.pathsep.join(p for p in sys.path if p),
                ),
                timeout=120,
            )
        self.assertEqual(result.returncode, 0, result.stderr[-2000:])
        out: dict[str, Any] = json.loads(result.stdout.strip().splitlines()[-1])
        return out

    def test_pool_syncs_shrink_the_wal(self) -> None:
        """320 MiB of writes, which do not fit in the WAL, all succeed."""
        out = self._run_engine(320, True)
        self.assertGreaterEqual(out["shrank"], 1, out)
        self.assertLess(out["peak"], 192 << 20, out)

    def test_ordinary_flushes_do_not_shrink_the_wal(self) -> None:
        """Why the periodic sync exists. If this fails, it may be removable."""
        out = self._run_engine(160, False)
        self.assertEqual(out["shrank"], 0, out)
        self.assertGreater(out["peak"], 160 << 20, out)


class PeriodicPoolSyncTestCase(HomeserverTestCase):
    def _run_one_interval(self, publishes: bool, error: Exception | None = None) -> Any:
        coalescer = self.hs.get_datastores().state._flush_coalescer
        with (
            mock.patch.object(
                state_store, "publishes_at_commit", return_value=publishes
            ),
            mock.patch.object(coalescer, "sync_now", side_effect=error) as sync_now,
        ):
            self.reactor.advance(
                state_store.EMBEDDED_POOL_SYNC_INTERVAL.as_secs() + 0.1
            )
            self.pump()
        return sync_now

    def test_syncs_both_pools_though_nothing_is_dirty(self) -> None:
        self._run_one_interval(True).assert_called_once_with(
            [Pool.STATE, Pool.EVENT_DAG]
        )

    def test_keeps_running_after_a_failure(self) -> None:
        self._run_one_interval(True, OSError("disk full")).assert_called_once()
        self._run_one_interval(True).assert_called_once()

    def test_not_needed_when_every_persist_syncs(self) -> None:
        self._run_one_interval(False).assert_not_called()

    def test_shutdown_stops_the_periodic_loop_before_closing(self) -> None:
        state = self.hs.get_datastores().state
        coalescer = state._flush_coalescer
        with (
            mock.patch.object(coalescer, "close") as close,
            mock.patch.object(coalescer, "sync_now") as sync_now,
        ):
            state._stop_embedded_pool_sync_and_close()
            self.assertFalse(state._embedded_pool_sync_call.running)
            self.reactor.advance(
                state_store.EMBEDDED_POOL_SYNC_INTERVAL.as_secs() + 0.1
            )
            self.pump()
        close.assert_called_once_with()
        sync_now.assert_not_called()
