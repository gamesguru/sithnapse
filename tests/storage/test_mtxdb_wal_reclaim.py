#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#
"""mtxdb owns periodic pool maintenance; Synapse keeps no Python sync timer."""

from unittest import mock

from tests.unittest import HomeserverTestCase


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
