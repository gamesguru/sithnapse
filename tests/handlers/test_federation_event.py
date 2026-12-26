#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright 2022 The Matrix.org Foundation C.I.C.
# Copyright (C) 2023 New Vector, Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#
# Originally licensed under the Apache License, Version 2.0:
# <http://www.apache.org/licenses/LICENSE-2.0>.
#
# [This file includes modifications made by New Vector Limited]
#
#
from typing import Any, Callable, cast
from unittest import mock

from parameterized import parameterized

from twisted.internet import defer
from twisted.internet.testing import MemoryReactor

from synapse.api.constants import EventTypes
from synapse.api.errors import (
    AuthError,
    FederationError,
    HttpResponseException,
    PartialStateConflictError,
    RequestSendFailed,
    StoreError,
)
from synapse.api.room_versions import RoomVersion, RoomVersions
from synapse.crypto.keyring import StoreKeyFetcher
from synapse.event_auth import (
    check_state_dependent_auth_rules,
    check_state_independent_auth_rules,
)
from synapse.events import EventBase
from synapse.events.py_protocol import MSC4242Event, supports_msc4242_state_dag
from synapse.events.snapshot import EventContext
from synapse.federation.federation_client import PDU_RETRY_TIME_MS
from synapse.federation.transport.client import StateRequestResponse
from synapse.handlers.federation_event import (
    BACKFILL_BATCH_MAX_EVENTS,
    STATE_FALLBACK_MAX_DURATION_MS,
    STATE_FALLBACK_MAX_FAILURES_PER_ROOM,
    STATE_FALLBACK_TIMEOUT_MS,
    is_state_dag_connected,
)
from synapse.logging.context import LoggingContext, PreserveLoggingContext
from synapse.rest import admin
from synapse.rest.client import login, room
from synapse.server import HomeServer
from synapse.state import StateResolutionStore
from synapse.state.v2 import _mainline_sort, _reverse_topological_power_sort
from synapse.types import JsonDict, StateMap
from synapse.util.clock import Clock

from tests import unittest
from tests.test_utils import event_injection
from tests.test_utils.event_builders import make_test_event
from tests.unittest import override_config


class FederationEventHandlerTests(unittest.FederatingHomeserverTestCase):
    servlets = [
        admin.register_servlets,
        login.register_servlets,
        room.register_servlets,
    ]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        # mock out the federation transport client
        self.mock_federation_transport_client = mock.Mock(
            spec=["get_room_state_ids", "get_room_state", "get_event", "backfill"]
        )
        self.mock_federation_transport_client.get_room_state_ids = mock.AsyncMock()
        self.mock_federation_transport_client.get_room_state = mock.AsyncMock()
        self.mock_federation_transport_client.get_event = mock.AsyncMock()
        self.mock_federation_transport_client.backfill = mock.AsyncMock()
        return super().setup_test_homeserver(
            federation_transport_client=self.mock_federation_transport_client
        )

    def test_partial_state_lookup_is_not_cached(self) -> None:
        handler = self.hs.get_federation_event_handler()
        room_id = "!room:test"
        event_id = "$partial-state-gap"
        state_event_id = "$available-state"
        missing_state_event_id = "$missing-state"
        # The transport layer returns the raw /state_ids payload; the client
        # unwraps `pdu_ids` before handing the tuple to the handler.
        self.mock_federation_transport_client.get_room_state_ids.return_value = {
            "pdu_ids": [state_event_id, missing_state_event_id],
            "auth_chain_ids": [],
        }
        metadata = mock.Mock(
            room_id=room_id,
            event_type=EventTypes.Name,
            state_key="",
        )

        with (
            mock.patch.object(
                handler._store,
                "have_seen_events",
                new=mock.AsyncMock(return_value=set()),
            ),
            mock.patch.object(
                handler._store,
                "get_metadata_for_events",
                new=mock.AsyncMock(return_value={state_event_id: metadata}),
            ),
            mock.patch.object(
                handler._store, "get_event", new=mock.AsyncMock(return_value=None)
            ),
            mock.patch.object(handler, "_get_state_and_persist", new=mock.AsyncMock()),
        ):
            state_map = self.get_success(
                handler._get_state_ids_after_missing_prev_event(
                    "remote", room_id, event_id
                )
            )

        self.assertEqual(state_map, {(EventTypes.Name, ""): state_event_id})
        self.assertIsNone(
            handler._incomplete_state_lookups.get(("remote", room_id, event_id))
        )

    def test_inbound_pdu_batch_falls_back_for_rejected_event(self) -> None:
        """A rejected PDU must never be persisted with a synthetic batch context."""
        room_id = "!room:test"
        first_event = mock.Mock()
        first_event.room_id = room_id
        first_event.event_id = "$first"
        first_event.is_state.return_value = False
        first_event.prev_event_ids.return_value = ("$previous",)
        first_event.internal_metadata.outlier = False

        second_event = mock.Mock()
        second_event.room_id = room_id
        second_event.event_id = "$second"
        second_event.is_state.return_value = False
        second_event.prev_event_ids.return_value = ("$first",)
        second_event.internal_metadata.outlier = False

        first_context = mock.Mock(rejected=False, state_group=1, partial_state=False)
        second_context = mock.Mock(rejected=False)

        async def check_event_auth(
            origin: str, event: EventBase, context: EventContext
        ) -> None:
            if event is second_event:
                context.rejected = "auth_error"

        handler = self.hs.get_federation_event_handler()
        store = self.hs.get_datastores().main
        persist_events_and_notify = mock.AsyncMock()

        with (
            mock.patch.object(
                handler._event_auth_handler,
                "is_host_in_room",
                new=mock.AsyncMock(return_value=True),
            ),
            mock.patch.object(
                store, "get_event", new=mock.AsyncMock(return_value=None)
            ),
            mock.patch.object(
                store,
                "have_events_in_timeline",
                new=mock.AsyncMock(return_value={"$previous"}),
            ),
            mock.patch.object(
                store, "get_min_depth", new=mock.AsyncMock(return_value=None)
            ),
            mock.patch.object(handler, "_sanity_check_event"),
            mock.patch.object(
                handler._state_handler,
                "compute_event_context",
                new=mock.AsyncMock(return_value=first_context),
            ),
            mock.patch.object(EventContext, "with_state", return_value=second_context),
            mock.patch.object(
                handler,
                "_check_event_auth",
                new=mock.AsyncMock(side_effect=check_event_auth),
            ),
            mock.patch.object(handler, "_check_for_soft_fail", new=mock.AsyncMock()),
            mock.patch.object(
                handler, "persist_events_and_notify", new=persist_events_and_notify
            ),
        ):
            result = self.get_success(
                handler.try_on_receive_pdu_batch(
                    [("remote", first_event), ("remote", second_event)]
                )
            )

        self.assertFalse(result)
        persist_events_and_notify.assert_not_awaited()

    def test_inbound_pdu_batch_handles_encrypted_events_after_persist(self) -> None:
        room_id = "!room:test"
        first_event = mock.Mock(
            room_id=room_id,
            event_id="$first",
            type=EventTypes.Encrypted,
        )
        first_event.is_state.return_value = False
        first_event.prev_event_ids.return_value = ("$previous",)
        first_event.internal_metadata.outlier = False

        second_event = mock.Mock(room_id=room_id, event_id="$second", type="m.test")
        second_event.is_state.return_value = False
        second_event.prev_event_ids.return_value = ("$first",)
        second_event.internal_metadata.outlier = False

        first_context = mock.Mock(rejected=False, state_group=1, partial_state=False)
        second_context = mock.Mock(rejected=False)

        handler = self.hs.get_federation_event_handler()
        store = self.hs.get_datastores().main
        persisted = False
        encrypted_handlers_saw_persisted: list[bool] = []

        async def persist_events(*args: object, **kwargs: object) -> None:
            nonlocal persisted
            persisted = True

        persist_events_and_notify = mock.AsyncMock(side_effect=persist_events)

        # Device-cache validation is post-persistence. A failure must not make
        # the already-persisted batch fall back to the single-event path.
        async def handle_encrypted(event: object) -> None:
            encrypted_handlers_saw_persisted.append(persisted)
            if event is first_event:
                raise Exception()

        handle_encrypted_event = mock.AsyncMock(side_effect=handle_encrypted)

        with (
            mock.patch.object(
                handler._event_auth_handler,
                "is_host_in_room",
                new=mock.AsyncMock(return_value=True),
            ),
            mock.patch.object(
                store, "get_event", new=mock.AsyncMock(return_value=None)
            ),
            mock.patch.object(
                store,
                "have_events_in_timeline",
                new=mock.AsyncMock(return_value={"$previous"}),
            ),
            mock.patch.object(
                store, "get_min_depth", new=mock.AsyncMock(return_value=None)
            ),
            mock.patch.object(handler, "_sanity_check_event"),
            mock.patch.object(
                handler._state_handler,
                "compute_event_context",
                new=mock.AsyncMock(return_value=first_context),
            ),
            mock.patch.object(EventContext, "with_state", return_value=second_context),
            mock.patch.object(handler, "_check_event_auth", new=mock.AsyncMock()),
            mock.patch.object(handler, "_check_for_soft_fail", new=mock.AsyncMock()),
            mock.patch.object(
                handler._bulk_push_rule_evaluator,
                "action_for_events_by_user",
                new=mock.AsyncMock(),
            ),
            mock.patch.object(
                handler, "persist_events_and_notify", new=persist_events_and_notify
            ),
            mock.patch.object(
                handler, "_handle_encrypted_event", new=handle_encrypted_event
            ),
        ):
            result = self.get_success(
                handler.try_on_receive_pdu_batch(
                    [("remote", first_event), ("remote", second_event)]
                )
            )

        self.assertTrue(result)
        persist_events_and_notify.assert_awaited_once()
        handle_encrypted_event.assert_has_awaits(
            [mock.call(first_event), mock.call(second_event)]
        )
        self.assertEqual(encrypted_handlers_saw_persisted, [True, True])

    def _run_pulled_batch_with_state_probe(
        self,
        state_probe: mock.AsyncMock,
    ) -> tuple[bool, mock.AsyncMock]:
        """Run a two-event pulled batch with one unaccounted gap parent."""
        room_id = "!room:test"
        first_event = mock.Mock(room_id=room_id, event_id="$first", origin_server_ts=0)
        first_event.is_state.return_value = False
        first_event.prev_event_ids.return_value = ("$first-prev",)
        first_event.internal_metadata.is_outlier.return_value = False

        second_event = mock.Mock(
            room_id=room_id, event_id="$second", origin_server_ts=0
        )
        second_event.is_state.return_value = False
        second_event.prev_event_ids.return_value = ("$first", "$gap")
        second_event.internal_metadata.is_outlier.return_value = False

        first_context = mock.Mock(rejected=False, state_group=1, partial_state=False)
        second_context = mock.Mock(rejected=False)

        handler = self.hs.get_federation_event_handler()
        store = self.hs.get_datastores().main
        persist_events_and_notify = mock.AsyncMock()

        with (
            mock.patch.object(handler, "_sanity_check_event"),
            mock.patch.object(
                store,
                "have_events_in_timeline",
                new=mock.AsyncMock(return_value=set()),
            ),
            mock.patch.object(
                handler._federation_client,
                "get_room_state_ids",
                new=state_probe,
            ),
            mock.patch.object(
                handler,
                "_compute_event_context_with_maybe_missing_prevs",
                new=mock.AsyncMock(return_value=first_context),
            ),
            mock.patch.object(EventContext, "with_state", return_value=second_context),
            mock.patch.object(handler, "_check_event_auth", new=mock.AsyncMock()),
            mock.patch.object(handler, "_check_for_soft_fail", new=mock.AsyncMock()),
            mock.patch.object(
                store, "get_min_depth", new=mock.AsyncMock(return_value=None)
            ),
            mock.patch.object(
                handler._bulk_push_rule_evaluator,
                "action_for_events_by_user",
                new=mock.AsyncMock(),
            ),
            mock.patch.object(
                handler, "persist_events_and_notify", new=persist_events_and_notify
            ),
            mock.patch.object(handler, "_handle_encrypted_event", new=mock.AsyncMock()),
        ):
            result = self.get_success(
                handler._try_process_pulled_events_as_batch(
                    "remote", [first_event, second_event]
                )
            )

        return result, persist_events_and_notify

    def _backfilled_run(
        self, count: int = 3, state_at: int | None = None
    ) -> list[mock.Mock]:
        """A depth-ordered run, which starts at a gap."""
        events = []
        for i in range(count):
            event = mock.Mock(room_id="!room:test", event_id=f"$e{i}", depth=2 * i)
            event.is_state.return_value = state_at == i
            prevs = [f"$e{i - 1}"] if i else ["$before", "$gap"]
            event.prev_event_ids.return_value = prevs
            event.internal_metadata.is_outlier.return_value = False
            event.room_version.msc4242_state_dags = False
            events.append(event)
        return events

    def _run_backfilled_batch(
        self,
        events: list[mock.Mock],
        *,
        persist_error: Exception | None = None,
        reject: str | None = None,
    ) -> tuple[bool, mock.AsyncMock, dict[str, mock.AsyncMock]]:
        handler = self.hs.get_federation_event_handler()
        first_context = mock.Mock(rejected=False, state_group=1, partial_state=False)
        persist = mock.AsyncMock(side_effect=persist_error)

        async def check_event_auth(
            origin: str, event: EventBase, context: EventContext
        ) -> None:
            if event.event_id == reject:
                context.rejected = "auth_error"

        guards = {
            "soft_fail": mock.AsyncMock(),
            "push": mock.AsyncMock(),
            "encrypted": mock.AsyncMock(),
        }
        with (
            mock.patch.object(handler, "_sanity_check_event"),
            mock.patch.object(
                handler,
                "_compute_event_context_with_maybe_missing_prevs",
                new=mock.AsyncMock(return_value=first_context),
            ),
            mock.patch.object(
                EventContext,
                "with_state",
                side_effect=lambda **kw: mock.Mock(rejected=False, **kw),
            ),
            mock.patch.object(
                handler,
                "_check_event_auth",
                new=mock.AsyncMock(side_effect=check_event_auth),
            ),
            mock.patch.object(handler, "_check_for_soft_fail", new=guards["soft_fail"]),
            mock.patch.object(
                handler._bulk_push_rule_evaluator,
                "action_for_events_by_user",
                new=guards["push"],
            ),
            mock.patch.object(
                handler, "_handle_encrypted_event", new=guards["encrypted"]
            ),
            mock.patch.object(handler, "persist_events_and_notify", new=persist),
        ):
            result = self.get_success(
                handler._try_process_backfilled_events_as_batch(
                    "remote", cast(list[EventBase], events)
                )
            )
        return result, persist, guards

    def test_backfilled_run_is_persisted_in_one_call_like_the_serial_path(self) -> None:
        events = self._backfilled_run()
        result, persist, guards = self._run_backfilled_batch(events)

        self.assertTrue(result)
        persist.assert_awaited_once()
        call = persist.await_args
        assert call is not None
        args, kwargs = call
        self.assertEqual([e.event_id for e, _ in args[1]], ["$e0", "$e1", "$e2"])
        # Backfilled persistence: negative stream orderings, no current-state or
        # forward-extremity changes.
        self.assertIs(kwargs["backfilled"], True)
        # Everything the serial backfill path skips is skipped here too.
        guards["soft_fail"].assert_not_awaited()
        guards["push"].assert_not_awaited()
        guards["encrypted"].assert_not_awaited()
        # Every event shares the first event's state group.
        self.assertEqual({c.state_group for _, c in args[1]}, {1})

    def test_backfilled_run_falls_back_if_the_room_is_un_partial_stated(self) -> None:
        """The serial path retries this with a fresh context, so the batch must not
        let it escape as an error."""
        result, persist, _ = self._run_backfilled_batch(
            self._backfilled_run(),
            persist_error=PartialStateConflictError(),
        )
        self.assertFalse(result)
        persist.assert_awaited_once()

    def test_backfilled_run_larger_than_a_persist_chunk_falls_back(self) -> None:
        """Persistence commits every 100 events, so only a smaller run is atomic."""
        for count, batched in (
            (BACKFILL_BATCH_MAX_EVENTS, True),
            (BACKFILL_BATCH_MAX_EVENTS + 1, False),
        ):
            result, persist, _ = self._run_backfilled_batch(
                self._backfilled_run(count=count)
            )
            self.assertEqual(result, batched, count)
            self.assertEqual(persist.await_count, 1 if batched else 0, count)

    def test_backfilled_run_with_a_state_event_falls_back(self) -> None:
        for state_at in (0, 1):
            result, persist, _ = self._run_backfilled_batch(
                self._backfilled_run(state_at=state_at)
            )
            self.assertFalse(result)
            persist.assert_not_awaited()

    def test_backfilled_run_with_a_rejected_event_falls_back(self) -> None:
        result, persist, _ = self._run_backfilled_batch(
            self._backfilled_run(), reject="$e2"
        )
        self.assertFalse(result)
        persist.assert_not_awaited()

    def test_backfilled_run_with_another_parent_falls_back(self) -> None:
        """Whether we have it or not, the state there matters."""
        events = self._backfilled_run()
        events[1].prev_event_ids.return_value = ["$e0", "$elsewhere"]
        result, persist, _ = self._run_backfilled_batch(events)
        self.assertFalse(result)
        persist.assert_not_awaited()

    def test_backfilled_run_that_is_not_linear_falls_back(self) -> None:
        events = self._backfilled_run()
        events[2].prev_event_ids.return_value = ["$gap2", "$elsewhere"]
        result, persist, _ = self._run_backfilled_batch(events)
        self.assertFalse(result)
        persist.assert_not_awaited()

    def test_pulled_batch_allows_confirmed_gap_parent(self) -> None:
        """A 404 for an extra predecessor means it is a gap, not a state fork."""
        state_probe = mock.AsyncMock(
            side_effect=HttpResponseException(404, "Not Found", b"")
        )
        result, persist_events_and_notify = self._run_pulled_batch_with_state_probe(
            state_probe
        )

        self.assertTrue(result)
        persist_events_and_notify.assert_awaited_once()
        state_probe.assert_awaited_once()

    def test_pulled_batch_falls_back_when_gap_parent_has_state(self) -> None:
        """If the remote can serve the extra predecessor's state, use serial."""
        state_probe = mock.AsyncMock(return_value=([], []))
        result, persist_events_and_notify = self._run_pulled_batch_with_state_probe(
            state_probe
        )

        self.assertFalse(result)
        persist_events_and_notify.assert_not_awaited()
        state_probe.assert_awaited_once()

    def test_pulled_batch_declines_5xx_gap_parent(self) -> None:
        """A 5xx probe is transient, not a confirmed gap."""
        state_probe = mock.AsyncMock(
            side_effect=HttpResponseException(502, "Bad Gateway", b"")
        )
        result, persist_events_and_notify = self._run_pulled_batch_with_state_probe(
            state_probe
        )

        self.assertFalse(result)
        persist_events_and_notify.assert_not_awaited()
        state_probe.assert_awaited_once()

    def _run_inbound_batch_with_gap_probe(
        self, state_probe: mock.AsyncMock
    ) -> tuple[bool, mock.AsyncMock]:
        """Run an inbound batch whose second event has one gap parent."""
        room_id = "!room:test"
        first_event = mock.Mock(room_id=room_id, event_id="$first", depth=1)
        first_event.is_state.return_value = False
        first_event.prev_event_ids.return_value = ("$known",)
        first_event.internal_metadata.outlier = False

        second_event = mock.Mock(room_id=room_id, event_id="$second", depth=2)
        second_event.is_state.return_value = False
        second_event.prev_event_ids.return_value = ("$first", "$gap")
        second_event.internal_metadata.outlier = False

        first_context = mock.Mock(rejected=False, state_group=1, partial_state=False)
        second_context = mock.Mock(rejected=False)

        async def have_events_in_timeline(event_ids: object) -> set[str]:
            if "$known" in event_ids:  # type: ignore[operator]
                return {"$known"}
            return set()

        handler = self.hs.get_federation_event_handler()
        store = self.hs.get_datastores().main
        persist_events_and_notify = mock.AsyncMock()

        with (
            mock.patch.object(
                handler._event_auth_handler,
                "is_host_in_room",
                new=mock.AsyncMock(return_value=True),
            ),
            mock.patch.object(
                store, "get_event", new=mock.AsyncMock(return_value=None)
            ),
            mock.patch.object(
                store,
                "have_events_in_timeline",
                new=mock.AsyncMock(side_effect=have_events_in_timeline),
            ),
            mock.patch.object(
                store,
                "get_latest_event_ids_in_room",
                new=mock.AsyncMock(return_value=[]),
            ),
            mock.patch.object(
                store, "get_min_depth", new=mock.AsyncMock(return_value=None)
            ),
            mock.patch.object(
                handler._federation_client,
                "get_pdu",
                new=mock.AsyncMock(return_value=None),
            ),
            mock.patch.object(
                handler._federation_client,
                "get_room_state_ids",
                new=state_probe,
            ),
            mock.patch.object(handler, "_sanity_check_event"),
            mock.patch.object(
                handler._state_handler,
                "compute_event_context",
                new=mock.AsyncMock(return_value=first_context),
            ),
            mock.patch.object(EventContext, "with_state", return_value=second_context),
            mock.patch.object(handler, "_check_event_auth", new=mock.AsyncMock()),
            mock.patch.object(handler, "_check_for_soft_fail", new=mock.AsyncMock()),
            mock.patch.object(
                handler._bulk_push_rule_evaluator,
                "action_for_events_by_user",
                new=mock.AsyncMock(),
            ),
            mock.patch.object(
                handler, "persist_events_and_notify", new=persist_events_and_notify
            ),
            mock.patch.object(handler, "_handle_encrypted_event", new=mock.AsyncMock()),
        ):
            result = self.get_success(
                handler.try_on_receive_pdu_batch(
                    [("remote", first_event), ("remote", second_event)]
                )
            )

        return result, persist_events_and_notify

    def test_inbound_batch_allows_404_gap_parent(self) -> None:
        """A 404 when probing a gap parent means it is genuinely unavailable."""
        state_probe = mock.AsyncMock(
            side_effect=HttpResponseException(404, "Not Found", b"")
        )
        result, persist_events_and_notify = self._run_inbound_batch_with_gap_probe(
            state_probe
        )

        self.assertTrue(result)
        persist_events_and_notify.assert_awaited_once()
        state_probe.assert_awaited_once()

    def test_inbound_batch_declines_transient_gap_probe_error(self) -> None:
        """A transient state lookup failure must not be treated as a gap."""
        state_probe = mock.AsyncMock(
            side_effect=RequestSendFailed(Exception("timeout"), can_retry=True)
        )
        result, persist_events_and_notify = self._run_inbound_batch_with_gap_probe(
            state_probe
        )

        self.assertFalse(result)
        persist_events_and_notify.assert_not_awaited()
        state_probe.assert_awaited_once()

    def test_inbound_batch_declines_5xx_gap_probe(self) -> None:
        """A 5xx state lookup failure must not be treated as a gap."""
        state_probe = mock.AsyncMock(
            side_effect=HttpResponseException(500, "Internal Server Error", b"")
        )
        result, persist_events_and_notify = self._run_inbound_batch_with_gap_probe(
            state_probe
        )

        self.assertFalse(result)
        persist_events_and_notify.assert_not_awaited()
        state_probe.assert_awaited_once()

    def _update_state_for_flipped_membership(
        self, cached_devices: dict[str, JsonDict], last_stream_id: str | None
    ) -> mock.AsyncMock:
        """De-partial-state a remote membership event whose rejection flips from
        accepted to rejected, and return the mocked stale-marking store method.
        """
        event = mock.Mock()
        event.event_id = "$kick"
        event.type = EventTypes.Member
        event.state_key = "@elsie:remote"
        event.rejected_reason = None

        context = mock.Mock(rejected=False, partial_state=False)

        async def check_event_auth(
            origin: str | None, event: EventBase, context: EventContext
        ) -> None:
            context.rejected = "auth_error"

        handler = self.hs.get_federation_event_handler()
        store = self.hs.get_datastores().main
        mark_stale = mock.AsyncMock()

        with (
            mock.patch.object(
                handler,
                "_compute_event_context_with_maybe_missing_prevs",
                new=mock.AsyncMock(return_value=context),
            ),
            mock.patch.object(
                handler,
                "_check_event_auth",
                new=mock.AsyncMock(side_effect=check_event_auth),
            ),
            mock.patch.object(
                store, "update_state_for_partial_state_event", new=mock.AsyncMock()
            ),
            mock.patch.object(
                store,
                "get_cached_devices_for_user",
                new=mock.AsyncMock(return_value=cached_devices),
            ),
            mock.patch.object(
                store,
                "get_device_list_last_stream_id_for_remote",
                new=mock.AsyncMock(return_value=last_stream_id),
            ),
            mock.patch.object(
                store, "mark_remote_users_device_caches_as_stale", new=mark_stale
            ),
        ):
            self.get_success(
                handler.update_state_for_partial_state_event("remote", event)
            )

        return mark_stale

    def test_partial_state_rejection_flip_without_cached_snapshot(self) -> None:
        """A remote user we have never fetched devices for is not marked stale,
        so the resync retry loop does not query their device list.
        """
        mark_stale = self._update_state_for_flipped_membership({}, None)
        mark_stale.assert_not_awaited()

    def test_partial_state_rejection_flip_with_cached_devices(self) -> None:
        """A remote user with cached devices is marked stale, since they may
        have missed device list updates while the room was partial-stated.
        """
        mark_stale = self._update_state_for_flipped_membership(
            {"DEVICE": {"device_id": "DEVICE"}}, "1"
        )
        mark_stale.assert_awaited_once_with(("@elsie:remote",))

    def test_partial_state_rejection_flip_with_empty_cached_snapshot(self) -> None:
        """An empty cached device list is still a snapshot, so it is refreshed
        after a rejection flip just like a non-empty one.
        """
        mark_stale = self._update_state_for_flipped_membership({}, "1")
        mark_stale.assert_awaited_once_with(("@elsie:remote",))

    def test_old_pulled_events_do_not_notify(self) -> None:
        """History we fetch to fill a gap must not send a burst of notifications.

        Only events we pulled ourselves, and which are over a day old, are
        quietened. They are still persisted as new events.
        """
        main_store = self.hs.get_datastores().main
        handler = self.hs.get_federation_event_handler()
        other_user = f"@user:{self.OTHER_SERVER_NAME}"

        user_id = self.register_user("kermit", "test")
        tok = self.login("kermit", "test")
        room_id = self.helper.create_room_as(room_creator=user_id, tok=tok)
        room_version = self.get_success(main_store.get_room_version(room_id))
        member_event = self.get_success(
            event_injection.inject_member_event(self.hs, room_id, other_user, "join")
        )
        state = self.get_success(main_store.get_partial_current_state_ids(room_id))
        # This room version names its create event implicitly.
        auth_event_ids = [state[("m.room.power_levels", "")], member_event.event_id]

        self.reactor.advance(48 * 60 * 60)
        now = self.clock.time_msec()
        two_days_ago = now - 47 * 60 * 60 * 1000

        def message(body: str, prev: str, depth: int, ts: int) -> EventBase:
            return make_test_event(
                self.add_hashes_and_signatures_from_other_server(
                    {
                        "type": EventTypes.Message,
                        "room_id": room_id,
                        "sender": other_user,
                        "prev_events": [prev],
                        "auth_events": auth_event_ids,
                        "origin_server_ts": ts,
                        "depth": depth,
                        "content": {"msgtype": "m.text", "body": body},
                    }
                ),
                room_version,
            )

        def assert_notifies(event: EventBase, expected: bool) -> None:
            persisted = self.get_success(main_store.get_event(event.event_id))
            self.assertFalse(persisted.internal_metadata.is_outlier())
            stream_ordering = persisted.internal_metadata.stream_ordering
            assert stream_ordering is not None
            self.assertGreater(stream_ordering, 0)
            rows = self.get_success(
                main_store.db_pool.simple_select_onecol(
                    table="event_push_actions",
                    keyvalues={"event_id": event.event_id, "user_id": user_id},
                    retcol="event_id",
                )
            )
            self.assertEqual(bool(rows), expected, event.content["body"])

        def pull(*events: EventBase) -> None:
            with LoggingContext(name="test", server_name=self.hs.hostname):
                self.get_success(
                    handler._process_pulled_events(
                        self.OTHER_SERVER_NAME, list(events), backfilled=False
                    )
                )

        old = message("old pulled", member_event.event_id, 100, two_days_ago)
        pull(old)
        assert_notifies(old, False)

        recent = message("recent pulled", old.event_id, 101, now - 60_000)
        pull(recent)
        assert_notifies(recent, True)

        # A linear run takes the batched path, which stages push actions itself.
        first = message("old batch 1", recent.event_id, 102, two_days_ago)
        second = message("old batch 2", first.event_id, 103, two_days_ago)
        third = message("recent in batch", second.event_id, 104, now - 60_000)
        pull(first, second, third)
        assert_notifies(first, False)
        assert_notifies(second, False)
        assert_notifies(third, True)

        # A server pushing an old event to us is unchanged.
        pushed = message("old pushed", third.event_id, 105, two_days_ago)
        with LoggingContext(name="test", server_name=self.hs.hostname):
            self.get_success(handler.on_receive_pdu(self.OTHER_SERVER_NAME, pushed))
        assert_notifies(pushed, True)

    def _pushed_event_context(self, state_ids: object, lookups: int = 1) -> bool:
        """Build the context of a pushed message with one known prev event and one
        which the remote will not give us, as `on_receive_pdu` does.

        Returns whether it was accepted.
        """
        user_id = self.register_user("kermit", "test")
        tok = self.login("kermit", "test")
        store = self.hs.get_datastores().main
        room_id = self.helper.create_room_as(room_creator=user_id, tok=tok)
        known = self.helper.send(room_id, "hello", tok=tok)["event_id"]
        state = self.get_success(store.get_partial_current_state_ids(room_id))

        if isinstance(state_ids, Exception):
            self.mock_federation_transport_client.get_room_state_ids.side_effect = (
                state_ids
            )
        else:
            self.mock_federation_transport_client.get_room_state_ids.return_value = {
                "pdu_ids": [*state.values(), *cast(list[str], state_ids)],
                "auth_chain_ids": [],
            }
        event = mock.Mock(
            room_id=room_id,
            event_id="$pushed",
            type=EventTypes.Message,
            room_version=self.get_success(store.get_room_version(room_id)),
        )
        event.prev_event_ids.return_value = [known, "$gap"]
        event.is_state.return_value = False

        handler = self.hs.get_federation_event_handler()
        accepted = True
        with (
            mock.patch.object(handler, "_get_state_and_persist", new=mock.AsyncMock()),
            mock.patch.object(handler, "_get_events_and_persist", new=mock.AsyncMock()),
            mock.patch.object(
                handler._state_handler,
                "compute_event_context",
                new=mock.AsyncMock(),
            ) as compute,
            LoggingContext(name="test", server_name=self.hs.hostname),
        ):
            for _ in range(lookups):
                d = defer.ensureDeferred(
                    handler._compute_event_context_with_maybe_missing_prevs(
                        self.OTHER_SERVER_NAME,
                        event,
                        ignore_pull_backoff=True,
                        require_complete_state=True,
                        tolerate_unfetchable_prevs=True,
                    )
                )
                try:
                    self.get_success_or_raise(d)
                except FederationError:
                    accepted = False
            self.assertEqual(compute.await_count, lookups if accepted else 0)
        return accepted

    def test_pushed_event_tolerates_a_parent_with_no_state(self) -> None:
        """...and only asks once, as the 404 is definitive."""
        accepted = self._pushed_event_context(
            HttpResponseException(404, "Not Found", b"{}"), lookups=2
        )
        self.assertTrue(accepted)
        self.mock_federation_transport_client.get_room_state_ids.assert_awaited_once()

    def test_pushed_event_tolerates_an_unfetchable_parent_with_full_state(self) -> None:
        accepted = self._pushed_event_context([])
        self.assertTrue(accepted)

    def test_pushed_event_is_refused_if_listed_state_is_withheld(self) -> None:
        """The withheld event could be, say, a ban of the sender."""
        accepted = self._pushed_event_context(["$withheld_ban"])
        self.assertFalse(accepted)
        handler = self.hs.get_federation_event_handler()
        self.assertEqual(len(handler._incomplete_state_lookups), 0)

    def test_process_pulled_event_with_missing_state(self) -> None:
        """Ensure that we correctly handle pulled events with lots of missing state

        In this test, we pretend we are processing a "pulled" event (eg, via backfill
        or get_missing_events). The pulled event has a prev_event we haven't previously
        seen, so the server requests the state at that prev_event. There is a lot
        of state we don't have, so we expect the server to make a /state request.

        We check that the pulled event is correctly persisted, and that the state is
        as we expect.
        """
        return self._test_process_pulled_event_with_missing_state(False)

    def test_unfetchable_state_event_is_not_requested_again_immediately(self) -> None:
        """A failed state-event fetch is cached for the short negative TTL."""
        user_id = self.register_user("kermit", "test")
        tok = self.login("kermit", "test")
        room_id = self.helper.create_room_as(room_creator=user_id, tok=tok)
        handler = self.hs.get_federation_event_handler()
        federation_client = self.hs.get_federation_client()

        with mock.patch.object(
            federation_client,
            "get_pdu",
            new=mock.AsyncMock(return_value=None),
        ) as get_pdu:
            self.get_success(
                handler._get_events_and_persist(
                    self.OTHER_SERVER_NAME, room_id, {"$unfetchable"}
                )
            )
            self.get_success(
                handler._get_events_and_persist(
                    self.OTHER_SERVER_NAME, room_id, {"$unfetchable"}
                )
            )

            get_pdu.assert_awaited_once()

            # It remains cached until its 60-second TTL, then the next cache
            # prune tick removes it.
            self.reactor.advance(59)
            self.get_success(
                handler._get_events_and_persist(
                    self.OTHER_SERVER_NAME, room_id, {"$unfetchable"}
                )
            )
            get_pdu.assert_awaited_once()

            self.reactor.advance(31)
            self.get_success(
                handler._get_events_and_persist(
                    self.OTHER_SERVER_NAME, room_id, {"$unfetchable"}
                )
            )
            self.assertEqual(get_pdu.await_count, 2)

    def test_process_pulled_event_with_missing_state_where_prev_is_outlier(
        self,
    ) -> None:
        """Ensure that we correctly handle pulled events with lots of missing state

        A slight modification to test_process_pulled_event_with_missing_state. Again
        we have a "pulled" event which refers to a prev_event with lots of state,
        but in this case we already have the prev_event (as an outlier, obviously -
        if it were a regular event, we wouldn't need to request the state).
        """
        return self._test_process_pulled_event_with_missing_state(True)

    def _test_process_pulled_event_with_missing_state(
        self, prev_exists_as_outlier: bool
    ) -> None:
        OTHER_USER = f"@user:{self.OTHER_SERVER_NAME}"
        main_store = self.hs.get_datastores().main
        state_storage_controller = self.hs.get_storage_controllers().state

        # create the room
        user_id = self.register_user("kermit", "test")
        tok = self.login("kermit", "test")
        room_id = self.helper.create_room_as(room_creator=user_id, tok=tok)
        room_version = self.get_success(main_store.get_room_version(room_id))

        # allow the remote user to send state events
        self.helper.send_state(
            room_id,
            "m.room.power_levels",
            {"events_default": 0, "state_default": 0},
            tok=tok,
        )

        # add the remote user to the room
        member_event = self.get_success(
            event_injection.inject_member_event(self.hs, room_id, OTHER_USER, "join")
        )

        initial_state_map = self.get_success(
            main_store.get_partial_current_state_ids(room_id)
        )

        auth_event_ids = [
            initial_state_map[("m.room.power_levels", "")],
            member_event.event_id,
        ]

        # mock up a load of state events which we are missing
        state_events = [
            make_test_event(
                self.add_hashes_and_signatures_from_other_server(
                    {
                        "type": "test_state_type",
                        "state_key": f"state_{i}",
                        "room_id": room_id,
                        "sender": OTHER_USER,
                        "prev_events": [member_event.event_id],
                        "auth_events": auth_event_ids,
                        "origin_server_ts": 1,
                        "depth": 10,
                        "content": {"body": f"state_{i}"},
                    }
                ),
                room_version,
            )
            for i in range(1, 10)
        ]

        # this is the state that we are going to claim is active at the prev_event.
        state_at_prev_event = state_events + self.get_success(
            main_store.get_events_as_list(initial_state_map.values())
        )

        # mock up a prev event.
        # Depending on the test, we either persist this upfront (as an outlier),
        # or let the server request it.
        prev_event = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "test_regular_type",
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [],
                    "auth_events": auth_event_ids,
                    "origin_server_ts": 1,
                    "depth": 11,
                    "content": {"body": "missing_prev"},
                }
            ),
            room_version,
        )
        if prev_exists_as_outlier:
            prev_event.internal_metadata.outlier = True
            persistence = self.hs.get_storage_controllers().persistence
            assert persistence is not None
            self.get_success(
                persistence.persist_event(
                    prev_event,
                    EventContext.for_outlier(self.hs.get_storage_controllers()),
                )
            )
        else:

            async def get_event(
                destination: str, event_id: str, timeout: int | None = None
            ) -> JsonDict:
                self.assertEqual(destination, self.OTHER_SERVER_NAME)
                self.assertEqual(event_id, prev_event.event_id)
                return {"pdus": [prev_event.get_pdu_json()]}

            self.mock_federation_transport_client.get_event.side_effect = get_event

        # mock up a regular event to pass into _process_pulled_event
        pulled_event = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "test_regular_type",
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [prev_event.event_id],
                    "auth_events": auth_event_ids,
                    "origin_server_ts": 1,
                    "depth": 12,
                    "content": {"body": "pulled"},
                }
            ),
            room_version,
        )

        # we expect an outbound request to /state_ids, so stub that out
        self.mock_federation_transport_client.get_room_state_ids.return_value = {
            "pdu_ids": [e.event_id for e in state_at_prev_event],
            "auth_chain_ids": [],
        }

        # we also expect an outbound request to /state
        self.mock_federation_transport_client.get_room_state.return_value = (
            StateRequestResponse(auth_events=[], state=state_at_prev_event)
        )

        # we have to bump the clock a bit, to keep the retry logic in
        # FederationClient.get_pdu happy
        self.reactor.advance(60000)

        # Finally, the call under test: send the pulled event into _process_pulled_event
        with LoggingContext(
            name="test",
            server_name=self.hs.hostname,
        ):
            self.get_success(
                self.hs.get_federation_event_handler()._process_pulled_event(
                    self.OTHER_SERVER_NAME, pulled_event, backfilled=False
                )
            )

        # check that the event is correctly persisted
        persisted = self.get_success(main_store.get_event(pulled_event.event_id))
        self.assertIsNotNone(persisted, "pulled event was not persisted at all")
        self.assertFalse(
            persisted.internal_metadata.is_outlier(), "pulled event was an outlier"
        )

        # check that the state at that event is as expected
        state = self.get_success(
            state_storage_controller.get_state_ids_for_event(pulled_event.event_id)
        )
        expected_state = {
            (e.type, e.state_key): e.event_id for e in state_at_prev_event
        }
        self.assertEqual(state, expected_state)

        if prev_exists_as_outlier:
            self.mock_federation_transport_client.get_event.assert_not_called()

    def test_process_pulled_event_records_failed_backfill_attempts(
        self,
    ) -> None:
        """
        Test to make sure that failed backfill attempts for an event are
        recorded in the `event_failed_pull_attempts` table.

        In this test, we pretend we are processing a "pulled" event via
        backfill. The pulled event has a fake `prev_event` which our server has
        obviously never seen before so it attempts to request the state at that
        `prev_event` which expectedly fails because it's a fake event. Because
        the server can't fetch the state at the missing `prev_event`, the
        "pulled" event fails the history check and is fails to process.

        We check that we correctly record the number of failed pull attempts
        of the pulled event and as a sanity check, that the "pulled" event isn't
        persisted.
        """
        OTHER_USER = f"@user:{self.OTHER_SERVER_NAME}"
        main_store = self.hs.get_datastores().main

        # Create the room
        user_id = self.register_user("kermit", "test")
        tok = self.login("kermit", "test")
        room_id = self.helper.create_room_as(room_creator=user_id, tok=tok)
        room_version = self.get_success(main_store.get_room_version(room_id))

        # We expect an outbound request to /state_ids, so stub that out
        self.mock_federation_transport_client.get_room_state_ids.return_value = {
            # Mimic the other server not knowing about the state at all.
            # We want to cause Synapse to throw an error (`Unable to get
            # missing prev_event $fake_prev_event`) and fail to backfill
            # the pulled event.
            "pdu_ids": [],
            "auth_chain_ids": [],
        }

        # We also expect an outbound request to /state
        self.mock_federation_transport_client.get_room_state.return_value = (
            StateRequestResponse(
                # Mimic the other server not knowing about the state at all.
                # We want to cause Synapse to throw an error (`Unable to get
                # missing prev_event $fake_prev_event`) and fail to backfill
                # the pulled event.
                auth_events=[],
                state=[],
            )
        )

        pulled_event = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "test_regular_type",
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [
                        # The fake prev event will make the pulled event fail
                        # the history check (`Unable to get missing prev_event
                        # $fake_prev_event`)
                        "$fake_prev_event"
                    ],
                    "auth_events": [],
                    "origin_server_ts": 1,
                    "depth": 12,
                    "content": {"body": "pulled"},
                }
            ),
            room_version,
        )

        # The function under test: try to process the pulled event
        with LoggingContext(
            name="test",
            server_name=self.hs.hostname,
        ):
            self.get_success(
                self.hs.get_federation_event_handler()._process_pulled_event(
                    self.OTHER_SERVER_NAME, pulled_event, backfilled=True
                )
            )

        # Make sure our failed pull attempt was recorded
        backfill_num_attempts = self.get_success(
            main_store.db_pool.simple_select_one_onecol(
                table="event_failed_pull_attempts",
                keyvalues={"event_id": pulled_event.event_id},
                retcol="num_attempts",
            )
        )
        self.assertEqual(backfill_num_attempts, 1)

        # The function under test: try to process the pulled event again
        with LoggingContext(
            name="test",
            server_name=self.hs.hostname,
        ):
            self.get_success(
                self.hs.get_federation_event_handler()._process_pulled_event(
                    self.OTHER_SERVER_NAME, pulled_event, backfilled=True
                )
            )

        # Make sure our second failed pull attempt was recorded (`num_attempts` was incremented)
        backfill_num_attempts = self.get_success(
            main_store.db_pool.simple_select_one_onecol(
                table="event_failed_pull_attempts",
                keyvalues={"event_id": pulled_event.event_id},
                retcol="num_attempts",
            )
        )
        self.assertEqual(backfill_num_attempts, 2)

        # And as a sanity check, make sure the event was not persisted through all of this.
        persisted = self.get_success(
            main_store.get_event(pulled_event.event_id, allow_none=True)
        )
        self.assertIsNone(
            persisted,
            "pulled event that fails the history check should not be persisted at all",
        )

    def test_process_pulled_event_clears_backfill_attempts_after_being_successfully_persisted(
        self,
    ) -> None:
        """
        Test to make sure that failed pull attempts
        (`event_failed_pull_attempts` table) for an event are cleared after the
        event is successfully persisted.

        In this test, we pretend we are processing a "pulled" event via
        backfill. The pulled event succesfully processes and the backward
        extremities are updated along with clearing out any failed pull attempts
        for those old extremities.

        We check that we correctly cleared failed pull attempts of the
        pulled event.
        """
        OTHER_USER = f"@user:{self.OTHER_SERVER_NAME}"
        main_store = self.hs.get_datastores().main

        # Create the room
        user_id = self.register_user("kermit", "test")
        tok = self.login("kermit", "test")
        room_id = self.helper.create_room_as(room_creator=user_id, tok=tok)
        room_version = self.get_success(main_store.get_room_version(room_id))

        # allow the remote user to send state events
        self.helper.send_state(
            room_id,
            "m.room.power_levels",
            {"events_default": 0, "state_default": 0},
            tok=tok,
        )

        # add the remote user to the room
        member_event = self.get_success(
            event_injection.inject_member_event(self.hs, room_id, OTHER_USER, "join")
        )

        initial_state_map = self.get_success(
            main_store.get_partial_current_state_ids(room_id)
        )

        auth_event_ids = [
            initial_state_map[("m.room.power_levels", "")],
            member_event.event_id,
        ]

        pulled_event = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "test_regular_type",
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [member_event.event_id],
                    "auth_events": auth_event_ids,
                    "origin_server_ts": 1,
                    "depth": 12,
                    "content": {"body": "pulled"},
                }
            ),
            room_version,
        )

        # Fake the "pulled" event failing to backfill once so we can test
        # if it's cleared out later on.
        self.get_success(
            main_store.record_event_failed_pull_attempt(
                pulled_event.room_id, pulled_event.event_id, "fake cause"
            )
        )
        # Make sure we have a failed pull attempt recorded for the pulled event
        backfill_num_attempts = self.get_success(
            main_store.db_pool.simple_select_one_onecol(
                table="event_failed_pull_attempts",
                keyvalues={"event_id": pulled_event.event_id},
                retcol="num_attempts",
            )
        )
        self.assertEqual(backfill_num_attempts, 1)

        # The function under test: try to process the pulled event
        with LoggingContext(
            name="test",
            server_name=self.hs.hostname,
        ):
            self.get_success(
                self.hs.get_federation_event_handler()._process_pulled_event(
                    self.OTHER_SERVER_NAME, pulled_event, backfilled=True
                )
            )

        # Make sure the failed pull attempts for the pulled event are cleared
        backfill_num_attempts = self.get_success(
            main_store.db_pool.simple_select_one_onecol(
                table="event_failed_pull_attempts",
                keyvalues={"event_id": pulled_event.event_id},
                retcol="num_attempts",
                allow_none=True,
            )
        )
        self.assertIsNone(backfill_num_attempts)

        # And as a sanity check, make sure the "pulled" event was persisted.
        persisted = self.get_success(
            main_store.get_event(pulled_event.event_id, allow_none=True)
        )
        self.assertIsNotNone(persisted, "pulled event was not persisted at all")

    def test_backfill_signature_failure_does_not_fetch_same_prev_event_later(
        self,
    ) -> None:
        """
        Test to make sure we backoff and don't try to fetch a missing prev_event when we
        already know it has a invalid signature from checking the signatures of all of
        the events in the backfill response.
        """
        OTHER_USER = f"@user:{self.OTHER_SERVER_NAME}"
        main_store = self.hs.get_datastores().main

        # Create the room
        user_id = self.register_user("kermit", "test")
        tok = self.login("kermit", "test")
        room_id = self.helper.create_room_as(room_creator=user_id, tok=tok)
        room_version = self.get_success(main_store.get_room_version(room_id))

        # Allow the remote user to send state events
        self.helper.send_state(
            room_id,
            "m.room.power_levels",
            {"events_default": 0, "state_default": 0},
            tok=tok,
        )

        # Add the remote user to the room
        member_event = self.get_success(
            event_injection.inject_member_event(self.hs, room_id, OTHER_USER, "join")
        )

        initial_state_map = self.get_success(
            main_store.get_partial_current_state_ids(room_id)
        )

        auth_event_ids = [
            initial_state_map[("m.room.power_levels", "")],
            member_event.event_id,
        ]

        # We purposely don't run `add_hashes_and_signatures_from_other_server`
        # over this because we want the signature check to fail.
        pulled_event_without_signatures = make_test_event(
            {
                "type": "test_regular_type",
                "room_id": room_id,
                "sender": OTHER_USER,
                "prev_events": [member_event.event_id],
                "auth_events": auth_event_ids,
                "origin_server_ts": 1,
                "depth": 12,
                "content": {"body": "pulled_event_without_signatures"},
            },
            room_version,
        )

        # Create a regular event that should pass except for the
        # `pulled_event_without_signatures` in the `prev_event`.
        pulled_event = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "test_regular_type",
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [
                        member_event.event_id,
                        pulled_event_without_signatures.event_id,
                    ],
                    "auth_events": auth_event_ids,
                    "origin_server_ts": 1,
                    "depth": 12,
                    "content": {"body": "pulled_event"},
                }
            ),
            room_version,
        )

        # We expect an outbound request to /backfill, so stub that out
        self.mock_federation_transport_client.backfill.return_value = {
            "origin": self.OTHER_SERVER_NAME,
            "origin_server_ts": 123,
            "pdus": [
                # This is one of the important aspects of this test: we include
                # `pulled_event_without_signatures` so it fails the signature check
                # when we filter down the backfill response down to events which
                # have valid signatures in
                # `_check_sigs_and_hash_for_pulled_events_and_fetch`
                pulled_event_without_signatures.get_pdu_json(),
                # Then later when we process this valid signature event, when we
                # fetch the missing `prev_event`s, we want to make sure that we
                # backoff and don't try and fetch `pulled_event_without_signatures`
                # again since we know it just had an invalid signature.
                pulled_event.get_pdu_json(),
            ],
        }

        # Keep track of the count and make sure we don't make any of these requests
        event_endpoint_requested_count = 0
        room_state_ids_endpoint_requested_count = 0
        room_state_endpoint_requested_count = 0

        async def get_event(
            destination: str, event_id: str, timeout: int | None = None
        ) -> None:
            nonlocal event_endpoint_requested_count
            event_endpoint_requested_count += 1

        async def get_room_state_ids(
            destination: str, room_id: str, event_id: str
        ) -> None:
            nonlocal room_state_ids_endpoint_requested_count
            room_state_ids_endpoint_requested_count += 1

        async def get_room_state(
            room_version: RoomVersion, destination: str, room_id: str, event_id: str
        ) -> None:
            nonlocal room_state_endpoint_requested_count
            room_state_endpoint_requested_count += 1

        # We don't expect an outbound request to `/event`, `/state_ids`, or `/state` in
        # the happy path but if the logic is sneaking around what we expect, stub that
        # out so we can detect that failure
        self.mock_federation_transport_client.get_event.side_effect = get_event
        self.mock_federation_transport_client.get_room_state_ids.side_effect = (
            get_room_state_ids
        )
        self.mock_federation_transport_client.get_room_state.side_effect = (
            get_room_state
        )

        # The function under test: try to backfill and process the pulled event
        with LoggingContext(
            name="test",
            server_name=self.hs.hostname,
        ):
            self.get_success(
                self.hs.get_federation_event_handler().backfill(
                    self.OTHER_SERVER_NAME,
                    room_id,
                    limit=1,
                    extremities=["$some_extremity"],
                )
            )

        if event_endpoint_requested_count > 0:
            self.fail(
                "We don't expect an outbound request to /event in the happy path but if "
                "the logic is sneaking around what we expect, make sure to fail the test. "
                "We don't expect it because the signature failure should cause us to backoff "
                "and not asking about pulled_event_without_signatures="
                f"{pulled_event_without_signatures.event_id} again"
            )

        if room_state_ids_endpoint_requested_count > 0:
            self.fail(
                "We don't expect an outbound request to /state_ids in the happy path but if "
                "the logic is sneaking around what we expect, make sure to fail the test. "
                "We don't expect it because the signature failure should cause us to backoff "
                "and not asking about pulled_event_without_signatures="
                f"{pulled_event_without_signatures.event_id} again"
            )

        if room_state_endpoint_requested_count > 0:
            self.fail(
                "We don't expect an outbound request to /state in the happy path but if "
                "the logic is sneaking around what we expect, make sure to fail the test. "
                "We don't expect it because the signature failure should cause us to backoff "
                "and not asking about pulled_event_without_signatures="
                f"{pulled_event_without_signatures.event_id} again"
            )

        # Make sure we only recorded a single failure which corresponds to the signature
        # failure initially in `_check_sigs_and_hash_for_pulled_events_and_fetch` before
        # we process all of the pulled events.
        backfill_num_attempts_for_event_without_signatures = self.get_success(
            main_store.db_pool.simple_select_one_onecol(
                table="event_failed_pull_attempts",
                keyvalues={"event_id": pulled_event_without_signatures.event_id},
                retcol="num_attempts",
            )
        )
        self.assertEqual(backfill_num_attempts_for_event_without_signatures, 1)

        # And make sure we didn't record a failure for the event that has the missing
        # prev_event because we don't want to cause a cascade of failures. Not being
        # able to fetch the `prev_events` just means we won't be able to de-outlier the
        # pulled event. But we can still use an `outlier` in the state/auth chain for
        # another event. So we shouldn't stop a downstream event from trying to pull it.
        self.get_failure(
            main_store.db_pool.simple_select_one_onecol(
                table="event_failed_pull_attempts",
                keyvalues={"event_id": pulled_event.event_id},
                retcol="num_attempts",
            ),
            # StoreError: 404: No row found
            StoreError,
        )

    def test_backfill_process_previously_failed_pull_attempt_event_in_the_background(
        self,
    ) -> None:
        """
        Sanity check that events are still processed even if it is in the background
        for events that already have failed pull attempts.
        """
        OTHER_USER = f"@user:{self.OTHER_SERVER_NAME}"
        main_store = self.hs.get_datastores().main

        # Create the room
        user_id = self.register_user("kermit", "test")
        tok = self.login("kermit", "test")
        room_id = self.helper.create_room_as(room_creator=user_id, tok=tok)
        room_version = self.get_success(main_store.get_room_version(room_id))

        # Allow the remote user to send state events
        self.helper.send_state(
            room_id,
            "m.room.power_levels",
            {"events_default": 0, "state_default": 0},
            tok=tok,
        )

        # Add the remote user to the room
        member_event = self.get_success(
            event_injection.inject_member_event(self.hs, room_id, OTHER_USER, "join")
        )

        initial_state_map = self.get_success(
            main_store.get_partial_current_state_ids(room_id)
        )

        auth_event_ids = [
            initial_state_map[("m.room.power_levels", "")],
            member_event.event_id,
        ]

        # Create a regular event that should process
        pulled_event = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "test_regular_type",
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [
                        member_event.event_id,
                    ],
                    "auth_events": auth_event_ids,
                    "origin_server_ts": 1,
                    "depth": 12,
                    "content": {"body": "pulled_event"},
                }
            ),
            room_version,
        )

        # Record a failed pull attempt for this event which will cause us to backfill it
        # in the background from here on out.
        self.get_success(
            main_store.record_event_failed_pull_attempt(
                room_id, pulled_event.event_id, "fake cause"
            )
        )

        # We expect an outbound request to /backfill, so stub that out
        self.mock_federation_transport_client.backfill.return_value = {
            "origin": self.OTHER_SERVER_NAME,
            "origin_server_ts": 123,
            "pdus": [
                pulled_event.get_pdu_json(),
            ],
        }

        # The function under test: try to backfill and process the pulled event
        with LoggingContext(
            name="test",
            server_name=self.hs.hostname,
        ):
            self.get_success(
                self.hs.get_federation_event_handler().backfill(
                    self.OTHER_SERVER_NAME,
                    room_id,
                    limit=1,
                    extremities=["$some_extremity"],
                )
            )

        # Ensure `run_as_background_process(...)` has a chance to run (essentially
        # `wait_for_background_processes()`)
        self.reactor.pump((0.1,))

        # Make sure we processed and persisted the pulled event
        self.get_success(main_store.get_event(pulled_event.event_id, allow_none=False))

    def test_process_pulled_event_with_rejected_missing_state(self) -> None:
        """Ensure that we correctly handle pulled events with missing state containing a
        rejected state event

        In this test, we pretend we are processing a "pulled" event (eg, via backfill
        or get_missing_events). The pulled event has a prev_event we haven't previously
        seen, so the server requests the state at that prev_event. We expect the server
        to make a /state request.

        We simulate a remote server whose /state includes a rejected kick event for a
        local user. Notably, the kick event is rejected only because it cites a rejected
        auth event and would otherwise be accepted based on the room state. During state
        resolution, we re-run auth and can potentially introduce such rejected events
        into the state if we are not careful.

        We check that the pulled event is correctly persisted, and that the state
        afterwards does not include the rejected kick.
        """
        # The DAG we are testing looks like:
        #
        #                 ...
        #                  |
        #                  v
        #       remote admin user joins
        #                |   |
        #        +-------+   +-------+
        #        |                   |
        #        |          rejected power levels
        #        |           from remote server
        #        |                   |
        #        |                   v
        #        |       rejected kick of local user
        #        v           from remote server
        # new power levels           |
        #        |                   v
        #        |             missing event
        #        |           from remote server
        #        |                   |
        #        +-------+   +-------+
        #                |   |
        #                v   v
        #             pulled event
        #          from remote server
        #
        # (arrows are in the opposite direction to prev_events.)

        OTHER_USER = f"@user:{self.OTHER_SERVER_NAME}"
        main_store = self.hs.get_datastores().main
        state_deletion_store = self.hs.get_datastores().state_deletion

        # Create the room.
        kermit_user_id = self.register_user("kermit", "test")
        kermit_tok = self.login("kermit", "test")
        room_id = self.helper.create_room_as(
            room_creator=kermit_user_id, tok=kermit_tok
        )
        room_version = self.get_success(main_store.get_room_version(room_id))

        # This test requires a user that is not the room creator. Infinite power levels
        # from MSC4289 change the dynamics of the power level state resolution later to
        # not fallback on `origin_server_ts` as described in more detail below.
        ernie_user_id = self.register_user("ernie", "test")
        ernie_tok = self.login("ernie", "test")
        self.helper.join(room_id, user=ernie_user_id, tok=ernie_tok)
        # Add another local user to the room. This user is going to be kicked in a
        # rejected event.
        bert_user_id = self.register_user("bert", "test")
        bert_tok = self.login("bert", "test")
        self.helper.join(room_id, user=bert_user_id, tok=bert_tok)

        # Allow the remote user to kick bert.
        # The remote user is going to send a rejected power levels event later on and we
        # need state resolution to order it before another power levels event ernie is
        # going to send later on. Hence we give both users the same power level, so that
        # ties are broken by `origin_server_ts`.
        self.helper.send_state(
            room_id,
            "m.room.power_levels",
            {"users": {ernie_user_id: 100, OTHER_USER: 100}},
            tok=kermit_tok,
        )

        # Add the remote user to the room.
        other_member_event = self.get_success(
            event_injection.inject_member_event(self.hs, room_id, OTHER_USER, "join")
        )

        initial_state_map = self.get_success(
            main_store.get_partial_current_state_ids(room_id)
        )
        create_event = self.get_success(
            main_store.get_event(initial_state_map[("m.room.create", "")])
        )
        bert_member_event = self.get_success(
            main_store.get_event(initial_state_map[("m.room.member", bert_user_id)])
        )
        power_levels_event = self.get_success(
            main_store.get_event(initial_state_map[("m.room.power_levels", "")])
        )

        # We now need a rejected state event that will fail
        # `check_state_independent_auth_rules` but pass
        # `check_state_dependent_auth_rules`.

        # First, we create a power levels event that we pretend the remote server has
        # accepted, but the local homeserver will reject.
        next_depth = 100
        next_timestamp = other_member_event.origin_server_ts + 100
        rejected_power_levels_event = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "m.room.power_levels",
                    "state_key": "",
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [other_member_event.event_id],
                    "auth_events": [
                        initial_state_map[("m.room.power_levels", "")],
                        # The event will be rejected because of the duplicated auth
                        # event.
                        other_member_event.event_id,
                        other_member_event.event_id,
                    ],
                    "origin_server_ts": next_timestamp,
                    "depth": next_depth,
                    "content": power_levels_event.content,
                }
            ),
            room_version,
        )
        next_depth += 1
        next_timestamp += 100

        with LoggingContext(
            name="send_rejected_power_levels_event",
            server_name=self.hs.hostname,
        ):
            self.get_success(
                self.hs.get_federation_event_handler()._process_pulled_event(
                    self.OTHER_SERVER_NAME,
                    rejected_power_levels_event,
                    backfilled=False,
                )
            )
            self.assertEqual(
                self.get_success(
                    main_store.get_rejection_reason(
                        rejected_power_levels_event.event_id
                    )
                ),
                "auth_error",
            )

        # Then we create a kick event for a local user that cites the rejected power
        # levels event in its auth events. The kick event will be rejected solely
        # because of the rejected auth event and would otherwise be accepted.
        rejected_kick_event = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "m.room.member",
                    "state_key": bert_user_id,
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [rejected_power_levels_event.event_id],
                    "auth_events": [
                        rejected_power_levels_event.event_id,
                        initial_state_map[("m.room.member", bert_user_id)],
                        initial_state_map[("m.room.member", OTHER_USER)],
                    ],
                    "origin_server_ts": next_timestamp,
                    "depth": next_depth,
                    "content": {"membership": "leave"},
                }
            ),
            room_version,
        )
        next_depth += 1
        next_timestamp += 100

        # The kick event must fail the state-independent auth rules, but pass the
        # state-dependent auth rules, so that it has a chance of making it through state
        # resolution.
        self.get_failure(
            check_state_independent_auth_rules(main_store, rejected_kick_event),
            AuthError,
        )
        check_state_dependent_auth_rules(
            rejected_kick_event,
            [create_event, power_levels_event, other_member_event, bert_member_event],
        )

        # The kick event must also win over the original member event during state
        # resolution.
        self.assertEqual(
            self.get_success(
                _mainline_sort(
                    self.clock,
                    room_id,
                    event_ids=[
                        bert_member_event.event_id,
                        rejected_kick_event.event_id,
                    ],
                    resolved_power_event_id=power_levels_event.event_id,
                    event_map={
                        bert_member_event.event_id: bert_member_event,
                        rejected_kick_event.event_id: rejected_kick_event,
                    },
                    state_res_store=StateResolutionStore(
                        main_store, state_deletion_store
                    ),
                )
            ),
            [bert_member_event.event_id, rejected_kick_event.event_id],
            "The rejected kick event will not be applied after bert's join event "
            "during state resolution. The test setup is incorrect.",
        )

        with LoggingContext(
            name="send_rejected_kick_event",
            server_name=self.hs.hostname,
        ):
            self.get_success(
                self.hs.get_federation_event_handler()._process_pulled_event(
                    self.OTHER_SERVER_NAME, rejected_kick_event, backfilled=False
                )
            )
            self.assertEqual(
                self.get_success(
                    main_store.get_rejection_reason(rejected_kick_event.event_id)
                ),
                "auth_error",
            )

        # We need another power levels event which will win over the rejected one during
        # state resolution, otherwise we hit other issues where we end up with rejected
        # a power levels event during state resolution.
        self.reactor.advance(100)  # ensure the `origin_server_ts` is larger
        new_power_levels_event = self.get_success(
            main_store.get_event(
                self.helper.send_state(
                    room_id,
                    "m.room.power_levels",
                    {"users": {ernie_user_id: 100, OTHER_USER: 100, bert_user_id: 1}},
                    tok=ernie_tok,
                )["event_id"]
            )
        )
        self.assertEqual(
            self.get_success(
                _reverse_topological_power_sort(
                    self.clock,
                    room_id,
                    event_ids=[
                        new_power_levels_event.event_id,
                        rejected_power_levels_event.event_id,
                    ],
                    event_map={},
                    state_res_store=StateResolutionStore(
                        main_store, state_deletion_store
                    ),
                    full_conflicted_set=set(),
                )
            ),
            [rejected_power_levels_event.event_id, new_power_levels_event.event_id],
            "The power levels events will not have the desired ordering during state "
            "resolution. The test setup is incorrect.",
        )

        # Create a missing event, so that the local homeserver has to do a `/state` or
        # `/state_ids` request to pull state from the remote homeserver.
        missing_event = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "m.room.message",
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [rejected_kick_event.event_id],
                    "auth_events": [
                        initial_state_map[("m.room.power_levels", "")],
                        initial_state_map[("m.room.member", OTHER_USER)],
                    ],
                    "origin_server_ts": next_timestamp,
                    "depth": next_depth,
                    "content": {"msgtype": "m.text", "body": "foo"},
                }
            ),
            room_version,
        )
        next_depth += 1
        next_timestamp += 100

        # The pulled event has two prev events, one of which is missing. We will make a
        # `/state` or `/state_ids` request to the remote homeserver to ask it for the
        # state before the missing prev event.
        pulled_event = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "m.room.message",
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [
                        new_power_levels_event.event_id,
                        missing_event.event_id,
                    ],
                    "auth_events": [
                        new_power_levels_event.event_id,
                        initial_state_map[("m.room.member", OTHER_USER)],
                    ],
                    "origin_server_ts": next_timestamp,
                    "depth": next_depth,
                    "content": {"msgtype": "m.text", "body": "bar"},
                }
            ),
            room_version,
        )
        next_depth += 1
        next_timestamp += 100

        # Prepare the response for the `/state` or `/state_ids` request.
        # The remote server believes bert has been kicked, while the local server does
        # not.
        state_before_missing_event = self.get_success(
            main_store.get_events_as_list(initial_state_map.values())
        )
        state_before_missing_event = [
            event
            for event in state_before_missing_event
            if event.event_id != bert_member_event.event_id
        ]
        state_before_missing_event.append(rejected_kick_event)

        # We have to bump the clock a bit, to keep the retry logic in
        # `FederationClient.get_pdu` happy
        self.reactor.advance(60000)
        with LoggingContext(
            name="send_pulled_event",
            server_name=self.hs.hostname,
        ):

            async def get_event(
                destination: str, event_id: str, timeout: int | None = None
            ) -> JsonDict:
                self.assertEqual(destination, self.OTHER_SERVER_NAME)
                self.assertEqual(event_id, missing_event.event_id)
                return {"pdus": [missing_event.get_pdu_json()]}

            async def get_room_state_ids(
                destination: str,
                room_id: str,
                event_id: str,
            ) -> JsonDict:
                self.assertEqual(destination, self.OTHER_SERVER_NAME)
                self.assertEqual(event_id, missing_event.event_id)
                return {
                    "pdu_ids": [event.event_id for event in state_before_missing_event],
                    "auth_chain_ids": [],
                }

            async def get_room_state(
                room_version: RoomVersion,
                destination: str,
                room_id: str,
                event_id: str,
            ) -> StateRequestResponse:
                self.assertEqual(destination, self.OTHER_SERVER_NAME)
                self.assertEqual(event_id, missing_event.event_id)
                return StateRequestResponse(
                    state=state_before_missing_event,
                    auth_events=[],
                )

            self.mock_federation_transport_client.get_event.side_effect = get_event
            self.mock_federation_transport_client.get_room_state_ids.side_effect = (
                get_room_state_ids
            )
            self.mock_federation_transport_client.get_room_state.side_effect = (
                get_room_state
            )

            self.get_success(
                self.hs.get_federation_event_handler()._process_pulled_event(
                    self.OTHER_SERVER_NAME, pulled_event, backfilled=False
                )
            )
            self.assertIsNone(
                self.get_success(
                    main_store.get_rejection_reason(pulled_event.event_id)
                ),
                "Pulled event was unexpectedly rejected, likely due to a problem with "
                "the test setup.",
            )
            self.assertEqual(
                {pulled_event.event_id},
                self.get_success(
                    main_store.have_events_in_timeline([pulled_event.event_id])
                ),
                "Pulled event was not persisted, likely due to a problem with the test "
                "setup.",
            )

            # We must not accept rejected events into the room state, so we expect bert
            # to not be kicked, even if the remote server believes so.
            new_state_map = self.get_success(
                main_store.get_partial_current_state_ids(room_id)
            )
            self.assertEqual(
                new_state_map[("m.room.member", bert_user_id)],
                bert_member_event.event_id,
                "Rejected kick event unexpectedly became part of room state.",
            )


class BackfillStateFallbackTests(unittest.FederatingHomeserverTestCase):
    """What we do with backfilled events whose state the sender does not have."""

    servlets = [
        admin.register_servlets,
        login.register_servlets,
        room.register_servlets,
    ]

    NOTARY = "notary.example.com"
    THIRD = "third.example.com"

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        self.transport = mock.Mock(
            spec=["get_room_state_ids", "get_room_state", "get_event", "get_event_auth"]
        )
        self.transport.get_room_state_ids = mock.AsyncMock(
            side_effect=self._get_room_state_ids
        )
        self.transport.get_room_state = mock.AsyncMock(
            return_value=StateRequestResponse(auth_events=[], state=[])
        )
        for method in ("get_event", "get_event_auth"):
            setattr(
                self.transport,
                method,
                mock.AsyncMock(
                    side_effect=HttpResponseException(404, "Not Found", b"{}")
                ),
            )
        return self.setup_test_homeserver(federation_transport_client=self.transport)

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        super().prepare(reactor, clock, hs)
        self.store = hs.get_datastores().main
        self.handler = hs.get_federation_event_handler()

        # server -> its answer to `/state_ids`. Anyone not listed answers 404.
        self.answers: dict[str, list[str] | Exception] = {}
        self.asked: list[str] = []
        self.asked_at: list[tuple[str, str]] = []
        # Events we made -> the sender's answer for the state before them, if it has
        # lost their parents. It is not listed in `asked`.
        self.state_before: dict[str, list[str] | None] = {}

        user_id = self.register_user("kermit", "test")
        self.tok = self.login("kermit", "test")
        self.room_id = self.helper.create_room_as(user_id, tok=self.tok)
        self.sender = f"@user:{self.OTHER_SERVER_NAME}"
        self._join(self.sender)
        self._join(f"@user:{self.THIRD}")
        self.state = self.get_success(
            self.store.get_partial_current_state_ids(self.room_id)
        )

    def default_config(self) -> JsonDict:
        config = super().default_config()
        config["trusted_key_servers"] = [{"server_name": self.NOTARY}]
        return config

    async def _get_room_state_ids(
        self, destination: str, room_id: str, event_id: str, timeout: int | None = None
    ) -> JsonDict:
        self.asked_at.append((destination, event_id))
        if destination == self.OTHER_SERVER_NAME and event_id in self.state_before:
            state = self.state_before[event_id]
            if state is None:
                raise HttpResponseException(404, "Not Found", b"{}")
            return {"pdu_ids": state, "auth_chain_ids": []}
        self.asked.append(destination)
        if destination != self.OTHER_SERVER_NAME:
            self.assertIsNotNone(timeout)
        answer = self.answers.get(
            destination, HttpResponseException(404, "Not Found", b"{}")
        )
        if isinstance(answer, Exception):
            raise answer
        return {"pdu_ids": answer, "auth_chain_ids": []}

    def _join(self, user_id: str) -> None:
        self.get_success(
            event_injection.inject_member_event(self.hs, self.room_id, user_id, "join")
        )

    def _event(
        self,
        prevs: list[str],
        depth: int = 5,
        auth_events: list[str] | None = None,
        **fields: object,
    ) -> EventBase:
        if auth_events is None:
            # The create event is implicit in the default room version.
            auth_events = [
                self.state[("m.room.power_levels", "")],
                self.state[("m.room.member", self.sender)],
            ]
        event = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "m.room.message",
                    "room_id": self.room_id,
                    "sender": self.sender,
                    "prev_events": prevs,
                    "auth_events": auth_events,
                    "origin_server_ts": 1,
                    "depth": depth,
                    "content": {"body": "old", "msgtype": "m.text"},
                    **fields,
                }
            ),
            self.get_success(self.store.get_room_version(self.room_id)),
        )
        self.state_before[event.event_id] = None
        return event

    def _pull(self, *events: EventBase, backfilled: bool = True) -> None:
        with LoggingContext(name="test", server_name=self.hs.hostname):
            self.get_success(
                self.handler._process_pulled_events(
                    self.OTHER_SERVER_NAME, events, backfilled=backfilled
                )
            )
        # Events which failed before are retried in the background.
        self.pump(0.1)

    def _stored(self, event: EventBase) -> EventBase | None:
        return self.get_success(
            self.store.get_event(event.event_id, allow_none=True, allow_rejected=True)
        )

    def _in_timeline(self, event: EventBase) -> bool:
        return bool(
            self.get_success(self.store.have_events_in_timeline([event.event_id]))
        )

    def _failed_attempts(self, event: EventBase) -> int:
        return (
            self.get_success(
                self.store.db_pool.simple_select_one_onecol(
                    table="event_failed_pull_attempts",
                    keyvalues={"event_id": event.event_id},
                    retcol="num_attempts",
                    allow_none=True,
                )
            )
            or 0
        )

    def _backfill_points(self) -> list[str]:
        points = self.get_success(
            self.store.get_backfill_points_in_room(self.room_id, 1000, 100)
        )
        return [event_id for event_id, _ in points]

    def _state_ids(self) -> list[str]:
        return list(self.state.values())

    def test_notary_has_the_state(self) -> None:
        self._join(f"@user:{self.NOTARY}")
        self.answers[self.NOTARY] = self._state_ids()
        event = self._event(["$gap"])
        self._pull(event)

        self.assertEqual(self.asked, [self.OTHER_SERVER_NAME, self.NOTARY])
        self.assertTrue(self._in_timeline(event))
        # The notary's answer is used, not the current state (in which it is joined).
        state = self.get_success(
            self.hs.get_storage_controllers().state.get_state_ids_for_event(
                event.event_id
            )
        )
        self.assertEqual(state, dict(self.state))

    def test_empty_answer_from_sender_is_not_an_answer(self) -> None:
        self.answers[self.OTHER_SERVER_NAME] = []
        self.answers[self.THIRD] = self._state_ids()
        event = self._event(["$gap"])
        self._pull(event)
        self.assertTrue(self._in_timeline(event))

    @parameterized.expand([("single", 1), ("batch", 3)])
    def test_incomplete_answer_from_sender_is_replaced(
        self, _name: str, count: int
    ) -> None:
        self.answers[self.OTHER_SERVER_NAME] = [*self._state_ids(), "$withheld_ban"]
        self.answers[self.THIRD] = self._state_ids()
        events = [self._event(["$gap"])]
        for i in range(1, count):
            events.append(self._event([events[-1].event_id], depth=5 + i))
        self._pull(*events)
        self.assertEqual(self.asked, [self.OTHER_SERVER_NAME, self.THIRD])
        for event in events:
            self.assertTrue(self._in_timeline(event))

    @parameterized.expand([("parent", False), ("event", True)])
    def test_incomplete_answer_is_never_used(
        self, _name: str, before_event: bool
    ) -> None:
        """What is missing from it could be a ban of the sender."""
        event = self._event(["$gap"])
        incomplete = [*self._state_ids(), "$unverifiable"]
        if before_event:
            self.state_before[event.event_id] = incomplete
        else:
            self.answers[self.OTHER_SERVER_NAME] = incomplete
        child = self._event([event.event_id], depth=6)
        self._pull(event, child)
        self.assertIn(self.THIRD, self.asked)
        for e in (event, child):
            self.assertFalse(self._in_timeline(e))
        stored = self._stored(event)
        assert stored is not None
        self.assertTrue(stored.internal_metadata.is_outlier())
        self.assertIsNone(stored.rejected_reason)

    @parameterized.expand(
        [
            # What is wrong with it, its type, and whether we may leave it out.
            ("harmless", "wrong", "org.example.test", True),
            ("harmless_in_whole_state", "wrong", "org.example.test", True, True),
            ("ban_in_whole_state", "wrong", "m.room.member", False, True),
            ("ban", "wrong", "m.room.member", False),
            ("power_levels", "wrong", "m.room.power_levels", False),
            ("visibility", "wrong", "m.room.history_visibility", False),
            ("key_we_do_not_have", "unknown key", "org.example.test", False),
            ("unsigned", "unsigned", "org.example.test", False),
            ("another_room", "another room", "org.example.test", False),
        ]
    )
    def test_state_event_with_bad_signature(
        self,
        _name: str,
        problem: str,
        event_type: str,
        usable: bool,
        in_whole_state: bool = False,
    ) -> None:
        """It must not hide all of the history, unless it could matter to who may do
        or see what, or we can't tell that it is bad.
        """
        room_version = self.get_success(self.store.get_room_version(self.room_id))
        event_dict = self.add_hashes_and_signatures_from_other_server(
            {
                "type": event_type,
                "state_key": "@someone:else" if event_type == "m.room.member" else "",
                "room_id": self.room_id if problem != "another room" else "!other:test",
                "sender": self.sender,
                "prev_events": ["$x"],
                "auth_events": [],
                "origin_server_ts": 1,
                "depth": 3,
                "content": {"membership": "ban"},
            },
            room_version,
        )
        signatures = event_dict["signatures"]
        (key_id,) = signatures[self.OTHER_SERVER_NAME]
        bad = {key_id: "A" * 86}
        if problem == "unknown key":
            bad = {"ed25519:lost": "A" * 86}
        elif problem == "unsigned":
            bad = {}
        event_dict["signatures"] = {self.OTHER_SERVER_NAME: bad}
        bad_event = make_test_event(event_dict, room_version)

        async def get_event(
            destination: str, event_id: str, timeout: int | None = None
        ) -> JsonDict:
            if event_id != bad_event.event_id:
                raise HttpResponseException(404, "Not Found", b"{}")
            return {"pdus": [bad_event.get_pdu_json()]}

        self.transport.get_event.side_effect = get_event
        if in_whole_state:
            self.transport.get_room_state.return_value = StateRequestResponse(
                auth_events=[], state=[bad_event]
            )
        else:
            self.transport.get_room_state.side_effect = HttpResponseException(
                404, "Not Found", b"{}"
            )
        self.answers[self.OTHER_SERVER_NAME] = [
            *self._state_ids(),
            bad_event.event_id,
        ]
        # Nobody can give us another key.
        keyring = self.hs.get_keyring()
        keyring._key_fetchers = [
            f for f in keyring._key_fetchers if isinstance(f, StoreKeyFetcher)
        ]
        # The clock starts at 0, which looks like we have only just asked.
        self.reactor.advance(PDU_RETRY_TIME_MS / 1000)
        event = self._event(["$gap"])
        child = self._event([event.event_id], depth=6)
        self._pull(event, child)
        for e in (event, child):
            self.assertEqual(self._in_timeline(e), usable)
        if usable:
            state = self.get_success(
                self.hs.get_storage_controllers().state.get_state_ids_for_event(
                    event.event_id
                )
            )
            self.assertEqual(state, dict(self.state))
        fetches = [
            call
            for call in self.transport.get_event.call_args_list
            if bad_event.event_id in (*call.args, *call.kwargs.values())
            and self.OTHER_SERVER_NAME in (*call.args, *call.kwargs.values())
        ]
        if not in_whole_state:
            self.assertEqual(len(fetches), 1)

    def test_known_parent_is_not_enough(self) -> None:
        """The missing one could have changed the state."""
        known = self.helper.send(self.room_id, "hello", tok=self.tok)["event_id"]
        event = self._event([known, "$gap"])
        self._pull(event)
        self.assertEqual(self.asked, [self.OTHER_SERVER_NAME, self.THIRD])
        self.assertFalse(self._in_timeline(event))

    @parameterized.expand([("message", False), ("state", True)])
    def test_pulled_event_with_an_unfetchable_parent(
        self, _name: str, is_state: bool
    ) -> None:
        """A message may follow a gap, but state may not be built on one."""
        self._allow_sender_to_change_state()
        known = self.helper.send(self.room_id, "hello", tok=self.tok)["event_id"]
        change: dict[str, Any] = (
            {"type": "m.room.topic", "state_key": "", "content": {"topic": "x"}}
            if is_state
            else {}
        )
        event = self._event([known, "$gap"], depth=100, **change)
        current = self.get_success(
            self.store.get_partial_current_state_ids(self.room_id)
        )
        # The second time, we remember that there is no state there.
        for _ in range(2):
            self._pull(event, backfilled=False)
            self.assertEqual(self._in_timeline(event), not is_state)
            self.reactor.advance(24 * 60 * 60 if is_state else 0)
        self.assertEqual(
            self.get_success(self.store.get_partial_current_state_ids(self.room_id)),
            current,
        )

    def test_full_state_is_not_guessed_after_a_partial_join(self) -> None:
        known = self.helper.send(self.room_id, "hello", tok=self.tok)["event_id"]
        event = self._event([known, "$gap"])
        for _ in range(2):
            with LoggingContext(name="test", server_name=self.hs.hostname):
                self.get_failure(
                    self.handler._compute_event_context_with_maybe_missing_prevs(
                        self.OTHER_SERVER_NAME, event
                    ),
                    FederationError,
                )

    def test_one_of_two_missing_parents_is_not_enough(self) -> None:
        self.state_before["$found"] = self._state_ids()
        event = self._event(["$found", "$gap"])
        self._pull(event)
        self.assertFalse(self._in_timeline(event))

    def test_incomplete_answer_from_sender_loses_to_a_later_complete_one(self) -> None:
        self._join(f"@user:{self.NOTARY}")
        # Without the member event, so that we can tell which answer was used.
        member = self.state[("m.room.member", self.sender)]
        self.answers[self.OTHER_SERVER_NAME] = [
            *(e for e in self._state_ids() if e != member),
            "$unverifiable",
        ]
        self.answers[self.NOTARY] = HttpResponseException(500, "Oops", b"{}")
        self.answers[self.THIRD] = self._state_ids()
        event = self._event(["$gap"])
        self._pull(event)
        self.assertEqual(self.asked, [self.OTHER_SERVER_NAME, self.NOTARY, self.THIRD])
        self.assertTrue(self._in_timeline(event))
        state = self.get_success(
            self.hs.get_storage_controllers().state.get_state_ids_for_event(
                event.event_id
            )
        )
        self.assertEqual(state, dict(self.state))

    def test_incomplete_answer_is_not_used_if_the_search_was_cut_short(self) -> None:
        """Someone we did not get to ask may have the complete state."""
        self._join(f"@user:{self.NOTARY}")
        self.answers[self.OTHER_SERVER_NAME] = [*self._state_ids(), "$unverifiable"]
        self.answers[self.THIRD] = self._state_ids()

        async def slow_notary(destination: str, *args: Any, **kwargs: Any) -> JsonDict:
            if destination == self.NOTARY:
                self.reactor.advance(STATE_FALLBACK_MAX_DURATION_MS / 1000)
            return await self._get_room_state_ids(destination, *args, **kwargs)

        self.transport.get_room_state_ids.side_effect = slow_notary
        event = self._event(["$gap"])
        self._pull(event)
        self.assertEqual(self.asked, [self.OTHER_SERVER_NAME, self.NOTARY])
        self.assertFalse(self._in_timeline(event))
        stored = self._stored(event)
        assert stored is not None
        self.assertTrue(stored.internal_metadata.is_outlier())
        self.assertEqual(self._failed_attempts(event), 1)

    def test_complete_state_before_event_beats_an_incomplete_parent(self) -> None:
        # Without the member event, so that we can tell which answer was used.
        member = self.state[("m.room.member", self.sender)]
        partial = [*(e for e in self._state_ids() if e != member), "$unverifiable"]
        event = self._event(["$gap"])

        async def answer(
            destination: str, room_id: str, event_id: str, timeout: int | None = None
        ) -> JsonDict:
            self.asked_at.append((destination, event_id))
            state = self._state_ids() if event_id == event.event_id else partial
            return {"pdu_ids": state, "auth_chain_ids": []}

        self.transport.get_room_state_ids.side_effect = answer
        self._pull(event)
        # There is no need to ask anyone else.
        self.assertEqual(
            self.asked_at,
            [
                (self.OTHER_SERVER_NAME, "$gap"),
                (self.OTHER_SERVER_NAME, event.event_id),
            ],
        )
        self.assertTrue(self._in_timeline(event))
        state = self.get_success(
            self.hs.get_storage_controllers().state.get_state_ids_for_event(
                event.event_id
            )
        )
        self.assertEqual(state, dict(self.state))

    def test_incomplete_answer_without_create_event_is_never_used(self) -> None:
        create = self.state[("m.room.create", "")]
        self.answers[self.OTHER_SERVER_NAME] = [
            *(e for e in self._state_ids() if e != create),
            "$unverifiable",
        ]
        event = self._event(["$gap"])
        self._pull(event)
        self.assertFalse(self._in_timeline(event))
        stored = self._stored(event)
        assert stored is not None
        self.assertTrue(stored.internal_metadata.is_outlier())
        self.assertEqual(self._failed_attempts(event), 1)

    @override_config({"experimental_features": {"msc4293_enabled": True}})
    def test_membership_which_could_redact_is_not_kept(self) -> None:
        event = self._event(
            ["$gap"],
            type="m.room.member",
            state_key=self.sender,
            content={"membership": "join"},
        )
        self._pull(event)
        self.assertIsNone(self._stored(event))
        self.assertEqual(self._failed_attempts(event), 1)

    def test_every_request_to_a_fallback_server_has_a_timeout(self) -> None:
        self.answers[self.THIRD] = [f"$unknown{i}" for i in range(20)]
        self.transport.get_room_state.side_effect = HttpResponseException(
            500, "Oops", b"{}"
        )
        self._pull(self._event(["$gap"]))
        self.transport.get_room_state.assert_awaited_once()
        kwargs = self.transport.get_room_state.await_args.kwargs
        self.assertEqual(kwargs["timeout"], STATE_FALLBACK_TIMEOUT_MS)
        # We do not then ask for each of the events in turn.
        self.transport.get_event.assert_not_awaited()

    def test_fetching_single_events_from_a_fallback_server_has_a_timeout(self) -> None:
        # Keep the retry logic in `FederationClient.get_pdu` happy.
        self.reactor.advance(60)
        # Few enough are missing that we do not ask for the whole state.
        state = self._state_ids()
        self.answers[self.THIRD] = [*state, *state, "$unknown"]
        with mock.patch.object(
            self.store,
            "have_seen_events",
            new=mock.AsyncMock(side_effect=lambda _r, ids: set(ids) - {"$unknown"}),
        ):
            self._pull(self._event(["$gap"]))
        self.transport.get_room_state.assert_not_awaited()
        self.transport.get_event.assert_awaited_once()
        self.assertEqual(
            self.transport.get_event.await_args.kwargs["timeout"],
            STATE_FALLBACK_TIMEOUT_MS,
        )

    def test_search_for_state_has_a_deadline(self) -> None:
        self._join(f"@user:{self.NOTARY}")

        async def slow(destination: str, *args: object, **kwargs: object) -> JsonDict:
            self.asked.append(destination)
            if destination == self.NOTARY:
                self.reactor.advance(STATE_FALLBACK_MAX_DURATION_MS / 1000)
            raise HttpResponseException(500, "Oops", b"{}")

        self.transport.get_room_state_ids.side_effect = slow
        self._pull(self._event(["$gap"]))
        # The sender is asked about the parent, then the event.
        self.assertEqual(self.asked, [self.OTHER_SERVER_NAME] * 2 + [self.NOTARY])

    def test_deadline_during_failed_request_does_not_mark_gap_exhausted(self) -> None:
        async def deadline_failure(*args: object, **kwargs: object) -> Any:
            self.reactor.advance(STATE_FALLBACK_MAX_DURATION_MS / 1000)
            raise RequestSendFailed(OSError("timeout"), can_retry=True)

        event = self._event(["$gap"])
        with (
            mock.patch.object(
                self.handler,
                "_get_state_fallback_servers",
                new=mock.AsyncMock(return_value=[self.THIRD]),
            ),
            mock.patch.object(
                self.handler,
                "_get_state_ids_after_missing_prev_event",
                new=deadline_failure,
            ),
        ):
            self.assertEqual(
                self.get_success(
                    self.handler._get_state_from_other_servers("dest", event, ["$gap"])
                ),
                {},
            )
        self.assertNotIn((self.room_id, "$gap"), self.handler._failed_state_fallbacks)
        self.assertNotIn(self.room_id, self.handler._failed_state_fallbacks_in_room)

    def test_deadline_applies_to_fetching_single_events(self) -> None:
        # Keep the retry logic in `FederationClient.get_pdu` happy.
        self.reactor.advance(60)
        missing = {f"$unknown{i}" for i in range(12)}
        state = self._state_ids()
        # Few enough are missing that we do not ask for the whole state.
        self.answers[self.THIRD] = [*state * 30, *sorted(missing)]
        timeouts: list[int] = []

        async def slow_event(
            destination: str, event_id: str, timeout: int | None = None
        ) -> JsonDict:
            assert timeout is not None
            timeouts.append(timeout)
            with PreserveLoggingContext():
                self.reactor.advance(8)
            raise HttpResponseException(404, "Not Found", b"{}")

        self.transport.get_event.side_effect = slow_event
        event = self._event(["$gap"])
        with mock.patch.object(
            self.store,
            "have_seen_events",
            new=mock.AsyncMock(side_effect=lambda _r, ids: set(ids) - missing),
        ):
            self._pull(event)

        # 30 seconds in all, and at most 10 for each.
        self.assertEqual(timeouts, [10_000, 10_000, 10_000, 6_000])
        # We gave up on the last of those, and never asked for the rest, so they
        # must not be remembered as unfetchable.
        unfetchable = [
            e
            for e in missing
            if (self.THIRD, self.room_id, e) in self.handler._unfetchable_events
        ]
        self.assertEqual(len(unfetchable), 3)
        # Nor do we know that nobody has the state.
        self.assertNotIn((self.room_id, "$gap"), self.handler._failed_state_fallbacks)

    @parameterized.expand([("complete", False), ("incomplete", True)])
    def test_sender_lost_the_parent_but_has_state_before_the_event(
        self, _name: str, unverifiable: bool
    ) -> None:
        first = self._event(["$gap"])
        second = self._event([first.event_id], depth=6)
        self.state_before[first.event_id] = self._state_ids() + (
            ["$unverifiable"] if unverifiable else []
        )
        self._pull(first, second)
        # We only need to ask anyone else if the answer is incomplete.
        self.assertEqual(self.asked.count(self.THIRD), int(unverifiable))
        if unverifiable:
            for event in (first, second):
                self.assertFalse(self._in_timeline(event))
            return
        for event in (first, second):
            self.assertTrue(self._in_timeline(event))
            state = self.get_success(
                self.hs.get_storage_controllers().state.get_state_ids_for_event(
                    event.event_id
                )
            )
            self.assertEqual(state, dict(self.state))
        # We already have the event, so do not fetch it.
        self.assertNotIn(
            first.event_id,
            [c.args[1] for c in self.transport.get_event.await_args_list],
        )

    def test_state_before_a_state_event_does_not_include_it(self) -> None:
        old = self.state[("m.room.member", self.sender)]
        without = [e for e in self._state_ids() if e != old]
        self.handler._state_ids_responses[
            (self.OTHER_SERVER_NAME, self.room_id, old)
        ] = (tuple(without), ())
        for before in (True, False):
            state = self.get_success(
                self.handler._get_state_ids_after_missing_prev_event(
                    self.OTHER_SERVER_NAME, self.room_id, old, before_event=before
                )
            )
            self.assertEqual(("m.room.member", self.sender) in state, not before)

    def test_event_which_could_still_be_new_is_not_kept(self) -> None:
        """If kept, it would never come down `/sync` when it became a normal event."""
        event = self._event(["$gap"], depth=1000)
        self._pull(event)
        self.assertIsNone(self._stored(event))
        self.assertEqual(self._failed_attempts(event), 1)

    def test_long_run_without_state_does_not_ask_everyone_every_time(self) -> None:
        events = [self._event(["$gap"])]
        for i in range(1, 20):
            events.append(self._event([events[-1].event_id], depth=5 + i))
        self._pull(*events)
        self.assertFalse(any(self._in_timeline(e) for e in events))
        self.assertEqual(
            self.asked.count(self.THIRD), STATE_FALLBACK_MAX_FAILURES_PER_ROOM
        )

        # We do ask again later.
        self.reactor.advance(5 * 60)
        self.answers[self.THIRD] = self._state_ids()
        event = self._event(["$other_gap"])
        self._pull(event)
        self.assertTrue(self._in_timeline(event))

    def test_incomplete_answer_is_replaced_even_with_a_known_parent(self) -> None:
        known = self.helper.send(self.room_id, "hello", tok=self.tok)["event_id"]
        self.answers[self.OTHER_SERVER_NAME] = [*self._state_ids(), "$withheld_ban"]
        self.answers[self.THIRD] = self._state_ids()
        event = self._event([known, "$gap"])
        self._pull(event)
        self.assertEqual(self.asked, [self.OTHER_SERVER_NAME, self.THIRD])
        self.assertTrue(self._in_timeline(event))

    def test_notary_outside_the_room_is_not_asked(self) -> None:
        self.answers[self.NOTARY] = self._state_ids()
        event = self._event(["$gap"])
        self._pull(event)
        self.assertEqual(self.asked, [self.OTHER_SERVER_NAME, self.THIRD])
        self.assertFalse(self._in_timeline(event))

    @parameterized.expand(
        [
            ("empty", lambda state: []),
            ("withheld", lambda state: [*state, "$withheld_ban"]),
            ("no_create", lambda state: state[1:]),
            ("down", lambda state: RequestSendFailed(OSError(), can_retry=False)),
        ]
    )
    def test_unusable_answer_moves_on_to_the_next_server(
        self, _name: str, answer: Callable[[list[str]], list[str] | Exception]
    ) -> None:
        self._join(f"@user:{self.NOTARY}")
        state = [self.state[("m.room.create", "")]] + [
            e for k, e in self.state.items() if k != ("m.room.create", "")
        ]
        self.answers[self.NOTARY] = answer(state)
        self.answers[self.THIRD] = state
        event = self._event(["$gap"])
        self._pull(event)
        self.assertEqual(self.asked, [self.OTHER_SERVER_NAME, self.NOTARY, self.THIRD])
        self.assertTrue(self._in_timeline(event))

    def test_only_for_backfill(self) -> None:
        self.answers[self.THIRD] = self._state_ids()
        event = self._event(["$gap"])
        self._pull(event, backfilled=False)
        self.assertEqual(self.asked, [self.OTHER_SERVER_NAME])
        self.assertIsNone(self._stored(event))

    def test_event_without_state_is_kept_and_recovers(self) -> None:
        """If nobody has the state then the event is stored but is still a gap."""
        event = self._event(["$gap"], depth=4)
        child = self._event([event.event_id], depth=5)
        self.state_before[event.event_id] = self._state_ids()
        self._pull(child)
        self.assertTrue(self._in_timeline(child))
        self.assertEqual(self._backfill_points(), [event.event_id])

        # Forget that the sender told us the state at this event.
        self.reactor.advance(5 * 60)
        self.state_before[event.event_id] = None
        self._pull(event)
        stored = self._stored(event)
        assert stored is not None
        self.assertTrue(stored.internal_metadata.is_outlier())
        self.assertIsNone(stored.rejected_reason)
        self.assertFalse(self._in_timeline(event))
        messages = self.make_request(
            "GET",
            f"/rooms/{self.room_id}/messages?dir=b&limit=100",
            access_token=self.tok,
        ).json_body["chunk"]
        self.assertNotIn(event.event_id, [e["event_id"] for e in messages])

        # It is still a gap, which we back off from and then offer again.
        self.assertEqual(self._failed_attempts(event), 1)
        self.assertEqual(self._backfill_points(), [])
        self.reactor.advance(3 * 60 * 60)
        self.assertEqual(self._backfill_points(), [event.event_id])

        # The caller's copy must still be usable, so pass the same one again.
        self.answers[self.THIRD] = self._state_ids()
        self._pull(event)
        self.assertTrue(self._in_timeline(event))
        self.assertEqual(self._failed_attempts(event), 0)
        self.assertNotIn(event.event_id, self._backfill_points())
        self.assertIn("$gap", self._backfill_points())

    def test_servers_are_not_asked_again_immediately(self) -> None:
        self.answers[self.THIRD] = HttpResponseException(500, "Oops", b"{}")
        self._pull(self._event(["$gap"]))
        self.assertEqual(self.asked.count(self.THIRD), 1)
        self._pull(self._event(["$gap"], depth=6))
        self.assertEqual(self.asked.count(self.THIRD), 1)

    def test_event_which_fails_auth_is_not_kept(self) -> None:
        power_levels = self.state[("m.room.power_levels", "")]
        for auth_events in ([power_levels], [power_levels, "$unknown"]):
            event = self._event(["$gap"], auth_events=auth_events)
            self._pull(event)
            self.assertIsNone(self._stored(event))
            self.assertEqual(self._failed_attempts(event), 1)

    def test_event_acting_on_another_is_not_kept(self) -> None:
        """A redaction or edit takes effect even if it is stored as an outlier."""
        target = self.helper.send(self.room_id, "hello", tok=self.tok)["event_id"]
        redaction = self._event(
            ["$gap"], type="m.room.redaction", content={"redacts": target}
        )
        edit = self._event(
            ["$gap"],
            content={
                "body": "*",
                "msgtype": "m.text",
                "m.relates_to": {"rel_type": "m.replace", "event_id": target},
            },
        )
        for event in (redaction, edit):
            self._pull(event)
            self.assertIsNone(self._stored(event))
            self.assertEqual(self._failed_attempts(event), 1)

    @parameterized.expand([(RoomVersions.V10, False), (RoomVersions.V12, True)])
    def test_server_order(self, version: RoomVersion, has_co_creators: bool) -> None:
        create = mock.Mock(
            sender="@a:creator",
            room_version=version,
            content={"additional_creators": ["@b:cocreator", "@c:gone"]},
        )
        event = mock.Mock(room_id=self.room_id, sender="@d:sender")
        # Longest in the room first.
        hosts = ("old", "test", "dest", "sender", "cocreator", "creator", self.NOTARY)
        with (
            mock.patch.object(
                self.store,
                "get_create_event_for_room",
                new=mock.AsyncMock(return_value=create),
            ),
            mock.patch.object(
                self.store,
                "get_current_hosts_in_room_ordered",
                new=mock.AsyncMock(return_value=hosts),
            ),
        ):
            servers = self.get_success(
                self.handler._get_state_fallback_servers("dest", event)
            )
        expected = [self.NOTARY, "creator"]
        expected += ["cocreator", "sender"] if has_co_creators else ["sender", "old"]
        self.assertEqual(servers, expected)

    # The following compare what is stored with the true state, which only one server
    # knows at first. The history is
    #
    #     known <------------ merge <- child
    #     known <- change <- gap /
    #
    # and only `known` is stored.

    def _state_at(self, event: EventBase | str) -> StateMap[str]:
        event_id = event if isinstance(event, str) else event.event_id
        return self.get_success(
            self.hs.get_storage_controllers().state.get_state_ids_for_event(event_id)
        )

    def _present(self) -> tuple[object, ...]:
        """What backfill may not change."""
        return (
            self.get_success(self.store.get_partial_current_state_ids(self.room_id)),
            self.get_success(self.store.get_latest_event_ids_in_room(self.room_id)),
            self.store.get_room_max_stream_ordering(),
        )

    def _restart(self) -> None:
        """Forget what is only in memory."""
        self.store._get_event_cache.clear()
        for cache in (
            self.handler._incomplete_state_lookups,
            self.handler._failed_state_fallbacks,
            self.handler._failed_state_fallbacks_in_room,
        ):
            cache._cache.clear()

    def _branch(self, **change: Any) -> tuple[str, EventBase, EventBase]:
        known = self.helper.send(self.room_id, "known", tok=self.tok)["event_id"]
        first = self._event([known], depth=2, **change)
        gap = self._event([first.event_id], depth=3)
        return known, first, gap

    def _user_of_third(self) -> str:
        user = f"@victim:{self.OTHER_SERVER_NAME}"
        self._join(user)
        self.state = self.get_success(
            self.store.get_partial_current_state_ids(self.room_id)
        )
        return user

    def _allow_sender_to_change_state(self) -> None:
        self.helper.send_state(
            self.room_id,
            "m.room.power_levels",
            {
                "users": {self.sender: 90},
                "state_default": 50,
                "ban": 50,
                "users_default": 0,
            },
            tok=self.tok,
        )
        self.state = self.get_success(
            self.store.get_partial_current_state_ids(self.room_id)
        )

    @parameterized.expand(
        [
            ("one_parent", True, False),
            ("one_parent_restart", True, True),
            ("all_parents", False, False),
            ("all_parents_restart", False, True),
        ]
    )
    def test_parents_arrive_later(self, _name: str, merge: bool, restart: bool) -> None:
        self._allow_sender_to_change_state()
        known, change, gap = self._branch(
            type="m.room.topic", state_key="", content={"topic": "hidden"}
        )
        parents = [known, gap.event_id] if merge else [gap.event_id]
        event = self._event(parents, depth=4)
        child = self._event([event.event_id], depth=5)
        present = self._present()

        # Nobody has the state, so nothing may be made up.
        self._pull(event, child)
        self.assertFalse(self._in_timeline(event))
        self.assertFalse(self._in_timeline(child))
        stored = self._stored(event)
        assert stored is not None
        self.assertTrue(stored.internal_metadata.is_outlier())
        self.assertEqual(self._present(), present)

        if restart:
            self._restart()
        self.reactor.advance(24 * 60 * 60)
        self._pull(change, gap, event, child)
        true_state = {**self._state_at(known), ("m.room.topic", ""): change.event_id}
        for e in (change, gap, event, child):
            self.assertTrue(self._in_timeline(e), e.event_id)
            self.assertEqual(self._state_at(e), true_state)
        self.assertEqual(self._present(), present)

    def test_ban_on_missing_branch(self) -> None:
        """If the known parent were enough then this would accept a banned user."""
        self._allow_sender_to_change_state()
        victim = self._user_of_third()
        known, ban, gap = self._branch(
            type="m.room.member",
            state_key=victim,
            content={"membership": "ban"},
            auth_events=[
                self.state["m.room.power_levels", ""],
                self.state["m.room.member", self.sender],
                self.state["m.room.member", victim],
            ],
        )
        message = self._event(
            [known, gap.event_id],
            depth=4,
            sender=victim,
            auth_events=[
                self.state["m.room.power_levels", ""],
                self.state["m.room.member", victim],
            ],
        )
        child = self._event([message.event_id], depth=5)
        present = self._present()
        self._pull(message)
        self.assertFalse(self._in_timeline(message))
        self.assertEqual(self._present(), present)

        self.reactor.advance(24 * 60 * 60)
        self._pull(ban, gap, message, child)
        stored = self._stored(message)
        assert stored is not None
        self.assertIsNotNone(stored.rejected_reason)
        # What follows a rejected event has the state from before it.
        true_state = {**self._state_at(known), ("m.room.member", victim): ban.event_id}
        for e in (ban, gap, message, child):
            self.assertEqual(self._state_at(e), true_state)
        accepted = self._stored(child)
        assert accepted is not None
        self.assertIsNone(accepted.rejected_reason)
        self.assertTrue(self._in_timeline(child))
        self.assertEqual(self._present(), present)

    def test_rejected_state_event_does_not_change_state(self) -> None:
        """The sender may not set the topic here."""
        known, topic, after = self._branch(
            type="m.room.topic", state_key="", content={"topic": "not allowed"}
        )
        present = self._present()
        self._pull(topic, after)
        stored = self._stored(topic)
        assert stored is not None
        self.assertIsNotNone(stored.rejected_reason)
        for e in (topic, after):
            self.assertEqual(self._state_at(e), self._state_at(known))
        self.assertEqual(self._present(), present)


class IsStateDagConnectedTests(unittest.TestCase):
    def setUp(self) -> None:
        super().setUp()
        self.origin_server_ts = 0

    def _make_event(self, prev_state_events: list[str]) -> MSC4242Event:
        """Build an MSC4242 event with the given `prev_state_events`."""
        # Event IDs are hashes of the event, so vary a field to keep them distinct.
        self.origin_server_ts += 1
        event = make_test_event(
            {
                "type": "m.room.topic",
                "state_key": "",
                "content": {},
                "sender": "@alice:test",
                "origin_server_ts": self.origin_server_ts,
                "prev_state_events": prev_state_events,
            },
            room_version=RoomVersions.MSC4242v12,
        )
        assert supports_msc4242_state_dag(event)
        return event

    def test_linear(self) -> None:
        create = self._make_event([])
        second = self._make_event([create.event_id])
        third = self._make_event([second.event_id])

        self.assertTrue(is_state_dag_connected([third, create, second]))

    def test_fork_and_merge(self) -> None:
        create = self._make_event([])
        fork_one = self._make_event([create.event_id])
        fork_two = self._make_event([create.event_id])
        fork_three = self._make_event([create.event_id])
        merge = self._make_event([fork_one.event_id, fork_three.event_id])

        self.assertTrue(
            is_state_dag_connected([create, fork_one, fork_two, fork_three, merge])
        )

    def test_missing_prev_state_event(self) -> None:
        create = self._make_event([])
        second = self._make_event([create.event_id])
        unconnected = self._make_event(["$unknown"])

        self.assertFalse(is_state_dag_connected([create, second, unconnected]))

    def test_missing_intermediate_event(self) -> None:
        create = self._make_event([])
        second = self._make_event([create.event_id])
        third = self._make_event([second.event_id])

        self.assertFalse(is_state_dag_connected([create, third]))


class BackfilledStateDagEventTests(unittest.FederatingHomeserverTestCase):
    servlets = [
        admin.register_servlets,
        login.register_servlets,
        room.register_servlets,
    ]

    @unittest.override_config({"experimental_features": {"msc4242_enabled": True}})
    def test_backfilled_state_events_update_current_state(self) -> None:
        """State events we only learn about through backfill must reach the current state.

        An event's `prev_events` can reach state events which its `prev_state_events` do
        not. This should not normally happen but the protocol allows it, so we have to handle it.
        The state DAG walk in /get_missing_events only follows `prev_state_events`,
        so those state events are never fetched that way, and we first see them when the
        `prev_events` graph is backfilled. They are still state events which nothing in
        our state DAG references, so they belong on the state DAG frontier and therefore
        change the current state.

            prev_state_events graph        We know MEMBER and TOPIC
                                           Sx = state event
            MEMBER <- TOPIC                Backfill hands us S4 and S5, forking at MEMBER
                  `-- S4 <- S5

        The frontier becomes {TOPIC, S5}, so S5 has to be merged into the current state.
        """
        OTHER_USER = f"@user:{self.OTHER_SERVER_NAME}"
        main_store = self.hs.get_datastores().main
        federation_event_handler = self.hs.get_federation_event_handler()

        user_id = self.register_user("kermit", "test")
        tok = self.login("kermit", "test")
        room_id = self.helper.create_room_as(
            room_creator=user_id,
            tok=tok,
            room_version=RoomVersions.MSC4242v12.identifier,
        )
        room_version = self.get_success(main_store.get_room_version(room_id))
        self.assertTrue(room_version.msc4242_state_dags)

        # allow the remote user to send state events
        self.helper.send_state(
            room_id,
            "m.room.power_levels",
            {"events_default": 0, "state_default": 0},
            tok=tok,
        )

        # add the remote user to the room. The backfilled branch forks here.
        member_event = self.get_success(
            event_injection.inject_member_event(self.hs, room_id, OTHER_USER, "join")
        )

        # Move the state DAG locally, so that the backfill below is a genuine fork
        # rather than an extension of the only branch we have.
        topic_event_id = self.helper.send_state(
            room_id, "m.room.topic", {"topic": "local"}, tok=tok
        )["event_id"]

        extremities_before = self.get_success(
            main_store.get_state_dag_extremities(room_id)
        )
        self.assertIncludes({topic_event_id}, extremities_before, exact=True)

        # S4 and S5 are a branch of the state DAG which we have never been told about:
        # nothing we hold references them via `prev_state_events`, so the state DAG walk
        # would never have fetched them.
        s4 = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "test_state_type",
                    "state_key": "",
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [member_event.event_id],
                    "prev_state_events": [member_event.event_id],
                    "origin_server_ts": 1,
                    "depth": 10,
                    "content": {"body": "s4"},
                },
                room_version,
            ),
            room_version,
        )
        s5 = make_test_event(
            self.add_hashes_and_signatures_from_other_server(
                {
                    "type": "test_state_type",
                    "state_key": "",
                    "room_id": room_id,
                    "sender": OTHER_USER,
                    "prev_events": [s4.event_id],
                    "prev_state_events": [s4.event_id],
                    "origin_server_ts": 2,
                    "depth": 11,
                    "content": {"body": "s5"},
                },
                room_version,
            ),
            room_version,
        )

        self.get_success(
            federation_event_handler._process_pulled_events(
                self.OTHER_SERVER_NAME, [s4, s5], backfilled=True
            )
        )

        # The tip of the backfilled branch is now a state DAG forward extremity, and the
        # branch we already had still is too: the fork is unmerged in the state DAG.
        extremities_after = self.get_success(
            main_store.get_state_dag_extremities(room_id)
        )
        self.assertIncludes(
            {topic_event_id, s5.event_id},
            extremities_after,
            exact=True,
            message="the backfilled state event did not become a state DAG forward extremity",
        )

        # ...and resolving that frontier is what the current state must reflect.
        state_map = self.get_success(main_store.get_partial_current_state_ids(room_id))
        self.assertEqual(
            state_map.get(("test_state_type", "")),
            s5.event_id,
            "the state event learned through backfill is not part of the current state",
        )
        self.assertEqual(
            state_map.get(("m.room.topic", "")),
            topic_event_id,
            "merging in the backfilled branch lost the state on the branch we had",
        )
