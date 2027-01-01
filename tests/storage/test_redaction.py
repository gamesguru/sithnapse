#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright 2014-2021 The Matrix.org Foundation C.I.C.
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
from typing import cast

from canonicaljson import json

from twisted.internet.testing import MemoryReactor

from synapse.api.constants import EventTypes, Membership, RejectedReason
from synapse.api.room_versions import RoomVersion, RoomVersions
from synapse.events import EventBase, make_event_from_dict
from synapse.events.builder import EventBuilder
from synapse.events.snapshot import EventContext
from synapse.server import HomeServer
from synapse.storage.databases.main.embedded_event_json import (
    _TAG_REDACTED_BY,
    _parse_event_json_record,
)
from synapse.storage.databases.main.events_worker import EventRedactBehaviour
from synapse.synapse_rust import mtxdb_engine
from synapse.synapse_rust.events import EventInternalMetadata
from synapse.types import JsonDict, RoomID, UserID
from synapse.util.clock import Clock

from tests import unittest
from tests.unittest import skip_unless
from tests.utils import EMBEDDED_DB_ENGINE, create_room


class RedactionTestCase(unittest.HomeserverTestCase):
    def default_config(self) -> JsonDict:
        config = super().default_config()
        config["redaction_retention_period"] = "30d"
        return config

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.store = hs.get_datastores().main
        storage = hs.get_storage_controllers()
        assert storage.persistence is not None
        self._persistence = storage.persistence
        self.event_builder_factory = hs.get_event_builder_factory()
        self.event_creation_handler = hs.get_event_creation_handler()

        self.u_alice = UserID.from_string("@alice:test")
        self.u_bob = UserID.from_string("@bob:test")

        self.room1 = RoomID.from_string("!abc123:test")

        self.get_success(
            create_room(hs, self.room1.to_string(), self.u_alice.to_string())
        )

        self.depth = 1

    def inject_room_member(  # type: ignore[override]
        self,
        room: RoomID,
        user: UserID,
        membership: str,
        extra_content: JsonDict | None = None,
    ) -> EventBase:
        content = {"membership": membership}
        content.update(extra_content or {})
        builder = self.event_builder_factory.for_room_version(
            RoomVersions.V1,
            {
                "type": EventTypes.Member,
                "sender": user.to_string(),
                "state_key": user.to_string(),
                "room_id": room.to_string(),
                "content": content,
            },
        )

        event, unpersisted_context = self.get_success(
            self.event_creation_handler.create_new_client_event(builder)
        )

        context = self.get_success(unpersisted_context.persist(event))

        self.get_success(self._persistence.persist_event(event, context))

        return event

    def inject_message(self, room: RoomID, user: UserID, body: str) -> EventBase:
        self.depth += 1

        builder = self.event_builder_factory.for_room_version(
            RoomVersions.V1,
            {
                "type": EventTypes.Message,
                "sender": user.to_string(),
                "state_key": user.to_string(),
                "room_id": room.to_string(),
                "content": {"body": body, "msgtype": "message"},
            },
        )

        event, unpersisted_context = self.get_success(
            self.event_creation_handler.create_new_client_event(builder)
        )

        context = self.get_success(unpersisted_context.persist(event))

        self.get_success(self._persistence.persist_event(event, context))

        return event

    def inject_redaction(
        self, room: RoomID, event_id: str, user: UserID, reason: str
    ) -> EventBase:
        builder = self.event_builder_factory.for_room_version(
            RoomVersions.V1,
            {
                "type": EventTypes.Redaction,
                "sender": user.to_string(),
                "state_key": user.to_string(),
                "room_id": room.to_string(),
                "content": {"reason": reason},
                "redacts": event_id,
            },
        )

        event, unpersisted_context = self.get_success(
            self.event_creation_handler.create_new_client_event(builder)
        )

        context = self.get_success(unpersisted_context.persist(event))

        self.get_success(self._persistence.persist_event(event, context))

        return event

    def saved_redaction(self, room_id: str, event_id: str) -> str | None:
        """The redaction saved in an event's mtxdb record, which must be the one
        the server applies when it reads the event."""
        [record] = mtxdb_engine.event_json_body_get([(room_id, event_id)])
        assert record is not None
        _, _, tags = _parse_event_json_record(record)
        saved = tags[_TAG_REDACTED_BY].decode() if _TAG_REDACTED_BY in tags else None

        [event] = self.get_success(
            self.store.get_events_as_list(
                [event_id],
                redact_behaviour=EventRedactBehaviour.redact,
                allow_rejected=True,
            )
        )
        self.assertEqual(saved, event.internal_metadata.redacted_by)
        return saved

    def test_redact(self) -> None:
        self.inject_room_member(self.room1, self.u_alice, Membership.JOIN)

        msg_event = self.inject_message(self.room1, self.u_alice, "t")

        # Check event has not been redacted:
        event = self.get_success(self.store.get_event(msg_event.event_id))

        self.assertObjectHasAttributes(
            {
                "type": EventTypes.Message,
                "sender": self.u_alice.to_string(),
                "content": {"body": "t", "msgtype": "message"},
            },
            event,
        )

        self.assertIsNone(event.internal_metadata.redacted_by)

        # Redact event
        reason = "Because I said so"
        self.inject_redaction(self.room1, msg_event.event_id, self.u_alice, reason)

        event = self.get_success(self.store.get_event(msg_event.event_id))

        self.assertEqual(msg_event.event_id, event.event_id)

        self.assertIsNotNone(event.internal_metadata.redacted_by)

        self.assertObjectHasAttributes(
            {
                "type": EventTypes.Message,
                "sender": self.u_alice.to_string(),
                "content": {},
            },
            event,
        )

    def test_redact_join(self) -> None:
        self.inject_room_member(self.room1, self.u_alice, Membership.JOIN)

        msg_event = self.inject_room_member(
            self.room1, self.u_bob, Membership.JOIN, extra_content={"blue": "red"}
        )

        event = self.get_success(self.store.get_event(msg_event.event_id))

        self.assertObjectHasAttributes(
            {
                "type": EventTypes.Member,
                "sender": self.u_bob.to_string(),
                "content": {"membership": Membership.JOIN, "blue": "red"},
            },
            event,
        )

        self.assertIsNone(event.internal_metadata.redacted_by)

        # Redact event
        reason = "Because I said so"
        self.inject_redaction(self.room1, msg_event.event_id, self.u_alice, reason)

        # Check redaction

        event = self.get_success(self.store.get_event(msg_event.event_id))

        self.assertIsNotNone(event.internal_metadata.redacted_by)

        self.assertObjectHasAttributes(
            {
                "type": EventTypes.Member,
                "sender": self.u_bob.to_string(),
                "content": {"membership": Membership.JOIN},
            },
            event,
        )

    def test_circular_redaction(self) -> None:
        redaction_event_id1 = "$redaction1_id:test"
        redaction_event_id2 = "$redaction2_id:test"

        class EventIdManglingBuilder:
            def __init__(self, base_builder: EventBuilder, event_id: str):
                self._base_builder = base_builder
                self._event_id = event_id

            async def build(
                self,
                prev_event_ids: list[str],
                auth_event_ids: list[str] | None,
                depth: int | None = None,
                prev_state_events: list[str] | None = None,
            ) -> EventBase:
                built_event = await self._base_builder.build(
                    prev_event_ids=prev_event_ids, auth_event_ids=auth_event_ids
                )

                event_dict = built_event.get_dict()
                event_dict["event_id"] = self._event_id
                rebuilt_event = make_event_from_dict(
                    event_dict,
                    room_version=built_event.room_version,
                    internal_metadata_dict=built_event.internal_metadata.get_dict(),
                )
                assert rebuilt_event.event_id == self._event_id

                return rebuilt_event

            @property
            def room_id(self) -> str:
                assert self._base_builder.room_id is not None
                return self._base_builder.room_id

            @property
            def type(self) -> str:
                return self._base_builder.type

            @property
            def room_version(self) -> RoomVersion:
                return self._base_builder.room_version

            @property
            def internal_metadata(self) -> EventInternalMetadata:
                return self._base_builder.internal_metadata

        event_1, unpersisted_context_1 = self.get_success(
            self.event_creation_handler.create_new_client_event(
                cast(
                    EventBuilder,
                    EventIdManglingBuilder(
                        self.event_builder_factory.for_room_version(
                            RoomVersions.V1,
                            {
                                "type": EventTypes.Redaction,
                                "sender": self.u_alice.to_string(),
                                "room_id": self.room1.to_string(),
                                "content": {"reason": "test"},
                                "redacts": redaction_event_id2,
                            },
                        ),
                        redaction_event_id1,
                    ),
                )
            )
        )

        context_1 = self.get_success(unpersisted_context_1.persist(event_1))

        self.get_success(self._persistence.persist_event(event_1, context_1))

        event_2, unpersisted_context_2 = self.get_success(
            self.event_creation_handler.create_new_client_event(
                cast(
                    EventBuilder,
                    EventIdManglingBuilder(
                        self.event_builder_factory.for_room_version(
                            RoomVersions.V1,
                            {
                                "type": EventTypes.Redaction,
                                "sender": self.u_alice.to_string(),
                                "room_id": self.room1.to_string(),
                                "content": {"reason": "test"},
                                "redacts": redaction_event_id1,
                            },
                        ),
                        redaction_event_id2,
                    ),
                )
            )
        )

        context_2 = self.get_success(unpersisted_context_2.persist(event_2))
        self.get_success(self._persistence.persist_event(event_2, context_2))

        # fetch one of the redactions
        fetched = self.get_success(self.store.get_event(redaction_event_id1))

        # it should have been redacted
        self.assertEqual(fetched.internal_metadata.redacted_by, redaction_event_id2)

        if EMBEDDED_DB_ENGINE:
            # The first was redacted once stored, the second before it was.
            for event_id, redaction_id in (
                (redaction_event_id1, redaction_event_id2),
                (redaction_event_id2, redaction_event_id1),
            ):
                self.assertEqual(
                    self.saved_redaction(self.room1.to_string(), event_id), redaction_id
                )

    def test_redact_censor(self) -> None:
        """Test that a redacted event gets censored in the DB after a month"""

        self.inject_room_member(self.room1, self.u_alice, Membership.JOIN)

        msg_event = self.inject_message(self.room1, self.u_alice, "t")

        # Check event has not been redacted:
        event = self.get_success(self.store.get_event(msg_event.event_id))

        self.assertObjectHasAttributes(
            {
                "type": EventTypes.Message,
                "sender": self.u_alice.to_string(),
                "content": {"body": "t", "msgtype": "message"},
            },
            event,
        )

        self.assertIsNone(event.internal_metadata.redacted_by)

        # Redact event
        reason = "Because I said so"
        self.inject_redaction(self.room1, msg_event.event_id, self.u_alice, reason)

        event = self.get_success(self.store.get_event(msg_event.event_id))

        self.assertIsNotNone(event.internal_metadata.redacted_by)

        self.assertObjectHasAttributes(
            {
                "type": EventTypes.Message,
                "sender": self.u_alice.to_string(),
                "content": {},
            },
            event,
        )

        if getattr(self.store, "_embedded_event_json_enabled", False):
            from synapse.storage.databases.main.embedded_event_json import (
                get_event_json_batch,
            )

            found = get_event_json_batch(
                self.store._embedded_db_engine,
                [msg_event.event_id],
            )
            event_json = found[msg_event.event_id][1]
        else:
            event_json = self.get_success(
                self.store.db_pool.simple_select_one_onecol(
                    table="event_json",
                    keyvalues={"event_id": msg_event.event_id},
                    retcol="json",
                )
            )

        self.assert_dict(
            {"content": {"body": "t", "msgtype": "message"}}, json.loads(event_json)
        )

        # Advance by 30 days, then advance again to ensure that the looping call
        # for updating the stream position gets called and then the looping call
        # for the censoring gets called.
        self.reactor.advance(60 * 60 * 24 * 31)
        self.reactor.advance(60 * 60 * 2)

        if getattr(self.store, "_embedded_event_json_enabled", False):
            from synapse.storage.databases.main.embedded_event_json import (
                get_event_json_batch,
            )

            found = get_event_json_batch(
                self.store._embedded_db_engine,
                [msg_event.event_id],
            )
            event_json = found[msg_event.event_id][1]
        else:
            event_json = self.get_success(
                self.store.db_pool.simple_select_one_onecol(
                    table="event_json",
                    keyvalues={"event_id": msg_event.event_id},
                    retcol="json",
                )
            )

        self.assert_dict({"content": {}}, json.loads(event_json))
        if EMBEDDED_DB_ENGINE:
            self.assertIsNotNone(
                self.saved_redaction(self.room1.to_string(), msg_event.event_id)
            )

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_expire_event_updates_embedded_mirror(self) -> None:
        """`_censor_event_txn` (shared by censoring and expiry) must update
        the embedded mtxdb mirror, not just SQL -- otherwise `get_event`
        keeps serving the pre-expiry JSON from mtxdb forever.

        This must go through expiry, not an ordinary redaction: a redacted
        event is dynamically re-pruned on every read from its `redactions`
        row (see events_worker.py's "check for redactions" handling)
        regardless of what's stored in event_json/mtxdb, so a test built on
        redaction+censor would pass even with a stale mirror. Expiry has no
        such row -- the stored JSON is the only source of truth -- so it's
        the case that actually exercises _censor_event_txn's write.
        """
        self.store._embedded_event_json_enabled = True
        self.store._embedded_db_engine = "mtxdb"
        persist_store = self.hs.get_datastores().persist_events
        assert persist_store is not None
        persist_store._embedded_event_json_enabled = True
        persist_store._embedded_db_engine = "mtxdb"

        # Create the room after enabling the mirror, so its create event and
        # HAMT roots are written through it rather than relying on whether the
        # homeserver's config had the mirror on when `prepare` ran.
        self.room1 = RoomID.from_string("!expire-embedded:test")
        self.get_success(
            create_room(self.hs, self.room1.to_string(), self.u_alice.to_string())
        )

        self.inject_room_member(self.room1, self.u_alice, Membership.JOIN)
        msg_event = self.inject_message(self.room1, self.u_alice, "t")

        # Prime the mirror with the pre-expiry content.
        self.store._get_event_cache.clear()
        event = self.get_success(self.store.get_event(msg_event.event_id))
        self.assertEqual(event.content.get("body"), "t")

        self.get_success(self.store.expire_event(msg_event.event_id))

        # Force a read via the embedded engine alone by wiping the SQL row.
        self.store._get_event_cache.clear()
        self.get_success(
            self.store.db_pool.simple_delete(
                table="event_json",
                keyvalues={"event_id": msg_event.event_id},
                desc="test_expire_event_updates_embedded_mirror",
            )
        )

        event = self.get_success(self.store.get_event(msg_event.event_id))
        self.assertEqual(event.content, {})

    def test_redact_redaction(self) -> None:
        """Tests that we can redact a redaction and can fetch it again."""

        self.inject_room_member(self.room1, self.u_alice, Membership.JOIN)

        msg_event = self.inject_message(self.room1, self.u_alice, "t")

        first_redact_event = self.inject_redaction(
            self.room1, msg_event.event_id, self.u_alice, "Redacting message"
        )

        self.inject_redaction(
            self.room1,
            first_redact_event.event_id,
            self.u_alice,
            "Redacting redaction",
        )

        # Now lets jump to the future where we have censored the redaction event
        # in the DB.
        self.reactor.advance(60 * 60 * 24 * 31)

        # We just want to check that fetching the event doesn't raise an exception.
        self.get_success(
            self.store.get_event(first_redact_event.event_id, allow_none=True)
        )

    def test_store_redacted_redaction(self) -> None:
        """Tests that we can store a redacted redaction."""

        self.inject_room_member(self.room1, self.u_alice, Membership.JOIN)

        builder = self.event_builder_factory.for_room_version(
            RoomVersions.V1,
            {
                "type": EventTypes.Redaction,
                "sender": self.u_alice.to_string(),
                "room_id": self.room1.to_string(),
                "content": {"reason": "foo"},
            },
        )

        redaction_event, unpersisted_context = self.get_success(
            self.event_creation_handler.create_new_client_event(builder)
        )

        context = self.get_success(unpersisted_context.persist(redaction_event))

        self.get_success(self._persistence.persist_event(redaction_event, context))

        # Now lets jump to the future where we have censored the redaction event
        # in the DB.
        self.reactor.advance(60 * 60 * 24 * 31)

        # We just want to check that fetching the event doesn't raise an exception.
        self.get_success(
            self.store.get_event(redaction_event.event_id, allow_none=True)
        )

    def _outlier(
        self, event_type: str, sender: str, depth: int, **fields: object
    ) -> EventBase:
        """An event of the hashed-ID room `!v10:test`."""
        event = make_event_from_dict(
            {
                "type": event_type,
                "sender": sender,
                "room_id": "!v10:test",
                "content": {"body": "t"},
                "depth": depth,
                "origin_server_ts": depth,
                "auth_events": [],
                "prev_events": [],
                "hashes": {"sha256": ""},
                "signatures": {},
                **fields,
            },
            RoomVersions.V10,
        )
        event.internal_metadata.outlier = True
        if event_type == EventTypes.Redaction:
            event.internal_metadata.recheck_redaction = True
        return event

    def _persist_outliers(
        self, *events: EventBase, rejected: EventBase | None = None
    ) -> None:
        pairs = []
        for event in events:
            context = EventContext.for_outlier(self.hs.get_storage_controllers())
            if event is rejected:
                context.rejected = RejectedReason.AUTH_ERROR
            pairs.append((event, context))
        self.get_success(self._persistence.persist_events(pairs))

    @skip_unless(bool(EMBEDDED_DB_ENGINE), "requires embedded DB engine")
    def test_redaction_is_saved_with_the_event(self) -> None:
        room_id = "!v10:test"
        self.get_success(
            self.store.store_room(room_id, "@a:one", False, RoomVersions.V10)
        )

        def pair(depth: int, redactor: str = "@b:one") -> tuple[EventBase, EventBase]:
            target = self._outlier(EventTypes.Message, "@a:one", depth)
            redaction = self._outlier(
                EventTypes.Redaction, redactor, depth + 1, redacts=target.event_id
            )
            return target, redaction

        # The redaction arrives after, before or with its event.
        for depth, order in ((10, "after"), (20, "before"), (30, "together")):
            target, redaction = pair(depth)
            if order == "after":
                self._persist_outliers(target)
                self.assertIsNone(self.saved_redaction(room_id, target.event_id))
                self._persist_outliers(redaction)
            elif order == "before":
                self._persist_outliers(redaction)
                self._persist_outliers(target)
            else:
                self._persist_outliers(target, redaction)
            self.assertEqual(
                self.saved_redaction(room_id, target.event_id),
                redaction.event_id,
                order,
            )

        # Another server may not redact it, whichever arrives first.
        for depth, target_first in ((40, True), (50, False)):
            target, redaction = pair(depth, "@b:two")
            events = (target, redaction) if target_first else (redaction, target)
            for event in events:
                self._persist_outliers(event)
            self.assertIsNone(self.saved_redaction(room_id, target.event_id))
            # A later one from its own server still can.
            allowed = self._outlier(
                EventTypes.Redaction, "@c:one", depth + 2, redacts=target.event_id
            )
            self._persist_outliers(allowed)
            self.assertEqual(
                self.saved_redaction(room_id, target.event_id), allowed.event_id
            )

        # A rejected redaction does nothing.
        for depth, together in ((60, False), (70, True)):
            target, redaction = pair(depth)
            if together:
                self._persist_outliers(target, redaction, rejected=redaction)
            else:
                self._persist_outliers(target)
                self._persist_outliers(redaction, rejected=redaction)
            self.assertIsNone(self.saved_redaction(room_id, target.event_id))

        # A create event cannot be redacted.
        create = self._outlier(EventTypes.Create, "@a:one", 80, state_key="")
        redaction = self._outlier(
            EventTypes.Redaction, "@a:one", 81, redacts=create.event_id
        )
        self._persist_outliers(create)
        self._persist_outliers(redaction)
        self.assertIsNone(self.saved_redaction(room_id, create.event_id))
