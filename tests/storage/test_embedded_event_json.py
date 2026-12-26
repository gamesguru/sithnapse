#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright (C) 2026 New Vector, Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#

"""Tests for event JSON records and their preserved metadata in mtxdb."""

import atexit
import shutil
import struct
import tempfile
from array import array
from unittest import TestCase
from uuid import uuid4

from synapse.storage.databases.main.embedded_event_json import (
    _parse_event_json_record,
    get_event_json_batch,
    put_event_json_batch,
)
from synapse.storage.databases.main.embedded_event_status import (
    clear_redacted_by,
    put_redacted_by,
)
from synapse.synapse_rust import mtxdb_engine

_TEST_ENGINE_TMPDIR = tempfile.mkdtemp(prefix="test-embedded-event-json-")
atexit.register(shutil.rmtree, _TEST_ENGINE_TMPDIR, ignore_errors=True)


def _tlv(entries: list[tuple[int, bytes]]) -> bytes:
    metadata = bytearray([1])
    for tag, value in entries:
        metadata.append(tag)
        metadata.extend(struct.pack(">I", len(value)))
        metadata.extend(value)
    return bytes(metadata)


def _record(event_id: str, body: bytes, *entries: tuple[int, bytes]) -> bytes:
    metadata = _tlv(
        sorted(
            [
                (0x10, b"{}"),
                (0x11, event_id.encode("utf-8")),
                *entries,
            ],
            key=lambda entry: entry[0],
        )
    )
    return struct.pack(">iI", 1, len(metadata)) + metadata + body


class EmbeddedEventJsonRecordTestCase(TestCase):
    def setUp(self) -> None:
        mtxdb_engine.close_client()
        mtxdb_engine.open_client(_TEST_ENGINE_TMPDIR)
        suffix = uuid4().hex
        self.room_id = f"!{suffix}:example.org"
        self.event_id = f"${suffix}:example.org"

    def tearDown(self) -> None:
        mtxdb_engine.close_client()

    def _store(self, event_id: str, body: bytes, *entries: tuple[int, bytes]) -> None:
        mtxdb_engine.event_json_body_put(
            [(self.room_id, event_id, _record(event_id, body, *entries))]
        )
        mtxdb_engine.event_locator_put([(self.room_id, event_id)])

    def _state_body(self) -> bytes:
        return (
            b'{"event_id":"'
            + self.event_id.encode()
            + b'","type":"m.room.name","state_key":"","content":{}}'
        )

    def test_body_rewrite_preserves_closure_unknown_tag_and_rejection_code(
        self,
    ) -> None:
        self._store(
            self.event_id,
            self._state_body(),
            (0x01, b"\x02"),
            (0x13, b"future metadata"),
        )
        closure_ids = [4, 19, 27]
        closure_bytes = array("I", closure_ids).tobytes()
        mtxdb_engine.event_closures_put(self.room_id, [(self.event_id, closure_bytes)])

        put_event_json_batch(
            "mtxdb",
            [(self.event_id, self.room_id, '{"rewritten":true}', '{"body":2}', 2)],
        )

        record = mtxdb_engine.event_json_body_get([(self.room_id, self.event_id)])[0]
        self.assertIsNotNone(record)
        assert record is not None
        _, body, tags = _parse_event_json_record(record)
        self.assertEqual(body, b'{"body":2}')
        self.assertEqual(tags[0x01], b"\x02")
        self.assertEqual(tags[0x13], b"future metadata")
        self.assertEqual(
            mtxdb_engine.event_closures_get(self.room_id, [self.event_id]),
            [closure_bytes],
        )

    def test_update_does_not_create_a_missing_event(self) -> None:
        put_event_json_batch(
            "mtxdb",
            [(self.event_id, self.room_id, "{}", '{"missing":true}', 1)],
        )

        self.assertEqual(
            mtxdb_engine.event_json_body_get([(self.room_id, self.event_id)]), [None]
        )
        self.assertEqual(get_event_json_batch("mtxdb", [self.event_id]), {})

    def test_transaction_update_and_status_patch_commit_or_abort_together(self) -> None:
        self._store(
            self.event_id,
            self._state_body(),
            (0x01, b"\x02"),
        )
        closure_bytes = array("I", [41]).tobytes()
        mtxdb_engine.event_closures_put(self.room_id, [(self.event_id, closure_bytes)])

        transaction = mtxdb_engine.begin_transaction()
        assert transaction is not None
        transaction.event_json_update(
            [(self.room_id, self.event_id, 2, b'{"tx":1}', b'{"body":2}')]
        )
        transaction.event_status_patch([(self.event_id, 4, 4)])
        transaction.commit()

        committed = mtxdb_engine.event_json_body_get([(self.room_id, self.event_id)])[0]
        self.assertIsNotNone(committed)
        assert committed is not None
        _, body, tags = _parse_event_json_record(committed)
        self.assertEqual(body, b'{"body":2}')
        self.assertEqual(tags[0x01], b"\x02")
        self.assertEqual(tags[0x02], b"\x01")
        self.assertEqual(
            mtxdb_engine.event_closures_get(self.room_id, [self.event_id]),
            [closure_bytes],
        )

        transaction = mtxdb_engine.begin_transaction()
        assert transaction is not None
        transaction.event_json_update(
            [(self.room_id, self.event_id, 3, b"{}", b'{"body":3}')]
        )
        transaction.event_status_patch([(self.event_id, 4, 0)])
        transaction.abort()

        aborted = mtxdb_engine.event_json_body_get([(self.room_id, self.event_id)])[0]
        self.assertIsNotNone(aborted)
        assert aborted is not None
        _, body, tags = _parse_event_json_record(aborted)
        self.assertEqual(body, b'{"body":2}')
        self.assertIn(0x02, tags)

    def test_event_keeps_its_first_redaction(self) -> None:
        self._store(self.event_id, self._state_body(), (0x01, b"\x02"))

        def redacted_by() -> bytes | None:
            record = mtxdb_engine.event_json_body_get([(self.room_id, self.event_id)])
            assert record[0] is not None
            _, _, tags = _parse_event_json_record(record[0])
            self.assertEqual(tags[0x01], b"\x02")
            return tags.get(0x03)

        transaction = mtxdb_engine.begin_transaction()
        assert transaction is not None
        put_redacted_by(self.room_id, {self.event_id: "$aborted"}, transaction)
        transaction.abort()
        self.assertIsNone(redacted_by())

        put_redacted_by(self.room_id, {self.event_id: "$first", "$missing": "$first"})
        put_redacted_by(self.room_id, {self.event_id: "$second"})
        self.assertEqual(redacted_by(), b"$first")

        # Rewriting the body, as censoring does, and the status keep it.
        put_event_json_batch(
            "mtxdb", [(self.event_id, self.room_id, "{}", '{"body":2}', 2)]
        )
        mtxdb_engine.event_status_patch([(self.event_id, 1, 1)])
        self.assertEqual(redacted_by(), b"$first")

    def test_only_the_given_redactions_are_cleared(self) -> None:
        self._store(self.event_id, self._state_body())
        put_redacted_by(self.room_id, {self.event_id: "$first"})

        def tags() -> dict[int, bytes]:
            [record] = mtxdb_engine.event_json_body_get([(self.room_id, self.event_id)])
            assert record is not None
            return _parse_event_json_record(record)[2]

        before = tags()
        clear_redacted_by(self.room_id, [self.event_id, "$missing"], ["$other"])
        self.assertEqual(tags(), before)

        clear_redacted_by(
            self.room_id, [self.event_id, "$missing"], ["$other", "$first"]
        )
        self.assertEqual(before.pop(0x03), b"$first")
        self.assertEqual(tags(), before)

    def test_message_event_does_not_get_a_closure(self) -> None:
        message_id = f"{self.event_id}-message"
        message_body = (
            b'{"event_id":"'
            + message_id.encode()
            + b'","type":"m.room.message","content":{}}'
        )
        self._store(message_id, message_body)

        mtxdb_engine.event_closures_put(
            self.room_id, [(message_id, array("I", [9]).tobytes())]
        )

        self.assertEqual(
            mtxdb_engine.event_closures_get(self.room_id, [message_id]), [None]
        )

    def test_malformed_duplicate_and_out_of_order_tlvs_are_refused(self) -> None:
        malformed = [
            _tlv([(0x10, b"{}"), (0x10, b"duplicate")]),
            _tlv([(0x11, self.event_id.encode()), (0x10, b"out of order")]),
        ]
        for index, metadata in enumerate(malformed):
            event_id = f"{self.event_id}-{index}"
            raw = struct.pack(">iI", 1, len(metadata)) + metadata + b"{}"
            mtxdb_engine.event_json_body_put([(self.room_id, event_id, raw)])
            mtxdb_engine.event_locator_put([(self.room_id, event_id)])

            with self.subTest(index=index), self.assertRaises(RuntimeError):
                get_event_json_batch("mtxdb", [event_id])

    def test_room_purge_strips_stored_closures(self) -> None:
        self._store(self.event_id, self._state_body())
        closure_bytes = array("I", [13]).tobytes()
        mtxdb_engine.event_closures_put(self.room_id, [(self.event_id, closure_bytes)])
        self.assertEqual(
            mtxdb_engine.event_closures_get(self.room_id, [self.event_id]),
            [closure_bytes],
        )

        mtxdb_engine.adjacency_purge_room(self.room_id)

        self.assertEqual(
            mtxdb_engine.event_closures_get(self.room_id, [self.event_id]), [None]
        )
