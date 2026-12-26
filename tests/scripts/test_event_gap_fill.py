#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

import json
import os
import sqlite3
import urllib.parse
from collections.abc import Callable
from typing import Any, cast
from unittest import mock

from signedjson.key import (
    encode_verify_key_base64,
    generate_signing_key,
    get_verify_key,
)
from signedjson.sign import sign_json
from signedjson.types import SigningKey

from twisted.internet import defer
from twisted.internet.testing import MemoryReactor, StringTransport

from synapse._scripts import event_gap_fill as gap_fill, event_state_repair
from synapse._scripts.event_gap_fill import (
    REQUEST_TIMEOUT_MS,
    Answer,
    Answers,
    Fetcher,
    SavedKeys,
    check,
    check_answer,
    fetch,
    find_gaps,
    read_evidence,
)
from synapse._scripts.event_state_repair import (
    Fill,
    RepairRefused,
    _load,
    apply_plan,
    make_plan,
)
from synapse._scripts.event_states import Room
from synapse.api.errors import HttpResponseException, RequestSendFailed
from synapse.crypto.event_signing import compute_event_signature
from synapse.crypto.keyring import (
    MAX_ACTIVE_VERIFY_KEYS_PER_RESPONSE,
    MAX_OLD_VERIFY_KEYS_PER_RESPONSE,
)
from synapse.events import EventBase
from synapse.events.utils import prune_event
from synapse.http.matrixfederationclient import MatrixFederationHttpClient
from synapse.rest import admin
from synapse.rest.client import login, room
from synapse.server import HomeServer
from synapse.synapse_rust import mtxdb_engine
from synapse.types import JsonDict
from synapse.util.clock import Clock

from tests import unittest
from tests.test_utils.event_injection import create_event

Reply = bytes | int | Exception


class FakeServers:
    """Takes the place of the federation client, so that nothing leaves the test."""

    def __init__(self) -> None:
        self.replies: dict[tuple[str, str], Reply] = {}
        self.requests: list[tuple[str, str]] = []
        self.timeouts: list[int | None] = []

    async def get_json(
        self, destination: str, path: str, *, parser: Any, **kwargs: Any
    ) -> bytes:
        assert kwargs["ignore_backoff"] and not kwargs["backoff_on_failure"]
        self.timeouts.append(kwargs.get("timeout"))
        target = urllib.parse.unquote(path.rsplit("/", 1)[1])
        self.requests.append((destination, target))
        reply = self.replies.get((destination, target), 404)
        if isinstance(reply, Exception):
            raise reply
        if isinstance(reply, int):
            error = HttpResponseException(reply, "no", b'{"errcode":"M_X"}')
            if reply == 429 or reply >= 500:
                # As the real client does.
                raise RequestSendFailed(error, can_retry=True) from error
            raise error
        parser.write(reply)
        return parser.finish()


@unittest.skip_unless(
    os.environ.get("SYNAPSE_MTXDB_WAL") != "0", "requires the write-ahead log"
)
class EventGapFillTestCase(unittest.HomeserverTestCase):
    servlets = [
        admin.register_servlets,
        login.register_servlets,
        room.register_servlets,
    ]

    def default_config(self) -> JsonDict:
        config = super().default_config()
        config["trusted_key_servers"] = [{"server_name": "notary"}]
        config["suppress_key_server_warning"] = True
        return config

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.store = hs.get_datastores().main
        self.state = hs.get_storage_controllers().state
        self.key = generate_signing_key("1")
        self.servers = FakeServers()
        self.alice = self.register_user("alice", "pass")
        self.token = self.login("alice", "pass")
        self.room_id = self.helper.create_room_as(self.alice, tok=self.token)
        self.join = self._remote("m.room.member", {"membership": "join"}, "@bob:remote")
        self.assertIn("remote", self.join.signatures)
        # These two will be missing. The first is only known from the second.
        self.first = self._remote(
            "m.room.message", {"body": "one", "msgtype": "m.text"}
        )
        self.second = self._remote(
            "m.room.message", {"body": "two", "msgtype": "m.text"}
        )
        self.after = self.helper.send(self.room_id, "after", tok=self.token)["event_id"]
        self.right = self._state(self.after)
        self.helper.send_state(
            self.room_id, "m.room.topic", {"topic": "later"}, tok=self.token
        )
        # What the server used to do if it could not get the state before an event.
        event = self.get_success(self.store.get_event(self.after))
        group = self.get_success(
            self.state.store_state_group(
                self.after,
                self.room_id,
                event.room_version,
                None,
                None,
                dict(self.get_success(self.state.get_current_state_ids(self.room_id))),
            )
        )
        self.get_success(self.store.repoint_event_state_group(self.after, group))
        self.hidden = {self.first.event_id, self.second.event_id}
        self.path = self.mktemp()

        async def load(hs: HomeServer, room_ids: Any) -> tuple[list[Room], dict]:
            """The room as if it did not have the hidden events."""
            rooms, unsupported = await _load(hs, room_ids)
            result = []
            for full in rooms:
                part = Room(full.room_id, full.version, full.states)
                part.stored = {
                    i: s for i, s in full.stored.items() if i not in self.hidden
                }
                part.prepare()
                result.append(part)
            return result, unsupported

        for module in (gap_fill, event_state_repair):
            patcher = mock.patch.object(module, "_load", load)
            patcher.start()
            self.addCleanup(patcher.stop)
        client = mock.patch.object(
            hs, "get_federation_http_client", return_value=self.servers
        )
        client.start()
        self.addCleanup(client.stop)

    def _remote(
        self,
        type: str,
        content: JsonDict,
        key: str | None = None,
        *,
        signing_key: SigningKey | None = None,
    ) -> EventBase:
        self.reactor.advance(1)
        event, unpersisted = self.get_success(
            create_event(
                self.hs,
                room_id=self.room_id,
                sender="@bob:remote",
                type=type,
                content=content,
                **cast(Any, {"state_key": key} if key else {}),
            )
        )
        event.signatures.update(
            compute_event_signature(
                event.room_version,
                event.get_pdu_json(),
                "remote",
                signing_key or self.key,
            )
        )
        context = self.get_success(unpersisted.persist(event))
        persistence = self.hs.get_storage_controllers().persistence
        assert persistence is not None
        self.get_success(persistence.persist_event(event, context))
        return event

    def _state(self, event_id: str) -> dict[tuple[str, str], str]:
        (group,) = mtxdb_engine.get_event_state_groups([event_id])
        assert group is not None
        return dict(self.get_success(self.state.get_state_ids_for_group(group)))

    def _pdu(self, event: EventBase, key: SigningKey | None = None) -> JsonDict:
        """The event as its server sends it. Its ID does not cover signatures."""
        pdu = event.get_pdu_json()
        pdu.pop("unsigned", None)
        pdu["signatures"] = compute_event_signature(
            event.room_version, {**pdu, "signatures": {}}, "remote", key or self.key
        )
        return pdu

    @staticmethod
    def _reply(*pdus: JsonDict) -> bytes:
        return json.dumps({"origin": "x", "pdus": pdus}).encode()

    def _key_document(
        self,
        key: SigningKey,
        *,
        old: list[tuple[SigningKey, int]] | None = None,
        valid_until_ts: int | None = None,
    ) -> JsonDict:
        document: JsonDict = {
            "server_name": "remote",
            "verify_keys": {
                f"{key.alg}:{key.version}": {
                    "key": encode_verify_key_base64(get_verify_key(key))
                }
            },
            "old_verify_keys": {
                f"{old_key.alg}:{old_key.version}": {
                    "key": encode_verify_key_base64(get_verify_key(old_key)),
                    "expired_ts": expired_ts,
                }
                for old_key, expired_ts in old or ()
            },
            "valid_until_ts": (
                valid_until_ts
                if valid_until_ts is not None
                else self.clock.time_msec() + 1_000_000
            ),
        }
        return sign_json(document, "remote", key)

    def _serve(self, server: str, *events: EventBase) -> None:
        for event in events:
            self.servers.replies[server, event.event_id] = self._reply(self._pdu(event))

    def _serve_keys(self, key: SigningKey | None = None) -> None:
        self.servers.replies["remote", "server"] = json.dumps(
            self._key_document(key or self.key)
        ).encode()

    def _gaps(
        self, servers: list[str], key_servers: list[str] | None = None
    ) -> JsonDict:
        gaps = json.loads(json.dumps(self.get_success(find_gaps(self.hs))))
        gaps["rooms"][self.room_id]["servers"] = servers
        gaps["key_servers"] = key_servers or []
        return gaps

    def _answers(self) -> Answers:
        answers = Answers(self.path)
        self.addCleanup(answers.close)
        return answers

    def _fetch(self, gaps: JsonDict, max_events: int = 100) -> JsonDict:
        result = self.get_success(fetch(self.hs, gaps, self._answers(), max_events))
        return result["rooms"][self.room_id]

    def _check(self, gaps: JsonDict) -> JsonDict:
        return self.get_success(check(self.hs, gaps, self._answers()))[self.room_id]

    def test_check_with_no_rooms(self) -> None:
        gaps: JsonDict = {"version": gap_fill.GAPS_VERSION, "rooms": {}}
        with mock.patch.object(gap_fill, "_load") as load:
            load.side_effect = AssertionError("empty room list must not query SQL")
            self.assertEqual(
                self.get_success(check(self.hs, gaps, self._answers())), {}
            )
        load.assert_not_called()
        self.assertEqual(self.servers.requests, [])

    def test_fills_gap(self) -> None:
        self._serve("remote", self.first, self.second)
        self._serve_keys()
        gaps = self._gaps(["remote"])
        self.assertEqual(gaps["rooms"][self.room_id]["waiting"], [self.after])
        self.assertEqual(gaps["rooms"][self.room_id]["missing"], [self.second.event_id])
        self.assertIn("remote", gaps["rooms"][self.room_id]["suggested_servers"])

        def tables(txn: Any) -> list[Any]:
            result = []
            for table in ("events", "server_signature_keys", "server_keys_json"):
                txn.execute(f"SELECT COUNT(*) FROM {table}")
                result.append(txn.fetchall())
            txn.execute("SELECT * FROM destinations")
            return [*result, txn.fetchall()]

        count = self.store.db_pool.runInteraction
        before = self.get_success(count("tables", tables))
        self.assertEqual(
            self._fetch(gaps), {"asked for": 2, "found": 2, "still missing": 0}
        )
        result = self._check(gaps)
        self.assertEqual(result["answers"], {"verified": 2})
        self.assertEqual(result["could be worked out"], 1)
        self.assertEqual(self.get_success(count("tables", tables)), before)

        # This is the state which the event had at first.
        (gap,) = self.get_success(gap_fill._load_gaps(self.hs, gaps))
        keys = SavedKeys(self.hs)
        for answer in self._answers().get("keys"):
            self.assertTrue(self.get_success(keys.add(answer)))
        self.get_success(gap_fill._use_answers(gap, self._answers(), keys))
        filled = gap.filled()
        filled.recompute_all()
        state = filled.results[self.after].state
        assert state is not None
        names = filled.states
        self.assertEqual(
            {
                names.key_names[key]: names.names[event]
                for key, event in names.get(state).items()
            },
            self.right,
        )
        # The wrong one is still what the server has.
        self.assertNotEqual(self._state(self.after), self.right)

        # Everything is known already.
        self.servers.requests.clear()
        self.assertEqual(self._fetch(gaps)["found"], 2)
        self.assertEqual(self.servers.requests, [])

    def _evidence(self, gaps: JsonDict) -> Fill:
        path = self.mktemp()
        with open(path, "w") as f:
            json.dump(gaps, f)
        return read_evidence(self.hs, path, self.path)

    def test_repairs_with_evidence(self) -> None:
        self._serve("remote", self.first, self.second)
        self._serve_keys()
        gaps = self._gaps(["remote"])
        # Half of the history is not enough.
        self.assertEqual(self._fetch(gaps, max_events=1)["found"], 1)
        fill = self._evidence(gaps)
        self.assertEqual(self.get_success(make_plan(self.hs, fill))["rooms"], {})

        self.assertEqual(self._fetch(gaps)["found"], 2)
        plan = json.loads(json.dumps(self.get_success(make_plan(self.hs, fill))))
        self.assertEqual(
            [change["event_id"] for change in plan["rooms"][self.room_id]], [self.after]
        )
        self.assertEqual(plan["evidence"], {self.room_id: sorted(self.hidden)})

        # It can't be applied without the evidence, or with something else.
        self.get_failure(apply_plan(self.hs, plan), RepairRefused)
        other = {**plan, "evidence": {self.room_id: [self.first.event_id]}}
        self.get_failure(apply_plan(self.hs, other, fill), RepairRefused)
        del other["evidence"]
        self.get_failure(apply_plan(self.hs, other, fill), RepairRefused)
        self.assertNotEqual(self._state(self.after), self.right)

        # The evidence for a room which was taken out of the plan does not matter.
        plan["evidence"]["!other:test"] = ["$other"]
        self.get_success(apply_plan(self.hs, plan, fill))
        self.assertEqual(self._state(self.after), self.right)

    def test_repair_ignores_unverified_answers(self) -> None:
        """The answers are verified each time, whatever happened to the file."""
        self._serve("remote", self.first, self.second)
        self._serve_keys()
        gaps = self._gaps(["remote"])
        self._fetch(gaps)
        fill = self._evidence(gaps)
        plan = json.loads(json.dumps(self.get_success(make_plan(self.hs, fill))))
        forged = self._pdu(self.second, generate_signing_key("1"))
        db = sqlite3.connect(self.path)
        db.execute(
            "UPDATE answers SET body = ? WHERE target = ?",
            (self._reply(forged), self.second.event_id),
        )
        db.commit()
        db.close()
        self.get_failure(apply_plan(self.hs, plan, fill), RepairRefused)
        self.assertEqual(self.get_success(make_plan(self.hs, fill))["rooms"], {})
        self.assertNotEqual(self._state(self.after), self.right)

    def test_no_repair_which_needs_an_event_we_do_not_have(self) -> None:
        """The state may only have events which are in the store."""
        self.hidden.add(self.join.event_id)
        self._serve("remote", self.first, self.second, self.join)
        self._serve_keys()
        gaps = self._gaps(["remote"])
        self._fetch(gaps)
        self.assertEqual(self._check(gaps)["could be worked out"], 1)
        plan = self.get_success(make_plan(self.hs, self._evidence(gaps)))
        self.assertEqual(plan["rooms"], {})

    def test_does_not_rely_on_disputed_verdict(self) -> None:
        """An event may be stored as accepted, but not pass the checks now. What
        follows from that is not proven, also not across events which were missing."""
        self._serve("remote", self.first, self.second)
        self._serve_keys()
        gaps = self._gaps(["remote"])
        self.assertEqual(self._fetch(gaps)["found"], 2)
        real = Room.check_auth

        def check_auth(room: Room, event: EventBase, before: int | None) -> str:
            if event.event_id == self.join.event_id:
                return "not allowed"
            return real(room, event, before)

        with mock.patch.object(Room, "check_auth", check_auth):
            self.assertEqual(self._check(gaps)["could be worked out"], 0)
        self.assertEqual(self._check(gaps)["could be worked out"], 1)

    def test_only_contacts_listed_servers(self) -> None:
        self._serve("remote", self.first, self.second)
        gaps = self._gaps([])
        self.get_failure(fetch(self.hs, gaps, self._answers(), 9), ValueError)
        self.assertEqual(self.servers.requests, [])
        # The keys would have to come from `remote`, or a notary.
        self._serve("other", self.first, self.second)
        gaps = self._gaps(["other"])
        self.assertEqual(self._fetch(gaps)["found"], 0)
        self.assertEqual({server for server, _ in self.servers.requests}, {"other"})
        self.assertEqual(
            self._check(gaps)["answers"], {"right event, signature not verified": 1}
        )
        fetcher = Fetcher(self.hs, gaps, self._answers())
        self.get_failure(fetcher._ask("remote", "event", "$x", "/x"), ValueError)

    def test_asks_others_and_continues(self) -> None:
        self._serve_keys()
        self.servers.replies["busy", self.second.event_id] = 429
        self.servers.replies["down", self.second.event_id] = OSError("refused")
        self._serve("remote", self.second)
        gaps = self._gaps(["empty", "busy", "down", "remote"])
        # Stop after the first one.
        self.assertEqual(
            self._fetch(gaps, max_events=1),
            {"asked for": 1, "found": 1, "still missing": 1},
        )
        self.assertEqual(
            self._check(gaps)["answers"],
            {"not found": 1, "too many requests": 1, "no answer": 1, "verified": 1},
        )
        self.assertEqual(self._check(gaps)["could be worked out"], 0)

        self.servers.requests.clear()
        self._serve("busy", self.first)
        self.assertEqual(self._fetch(gaps)["found"], 2)
        # What was found is not asked for again.
        self.assertEqual(
            self.servers.requests,
            [("empty", self.first.event_id), ("busy", self.first.event_id)],
        )

    def test_leaves_busy_servers_alone(self) -> None:
        self._serve_keys()
        self.servers.replies["busy", self.second.event_id] = 429
        self._serve("remote", self.first, self.second)
        self._serve("busy", self.first)
        gaps = self._gaps(["busy", "remote"])
        self.assertEqual(self._fetch(gaps)["found"], 2)
        self.assertNotIn(("busy", self.first.event_id), self.servers.requests)
        (answer,) = (a for a in self._answers().get("event") if a.server == "busy")
        self.assertEqual((answer.status, answer.body), (429, b'{"errcode":"M_X"}'))

    def test_replaced_key_with_same_id(self) -> None:
        """A server which lost its key can use its ID for another one."""
        self._serve("remote", self.first, self.second)
        new = generate_signing_key("1")
        self._serve_keys(new)
        gaps = self._gaps(["remote"], ["notary", "stranger"])
        old = json.dumps({"server_keys": [self._key_document(self.key)]}).encode()

        # Anyone could have made this up.
        self.servers.replies["stranger", "remote"] = old
        self.assertEqual(self._fetch(gaps)["found"], 0)
        self.assertEqual(
            self._check(gaps)["answers"], {"right event, signature not verified": 1}
        )

        # A notary which saw the old key. The answers received before count now.
        self.servers.replies["notary", "remote"] = old
        self.assertEqual(self._fetch(gaps)["found"], 2)
        self.assertEqual(self._check(gaps)["could be worked out"], 1)

    def test_key_history_windows(self) -> None:
        """A retired key still verifies history, but not events after its expiry."""
        old = generate_signing_key("0")
        new = generate_signing_key("1")
        first = self._remote(
            "m.room.message",
            {"body": "old", "msgtype": "m.text"},
            signing_key=old,
        )
        expired = first.origin_server_ts + 500
        document = self._key_document(new, old=[(old, expired)])
        keys = SavedKeys(self.hs)
        self.assertTrue(
            self.get_success(
                keys.add(
                    Answer(
                        "remote",
                        "keys",
                        "remote",
                        self.clock.time_msec(),
                        200,
                        json.dumps(document).encode(),
                    )
                )
            )
        )
        self.get_success(
            keys.verify_event_for_server("remote", first, first.origin_server_ts)
        )

        # Advance past the old key's expiry.
        self.reactor.advance(2)
        second = self._remote(
            "m.room.message",
            {"body": "later", "msgtype": "m.text"},
            signing_key=old,
        )
        self.assertGreater(second.origin_server_ts, expired)
        self.get_failure(
            keys.verify_event_for_server("remote", second, second.origin_server_ts),
            ValueError,
        )
        # The replacement key remains valid for events after the retirement.
        current = self._remote(
            "m.room.message", {"body": "new", "msgtype": "m.text"}, signing_key=new
        )
        self.get_success(
            keys.verify_event_for_server("remote", current, current.origin_server_ts)
        )

    def test_bad_key_documents_and_limits(self) -> None:
        keys = SavedKeys(self.hs)
        now = self.clock.time_msec()
        good = self._key_document(self.key)
        other = generate_signing_key("1")
        wrong_signature = sign_json(
            {k: v for k, v in good.items() if k != "signatures"}, "remote", other
        )
        active_many = {
            "server_name": "remote",
            "verify_keys": {
                f"ed25519:{i}": {
                    "key": encode_verify_key_base64(get_verify_key(self.key))
                }
                for i in range(MAX_ACTIVE_VERIFY_KEYS_PER_RESPONSE + 1)
            },
            "old_verify_keys": {},
            "valid_until_ts": now + 1_000_000,
        }
        old_many = {
            "server_name": "remote",
            "verify_keys": {
                "ed25519:1": {"key": encode_verify_key_base64(get_verify_key(self.key))}
            },
            "old_verify_keys": {
                f"ed25519:{i}": {
                    "key": encode_verify_key_base64(get_verify_key(self.key)),
                    "expired_ts": now,
                }
                for i in range(MAX_OLD_VERIFY_KEYS_PER_RESPONSE + 1)
            },
            "valid_until_ts": now + 1_000_000,
        }
        cases = [
            b"{",
            b'{"server_name":"remote","server_name":"remote"}',
            json.dumps(wrong_signature).encode(),
            json.dumps(active_many).encode(),
            json.dumps(old_many).encode(),
        ]
        for body in cases:
            self.assertFalse(
                self.get_success(
                    keys.add(Answer("remote", "keys", "remote", now, 200, body))
                )
            )
        # A key document for a different server is never stored under this target.
        self.assertFalse(
            self.get_success(
                keys.add(
                    Answer(
                        "remote",
                        "keys",
                        "other",
                        now,
                        200,
                        json.dumps(good).encode(),
                    )
                )
            )
        )
        # A notary answer with a malformed server_keys field is refused.
        self.assertFalse(
            self.get_success(
                keys.add(
                    Answer(
                        "notary",
                        "keys",
                        "remote",
                        now,
                        200,
                        b'{"server_keys": "not a list"}',
                    )
                )
            )
        )

    def test_request_timeout_is_recorded(self) -> None:
        self.servers.replies["remote", self.second.event_id] = TimeoutError("slow")
        gaps = self._gaps(["remote"])
        result = self._fetch(gaps, max_events=1)
        self.assertEqual(result["found"], 0)
        self.assertIn(REQUEST_TIMEOUT_MS, self.servers.timeouts)
        (answer,) = self._answers().get("event", self.second.event_id)
        self.assertEqual(answer.status, None)
        self.assertIn("TimeoutError", answer.error)

    def test_answers(self) -> None:
        keys = SavedKeys(self.hs)
        document = json.dumps(self._key_document(self.key)).encode()
        self.assertTrue(
            self.get_success(
                keys.add(Answer("remote", "keys", "remote", 1, 200, document))
            )
        )
        good = self._pdu(self.first)
        redacted = prune_event(self.first).get_pdu_json()
        redacted["signatures"] = good["signatures"]
        unsigned = {**good, "signatures": {}}
        changed: Callable[..., JsonDict] = lambda **fields: {**good, **fields}
        cases: list[tuple[int | None, bytes, str]] = [
            (200, self._reply(good), "verified"),
            (200, self._reply(redacted), "verified, redacted copy"),
            (
                200,
                self._reply(changed(content={"body": "other", "msgtype": "m.text"})),
                "verified, redacted copy",
            ),
            (200, self._reply(self._pdu(self.second)), "another event"),
            (200, self._reply(changed(depth=good["depth"] + 1)), "another event"),
            (
                200,
                self._reply(self._pdu(self.first, generate_signing_key("1"))),
                "right event, signature not verified",
            ),
            (200, self._reply(unsigned), "right event, signature not verified"),
            (200, self._reply(), "unreadable"),
            (200, self._reply(good, good), "unreadable"),
            (200, b"{", "unreadable"),
            (200, b"[]", "unreadable"),
            (200, b'{"pdus": [], "pdus": []}', "unreadable"),
            (200, self._reply({"type": "m.room.message"}), "unreadable"),
            (404, b"", "not found"),
            (429, b"", "too many requests"),
            (403, b"", "refused"),
            (502, b"", "no answer"),
            (None, b"", "no answer"),
        ]
        for status, body, expected in cases:
            answer = Answer("any", "event", self.first.event_id, 1, status, body)
            checked = self.get_success(
                check_answer(answer, self.room_id, self.first.room_version, keys)
            )
            self.assertEqual(checked.result, expected, body)
            if checked.event is not None:
                self.assertEqual(checked.event.event_id, self.first.event_id)
                self.assertNotEqual(checked.event.content.get("body"), "other")

    def test_key_has_to_be_valid_for_the_time_of_the_event(self) -> None:
        sent = self.first.origin_server_ts
        body = self._reply(self._pdu(self.first))
        answer = Answer("any", "event", self.first.event_id, 1, 200, body)
        current = generate_signing_key("2")

        def replaced(expired: int) -> JsonDict:
            """The server's keys, after it replaced the one it signed with."""
            document = self._key_document(current)
            document.pop("signatures")
            key = encode_verify_key_base64(get_verify_key(self.key))
            document["old_verify_keys"] = {
                "ed25519:1": {"key": key, "expired_ts": expired}
            }
            return sign_json(document, "remote", current)

        def valid_until(time: int) -> JsonDict:
            document = {**self._key_document(self.key), "valid_until_ts": time}
            document.pop("signatures")
            return sign_json(document, "remote", self.key)

        not_verified = "right event, signature not verified"
        for document, expected in (
            (valid_until(sent - 1), not_verified),
            (valid_until(sent), "verified"),
            (replaced(sent - 1), not_verified),
            (replaced(sent), "verified"),
        ):
            keys = SavedKeys(self.hs)
            raw = json.dumps(document).encode()
            self.get_success(keys.add(Answer("remote", "keys", "remote", 1, 200, raw)))
            checked = self.get_success(
                check_answer(answer, self.room_id, self.first.room_version, keys)
            )
            self.assertEqual(checked.result, expected, document)

    def test_malformed_keys(self) -> None:
        keys = SavedKeys(self.hs)
        good = self._key_document(self.key)
        nested = b"[" * 100_000 + b"]" * 100_000
        bodies: list[Any] = [
            b"",
            b"\xff",
            nested,
            [],
            None,
            {},
            {**good, "server_name": "other"},
            {**good, "signatures": {}},
            {**good, "signatures": None},
            {**good, "verify_keys": None},
            {**good, "verify_keys": {"ed25519:1": {"key": 1}}},
            {**good, "verify_keys": {"ed25519:1": {"key": "AAAA"}}},
            {**good, "old_verify_keys": []},
            {**good, "valid_until_ts": "soon"},
        ]
        for body in bodies:
            raw = body if isinstance(body, bytes) else json.dumps(body).encode()
            for server, wrapped in (
                ("remote", raw),
                ("notary", raw),
                ("notary", b'{"server_keys": [' + raw + b"]}"),
            ):
                answer = Answer(server, "keys", "remote", 1, 200, wrapped)
                self.assertFalse(self.get_success(keys.add(answer)), wrapped[:200])

    def test_gives_up_on_a_server_which_does_not_answer(self) -> None:
        self.servers.replies["remote", "$x"] = TimeoutError("too slow")
        self.servers.replies["remote", "$y"] = 502
        fetcher = Fetcher(self.hs, self._gaps(["remote", "other"]), self._answers())
        for target in ("$x", "$y", "$x"):
            self.assertTrue(fetcher._available("remote"))
            self.get_success(fetcher._ask("remote", "event", target, f"/{target}"))
        self.assertFalse(fetcher._available("remote"))
        self.assertTrue(fetcher._available("other"))
        # These are temporary, so another run asks again.
        self.assertEqual(
            [a.status for a in self._answers().get("event")], [None, 502, None]
        )

    def test_keeps_answer_as_received(self) -> None:
        body = b'{ "not":"canonical" ,"pdus":[] }'
        self.servers.replies["remote", self.second.event_id] = body
        self._fetch(self._gaps(["remote"]))
        (answer,) = self._answers().get("event", self.second.event_id)
        self.assertEqual((answer.body, answer.status), (body, 200))
        self.assertEqual(os.stat(self.path).st_mode & 0o777, 0o600)


class RawBodyTestCase(unittest.HomeserverTestCase):
    """The real client, up to the connection."""

    def _get(self, response: bytes) -> "defer.Deferred[bytes]":
        d = defer.ensureDeferred(
            # Without TLS.
            MatrixFederationHttpClient(self.hs, None).get_json(
                "testserv:8008",
                "/x",
                ignore_backoff=True,
                backoff_on_failure=False,
                parser=gap_fill._RawBody(),
            )
        )
        self.pump()
        client = self.reactor.tcpClients[-1][2].buildProtocol(None)
        assert client is not None
        client.makeConnection(StringTransport())
        client.dataReceived(response)
        self.pump()
        return d

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.reactor.lookups["testserv"] = "1.2.3.4"

    def test_body(self) -> None:
        d = self._get(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
            b'Content-Length: 9\r\n\r\n{ "a":1 }'
        )
        self.assertEqual(self.successResultOf(d), b'{ "a":1 }')

    def test_error_body(self) -> None:
        d = self._get(
            b"HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\n"
            b'Content-Length: 9\r\n\r\n{ "e":1 }'
        )
        error = self.failureResultOf(d, HttpResponseException).value
        self.assertEqual((error.code, error.response), (404, b'{ "e":1 }'))

    def test_rate_limited_server_is_not_asked_again(self) -> None:
        answers = Answers(self.mktemp())
        self.addCleanup(answers.close)
        fetcher = Fetcher(
            self.hs,
            {
                "key_servers": [],
                "rooms": {"!room:test": {"servers": ["testserv:8008"]}},
            },
            answers,
        )
        client = MatrixFederationHttpClient(self.hs, None)
        client.max_short_retries = 0
        fetcher._client = client
        d = defer.ensureDeferred(fetcher._ask("testserv:8008", "event", "$event", "/x"))
        self.pump()
        protocol = self.reactor.tcpClients[-1][2].buildProtocol(None)
        assert protocol is not None
        protocol.makeConnection(StringTransport())
        body = b'{"errcode":"M_LIMIT_EXCEEDED"}'
        protocol.dataReceived(
            b"HTTP/1.1 429 Too Many Requests\r\n"
            b"Content-Type: application/json\r\n"
            + f"Content-Length: {len(body)}\r\n\r\n".encode("ascii")
            + body
        )
        self.pump()
        answer = self.successResultOf(d)
        self.assertEqual((answer.status, answer.body), (429, body))
        self.assertFalse(fetcher._available("testserv:8008"))
        before = len(self.reactor.tcpClients)
        self.assertFalse(self.get_success(fetcher._ask_for_keys(["testserv:8008"])))
        self.assertEqual(len(self.reactor.tcpClients), before)
