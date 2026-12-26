#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

"""Ask other servers for events missing from a room's history, and keep the answers.

    python -m synapse._scripts.event_gap_fill --config homeserver.yaml gaps GAPS
    python -m synapse._scripts.event_gap_fill --config homeserver.yaml fetch GAPS ANSWERS \\
        --contact-other-servers
    python -m synapse._scripts.event_gap_fill --config homeserver.yaml check GAPS ANSWERS

`gaps` lists the events which keep `event_states.py` from working out the state of
events proven to be wrong. `fetch` asks for them, and for what is missing before those.
It only contacts the servers which someone wrote under `servers` and `key_servers` in
that file: `gaps` leaves both empty, and only suggests some.

ANSWERS is a separate SQLite file, which gets every answer as it was received. Whether
to believe one is worked out from the file each time. An event has to have the ID which
was asked for and valid signatures; there is no way to accept one without. The state
is never taken from another server.

`check` contacts nobody. It says what was found, and which states could be worked out
with it. This only reports. To use the verified events as evidence for a repair, give
both files to `event_state_repair.py`. Nothing here saves them in the homeserver.
"""

import argparse
import json
import logging
import os
import sqlite3
import urllib.parse
from collections import Counter, deque
from collections.abc import Collection, Iterable
from typing import Any, cast

import attr
import yaml
from signedjson.key import encode_verify_key_base64
from signedjson.sign import SignatureVerifyException, verify_signed_json

from twisted.internet import defer

from synapse._scripts.event_state_repair import Fill, _load, write_plan
from synapse._scripts.event_states import ResolverErrors, Room, Stored
from synapse._scripts.state_repair import RepairHomeserver, reactor
from synapse.api.errors import HttpResponseException, RequestSendFailed, SynapseError
from synapse.api.room_versions import (
    EventFormatVersions,
    RoomVersion,
)
from synapse.config.homeserver import HomeServerConfig
from synapse.crypto.event_signing import check_event_content_hash
from synapse.crypto.keyring import (
    BANNED_SERVER_SIGNING_KEYS,
    BaseV2KeyFetcher,
    Keyring,
    VerifyJsonRequest,
)
from synapse.events import EventBase
from synapse.events.utils import prune_event
from synapse.federation.federation_base import (
    InvalidEventSignatureError,
    _check_sigs_on_pdu,
    event_from_pdu_json,
)
from synapse.http.matrixfederationclient import ByteParser
from synapse.server import HomeServer
from synapse.storage.keys import FetchKeyResult, merge_fetch_key_results
from synapse.types import JsonDict, get_domain_from_id

logger = logging.getLogger("synapse_event_gap_fill")

GAPS_VERSION = 1
REQUEST_TIMEOUT_MS = 15_000
# A server which fails this often in a row is left alone until the next run.
MAX_FAILURES = 3

EVENT, KEYS = "event", "keys"

# What an answer is worth.
VERIFIED = "verified"
VERIFIED_REDACTED = "verified, redacted copy"
BAD_SIGNATURE = "right event, signature not verified"
WRONG_EVENT = "another event"
UNREADABLE = "unreadable"
NOT_FOUND = "not found"
BUSY = "too many requests"
FAILED = "no answer"
REFUSED = "refused"

GOOD = (VERIFIED, VERIFIED_REDACTED)
# Worth asking the same server for again, in another run.
TEMPORARY = (BUSY, FAILED)


@attr.s(slots=True, frozen=True, auto_attribs=True)
class Answer:
    server: str
    kind: str
    # The event ID, or the server whose keys were asked for.
    target: str
    received_ts: int
    # `None` if there was no HTTP response.
    status: int | None
    body: bytes
    error: str = ""


class Answers:
    """Every answer received so far. Nothing is ever changed or removed."""

    def __init__(self, path: str) -> None:
        # Only this user may read it.
        os.close(os.open(path, os.O_RDWR | os.O_CREAT, 0o600))
        self._db = sqlite3.connect(path)
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS answers (id INTEGER PRIMARY KEY,"
            " server TEXT NOT NULL, kind TEXT NOT NULL, target TEXT NOT NULL,"
            " received_ts INTEGER NOT NULL, status INTEGER, body BLOB NOT NULL,"
            " error TEXT NOT NULL)"
        )
        self._db.commit()

    def add(self, answer: Answer) -> None:
        self._db.execute(
            "INSERT INTO answers (server, kind, target, received_ts, status, body,"
            " error) VALUES (?, ?, ?, ?, ?, ?, ?)",
            attr.astuple(answer),
        )
        self._db.commit()

    def get(self, kind: str, target: str | None = None) -> list[Answer]:
        rows = self._db.execute(
            "SELECT server, kind, target, received_ts, status, body, error"
            " FROM answers WHERE kind = ? AND (? IS NULL OR target = ?) ORDER BY id",
            (kind, target, target),
        )
        return [Answer(*row) for row in rows]

    def close(self) -> None:
        self._db.close()


class _RawBody(ByteParser[bytes]):
    CONTENT_TYPE = "application/json"
    MAX_RESPONSE_SIZE = 10 * 1024 * 1024

    def __init__(self) -> None:
        self._parts: list[bytes] = []

    def write(self, data: bytes) -> int:
        self._parts.append(data)
        return len(data)

    def finish(self) -> bytes:
        return b"".join(self._parts)


def _loads(body: bytes) -> Any:
    """Parse JSON in which no object has the same key twice."""

    def unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("an object has the same key twice")
        return result

    return json.loads(body.decode("utf-8"), object_pairs_hook=unique)


class SavedKeys:
    """Checks signatures with the keys in the answers, and those the server has.

    Unlike `Keyring` this never contacts anyone and never saves anything.
    """

    def __init__(self, hs: HomeServer) -> None:
        self._known = hs.get_datastores().main
        self._own = hs.get_keyring()._local_verify_keys
        self._mine = hs.is_mine_server_name
        self._notaries = {s.server_name: s for s in hs.config.key.key_servers}
        self._keys: dict[tuple[str, str], FetchKeyResult] = {}
        # What `process_v2_response` saves its result in.
        self.store = self
        # The servers whose signatures could not be verified.
        self.wanted: set[str] = set()

    async def store_server_keys_response(
        self, *, verify_keys: dict[str, FetchKeyResult], **_: Any
    ) -> dict[str, FetchKeyResult]:
        return verify_keys

    async def add(self, answer: Answer) -> bool:
        """Use the keys in an answer. Returns whether there were any."""
        if answer.status != 200:
            return False
        try:
            document = _loads(answer.body)
            payloads = [document]
            # Anyone can make up a key for another server and sign it with that.
            if answer.server != answer.target:
                notary = self._notaries.get(answer.server)
                if notary is None:
                    return False
                payloads = document["server_keys"]
        except (ValueError, KeyError, TypeError, RecursionError) as e:
            logger.warning("Unreadable keys from %s: %s", answer.server, e)
            return False
        added = False
        for payload in payloads:
            try:
                if payload["server_name"] != answer.target:
                    continue
                if answer.server != answer.target and notary and notary.verify_keys:
                    self._check_notary(payload, answer.server, notary.verify_keys)
                keys = await BaseV2KeyFetcher.process_v2_response(
                    cast(Any, self), answer.server, payload, answer.received_ts
                )
            except Exception as e:
                logger.warning(
                    "Bad keys for %s from %s: %s", answer.target, answer.server, e
                )
                continue
            for key_id, key in keys.items():
                old = self._keys.get((answer.target, key_id))
                self._keys[answer.target, key_id] = (
                    merge_fetch_key_results(old, key) if old else key
                )
                added = True
        return added

    @staticmethod
    def _check_notary(payload: JsonDict, server: str, keys: dict[str, Any]) -> None:
        for key_id in payload["signatures"].get(server, ()):
            if key_id in keys:
                verify_signed_json(payload, server, keys[key_id])
                return
        raise ValueError("not signed by a key we have for the notary")

    async def verify_event_for_server(
        self, server_name: str, event: EventBase, validity_time: int
    ) -> None:
        """As in `Keyring`, which `_check_sigs_on_pdu` expects."""
        request = VerifyJsonRequest.from_event(server_name, event, validity_time)
        known = await self._known.get_server_keys_json(
            [(server_name, key_id) for key_id in request.key_ids]
        )
        content = request.get_json_object()
        verified, tried = False, 0
        for key_id in request.key_ids:
            sources = [
                self._own.get(key_id) if self._mine(server_name) else None,
                known.get((server_name, key_id)),
                self._keys.get((server_name, key_id)),
            ]
            for key in sources:
                for candidate, valid_until in key.candidates() if key else ():
                    if valid_until < validity_time:
                        continue
                    tried += 1
                    try:
                        verify_signed_json(content, server_name, candidate)
                    except SignatureVerifyException:
                        continue
                    if (
                        encode_verify_key_base64(candidate)
                        in BANNED_SERVER_SIGNING_KEYS
                    ):
                        raise ValueError(f"signed by a banned key of {server_name}")
                    verified = True
        if not verified:
            self.wanted.add(server_name)
            ids = ", ".join(request.key_ids)
            raise ValueError(
                f"{tried} keys known as {ids} do not fit"
                if tried
                else f"no key known as {ids} for that time"
            )


@attr.s(slots=True, frozen=True, auto_attribs=True)
class Checked:
    result: str
    event: EventBase | None = None
    reason: str = ""


async def check_answer(
    answer: Answer, room_id: str, version: RoomVersion, keys: SavedKeys
) -> Checked:
    """What an answer to a request for an event is worth."""
    if answer.status is None:
        return Checked(FAILED, reason=answer.error)
    if answer.status == 429:
        return Checked(BUSY)
    if answer.status == 404:
        return Checked(NOT_FOUND)
    if answer.status >= 500:
        return Checked(FAILED, reason=f"HTTP {answer.status}")
    if answer.status != 200:
        return Checked(REFUSED, reason=f"HTTP {answer.status}")
    try:
        (pdu,) = _loads(answer.body)["pdus"]
        event = event_from_pdu_json(pdu, version)
        # This is the hash of the event, so nobody can make another one with it.
        event_id, event_room = event.event_id, event.room_id
        # Used below, and by those who read the event later.
        event.auth_event_ids(), event.prev_event_ids(), get_domain_from_id(event.sender)
    except Exception as e:
        return Checked(UNREADABLE, reason=f"{type(e).__name__}: {e}")
    if event_id != answer.target or event_room != room_id:
        return Checked(WRONG_EVENT, reason=f"{event_id} in {event_room}")
    try:
        await _check_sigs_on_pdu(cast(Keyring, keys), version, event)
    except (InvalidEventSignatureError, SynapseError, TypeError, ValueError) as e:
        # The latter are for what other servers can put in the wrong form.
        return Checked(BAD_SIGNATURE, reason=str(e))
    if check_event_content_hash(event):
        return Checked(VERIFIED, event)
    # Only what the ID and the signature cover can be relied on.
    return Checked(VERIFIED_REDACTED, prune_event(event))


class Gaps:
    """The history of a room, with the events in the answers."""

    def __init__(self, room: Room, waiting: Iterable[str]) -> None:
        self.room = room
        self.waiting = [e for e in waiting if e in room.stored]
        self.found: dict[str, EventBase] = {}

    def _before(self, event_id: str) -> list[str] | None:
        stored = self.room.stored.get(event_id)
        event = stored.event if stored else self.found.get(event_id)
        if event is None:
            return None
        return [*event.prev_event_ids(), *event.auth_event_ids()]

    def missing(self) -> list[str]:
        """What is missing from the history of the waiting events, nearest first."""
        todo, seen = deque(self.waiting), set(self.waiting)
        missing = []
        while todo:
            event_id = todo.popleft()
            before = self._before(event_id)
            if before is None:
                missing.append(event_id)
                continue
            for other in before:
                if other not in seen:
                    seen.add(other)
                    todo.append(other)
        return missing

    def filled(self) -> Room:
        """A copy of the room which has the events found."""
        room = Room(self.room.room_id, self.room.version, self.room.states)
        room.stored = dict(self.room.stored)
        for event_id, event in self.found.items():
            room.stored[event_id] = Stored(
                event=event,
                number=room.states.number(event_id),
                outlier=False,
                rejected=False,
                live=False,
                received=0,
                parents=list(dict.fromkeys(event.prev_event_ids())),
            )
        room.prepare()
        return room


def _supported(room: Room) -> bool:
    """Whether the ID of an event says what is in it."""
    return room.version.event_format != EventFormatVersions.ROOM_V1_V2


def waiting_events(room: Room) -> list[str]:
    """Events whose state is wrong, but which have gaps. The room must be recomputed."""
    return [
        event_id
        for event_id, result in room.results.items()
        if result.evidence.startswith("proven") and result.basis != "complete"
    ]


async def find_gaps(hs: HomeServer) -> JsonDict:
    store = hs.get_datastores().main
    rooms, _ = await _load(hs, None)
    found: JsonDict = {}
    for room in rooms:
        room.recompute_all()
        waiting = waiting_events(room)
        if not waiting or not _supported(room):
            continue
        missing = Gaps(room, waiting).missing()
        wanted = set(missing)
        # Those which sent the events after a gap had what is before them.
        senders = Counter(
            get_domain_from_id(stored.event.sender)
            for stored in room.stored.values()
            if not wanted.isdisjoint(stored.parents)
        )
        hosts = await store.get_current_hosts_in_room_ordered(room.room_id)
        suggested = dict.fromkeys([*(s for s, _ in senders.most_common()), *hosts])
        found[room.room_id] = {
            "version": room.version.identifier,
            "waiting": waiting,
            "missing": missing,
            "suggested_servers": [
                s for s in suggested if not hs.is_mine_server_name(s)
            ],
            "servers": [],
        }
    return {
        "version": GAPS_VERSION,
        "suggested_key_servers": [s.server_name for s in hs.config.key.key_servers],
        "key_servers": [],
        "rooms": found,
    }


def _check_version(gaps: JsonDict) -> None:
    if gaps.get("version") != GAPS_VERSION:
        raise ValueError("the list of gaps was written by another version of this tool")


async def _load_gaps(hs: HomeServer, gaps: JsonDict) -> list[Gaps]:
    _check_version(gaps)
    if not gaps["rooms"]:
        return []
    rooms, _ = await _load(hs, list(gaps["rooms"]))
    return [
        Gaps(room, gaps["rooms"][room.room_id]["waiting"])
        for room in rooms
        if _supported(room)
    ]


async def _use_answers(room: Gaps, answers: Answers, keys: SavedKeys) -> Counter[str]:
    """Add the verified events to the room. Returns how many answers of each kind."""
    results: Counter[str] = Counter()
    seen: set[str] = set()
    # Each event found can name more.
    while new := [i for i in room.missing() if i not in seen]:
        for event_id in new:
            seen.add(event_id)
            for answer in answers.get(EVENT, event_id):
                checked = await check_answer(
                    answer, room.room.room_id, room.room.version, keys
                )
                results[checked.result] += 1
                if checked.result in GOOD:
                    assert checked.event is not None
                    old = room.found.get(event_id)
                    # Prefer a copy which is not redacted.
                    if old is None or checked.result == VERIFIED:
                        room.found[event_id] = checked.event
    return results


class Fetcher:
    """Asks the servers in the list of gaps, and no others."""

    def __init__(self, hs: HomeServer, gaps: JsonDict, answers: Answers) -> None:
        self._client = hs.get_federation_http_client()
        self._clock = hs.get_clock()
        self._mine = hs.is_mine_server_name
        self._gaps = gaps
        self._answers = answers
        self._keys = SavedKeys(hs)
        self._allowed: set[str] = set(gaps["key_servers"])
        for room in gaps["rooms"].values():
            self._allowed.update(room["servers"])
        self._failures: Counter[str] = Counter()
        self._asked_keys: set[str] = set()
        self.requests = 0

    def _available(self, server: str) -> bool:
        return self._failures[server] < MAX_FAILURES

    async def _ask(self, server: str, kind: str, target: str, path: str) -> Answer:
        if server not in self._allowed or self._mine(server):
            raise ValueError(f"{server} is not one of the servers to contact")
        self.requests += 1
        status: int | None = None
        body, error = b"", ""
        try:
            body = await self._client.get_json(
                server,
                path,
                timeout=REQUEST_TIMEOUT_MS,
                ignore_backoff=True,
                backoff_on_failure=False,
                parser=_RawBody(),
            )
            status = 200
        except Exception as e:
            # The client wraps the replies after which it can try again.
            reply = e.inner_exception if isinstance(e, RequestSendFailed) else e
            if isinstance(reply, HttpResponseException):
                status, body, error = reply.code, reply.response or b"", reply.msg
            else:
                error = f"{type(e).__name__}: {e}"
        answer = Answer(
            server, kind, target, self._clock.time_msec(), status, body, error
        )
        # Before anything reads it.
        self._answers.add(answer)
        if status == 429:
            self._failures[server] = MAX_FAILURES
        elif status is None or status >= 500:
            self._failures[server] += 1
        else:
            self._failures[server] = 0
        return answer

    async def _ask_for_keys(self, servers: Collection[str]) -> bool:
        """Get the keys of servers. Returns whether there are any new ones."""
        added = False
        for server in sorted(set(servers) - self._asked_keys):
            self._asked_keys.add(server)
            quoted = urllib.parse.quote(server, safe="")
            for source in dict.fromkeys([server, *self._gaps["key_servers"]]):
                if source not in self._allowed or not self._available(source):
                    continue
                path = (
                    "/_matrix/key/v2/server"
                    if source == server
                    else f"/_matrix/key/v2/query/{quoted}"
                )
                added |= await self._keys.add(
                    await self._ask(source, KEYS, server, path)
                )
        return added

    async def _fetch_event(self, room: Gaps, event_id: str) -> bool:
        """Ask for one event until there is a good copy. Returns whether there is."""

        async def check(answer: Answer) -> Checked:
            self._keys.wanted.clear()
            args = (answer, room.room.room_id, room.room.version, self._keys)
            checked = await check_answer(*args)
            if checked.result == BAD_SIGNATURE and await self._ask_for_keys(
                set(self._keys.wanted)
            ):
                checked = await check_answer(*args)
            if checked.event is not None:
                room.found[event_id] = checked.event
            return checked

        asked = set()
        for answer in self._answers.get(EVENT, event_id):
            checked = await check(answer)
            if checked.result in GOOD:
                return True
            if checked.result not in TEMPORARY:
                asked.add(answer.server)
        path = f"/_matrix/federation/v1/event/{urllib.parse.quote(event_id, safe='')}"
        for server in self._gaps["rooms"][room.room.room_id]["servers"]:
            if server in asked or not self._available(server):
                continue
            checked = await check(await self._ask(server, EVENT, event_id, path))
            if checked.result in GOOD:
                return True
        return False

    async def run(self, rooms: Collection[Gaps], max_events: int) -> JsonDict:
        for answer in self._answers.get(KEYS):
            await self._keys.add(answer)
        summary: JsonDict = {}
        left = max_events
        for room in rooms:
            tried: set[str] = set()
            while left > 0:
                # The events found can name more which are missing.
                todo = [i for i in room.missing() if i not in tried][:left]
                if not todo:
                    break
                for event_id in todo:
                    tried.add(event_id)
                    left -= 1
                    await self._fetch_event(room, event_id)
            summary[room.room.room_id] = {
                "asked for": len(tried),
                "found": len(room.found),
                "still missing": len(room.missing()),
            }
        return {"requests": self.requests, "rooms": summary}


async def fetch(
    hs: HomeServer, gaps: JsonDict, answers: Answers, max_events: int
) -> JsonDict:
    if not any(room["servers"] for room in gaps["rooms"].values()):
        raise ValueError("no `servers` to contact are in the list of gaps")
    rooms = await _load_gaps(hs, gaps)
    return await Fetcher(hs, gaps, answers).run(rooms, max_events)


async def check(hs: HomeServer, gaps: JsonDict, answers: Answers) -> JsonDict:
    """What was found, and what can be worked out with it."""
    keys = SavedKeys(hs)
    for answer in answers.get(KEYS):
        await keys.add(answer)
    summary: JsonDict = {}
    for room in await _load_gaps(hs, gaps):
        results = await _use_answers(room, answers, keys)
        filled = room.filled()
        filled.recompute_all()
        solved = [
            event_id
            for event_id in room.waiting
            if filled.results[event_id].basis == "complete"
            and filled.results[event_id].support in ("proven", "inherited")
        ]
        summary[room.room.room_id] = {
            "answers": dict(results),
            "events found": len(room.found),
            "still missing": len(room.missing()),
            "waiting": len(room.waiting),
            "could be worked out": len(solved),
            "of these, with another verdict": sum(
                filled.results[i].rejected != filled.stored[i].rejected for i in solved
            ),
        }
    return summary


def read_evidence(hs: HomeServer, gaps_path: str, answers_path: str) -> Fill:
    """How to add the events in the answers, which are verified again, to rooms."""

    async def fill(rooms: list[Room]) -> list[Room]:
        with open(gaps_path, encoding="utf-8") as f:
            gaps = json.load(f)
        _check_version(gaps)
        if not os.path.exists(answers_path):
            raise ValueError(f"{answers_path} does not exist")
        answers = Answers(answers_path)
        try:
            keys = SavedKeys(hs)
            for answer in answers.get(KEYS):
                await keys.add(answer)
            result = []
            for room in rooms:
                if room.room_id not in gaps["rooms"] or not _supported(room):
                    result.append(room)
                    continue
                gap = Gaps(room, gaps["rooms"][room.room_id]["waiting"])
                await _use_answers(gap, answers, keys)
                result.append(gap.filled())
            return result
        finally:
            answers.close()

    return fill


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ask other servers for events missing from a room's history."
    )
    parser.add_argument("--config", type=argparse.FileType("r"), required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("gaps", help="List what is missing.")
    command.add_argument("gaps", help="The file to write.")
    command = commands.add_parser("fetch", help="Ask the servers in GAPS.")
    command.add_argument("gaps")
    command.add_argument("answers")
    command.add_argument("--contact-other-servers", action="store_true")
    command.add_argument("--max-events", type=int, default=1000)
    command = commands.add_parser("check", help="Say what the answers are worth.")
    command.add_argument("gaps")
    command.add_argument("answers")
    args = parser.parse_args()
    if args.command == "fetch" and not args.contact_other_servers:
        parser.error("fetch requires --contact-other-servers")
    if args.command == "check" and not os.path.exists(args.answers):
        parser.error(f"{args.answers} does not exist")
    logging.basicConfig(level=logging.WARNING)
    logging.getLogger("synapse.state.v2").addHandler(ResolverErrors(logging.ERROR))

    config = HomeServerConfig()
    config.parse_config_dict(yaml.safe_load(args.config), "", "")
    hs = RepairHomeserver(config)
    hs.setup()

    failure: list[str] = []

    async def run_command() -> JsonDict:
        if args.command == "gaps":
            gaps = await find_gaps(hs)
            write_plan(gaps, args.gaps)
            return {
                room_id: {k: len(room[k]) for k in ("waiting", "missing")}
                for room_id, room in gaps["rooms"].items()
            }
        with open(args.gaps, encoding="utf-8") as f:
            gaps = json.load(f)
        answers = Answers(args.answers)
        try:
            if args.command == "fetch":
                return await fetch(hs, gaps, answers, args.max_events)
            return await check(hs, gaps, answers)
        finally:
            answers.close()

    async def run() -> None:
        try:
            print(json.dumps(await run_command(), indent=2))
        except Exception as e:
            logger.exception("The command failed")
            failure.append(f"Failed: {e}")
        finally:
            reactor.stop()

    hs.get_clock().call_when_running(lambda: defer.ensureDeferred(run()))
    reactor.run()
    if failure:
        raise SystemExit(failure[0])


if __name__ == "__main__":
    main()
