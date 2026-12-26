#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright (C) 2026 Element Creations Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.


"""MSC4499: which retained server keys may verify events and authenticate requests."""

from typing import Any
from unittest.mock import AsyncMock, Mock, patch

from signedjson.key import (
    SigningKey,
    encode_verify_key_base64,
    generate_signing_key,
    get_verify_key,
)
from signedjson.sign import sign_json
from unpaddedbase64 import encode_base64

from twisted.internet.defer import ensureDeferred
from twisted.internet.testing import MemoryReactor

from synapse.api.errors import SynapseError
from synapse.crypto.keyring import KeyLookupError, ServerKeyFetcher
from synapse.server import HomeServer
from synapse.types import JsonDict
from synapse.util.clock import Clock

from tests.unittest import HomeserverTestCase

ORIGIN = "origin.test"
NOTARY = "notary.test"
HOUR_MS = 60 * 60 * 1000
DAY_MS = 24 * HOUR_MS


def _key_id(key: SigningKey) -> str:
    return f"ed25519:{key.version}"


def _public(key: SigningKey) -> str:
    return encode_verify_key_base64(get_verify_key(key))


class MSC4499KeyTestCase(HomeserverTestCase):
    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        # What the origin serves from `/_matrix/key/v2/server`.
        self.origin_response: JsonDict = {}
        self.fetches = 0

        async def get_json(destination: str, path: str, **kwargs: Any) -> JsonDict:
            self.assertEqual(destination, ORIGIN)
            self.fetches += 1
            return self.origin_response

        client = Mock()
        client.get_json = AsyncMock(side_effect=get_json)
        return self.setup_test_homeserver(federation_http_client=client)

    def default_config(self) -> JsonDict:
        config = super().default_config()
        config["trusted_key_servers"] = []
        return config

    def prepare(
        self, reactor: MemoryReactor, clock: Clock, homeserver: HomeServer
    ) -> None:
        self.store = homeserver.get_datastores().main
        self.keyring = homeserver.get_keyring()
        self.fetcher = next(
            f for f in self.keyring._key_fetchers if isinstance(f, ServerKeyFetcher)
        )
        # Leave room for timestamps well in the past.
        self.reactor.advance(200 * 60 * 60)
        self.now = clock.time_msec()

    def _response(
        self,
        active: list[SigningKey],
        valid_until_ts: int,
        old: dict[str, tuple[str, int]] | None = None,
    ) -> JsonDict:
        """A key response, where `old` maps key ID to (public key, expired_ts)."""
        response: JsonDict = {
            "server_name": ORIGIN,
            "valid_until_ts": valid_until_ts,
            "verify_keys": {_key_id(k): {"key": _public(k)} for k in active},
            "old_verify_keys": {
                key_id: {"key": key, "expired_ts": expired_ts}
                for key_id, (key, expired_ts) in (old or {}).items()
            },
        }
        for key in active:
            sign_json(response, ORIGIN, key)
        return response

    def _learn(self, response: JsonDict, from_server: str = ORIGIN) -> None:
        """Process a response, as though fetched just after the previous one."""
        self.reactor.advance(0.01)
        self.get_success(
            self.fetcher.process_v2_response(
                from_server, response, self.clock.time_msec()
            )
        )

    def _verifies(self, key: SigningKey, at: int, request: bool) -> bool:
        signed = sign_json({"a": "b"}, ORIGIN, key)
        d = ensureDeferred(
            self.keyring.verify_json_for_server(
                ORIGIN, signed, at, allow_alternate_keys=not request
            )
        )
        self.pump()
        try:
            self.get_success_or_raise(d)
        except SynapseError:
            return False
        return True

    def _authenticates(self, key: SigningKey) -> bool:
        """Whether the key can authenticate a federation request now."""
        return self._verifies(key, self.clock.time_msec(), request=True)

    def _verifies_event(self, key: SigningKey, origin_server_ts: int) -> bool:
        return self._verifies(key, origin_server_ts, request=False)

    def test_bad_signature_does_not_hide_a_changed_key(self) -> None:
        """A bad signature must not stop us noticing a real key change."""
        old, new = generate_signing_key("k"), generate_signing_key("k")
        self.origin_response = self._response([old], self.now + DAY_MS)
        self._learn(self.origin_response)
        self.assertFalse(self._authenticates(generate_signing_key("k")))

        self.origin_response = self._response([new], self.now + 2 * DAY_MS)
        self.assertTrue(self._authenticates(new))
        self.assertFalse(self._authenticates(old))

    def test_bad_signatures_cause_few_fetches(self) -> None:
        """Requests forged in a server's name must not flood that server."""
        key = generate_signing_key("k")
        self.origin_response = self._response([key], self.now + DAY_MS)
        self._learn(self.origin_response)

        for _ in range(50):
            self.assertFalse(self._authenticates(generate_signing_key("k")))
        self.assertGreater(self.fetches, 0)
        self.assertLessEqual(self.fetches, 10)

    def test_bad_signature_does_not_back_off_the_server(self) -> None:
        """Nor may forged requests stop us from fetching that server's keys."""
        key = generate_signing_key("k")
        self.origin_response = self._response([key], self.now + DAY_MS)
        self._learn(self.origin_response)

        self.assertFalse(self._authenticates(generate_signing_key("k")))
        self.assertTrue(self.fetcher._backoff.should_attempt(ORIGIN))

    def test_old_key_cannot_authenticate_requests(self) -> None:
        """`old_verify_keys` are for events, even if they have yet to expire."""
        key, old = generate_signing_key("k"), generate_signing_key("old")
        self.origin_response = self._response(
            [key],
            self.now + DAY_MS,
            {_key_id(old): (_public(old), self.now + DAY_MS)},
        )
        self._learn(self.origin_response)

        self.assertTrue(self._authenticates(key))
        self.assertFalse(self._authenticates(old))
        self.assertTrue(self._verifies_event(old, self.now))

    def test_key_in_both_maps_authenticates_until_it_expires(self) -> None:
        key = generate_signing_key("k")
        self.origin_response = self._response(
            [key],
            self.now + DAY_MS,
            {_key_id(key): (_public(key), self.now + HOUR_MS)},
        )
        self._learn(self.origin_response)

        self.assertTrue(self._authenticates(key))
        self.reactor.advance(2 * 60 * 60)
        self.assertFalse(self._authenticates(key))

    def test_banned_signature_is_refused_alongside_a_good_one(self) -> None:
        """...whichever of the two signatures is checked first."""
        first, second = generate_signing_key("a"), generate_signing_key("b")
        self.origin_response = self._response([first, second], self.now + DAY_MS)
        self._learn(self.origin_response)

        for banned in (first, second):
            signed = sign_json({"a": "b"}, ORIGIN, first)
            signed = sign_json(signed, ORIGIN, second)
            with patch(
                "synapse.crypto.keyring.BANNED_SERVER_SIGNING_KEYS",
                (_public(banned),),
            ):
                failure = self.get_failure(
                    self.keyring.verify_json_for_server(ORIGIN, signed, self.now),
                    SynapseError,
                )
            self.assertIn("banned", failure.value.msg)

    def test_latest_direct_response_is_live(self) -> None:
        """The last direct fetch wins, even over one which is valid for longer."""
        first, second = generate_signing_key("k"), generate_signing_key("k")
        dropped = generate_signing_key("dropped")
        self._learn(self._response([first, dropped], self.now + 2 * DAY_MS))
        self.origin_response = self._response([second], self.now + DAY_MS)
        self._learn(self.origin_response)

        self.assertTrue(self._authenticates(second))
        self.assertFalse(self._authenticates(first))
        # Not in the live response at all.
        self.assertFalse(self._authenticates(dropped))
        # All of them still verify events.
        for key in (first, second, dropped):
            self.assertTrue(self._verifies_event(key, self.now))

    def test_notary_does_not_replace_direct_key(self) -> None:
        direct, other = generate_signing_key("k"), generate_signing_key("k")
        self.origin_response = self._response([direct], self.now + DAY_MS)
        self._learn(self.origin_response)
        self._learn(self._response([other], self.now + 5 * DAY_MS), NOTARY)

        self.assertTrue(self._authenticates(direct))
        self.assertFalse(self._authenticates(other))

    def test_notary_does_not_extend_a_direct_listing(self) -> None:
        """An expired direct listing can't outrank a live payload just because a
        notary vouched for the same body for longer."""
        stale, live = generate_signing_key("k"), generate_signing_key("k")
        self._learn(self._response([stale], self.now + 2 * DAY_MS), NOTARY)
        self._learn(self._response([stale], self.now + HOUR_MS))
        self._learn(self._response([live], self.now + 3 * DAY_MS), NOTARY)
        self.origin_response = self._response([live], self.now + 3 * DAY_MS)

        self.reactor.advance(2 * 60 * 60)
        keys = self.get_success(
            self.store.get_live_server_keys(ORIGIN, self.clock.time_msec())
        )
        self.assertEqual(
            keys[_key_id(live)].verify_key.encode(), live.verify_key.encode()
        )

    def test_retired_key_does_not_revive_an_older_payload(self) -> None:
        old, retired = generate_signing_key("k"), generate_signing_key("k")
        self._learn(self._response([old], self.now + 2 * DAY_MS))
        self._learn(
            self._response(
                [retired],
                self.now + DAY_MS,
                {_key_id(retired): (_public(retired), self.now + HOUR_MS)},
            )
        )

        self.reactor.advance(2 * 60 * 60)
        self.assertEqual(
            self.get_success(
                self.store.get_live_server_keys(ORIGIN, self.clock.time_msec())
            ),
            {},
        )

    def test_every_active_key_must_sign(self) -> None:
        """A server may not list an active key without proving that it holds it."""
        first, second = generate_signing_key("a"), generate_signing_key("b")
        self.origin_response = self._response([first, second], self.now + DAY_MS)
        self._learn(self.origin_response)
        self.assertTrue(self._authenticates(first))
        self.assertTrue(self._authenticates(second))

        # Whichever key's signature is missing or invalid, reject the whole response.
        for bad in (first, second):
            for signature in (None, encode_base64(bytes(64))):
                response = self._response([first, second], self.now + DAY_MS)
                if signature is None:
                    del response["signatures"][ORIGIN][_key_id(bad)]
                else:
                    response["signatures"][ORIGIN][_key_id(bad)] = signature
                failure = self.get_failure(
                    self.fetcher.process_v2_response(ORIGIN, response, self.now),
                    KeyLookupError,
                )
                self.assertIn(ORIGIN, str(failure.value))
                self.assertIn(_key_id(bad), str(failure.value))

    def test_unsupported_active_key_is_ignored(self) -> None:
        """We can't check its signature, but it mustn't cost us the other keys."""
        key = generate_signing_key("k")
        response = self._response([], self.now + DAY_MS)
        response["verify_keys"] = {
            "future:1": {"key": "AAAA"},
            _key_id(key): {"key": _public(key)},
        }
        self.origin_response = sign_json(response, ORIGIN, key)
        self._learn(self.origin_response)
        self.assertTrue(self._authenticates(key))

        # There must be at least one which we can check, though.
        response = self._response([], self.now + DAY_MS)
        response["verify_keys"] = {"future:1": {"key": "AAAA"}}
        self.get_failure(
            self.fetcher.process_v2_response(ORIGIN, response, self.now),
            KeyLookupError,
        )

    def test_retirement_cannot_be_undone(self) -> None:
        """Listing a retired key as active again doesn't lift its `expired_ts`."""
        key, other = generate_signing_key("k"), generate_signing_key("other")
        active = self._response([key], self.now + DAY_MS)
        retired = self._response(
            [other],
            self.now + DAY_MS,
            {_key_id(key): (_public(key), self.now - HOUR_MS)},
        )
        self.origin_response = retired

        # The notary's copy, still listing the key as active, stays cached.
        self._learn(active, NOTARY)
        self._learn(retired)
        with self.subTest("stale notary response"):
            self.assertFalse(self._verifies_event(key, self.now))
        self._learn(active)
        with self.subTest("listed as active again"):
            self.assertFalse(self._verifies_event(key, self.now))
        self.assertTrue(self._verifies_event(key, self.now - 2 * HOUR_MS))

    def test_validity_is_capped_at_seven_days(self) -> None:
        """...from when we fetched it. `expired_ts` is taken as it is."""
        key, old = generate_signing_key("k"), generate_signing_key("old")
        self.origin_response = self._response(
            [key],
            self.now + 365 * DAY_MS,
            {_key_id(old): (_public(old), self.now + 365 * DAY_MS)},
        )
        self._learn(self.origin_response)

        self.assertTrue(self._verifies_event(key, self.now + 6 * DAY_MS))
        self.assertFalse(self._verifies_event(key, self.now + 8 * DAY_MS))
        self.assertTrue(self._verifies_event(old, self.now + 8 * DAY_MS))

    def test_event_backed_keys_do_not_count_towards_the_ceiling(self) -> None:
        """Mirrors Complement's `EventBackedKeyRetention`."""
        backed, legacy = generate_signing_key("backed"), generate_signing_key("legacy")
        filler = _public(generate_signing_key("filler"))
        self._learn(self._response([backed, legacy], self.now + DAY_MS))
        self.assertTrue(
            self.get_success(
                self.store.get_server_keys_json([(ORIGIN, _key_id(backed))])
            )
        )
        self.get_success(
            self.store.mark_server_key_event_backed(
                ORIGIN, _key_id(backed), get_verify_key(backed)
            )
        )
        seeded = {
            "ed25519:oldest": (filler, self.now - 72 * HOUR_MS),
            "ed25519:middle": (filler, self.now - 48 * HOUR_MS),
            "ed25519:recent": (filler, self.now - 30 * HOUR_MS),
        }
        self._learn(self._response([backed, legacy], self.now + 2 * DAY_MS, seeded))

        old = {
            f"ed25519:filler{i}": (filler, self.now - HOUR_MS - i * 1000)
            for i in range(2997)
        }
        old[_key_id(backed)] = (_public(backed), self.now - 96 * HOUR_MS)
        old[_key_id(legacy)] = (_public(legacy), self.now - 100 * HOUR_MS)
        self._learn(
            self._response([generate_signing_key("new")], self.now + 3 * DAY_MS, old)
        )

        rows = self.get_success(
            self.store.db_pool.simple_select_onecol(
                "server_signature_keys", {"server_name": ORIGIN}, "key_id"
            )
        )
        self.assertNotIn(_key_id(legacy), rows)
        self.assertLessEqual({_key_id(backed), *seeded}, set(rows))
