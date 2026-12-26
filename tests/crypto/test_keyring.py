#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright 2017-2021 The Matrix.org Foundation C.I.C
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
import json
import time
from typing import Any, cast
from unittest.mock import AsyncMock, Mock, patch

import attr
import canonicaljson
import signedjson.key
import signedjson.sign
from parameterized import parameterized
from signedjson.key import (
    decode_verify_key_bytes,
    encode_verify_key_base64,
    get_verify_key,
)
from signedjson.types import SigningKey, VerifyKey
from unpaddedbase64 import encode_base64

from twisted.internet import defer
from twisted.internet.defer import Deferred, ensureDeferred
from twisted.internet.testing import MemoryReactor

from synapse.api.errors import HttpResponseException, RequestSendFailed, SynapseError
from synapse.config.key import TrustedKeyServer
from synapse.crypto import keyring
from synapse.crypto.keyring import (
    KeyLookupError,
    PerspectivesKeyFetcher,
    ServerKeyFetcher,
    StoreKeyFetcher,
    _FetchKeyRequest,
)
from synapse.logging.context import (
    ContextRequest,
    LoggingContext,
    current_context,
    make_deferred_yieldable,
)
from synapse.server import HomeServer
from synapse.storage.keys import FetchKeyResult
from synapse.types import JsonDict
from synapse.util.clock import Clock

from tests import unittest
from tests.unittest import logcontext_clean, override_config


class MockPerspectiveServer:
    def __init__(self) -> None:
        self.server_name = "mock_server"
        self.key = signedjson.key.generate_signing_key("0")

    def get_verify_keys(self) -> dict[str, str]:
        vk = signedjson.key.get_verify_key(self.key)
        return {"%s:%s" % (vk.alg, vk.version): encode_verify_key_base64(vk)}

    def get_signed_key(self, server_name: str, verify_key: VerifyKey) -> JsonDict:
        key_id = "%s:%s" % (verify_key.alg, verify_key.version)
        res = {
            "server_name": server_name,
            "old_verify_keys": {},
            "valid_until_ts": time.time() * 1000 + 3600,
            "verify_keys": {key_id: {"key": encode_verify_key_base64(verify_key)}},
        }
        self.sign_response(res)
        return res

    def sign_response(self, res: JsonDict) -> None:
        signedjson.sign.sign_json(res, self.server_name, self.key)


@attr.s(slots=True, auto_attribs=True)
class FakeRequest:
    id: str


@logcontext_clean
class KeyringTestCase(unittest.HomeserverTestCase):
    def check_context(
        self, val: ContextRequest, expected: ContextRequest | None
    ) -> ContextRequest:
        self.assertEqual(getattr(current_context(), "request", None), expected)
        return val

    def test_verify_json_objects_for_server_awaits_previous_requests(self) -> None:
        mock_fetcher = Mock()
        mock_fetcher.get_keys = Mock()
        kr = keyring.Keyring(
            self.hs,
            test_only_key_fetchers=[
                mock_fetcher,
            ],
        )

        # a signed object that we are going to try to validate
        key1 = signedjson.key.generate_signing_key("1")
        json1: JsonDict = {}
        signedjson.sign.sign_json(json1, "server10", key1)

        # start off a first set of lookups. We make the mock fetcher block until this
        # deferred completes.
        first_lookup_deferred: "Deferred[None]" = Deferred()

        async def first_lookup_fetch(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            # self.assertEqual(current_context().request.id, "context_11")
            self.assertEqual(server_name, "server10")
            self.assertEqual(key_ids, [get_key_id(key1)])
            self.assertEqual(minimum_valid_until_ts, 0)

            await make_deferred_yieldable(first_lookup_deferred)
            return {get_key_id(key1): FetchKeyResult(get_verify_key(key1), 100)}

        mock_fetcher.get_keys.side_effect = first_lookup_fetch

        async def first_lookup() -> None:
            with LoggingContext(
                name="context_11",
                server_name=self.hs.hostname,
                request=cast(ContextRequest, FakeRequest("context_11")),
            ):
                res_deferreds = kr.verify_json_objects_for_server(
                    [("server10", json1, 0), ("server11", {}, 0)]
                )

                # the unsigned json should be rejected pretty quickly
                self.assertTrue(res_deferreds[1].called)
                try:
                    await res_deferreds[1]
                    self.assertFalse("unsigned json didn't cause a failure")
                except SynapseError:
                    pass

                self.assertFalse(res_deferreds[0].called)
                res_deferreds[0].addBoth(self.check_context, None)

                await make_deferred_yieldable(res_deferreds[0])

        d0 = ensureDeferred(first_lookup())

        self.pump()

        mock_fetcher.get_keys.assert_called_once()

        # a second request for a server with outstanding requests
        # should block rather than start a second call

        async def second_lookup_fetch(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            # self.assertEqual(current_context().request.id, "context_12")
            return {get_key_id(key1): FetchKeyResult(get_verify_key(key1), 100)}

        mock_fetcher.get_keys.reset_mock()
        mock_fetcher.get_keys.side_effect = second_lookup_fetch
        second_lookup_state = [0]

        async def second_lookup() -> None:
            with LoggingContext(
                name="context_12",
                server_name=self.hs.hostname,
                request=cast(ContextRequest, FakeRequest("context_12")),
            ):
                res_deferreds_2 = kr.verify_json_objects_for_server(
                    [
                        (
                            "server10",
                            json1,
                            0,
                        )
                    ]
                )
                res_deferreds_2[0].addBoth(self.check_context, None)
                second_lookup_state[0] = 1
                await make_deferred_yieldable(res_deferreds_2[0])
                second_lookup_state[0] = 2

        d2 = ensureDeferred(second_lookup())

        self.pump()
        # the second request should be pending, but the fetcher should not yet have been
        # called
        self.assertEqual(second_lookup_state[0], 1)
        mock_fetcher.get_keys.assert_not_called()

        # complete the first request
        first_lookup_deferred.callback(None)

        # and now both verifications should succeed.
        self.get_success(d0)
        self.get_success(d2)

    def test_verify_json_for_server(self) -> None:
        kr = keyring.Keyring(self.hs)

        key1 = signedjson.key.generate_signing_key("1")
        r = self.hs.get_datastores().main.store_server_keys_response(
            "server9",
            from_server="test",
            ts_added_ms=int(time.time() * 1000),
            verify_keys={
                get_key_id(key1): FetchKeyResult(
                    verify_key=get_verify_key(key1), valid_until_ts=1000
                )
            },
            # The entire response gets signed & stored, just include the bits we
            # care about.
            response_json={
                "verify_keys": {
                    get_key_id(key1): {
                        "key": encode_verify_key_base64(get_verify_key(key1))
                    }
                }
            },
        )
        self.get_success(r)

        json1: JsonDict = {}
        signedjson.sign.sign_json(json1, "server9", key1)

        # should fail immediately on an unsigned object
        d = kr.verify_json_for_server("server9", {}, 0)
        self.get_failure(d, SynapseError)

        # should succeed on a signed object
        d = kr.verify_json_for_server("server9", json1, 500)
        # self.assertFalse(d.called)
        self.get_success(d)

    def test_verify_json_for_server_using_banned_key(self) -> None:
        """Ensure that JSON signed using a banned server_signing_key fails verification."""
        kr = keyring.Keyring(self.hs)

        banned_signing_key = signedjson.key.generate_signing_key("1")
        r = self.hs.get_datastores().main.store_server_keys_response(
            "server9",
            from_server="test",
            ts_added_ms=int(time.time() * 1000),
            verify_keys={
                get_key_id(banned_signing_key): FetchKeyResult(
                    verify_key=get_verify_key(banned_signing_key), valid_until_ts=1000
                )
            },
            # The entire response gets signed & stored, just include the bits we
            # care about.
            response_json={
                "verify_keys": {
                    get_key_id(banned_signing_key): {
                        "key": encode_verify_key_base64(
                            get_verify_key(banned_signing_key)
                        )
                    }
                }
            },
        )
        self.get_success(r)

        json1: JsonDict = {}
        signedjson.sign.sign_json(json1, "server9", banned_signing_key)

        # Ensure the signatures check out normally
        d = kr.verify_json_for_server("server9", json1, 500)
        self.get_success(d)

        # Patch the list of banned signing keys and ensure the signature check fails
        with patch.object(
            keyring,
            "BANNED_SERVER_SIGNING_KEYS",
            (encode_verify_key_base64(get_verify_key(banned_signing_key))),
        ):
            # should fail on a signed object signed by the banned key
            d = kr.verify_json_for_server("server9", json1, 500)
            self.get_failure(d, SynapseError)

    def test_verify_for_local_server(self) -> None:
        """Ensure that locally signed JSON can be verified without fetching keys
        over federation
        """
        kr = keyring.Keyring(self.hs)
        json1: JsonDict = {}
        signedjson.sign.sign_json(json1, self.hs.hostname, self.hs.signing_key)

        # Test that verify_json_for_server succeeds on a object signed by ourselves
        d = kr.verify_json_for_server(self.hs.hostname, json1, 0)
        self.get_success(d)

    OLD_KEY = signedjson.key.generate_signing_key("old")

    @override_config(
        {
            "old_signing_keys": {
                f"{OLD_KEY.alg}:{OLD_KEY.version}": {
                    "key": encode_verify_key_base64(
                        signedjson.key.get_verify_key(OLD_KEY)
                    ),
                    "expired_ts": 1000,
                }
            }
        }
    )
    def test_verify_for_local_server_old_key(self) -> None:
        """Can also use keys in old_signing_keys for verification"""
        json1: JsonDict = {}
        signedjson.sign.sign_json(json1, self.hs.hostname, self.OLD_KEY)

        kr = keyring.Keyring(self.hs)
        d = kr.verify_json_for_server(self.hs.hostname, json1, 0)
        self.get_success(d)

    def test_verify_for_local_server_unknown_key(self) -> None:
        """Local keys that we no longer have should be fetched via the fetcher"""

        # the key we'll sign things with (nb, not known to the Keyring)
        key2 = signedjson.key.generate_signing_key("2")

        # set up a mock fetcher which will return the key
        async def get_keys(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            self.assertEqual(server_name, self.hs.hostname)
            self.assertEqual(key_ids, [get_key_id(key2)])

            return {get_key_id(key2): FetchKeyResult(get_verify_key(key2), 1200)}

        mock_fetcher = Mock()
        mock_fetcher.get_keys = Mock(side_effect=get_keys)
        kr = keyring.Keyring(
            self.hs, test_only_key_fetchers=[StoreKeyFetcher(self.hs), mock_fetcher]
        )

        # sign the json
        json1: JsonDict = {}
        signedjson.sign.sign_json(json1, self.hs.hostname, key2)

        # ... and check we can verify it.
        d = kr.verify_json_for_server(self.hs.hostname, json1, 0)
        self.get_success(d)

    def test_unavailable_key_is_not_a_wrong_signature(self) -> None:
        """A mismatching signature under one key does not prove the object is
        forged when another supported key could have signed it but is unavailable."""
        known = signedjson.key.generate_signing_key("known")
        wrong = signedjson.key.generate_signing_key("known")
        unavailable = signedjson.key.generate_signing_key("unavailable")
        known_key_id = get_key_id(known)
        unavailable_key_id = get_key_id(unavailable)

        seen_key_ids: list[str] = []

        async def get_keys(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            self.assertEqual(server_name, "server1")
            seen_key_ids.extend(key_ids)
            if known_key_id not in key_ids:
                return {}
            return {known_key_id: FetchKeyResult(get_verify_key(known), 1200)}

        mock_fetcher = Mock()
        mock_fetcher.get_keys = Mock(side_effect=get_keys)
        kr = keyring.Keyring(self.hs, test_only_key_fetchers=[mock_fetcher])

        signed: JsonDict = {}
        signedjson.sign.sign_json(signed, "server1", wrong)
        signedjson.sign.sign_json(signed, "server1", unavailable)

        e = self.get_failure(
            kr.verify_json_for_server("server1", signed, 500), SynapseError
        ).value
        self.assertCountEqual(seen_key_ids, [known_key_id, unavailable_key_id])
        self.assertNotIsInstance(e, keyring.WrongSignatureError)
        self.assertIn("Failed to find any key", e.msg)

    def test_banned_key_is_not_an_unavailable_key(self) -> None:
        """A mismatching signature under a banned key does not make an available
        key mismatch look like a missing key."""
        allowed = signedjson.key.generate_signing_key("allowed")
        wrong_allowed = signedjson.key.generate_signing_key("allowed")
        banned = signedjson.key.generate_signing_key("banned")
        wrong_banned = signedjson.key.generate_signing_key("banned")
        allowed_key_id = get_key_id(allowed)
        banned_key_id = get_key_id(banned)

        async def get_keys(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            self.assertEqual(server_name, "server1")
            keys: dict[str, FetchKeyResult] = {}
            if allowed_key_id in key_ids:
                keys[allowed_key_id] = FetchKeyResult(get_verify_key(allowed), 1200)
            if banned_key_id in key_ids:
                keys[banned_key_id] = FetchKeyResult(get_verify_key(banned), 1200)
            return keys

        mock_fetcher = Mock()
        mock_fetcher.get_keys = Mock(side_effect=get_keys)
        kr = keyring.Keyring(self.hs, test_only_key_fetchers=[mock_fetcher])

        signed: JsonDict = {}
        signedjson.sign.sign_json(signed, "server1", wrong_allowed)
        signedjson.sign.sign_json(signed, "server1", wrong_banned)

        with patch.object(
            keyring,
            "BANNED_SERVER_SIGNING_KEYS",
            (encode_verify_key_base64(get_verify_key(banned)),),
        ):
            self.get_failure(
                kr.verify_json_for_server("server1", signed, 500),
                keyring.WrongSignatureError,
            )

    def test_available_key_verifies_with_unavailable_other_key(self) -> None:
        available = signedjson.key.generate_signing_key("available")
        unavailable = signedjson.key.generate_signing_key("unavailable")
        available_key_id = get_key_id(available)
        unavailable_key_id = get_key_id(unavailable)
        seen_key_ids: list[str] = []

        async def get_keys(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            self.assertEqual(server_name, "server1")
            seen_key_ids.extend(key_ids)
            if available_key_id not in key_ids:
                return {}
            return {available_key_id: FetchKeyResult(get_verify_key(available), 1200)}

        mock_fetcher = Mock()
        mock_fetcher.get_keys = Mock(side_effect=get_keys)
        kr = keyring.Keyring(self.hs, test_only_key_fetchers=[mock_fetcher])

        signed: JsonDict = {}
        signedjson.sign.sign_json(signed, "server1", unavailable)
        signedjson.sign.sign_json(signed, "server1", available)

        self.get_success(kr.verify_json_for_server("server1", signed, 500))
        self.assertCountEqual(seen_key_ids, [available_key_id, unavailable_key_id])

    def test_retained_alternate_body_verifies_and_warns(self) -> None:
        """A body retained under a reused key ID verifies historical signatures,
        and the use is logged at warning level."""
        primary = signedjson.key.generate_signing_key("reuse")
        alternate = signedjson.key.generate_signing_key("reuse")
        primary_verify = get_verify_key(primary)
        alternate_verify = get_verify_key(alternate)
        self.assertNotEqual(primary_verify.encode(), alternate_verify.encode())
        key_id = get_key_id(primary)

        async def get_keys(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            return {
                key_id: FetchKeyResult(
                    primary_verify,
                    1200,
                    ((alternate_verify, 1200),),
                )
            }

        mock_fetcher = Mock()
        mock_fetcher.get_keys = Mock(side_effect=get_keys)
        kr = keyring.Keyring(self.hs, test_only_key_fetchers=[mock_fetcher])

        json1: JsonDict = {}
        signedjson.sign.sign_json(json1, "server1", alternate)

        with self.assertLogs("synapse.crypto.keyring", level="WARNING") as logs:
            self.get_success(kr.verify_json_for_server("server1", json1, 0))

        self.assertIn(
            "retained alternate key body",
            "\n".join(logs.output),
        )

    def test_event_backed_marks_are_bounded(self) -> None:
        """We forget the least recently used mark once we have too many."""
        key = signedjson.key.generate_signing_key("1")
        verify_key = get_verify_key(key)

        async def get_keys(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            return {get_key_id(key): FetchKeyResult(verify_key, 1200)}

        mock_fetcher = Mock()
        mock_fetcher.get_keys = Mock(side_effect=get_keys)
        kr = keyring.Keyring(self.hs, test_only_key_fetchers=[mock_fetcher])
        mark = AsyncMock(return_value=True)

        def verify_event(server_name: str) -> None:
            signed: JsonDict = {}
            signedjson.sign.sign_json(signed, server_name, key)
            self.get_success(
                kr.process_request(
                    keyring.VerifyJsonRequest(
                        server_name, lambda: signed, 0, [get_key_id(key)], "$event"
                    )
                )
            )

        with (
            patch.object(keyring, "MAX_EVENT_BACKED_MARKS", 2),
            patch.object(kr._store, "mark_server_key_event_backed", mark),
        ):
            # Using `a` again makes `b` the one to forget when `c` arrives.
            for server_name in ("a", "b", "a", "c", "a", "b"):
                verify_event(server_name)

        self.assertEqual(
            [c.args[0] for c in mark.await_args_list], ["a", "b", "c", "b"]
        )
        self.assertEqual(len(kr._event_backed_marked), 2)

    def test_verify_json_dedupes_key_requests(self) -> None:
        """Two requests for the same key should be deduped."""
        key1 = signedjson.key.generate_signing_key("1")

        async def get_keys(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            # there should only be one request object (with the max validity)
            self.assertEqual(server_name, "server1")
            self.assertEqual(key_ids, [get_key_id(key1)])
            self.assertEqual(minimum_valid_until_ts, 1500)

            return {get_key_id(key1): FetchKeyResult(get_verify_key(key1), 1200)}

        mock_fetcher = Mock()
        mock_fetcher.get_keys = Mock(side_effect=get_keys)
        kr = keyring.Keyring(self.hs, test_only_key_fetchers=[mock_fetcher])

        json1: JsonDict = {}
        signedjson.sign.sign_json(json1, "server1", key1)

        # the first request should succeed; the second should fail because the key
        # has expired
        results = kr.verify_json_objects_for_server(
            [
                (
                    "server1",
                    json1,
                    500,
                ),
                ("server1", json1, 1500),
            ]
        )
        self.assertEqual(len(results), 2)
        self.get_success(results[0])
        e = self.get_failure(results[1], SynapseError).value
        self.assertEqual(e.errcode, "M_UNAUTHORIZED")
        self.assertEqual(e.code, 401)

        # there should have been a single call to the fetcher
        mock_fetcher.get_keys.assert_called_once()

    def test_verify_json_falls_back_to_other_fetchers(self) -> None:
        """If the first fetcher cannot provide a recent enough key, we fall back"""
        key1 = signedjson.key.generate_signing_key("1")

        async def get_keys1(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            self.assertEqual(server_name, "server1")
            self.assertEqual(key_ids, [get_key_id(key1)])
            self.assertEqual(minimum_valid_until_ts, 1500)
            return {get_key_id(key1): FetchKeyResult(get_verify_key(key1), 800)}

        async def get_keys2(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            self.assertEqual(server_name, "server1")
            self.assertEqual(key_ids, [get_key_id(key1)])
            self.assertEqual(minimum_valid_until_ts, 1500)
            return {get_key_id(key1): FetchKeyResult(get_verify_key(key1), 1200)}

        mock_fetcher1 = Mock()
        mock_fetcher1.get_keys = Mock(side_effect=get_keys1)
        mock_fetcher2 = Mock()
        mock_fetcher2.get_keys = Mock(side_effect=get_keys2)
        kr = keyring.Keyring(
            self.hs, test_only_key_fetchers=[mock_fetcher1, mock_fetcher2]
        )

        json1: JsonDict = {}
        signedjson.sign.sign_json(json1, "server1", key1)

        results = kr.verify_json_objects_for_server(
            [
                (
                    "server1",
                    json1,
                    1200,
                ),
                (
                    "server1",
                    json1,
                    1500,
                ),
            ]
        )
        self.assertEqual(len(results), 2)
        self.get_success(results[0])
        e = self.get_failure(results[1], SynapseError).value
        self.assertEqual(e.errcode, "M_UNAUTHORIZED")
        self.assertEqual(e.code, 401)

        # there should have been a single call to each fetcher
        mock_fetcher1.get_keys.assert_called_once()
        mock_fetcher2.get_keys.assert_called_once()

    def test_prefetch_keys_dedupes_and_bounds_requests(self) -> None:
        """prefetch_keys de-duplicates requests, takes the maximum validity per
        key, and skips our own server."""
        calls: list[tuple[str, list[str], int]] = []

        async def get_keys(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            calls.append((server_name, sorted(key_ids), minimum_valid_until_ts))
            return {}

        mock_fetcher = Mock()
        mock_fetcher.get_keys = Mock(side_effect=get_keys)
        kr = keyring.Keyring(self.hs, test_only_key_fetchers=[mock_fetcher])

        self.get_success(
            kr.prefetch_keys(
                [
                    ("server1", ["ed25519:a"], 100),
                    ("server1", ["ed25519:b", "ed25519:a"], 300),
                    ("server2", ["ed25519:c"], 50),
                    (self.hs.hostname, ["ed25519:own"], 10),
                ]
            )
        )

        self.assertCountEqual(
            calls,
            [
                # one lookup per (server, key id), each with the max validity
                ("server1", ["ed25519:a"], 300),
                ("server1", ["ed25519:b"], 300),
                ("server2", ["ed25519:c"], 50),
            ],
        )

    def test_prefetch_keys_swallows_fetch_errors(self) -> None:
        """A failing lookup must not make prefetch_keys raise, nor stop other
        origins from being looked up."""
        seen: list[str] = []

        async def get_keys(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            seen.append(server_name)
            if server_name == "bad":
                raise RuntimeError("boom")
            return {}

        mock_fetcher = Mock()
        mock_fetcher.get_keys = Mock(side_effect=get_keys)
        kr = keyring.Keyring(self.hs, test_only_key_fetchers=[mock_fetcher])

        self.get_success(
            kr.prefetch_keys([("bad", ["ed25519:x"], 0), ("good", ["ed25519:y"], 0)])
        )
        self.assertCountEqual(seen, ["bad", "good"])

    def test_prefetch_keys_respects_concurrency_limit(self) -> None:
        """No more than PREFETCH_CONCURRENCY origins are looked up at once."""
        in_flight = 0
        peak = 0
        gates: list[Deferred] = []

        async def get_keys(
            server_name: str, key_ids: list[str], minimum_valid_until_ts: int
        ) -> dict[str, FetchKeyResult]:
            nonlocal in_flight, peak
            in_flight += 1
            peak = max(peak, in_flight)
            d: Deferred = Deferred()
            gates.append(d)
            await make_deferred_yieldable(d)
            in_flight -= 1
            return {}

        mock_fetcher = Mock()
        mock_fetcher.get_keys = Mock(side_effect=get_keys)
        kr = keyring.Keyring(self.hs, test_only_key_fetchers=[mock_fetcher])

        total = keyring.PREFETCH_CONCURRENCY * 3
        d_all = defer.ensureDeferred(
            kr.prefetch_keys([(f"s{i}", ["ed25519:k"], 0) for i in range(total)])
        )
        # Release lookups until everything has completed.
        for _ in range(total * 2):
            self.pump()
            while gates:
                gates.pop().callback(None)
            self.pump()
            if d_all.called:
                break
        self.get_success(d_all)
        self.assertLessEqual(peak, keyring.PREFETCH_CONCURRENCY)
        self.assertGreater(peak, 1)

    def test_retired_key_eviction_keeps_previously_active_keys(self) -> None:
        """Keys seen active before retirement are evicted after never-active ones."""
        store = self.hs.get_datastores().main
        active_key = signedjson.key.generate_signing_key("active")
        retired_key_1 = signedjson.key.generate_signing_key("retired1")
        retired_key_2 = signedjson.key.generate_signing_key("retired2")

        ts_added_ms = 1_000_000
        self.get_success(
            store.store_server_keys_response(
                "server1",
                from_server="server1",
                ts_added_ms=ts_added_ms,
                verify_keys={
                    get_key_id(active_key): FetchKeyResult(
                        get_verify_key(active_key), ts_added_ms + 10_000
                    )
                },
                response_json={},
            )
        )

        later_ts = ts_added_ms + 20_000
        with patch("synapse.storage.databases.main.keys.MAX_RETIRED_SERVER_KEYS", 2):
            self.get_success(
                store.store_server_keys_response(
                    "server1",
                    from_server="server1",
                    ts_added_ms=later_ts,
                    verify_keys={
                        get_key_id(retired_key_1): FetchKeyResult(
                            get_verify_key(retired_key_1), 0
                        ),
                        get_key_id(retired_key_2): FetchKeyResult(
                            get_verify_key(retired_key_2), 0
                        ),
                    },
                    response_json={},
                )
            )

        self.assertIsNotNone(
            self.get_success(
                store.db_pool.simple_select_one_onecol(
                    "server_signature_keys",
                    keyvalues={
                        "server_name": "server1",
                        "key_id": get_key_id(active_key),
                    },
                    retcol="key_id",
                    allow_none=True,
                )
            ),
            "the key previously seen active was evicted before never-active keys",
        )


@logcontext_clean
class ServerKeyFetcherTestCase(unittest.HomeserverTestCase):
    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        self.http_client = Mock()
        hs = self.setup_test_homeserver(federation_http_client=self.http_client)
        return hs

    def test_get_keys_from_server(self) -> None:
        # arbitrarily advance the clock a bit
        self.reactor.advance(100)

        SERVER_NAME = "server2"
        fetcher = ServerKeyFetcher(self.hs)
        testkey = signedjson.key.generate_signing_key("ver1")
        testverifykey = signedjson.key.get_verify_key(testkey)
        testverifykey_id = "ed25519:ver1"
        VALID_UNTIL_TS = 200 * 1000

        # valid response
        response = {
            "server_name": SERVER_NAME,
            "old_verify_keys": {},
            "valid_until_ts": VALID_UNTIL_TS,
            "verify_keys": {
                testverifykey_id: {
                    "key": signedjson.key.encode_verify_key_base64(testverifykey)
                }
            },
        }
        signedjson.sign.sign_json(response, SERVER_NAME, testkey)

        async def get_json(destination: str, path: str, **kwargs: Any) -> JsonDict:
            self.assertEqual(destination, SERVER_NAME)
            self.assertEqual(path, "/_matrix/key/v2/server")
            return response

        self.http_client.get_json.side_effect = get_json

        keys = self.get_success(fetcher.get_keys(SERVER_NAME, ["key1"], 0))
        k = keys[testverifykey_id]
        self.assertEqual(k.valid_until_ts, VALID_UNTIL_TS)
        self.assertEqual(k.verify_key, testverifykey)
        self.assertEqual(k.verify_key.alg, "ed25519")
        self.assertEqual(k.verify_key.version, "ver1")

        # check that the perspectives store is correctly updated
        key_json = self.get_success(
            self.hs.get_datastores().main.get_server_keys_json_for_remote(
                SERVER_NAME, [testverifykey_id]
            )
        )
        res = key_json[testverifykey_id]
        self.assertIsNotNone(res)
        assert res is not None
        self.assertEqual(res.added_ts, self.clock.time_msec())
        self.assertEqual(res.valid_until_ts, VALID_UNTIL_TS)

        # we expect it to be encoded as canonical json *before* it hits the db
        self.assertEqual(res.key_json, canonicaljson.encode_canonical_json(response))

        # change the server name: the result should be ignored
        response["server_name"] = "OTHER_SERVER"

        keys = self.get_success(fetcher.get_keys(SERVER_NAME, ["key1"], 0))
        self.assertEqual(keys, {})

    def test_failed_fetch_backs_off_and_clears_on_success(self) -> None:
        """MSC4499: a failed direct key fetch for a server MUST NOT trigger a
        fresh outbound probe again until the backoff interval elapses, and a
        subsequent successful fetch MUST clear that backoff state."""
        self.reactor.advance(100)

        SERVER_NAME = "server2"
        fetcher = ServerKeyFetcher(self.hs)
        testkey = signedjson.key.generate_signing_key("ver1")
        testverifykey = signedjson.key.get_verify_key(testkey)
        testverifykey_id = "ed25519:ver1"
        VALID_UNTIL_TS = self.clock.time_msec() + 1000 * 1000

        response = {
            "server_name": SERVER_NAME,
            "old_verify_keys": {},
            "valid_until_ts": VALID_UNTIL_TS,
            "verify_keys": {
                testverifykey_id: {
                    "key": signedjson.key.encode_verify_key_base64(testverifykey)
                }
            },
        }
        signedjson.sign.sign_json(response, SERVER_NAME, testkey)

        call_count = 0

        async def get_json(destination: str, path: str, **kwargs: Any) -> JsonDict:
            nonlocal call_count
            call_count += 1
            raise HttpResponseException(502, "Failed to fetch", b"")

        self.http_client.get_json.side_effect = get_json

        # First attempt fails and should record a backoff.
        self.get_failure(
            fetcher.get_server_verify_keys_v2_direct(SERVER_NAME), KeyLookupError
        )
        self.assertEqual(call_count, 1)

        # A second attempt immediately afterwards must fail fast against the
        # negative cache rather than making another outbound request.
        self.get_failure(
            fetcher.get_server_verify_keys_v2_direct(SERVER_NAME), KeyLookupError
        )
        self.assertEqual(call_count, 1)

        # Advance past the (default 1 minute) backoff floor: the next attempt
        # should be allowed through again.
        self.reactor.advance(61)

        async def get_json_success(
            destination: str, path: str, **kwargs: Any
        ) -> JsonDict:
            nonlocal call_count
            call_count += 1
            return response

        self.http_client.get_json.side_effect = get_json_success

        keys = self.get_success(fetcher.get_server_verify_keys_v2_direct(SERVER_NAME))
        self.assertIn(testverifykey_id, keys)
        self.assertEqual(call_count, 2)

        # Backoff state should now be cleared: an immediate subsequent
        # attempt is allowed through (not fast-failed) even though we're
        # nowhere near a full interval since the successful fetch.
        # The successful fetch must remove the server's backoff entry.
        self.assertNotIn(SERVER_NAME, fetcher._backoff._backoff)

    def test_first_seen_wins_rejects_colliding_key_body(self) -> None:
        """MSC4499 First Seen Wins: a second, self-signed-valid response that
        reuses an already-bound key ID with a *different* key body MUST be
        rejected -- the original binding is retained, both in what's
        returned to the caller and in what's persisted (so a later notary
        query keeps serving the original, not the spurious one)."""
        self.reactor.advance(100)

        SERVER_NAME = "server2"
        KEY_ID = "ed25519:ver1"
        fetcher = ServerKeyFetcher(self.hs)

        original_key = signedjson.key.generate_signing_key("ver1")
        original_verify_key = signedjson.key.get_verify_key(original_key)
        VALID_UNTIL_TS = self.clock.time_msec() + 1000 * 1000

        original_response = {
            "server_name": SERVER_NAME,
            "old_verify_keys": {},
            "valid_until_ts": VALID_UNTIL_TS,
            "verify_keys": {
                KEY_ID: {
                    "key": signedjson.key.encode_verify_key_base64(original_verify_key)
                }
            },
        }
        signedjson.sign.sign_json(original_response, SERVER_NAME, original_key)

        async def get_original(destination: str, path: str, **kwargs: Any) -> JsonDict:
            return original_response

        self.http_client.get_json.side_effect = get_original
        keys = self.get_success(fetcher.get_keys(SERVER_NAME, [KEY_ID], 0))
        self.assertEqual(keys[KEY_ID].verify_key.encode(), original_verify_key.encode())

        # A second, differently-keyed but *validly self-signed* response
        # claiming the same key ID -- the spurious collision.
        spurious_key = signedjson.key.generate_signing_key("ver1")
        spurious_verify_key = signedjson.key.get_verify_key(spurious_key)
        self.assertNotEqual(original_verify_key.encode(), spurious_verify_key.encode())

        spurious_response = {
            "server_name": SERVER_NAME,
            "old_verify_keys": {},
            "valid_until_ts": VALID_UNTIL_TS,
            "verify_keys": {
                KEY_ID: {
                    "key": signedjson.key.encode_verify_key_base64(spurious_verify_key)
                }
            },
        }
        signedjson.sign.sign_json(spurious_response, SERVER_NAME, spurious_key)

        async def get_spurious(destination: str, path: str, **kwargs: Any) -> JsonDict:
            return spurious_response

        self.http_client.get_json.side_effect = get_spurious
        # Clear the ServerKeyFetcher's queue/cache state by using a fresh
        # fetcher instance -- avoids the negative-cache backoff (a separate
        # concern) from short-circuiting this second, deliberately-forced
        # fetch attempt.
        fetcher2 = ServerKeyFetcher(self.hs)
        keys2 = self.get_success(fetcher2.get_keys(SERVER_NAME, [KEY_ID], 0))

        # The caller must still see the *original* key body -- not the
        # spurious one -- for this key ID.
        self.assertEqual(
            keys2[KEY_ID].verify_key.encode(), original_verify_key.encode()
        )

        # And the persisted record must likewise still be the original.
        store = self.hs.get_datastores().main
        stored_row = self.get_success(
            store.db_pool.simple_select_one(
                table="server_signature_keys",
                keyvalues={"server_name": SERVER_NAME, "key_id": KEY_ID},
                retcols=("verify_key",),
                desc="get_stored_verify_key",
            )
        )
        assert stored_row is not None
        stored_key = decode_verify_key_bytes(KEY_ID, bytes(stored_row[0]))
        self.assertEqual(stored_key.encode(), original_verify_key.encode())

    def test_old_verify_key_readable_from_db_cache(self) -> None:
        """MSC4499 historical event verification: an expired key that is only
        ever present in `old_verify_keys` of a fetched response must still be
        readable back out via the DB-cache fast path (`StoreKeyFetcher` ->
        `get_server_keys_json`), not just at the moment it was first parsed
        by `process_v2_response`."""
        self.reactor.advance(100)

        SERVER_NAME = "server2"
        OLD_KEY_ID = "ed25519:old"
        old_key = signedjson.key.generate_signing_key("old")
        old_verify_key = signedjson.key.get_verify_key(old_key)
        EXPIRED_TS = self.clock.time_msec() - 1000 * 1000

        current_key = signedjson.key.generate_signing_key("cur")
        current_verify_key = signedjson.key.get_verify_key(current_key)
        CURRENT_KEY_ID = "ed25519:cur"
        VALID_UNTIL_TS = self.clock.time_msec() + 1000 * 1000

        response = {
            "server_name": SERVER_NAME,
            "old_verify_keys": {
                OLD_KEY_ID: {
                    "key": signedjson.key.encode_verify_key_base64(old_verify_key),
                    "expired_ts": EXPIRED_TS,
                }
            },
            "valid_until_ts": VALID_UNTIL_TS,
            "verify_keys": {
                CURRENT_KEY_ID: {
                    "key": signedjson.key.encode_verify_key_base64(current_verify_key)
                }
            },
        }
        signedjson.sign.sign_json(response, SERVER_NAME, current_key)

        async def get_json(destination: str, path: str, **kwargs: Any) -> JsonDict:
            return response

        self.http_client.get_json.side_effect = get_json

        fetcher = ServerKeyFetcher(self.hs)
        keys = self.get_success(
            fetcher.get_keys(SERVER_NAME, [CURRENT_KEY_ID, OLD_KEY_ID], 0)
        )
        self.assertIn(OLD_KEY_ID, keys)
        self.assertEqual(keys[OLD_KEY_ID].valid_until_ts, EXPIRED_TS)

        # Now fetch the same expired key purely through the DB-cache fast
        # path, as a backdated-event verification would.
        store_fetcher = StoreKeyFetcher(self.hs)
        cached_keys = self.get_success(
            store_fetcher.get_keys(SERVER_NAME, [OLD_KEY_ID], EXPIRED_TS)
        )
        self.assertIn(OLD_KEY_ID, cached_keys)
        self.assertEqual(
            cached_keys[OLD_KEY_ID].verify_key.encode(), old_verify_key.encode()
        )
        self.assertEqual(cached_keys[OLD_KEY_ID].valid_until_ts, EXPIRED_TS)


class PerspectivesKeyFetcherTestCase(unittest.HomeserverTestCase):
    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        self.mock_perspective_server = MockPerspectiveServer()
        self.http_client = Mock()

        config = self.default_config()
        config["trusted_key_servers"] = [
            {
                "server_name": self.mock_perspective_server.server_name,
                "verify_keys": self.mock_perspective_server.get_verify_keys(),
            }
        ]

        return self.setup_test_homeserver(
            federation_http_client=self.http_client, config=config
        )

    def build_perspectives_response(
        self,
        server_name: str,
        signing_key: SigningKey,
        valid_until_ts: int,
    ) -> dict:
        """
        Build a valid perspectives server response to a request for the given key
        """
        verify_key = signedjson.key.get_verify_key(signing_key)
        verifykey_id = "%s:%s" % (verify_key.alg, verify_key.version)

        response = {
            "server_name": server_name,
            "old_verify_keys": {},
            "valid_until_ts": valid_until_ts,
            "verify_keys": {
                verifykey_id: {
                    "key": signedjson.key.encode_verify_key_base64(verify_key)
                }
            },
        }
        # the response must be signed by both the origin server and the perspectives
        # server.
        signedjson.sign.sign_json(response, server_name, signing_key)
        self.mock_perspective_server.sign_response(response)
        return response

    def expect_outgoing_key_query(
        self, expected_server_name: str, expected_key_id: str, response: dict
    ) -> None:
        """
        Tell the mock http client to expect a perspectives-server key query
        """

        async def post_json(
            destination: str, path: str, data: JsonDict, **kwargs: Any
        ) -> JsonDict:
            self.assertEqual(destination, self.mock_perspective_server.server_name)
            self.assertEqual(path, "/_matrix/key/v2/query")

            # check that the request is for the expected key
            q = data["server_keys"]
            self.assertEqual(list(q[expected_server_name].keys()), [expected_key_id])
            return {"server_keys": [response]}

        self.http_client.post_json.side_effect = post_json

    def test_get_keys_from_perspectives(self) -> None:
        # arbitrarily advance the clock a bit
        self.reactor.advance(100)

        fetcher = PerspectivesKeyFetcher(self.hs)

        SERVER_NAME = "server2"
        testkey = signedjson.key.generate_signing_key("ver1")
        testverifykey = signedjson.key.get_verify_key(testkey)
        testverifykey_id = "ed25519:ver1"
        VALID_UNTIL_TS = 200 * 1000

        response = self.build_perspectives_response(
            SERVER_NAME,
            testkey,
            VALID_UNTIL_TS,
        )

        self.expect_outgoing_key_query(SERVER_NAME, "key1", response)

        keys = self.get_success(fetcher.get_keys(SERVER_NAME, ["key1"], 0))
        self.assertIn(testverifykey_id, keys)
        k = keys[testverifykey_id]
        self.assertEqual(k.valid_until_ts, VALID_UNTIL_TS)
        self.assertEqual(k.verify_key, testverifykey)
        self.assertEqual(k.verify_key.alg, "ed25519")
        self.assertEqual(k.verify_key.version, "ver1")

        # check that the perspectives store is correctly updated
        key_json = self.get_success(
            self.hs.get_datastores().main.get_server_keys_json_for_remote(
                SERVER_NAME, [testverifykey_id]
            )
        )
        res = key_json[testverifykey_id]
        self.assertIsNotNone(res)
        assert res is not None
        self.assertEqual(res.added_ts, self.clock.time_msec())
        self.assertEqual(res.valid_until_ts, VALID_UNTIL_TS)

        self.assertEqual(res.key_json, canonicaljson.encode_canonical_json(response))

    def test_get_multiple_keys_from_perspectives(self) -> None:
        """Check that we can correctly request multiple keys for the same server"""

        fetcher = PerspectivesKeyFetcher(self.hs)

        SERVER_NAME = "server2"

        testkey1 = signedjson.key.generate_signing_key("ver1")
        testverifykey1 = signedjson.key.get_verify_key(testkey1)
        testverifykey1_id = "ed25519:ver1"

        testkey2 = signedjson.key.generate_signing_key("ver2")
        testverifykey2 = signedjson.key.get_verify_key(testkey2)
        testverifykey2_id = "ed25519:ver2"

        VALID_UNTIL_TS = 200 * 1000

        response1 = self.build_perspectives_response(
            SERVER_NAME,
            testkey1,
            VALID_UNTIL_TS,
        )
        response2 = self.build_perspectives_response(
            SERVER_NAME,
            testkey2,
            VALID_UNTIL_TS,
        )

        async def post_json(
            destination: str, path: str, data: JsonDict, **kwargs: str
        ) -> JsonDict:
            self.assertEqual(destination, self.mock_perspective_server.server_name)
            self.assertEqual(path, "/_matrix/key/v2/query")

            # check that the request is for the expected keys
            q = data["server_keys"]

            self.assertEqual(
                list(q[SERVER_NAME].keys()), [testverifykey1_id, testverifykey2_id]
            )
            return {"server_keys": [response1, response2]}

        self.http_client.post_json.side_effect = post_json

        # fire off two separate requests; they should get merged together into a
        # single HTTP hit.
        request1_d = defer.ensureDeferred(
            fetcher.get_keys(SERVER_NAME, [testverifykey1_id], 0)
        )
        request2_d = defer.ensureDeferred(
            fetcher.get_keys(SERVER_NAME, [testverifykey2_id], 0)
        )

        keys1 = self.get_success(request1_d)
        self.assertIn(testverifykey1_id, keys1)
        k = keys1[testverifykey1_id]
        self.assertEqual(k.valid_until_ts, VALID_UNTIL_TS)
        self.assertEqual(k.verify_key, testverifykey1)
        self.assertEqual(k.verify_key.alg, "ed25519")
        self.assertEqual(k.verify_key.version, "ver1")

        keys2 = self.get_success(request2_d)
        self.assertIn(testverifykey2_id, keys2)
        k = keys2[testverifykey2_id]
        self.assertEqual(k.valid_until_ts, VALID_UNTIL_TS)
        self.assertEqual(k.verify_key, testverifykey2)
        self.assertEqual(k.verify_key.alg, "ed25519")
        self.assertEqual(k.verify_key.version, "ver2")

        # finally, ensure that only one request was sent
        self.assertEqual(self.http_client.post_json.call_count, 1)

    def test_most_lenient_notary_wins(self) -> None:
        """Notaries disagreeing on a key's validity window: the furthest-future
        (most lenient) answer must win, regardless of notary order.

        This guards against a stale/expired notary view shortening the window
        for a key that another notary in the same fan-out still reports as
        valid further into the future.
        """
        self.reactor.advance(100)

        # A second notary, with its own signing key, so both responses can be
        # individually validated.
        other_notary = MockPerspectiveServer()
        other_notary.server_name = "mock_server_2"

        def trusted(notary: MockPerspectiveServer) -> "TrustedKeyServer":
            verify_key = get_verify_key(notary.key)
            return TrustedKeyServer(
                server_name=notary.server_name,
                verify_keys={get_key_id(verify_key): verify_key},
            )

        SERVER_NAME = "server2"
        testkey = signedjson.key.generate_signing_key("ver1")
        testverifykey = get_verify_key(testkey)
        testverifykey_id = get_key_id(testkey)

        SHORT_TS = 100 * 1000
        LONG_TS = 300 * 1000

        def build_response(
            notary: MockPerspectiveServer, valid_until_ts: int
        ) -> JsonDict:
            response = {
                "server_name": SERVER_NAME,
                "old_verify_keys": {},
                "valid_until_ts": valid_until_ts,
                "verify_keys": {
                    testverifykey_id: {"key": encode_verify_key_base64(testverifykey)}
                },
            }
            signedjson.sign.sign_json(response, SERVER_NAME, testkey)
            notary.sign_response(response)
            return response

        responses = {
            self.mock_perspective_server.server_name: build_response(
                self.mock_perspective_server, SHORT_TS
            ),
            other_notary.server_name: build_response(other_notary, LONG_TS),
        }

        async def post_json(
            destination: str, path: str, data: JsonDict, **kwargs: Any
        ) -> JsonDict:
            self.assertEqual(path, "/_matrix/key/v2/query")
            return {"server_keys": [responses[destination]]}

        self.http_client.post_json.side_effect = post_json

        # Exercise both fan-out orders. Each notary's response is controlled
        # directly above, so a last-write-wins merge cannot pass by accident.
        for key_servers in (
            [trusted(self.mock_perspective_server), trusted(other_notary)],
            [trusted(other_notary), trusted(self.mock_perspective_server)],
        ):
            fetcher = PerspectivesKeyFetcher(self.hs)
            fetcher.key_servers = key_servers

            keys = self.get_success(
                fetcher.get_keys(SERVER_NAME, [testverifykey_id], 0)
            )

            self.assertIn(testverifykey_id, keys)
            self.assertEqual(keys[testverifykey_id].valid_until_ts, LONG_TS)
            self.assertEqual(keys[testverifykey_id].verify_key, testverifykey)

    def test_logs_candidate_windows_when_no_notary_covers_minimum(self) -> None:
        """When no notary can satisfy the requested minimum, log every
        notary's candidate window for that key.

        This is the failure mode that used to be silent: all notaries answer
        200, the merge succeeds, and only a later signature check reports
        that the key had expired before the event.
        """
        self.reactor.advance(100)

        other_notary = MockPerspectiveServer()
        other_notary.server_name = "mock_server_2"

        def trusted(notary: MockPerspectiveServer) -> "TrustedKeyServer":
            verify_key = get_verify_key(notary.key)
            return TrustedKeyServer(
                server_name=notary.server_name,
                verify_keys={get_key_id(verify_key): verify_key},
            )

        fetcher = PerspectivesKeyFetcher(self.hs)
        fetcher.key_servers = [
            trusted(self.mock_perspective_server),
            trusted(other_notary),
        ]

        SERVER_NAME = "server2"
        testkey = signedjson.key.generate_signing_key("ver1")
        testverifykey = get_verify_key(testkey)
        testverifykey_id = get_key_id(testkey)

        EARLY_TS = 100 * 1000
        LATER_TS = 150 * 1000
        MINIMUM_TS = 200 * 1000

        def build_response(
            notary: MockPerspectiveServer, valid_until_ts: int
        ) -> JsonDict:
            response = {
                "server_name": SERVER_NAME,
                "old_verify_keys": {},
                "valid_until_ts": valid_until_ts,
                "verify_keys": {
                    testverifykey_id: {"key": encode_verify_key_base64(testverifykey)}
                },
            }
            signedjson.sign.sign_json(response, SERVER_NAME, testkey)
            notary.sign_response(response)
            return response

        responses = {
            self.mock_perspective_server.server_name: build_response(
                self.mock_perspective_server, EARLY_TS
            ),
            other_notary.server_name: build_response(other_notary, LATER_TS),
        }

        async def post_json(
            destination: str, path: str, data: JsonDict, **kwargs: Any
        ) -> JsonDict:
            self.assertEqual(path, "/_matrix/key/v2/query")
            return {"server_keys": [responses[destination]]}

        self.http_client.post_json.side_effect = post_json

        with self.assertLogs("synapse.crypto.keyring", level="WARNING") as logs:
            keys = self.get_success(
                fetcher.get_keys(SERVER_NAME, [testverifykey_id], MINIMUM_TS)
            )

        # The merged key is still returned (the caller decides what to do with
        # it), but the log must show both notary windows and the minimum.
        self.assertEqual(keys[testverifykey_id].valid_until_ts, LATER_TS)
        warning = "\n".join(logs.output)
        self.assertIn("could not satisfy", warning)
        self.assertIn(f"{SERVER_NAME}/{testverifykey_id}", warning)
        self.assertIn(str(MINIMUM_TS), warning)
        self.assertIn(
            f"{self.mock_perspective_server.server_name}: {SERVER_NAME}/", warning
        )
        self.assertIn(f"{other_notary.server_name}: {SERVER_NAME}/", warning)
        self.assertIn(str(EARLY_TS), warning)
        self.assertIn(str(LATER_TS), warning)

    def test_get_perspectives_own_key(self) -> None:
        """Check that we can get the perspectives server's own keys

        This is slightly complicated by the fact that the perspectives server may
        use different keys for signing notary responses.
        """

        # arbitrarily advance the clock a bit
        self.reactor.advance(100)

        fetcher = PerspectivesKeyFetcher(self.hs)

        SERVER_NAME = self.mock_perspective_server.server_name
        testkey = signedjson.key.generate_signing_key("ver1")
        testverifykey = signedjson.key.get_verify_key(testkey)
        testverifykey_id = "ed25519:ver1"
        VALID_UNTIL_TS = 200 * 1000

        response = self.build_perspectives_response(
            SERVER_NAME, testkey, VALID_UNTIL_TS
        )

        self.expect_outgoing_key_query(SERVER_NAME, "key1", response)

        keys = self.get_success(fetcher.get_keys(SERVER_NAME, ["key1"], 0))
        self.assertIn(testverifykey_id, keys)
        k = keys[testverifykey_id]
        self.assertEqual(k.valid_until_ts, VALID_UNTIL_TS)
        self.assertEqual(k.verify_key, testverifykey)
        self.assertEqual(k.verify_key.alg, "ed25519")
        self.assertEqual(k.verify_key.version, "ver1")

        # check that the perspectives store is correctly updated
        key_json = self.get_success(
            self.hs.get_datastores().main.get_server_keys_json_for_remote(
                SERVER_NAME, [testverifykey_id]
            )
        )
        res = key_json[testverifykey_id]
        self.assertIsNotNone(res)
        assert res is not None
        self.assertEqual(res.added_ts, self.clock.time_msec())
        self.assertEqual(res.valid_until_ts, VALID_UNTIL_TS)

        self.assertEqual(res.key_json, canonicaljson.encode_canonical_json(response))

    def test_invalid_perspectives_responses(self) -> None:
        """Check that invalid responses from the perspectives server are rejected"""
        # arbitrarily advance the clock a bit
        self.reactor.advance(100)

        SERVER_NAME = "server2"
        testkey = signedjson.key.generate_signing_key("ver1")
        testverifykey = signedjson.key.get_verify_key(testkey)
        testverifykey_id = "ed25519:ver1"
        VALID_UNTIL_TS = 200 * 1000

        def build_response() -> dict:
            return self.build_perspectives_response(
                SERVER_NAME, testkey, VALID_UNTIL_TS
            )

        def get_key_from_perspectives(response: JsonDict) -> dict[str, FetchKeyResult]:
            fetcher = PerspectivesKeyFetcher(self.hs)
            self.expect_outgoing_key_query(SERVER_NAME, "key1", response)
            return self.get_success(fetcher.get_keys(SERVER_NAME, ["key1"], 0))

        # start with a valid response so we can check we are testing the right thing
        response = build_response()
        keys = get_key_from_perspectives(response)
        k = keys[testverifykey_id]
        self.assertEqual(k.verify_key, testverifykey)

        # remove the perspectives server's signature
        response = build_response()
        del response["signatures"][self.mock_perspective_server.server_name]
        keys = get_key_from_perspectives(response)
        self.assertEqual(keys, {}, "Expected empty dict with missing persp server sig")

        # remove the origin server's signature
        response = build_response()
        del response["signatures"][SERVER_NAME]
        keys = get_key_from_perspectives(response)
        self.assertEqual(keys, {}, "Expected empty dict with missing origin server sig")

    def _query_notary(self, raw_response: str, *server_names: str) -> dict:
        """Have the notary reply with the given raw JSON to a single batched query.

        Returns the fetched key IDs for each server.
        """

        async def post_json(
            destination: str, path: str, data: JsonDict, parser: Any, **kwargs: Any
        ) -> JsonDict:
            parser.write(raw_response.encode())
            try:
                return parser.finish()
            except ValueError as e:
                # As the real client does.
                raise RequestSendFailed(e, can_retry=False) from e

        self.http_client.post_json.side_effect = post_json
        fetcher = PerspectivesKeyFetcher(self.hs)
        result = self.get_success(
            fetcher._fetch_keys(
                [_FetchKeyRequest(name, 0, ["ed25519:good"]) for name in server_names]
            )
        )
        return {name: set(keys) for name, keys in result.items()}

    def _build_malformed_payload(self, kind: str, server_name: str) -> str:
        """Build a payload listing `ed25519:bad`, which must not be admitted."""
        notary = self.mock_perspective_server
        key = signedjson.key.generate_signing_key("bad")
        payload = self.build_perspectives_response(server_name, key, 200 * 1000)

        if kind == "not_an_object":
            return "[]"
        elif kind == "duplicate_server_name":
            return '{"server_name":"other",' + json.dumps(payload)[1:]
        elif kind == "nested_duplicate":
            raw = json.dumps(payload)
            duplicated = raw.replace('{"key":', '{"key":"x","key":')
            self.assertNotEqual(raw, duplicated)
            return duplicated
        elif kind == "invalid_origin_signature":
            payload["signatures"][server_name]["ed25519:bad"] = encode_base64(bytes(64))
            return json.dumps(payload)
        elif kind == "invalid_notary_signature":
            for key_id in payload["signatures"][notary.server_name]:
                payload["signatures"][notary.server_name][key_id] = encode_base64(
                    bytes(64)
                )
            return json.dumps(payload)

        # The rest are correctly signed by `ed25519:bad`.
        if kind == "wrong_key_length":
            payload["verify_keys"]["ed25519:short"] = {"key": encode_base64(b"short")}
        elif kind == "unsigned_active_key":
            unsigned = signedjson.key.generate_signing_key("unsigned")
            payload["verify_keys"]["ed25519:unsigned"] = {
                "key": encode_verify_key_base64(get_verify_key(unsigned))
            }
        elif kind == "non_object_verify_keys":
            payload["verify_keys"] = []
        else:
            del payload[kind.removeprefix("missing_")]
        del payload["signatures"]
        signedjson.sign.sign_json(payload, server_name, key)
        notary.sign_response(payload)
        return json.dumps(payload)

    @parameterized.expand(
        [
            ("not_an_object",),
            ("duplicate_server_name",),
            ("nested_duplicate",),
            ("invalid_origin_signature",),
            ("invalid_notary_signature",),
            ("unsigned_active_key",),
            ("wrong_key_length",),
            ("non_object_verify_keys",),
            ("missing_verify_keys",),
            ("missing_valid_until_ts",),
            ("missing_server_name",),
        ]
    )
    def test_malformed_payload_does_not_affect_others(self, kind: str) -> None:
        """A malformed payload is ignored, wherever it is in the notary's response,
        without losing keys for the same server or for others in the batch."""
        self.reactor.advance(100)

        for order in ("first", "last"):
            same, other = f"same-{order}", f"other-{order}"
            good = [
                json.dumps(
                    self.build_perspectives_response(
                        name, signedjson.key.generate_signing_key("good"), 200 * 1000
                    )
                )
                for name in (same, other)
            ]
            bad = [self._build_malformed_payload(kind, same)]
            payloads = bad + good if order == "first" else good + bad

            keys = self._query_notary(
                '{"server_keys":[%s]}' % ",".join(payloads), same, other
            )
            self.assertEqual(
                keys, {same: {"ed25519:good"}, other: {"ed25519:good"}}, order
            )

    def test_ambiguous_notary_response_is_rejected(self) -> None:
        """If `server_keys` is repeated, we can't tell which one is meant."""
        self.reactor.advance(100)
        payload = json.dumps(
            self.build_perspectives_response(
                "server2", signedjson.key.generate_signing_key("good"), 200 * 1000
            )
        )
        response = '{"server_keys":[],"server_keys":[%s]}' % payload
        self.assertEqual(self._query_notary(response, "server2"), {})


def get_key_id(key: SigningKey | VerifyKey) -> str:
    """Get the matrix ID tag for a given SigningKey or VerifyKey"""
    return "%s:%s" % (key.alg, key.version)
