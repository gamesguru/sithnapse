#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright 2014-2016 OpenMarket Ltd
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

import logging

import attr
from signedjson.types import VerifyKey

logger = logging.getLogger(__name__)


@attr.s(slots=True, frozen=True, auto_attribs=True)
class FetchKeyResult:
    verify_key: VerifyKey  # the key itself
    valid_until_ts: int  # how long we can use this key for
    # Other bodies observed for the same (server, key ID), with their own
    # validity windows. A key ID collision must not make earlier bodies
    # impossible to use for historical event signatures.
    alternate_keys: tuple[tuple[VerifyKey, int], ...] = ()
    # The bodies above (as raw bytes) whose window is a retirement bound
    # (`expired_ts`) rather than the `valid_until_ts` of an active listing.
    retired_bodies: frozenset[bytes] = frozenset()

    def candidates(self) -> tuple[tuple[VerifyKey, int], ...]:
        return ((self.verify_key, self.valid_until_ts), *self.alternate_keys)


def merge_fetch_key_results(
    primary: FetchKeyResult, *others: FetchKeyResult
) -> FetchKeyResult:
    """Combine observed bodies without changing which body is authoritative.

    `primary`'s verify key stays the binding; other bodies observed for the same
    key ID become `alternate_keys`. Each body gets the longest window seen for
    it, except that a retirement bound always replaces an active window: a stale
    active listing must not extend a retired key. Alternates are ordered by body
    bytes so the result is stable.
    """
    primary_body = primary.verify_key.encode()
    # body -> (key, window, whether the window is a retirement bound)
    merged: dict[bytes, tuple[VerifyKey, int, bool]] = {}
    for result in (primary, *others):
        for key, valid_until_ts in result.candidates():
            body = key.encode()
            retired = body in result.retired_bodies
            previous = merged.get(body)
            if previous is None or (retired, valid_until_ts) > (
                previous[2],
                previous[1],
            ):
                merged[body] = (key, valid_until_ts, retired)

    return FetchKeyResult(
        primary.verify_key,
        merged[primary_body][1],
        tuple(merged[body][:2] for body in sorted(merged) if body != primary_body),
        frozenset(body for body, (_, _, retired) in merged.items() if retired),
    )


@attr.s(slots=True, frozen=True, auto_attribs=True)
class FetchKeyResultForRemote:
    key_json: bytes  # the full key JSON
    valid_until_ts: int  # how long we can use this key for, in milliseconds.
    added_ts: int  # When we added this key, in milliseconds.
