#!/usr/bin/env python3
"""Federate a converted mtxdb server with a fresh isolated local peer.

    .venv/bin/python scripts-dev/gg/test_migrated_federation.py STORE DUMP \
        --server-name sith.nutra.tk [--mtxdb PATH] [--keep]

Uses the same isolated two-server harness as test_migrated_workers.py:
server A runs the converted store with a worker, server B is a fresh peer.
The test invites/joins B to an existing migrated room, compares migrated
state/history, and exchanges new events in both directions while checking the
worker sees inbound federation writes. Because the isolated peer has no network
access to historical homeservers and this checkout uses a throwaway signing key,
B is configured with federation.accept_unverifiable_event_ids for the migrated
event IDs; content hashes and auth checks still run normally.

Nothing here contacts a production server or changes the backup/store/dump.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_migrated_workers import (  # noqa: E402
    CLIENT,
    HARNESS_TMP_ENV,
    PEER_SERVER,
    Harness,
    http,
    http_status,
    isolate,
    login_as,
    quote,
    wait_until,
)


def fetch_peer_messages(
    harness: Harness, room_id: str, limit: int = 100
) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    token = ""
    seen_tokens: set[str] = set()
    for _ in range(5):
        status, page = http_status(
            harness.base_b,
            "GET",
            f"{CLIENT}/rooms/{quote(room_id)}/messages?dir=b&limit={limit}{token}",
            harness.peer_token,
            timeout=120,
        )
        if status != 200:
            return events
        events.extend(page.get("chunk", []))
        next_token = page.get("end")
        if not next_token or next_token in seen_tokens:
            break
        seen_tokens.add(next_token)
        token = f"&from={quote(next_token)}"
    return events


def run_federation(harness: Harness) -> None:
    # Find a migrated room with a local member and at least one old message.
    rows = harness.q_a(
        "SELECT room_id FROM events WHERE NOT outlier GROUP BY 1 ORDER BY count(*) ASC"
    )
    chosen: dict[str, Any] | None = None
    for (room_id,) in rows:
        old_messages = harness.q_a(
            "SELECT event_id FROM events WHERE room_id=%s AND NOT outlier"
            " AND rejection_reason IS NULL AND type='m.room.message'"
            " ORDER BY stream_ordering ASC LIMIT 1",
            room_id,
        )
        if not old_messages:
            continue
        members = harness.q_a(
            "SELECT user_id FROM local_current_membership JOIN users ON name = user_id"
            " WHERE room_id=%s AND membership='join' AND deactivated=0"
            " AND appservice_id IS NULL ORDER BY user_id",
            room_id,
        )
        for (member,) in members:
            member_token = login_as(harness.base_a, harness.master_token, member)
            status, state = http_status(
                harness.base_a,
                "GET",
                f"{CLIENT}/rooms/{quote(room_id)}/state",
                member_token,
            )
            if status != 200:
                continue
            join_rule = None
            power_content: dict[str, Any] = {}
            for event in state:
                if event["type"] == "m.room.join_rules":
                    join_rule = event.get("content", {}).get("join_rule")
                elif event["type"] == "m.room.power_levels":
                    power_content = event.get("content", {})
            send_level = power_content.get("events", {}).get(
                "m.room.message", power_content.get("events_default", 0)
            )
            # Bob joins as a level-0 user; only pick a room where he may speak.
            if send_level > 0:
                continue
            invited = False
            if join_rule != "public":
                status, body = http_status(
                    harness.base_a,
                    "POST",
                    f"{CLIENT}/rooms/{quote(room_id)}/invite",
                    member_token,
                    {"user_id": harness.bob},
                )
                if status != 200:
                    continue
                invited = True
            chosen = {
                "room_id": room_id,
                "local_member": member,
                "member_token": member_token,
                "join_rule": join_rule,
                "send_level": send_level,
                "invited": invited,
                "old_event_id": old_messages[0][0],
                "state": state,
            }
            break
        if chosen:
            break
    if chosen is None:
        harness.problem("could not find a migrated room that peer B could join")
        return
    room_id = chosen["room_id"]
    room_version = harness.q_a(
        "SELECT room_version FROM rooms WHERE room_id=%s", room_id
    )[0][0]
    harness.observations["room"] = {
        "room_id": room_id,
        "room_version": room_version,
        "local_member": chosen["local_member"],
        "join_rule": chosen["join_rule"],
        "invited": chosen["invited"],
        "old_event_id": chosen["old_event_id"],
    }
    print(f"federating migrated room {room_id} (version {room_version})", flush=True)

    if chosen["invited"]:
        wait_until(
            lambda: harness.q_b(
                "SELECT membership FROM local_current_membership"
                " WHERE room_id=%s AND user_id=%s",
                room_id,
                harness.bob,
            )
            == [("invite",)]
            or harness.q_b(
                "SELECT membership FROM local_current_membership"
                " WHERE room_id=%s AND user_id=%s",
                room_id,
                harness.bob,
            )
            == [("join",)],
            description="peer B received invite",
        )
    status, body = http_status(
        harness.base_b,
        "POST",
        f"{CLIENT}/join/{quote(room_id)}?server_name={quote(harness.server_a)}",
        harness.peer_token,
        {},
        timeout=300,
    )
    if status != 200:
        harness.problem(f"peer B join failed: {status} {body}")
        return
    wait_until(
        lambda: harness.q_b(
            "SELECT membership FROM local_current_membership"
            " WHERE room_id=%s AND user_id=%s",
            room_id,
            harness.bob,
        )
        == [("join",)],
        description="peer B joined migrated room",
    )

    # Compare migrated non-member current state served to B with A's SQL.
    expected = {
        row[0]
        for row in harness.q_a(
            "SELECT ce.event_id FROM current_state_events ce JOIN events e"
            " ON e.event_id=ce.event_id WHERE ce.room_id=%s AND e.type!='m.room.member'",
            room_id,
        )
    }
    status, b_state = http_status(
        harness.base_b,
        "GET",
        f"{CLIENT}/rooms/{quote(room_id)}/state",
        harness.peer_token,
    )
    if status != 200:
        harness.problem(f"peer B state request failed: {status} {b_state}")
    else:
        served = {
            event["event_id"] for event in b_state if event["type"] != "m.room.member"
        }
        missing = expected - served
        extra = served - expected
        harness.observations["state_comparison"] = {
            "expected_non_member": len(expected),
            "served_non_member": len(served),
            "missing": len(missing),
            "extra": len(extra),
            "missing_sample": sorted(missing)[:5],
            "extra_sample": sorted(extra)[:5],
        }
        if missing or extra:
            harness.problem(
                f"federated state mismatch: {len(missing)} missing, {len(extra)} extra"
            )

    # Worker serves an old migrated event, and B backfills it from A.
    old_event_id = chosen["old_event_id"]
    status, body = http_status(
        harness.base_w,
        "GET",
        f"{CLIENT}/rooms/{quote(room_id)}/event/{quote(old_event_id)}",
        chosen["member_token"],
    )
    if status != 200:
        harness.problem(f"worker failed old migrated event read: {status} {body}")
    else:
        harness.observations["old_event"] = {
            "event_id": old_event_id,
            "type": body.get("type"),
            "sender": body.get("sender"),
        }

    def peer_has_old() -> bool:
        if harness.q_b("SELECT count(*) FROM events WHERE event_id=%s", old_event_id)[
            0
        ][0]:
            return True
        return any(
            event.get("event_id") == old_event_id
            for event in fetch_peer_messages(harness, room_id)
        )

    try:
        wait_until(peer_has_old, timeout=60, description="peer B backfilled old event")
    except TimeoutError:
        harness.problem("peer B did not fetch the old migrated event from A")
    harness.observations["old_event_fetched_by_peer"] = (
        harness.q_b("SELECT count(*) FROM events WHERE event_id=%s", old_event_id)[0][0]
        == 1
    )

    # Exchange new messages both ways.
    event_a = http(
        harness.base_a,
        "PUT",
        f"{CLIENT}/rooms/{quote(room_id)}/send/m.room.message/fed-a",
        chosen["member_token"],
        {"msgtype": "m.text", "body": "federation from A"},
    )["event_id"]
    wait_until(
        lambda: harness.q_b("SELECT count(*) FROM events WHERE event_id=%s", event_a)[
            0
        ][0]
        == 1,
        timeout=90,
        description="peer B received A's federated message",
    )
    event_b = http(
        harness.base_b,
        "PUT",
        f"{CLIENT}/rooms/{quote(room_id)}/send/m.room.message/fed-b",
        harness.peer_token,
        {"msgtype": "m.text", "body": "federation from B"},
    )["event_id"]
    wait_until(
        lambda: harness.q_a("SELECT count(*) FROM events WHERE event_id=%s", event_b)[
            0
        ][0]
        == 1,
        timeout=90,
        description="A stored B's federated message",
    )

    def worker_message_ids() -> set[str]:
        status, page = http_status(
            harness.base_w,
            "GET",
            f"{CLIENT}/rooms/{quote(room_id)}/messages?dir=b&limit=100",
            chosen["member_token"],
            timeout=60,
        )
        if status != 200:
            return set()
        return {event["event_id"] for event in page.get("chunk", [])}

    try:
        wait_until(
            lambda: event_b in worker_message_ids(),
            timeout=60,
            description="worker saw inbound federated message",
        )
    except TimeoutError:
        harness.problem("worker did not see inbound federated message from B")
    worker_ids = worker_message_ids()
    harness.observations["messages"] = {
        "from_a": event_a,
        "from_b": event_b,
        "worker_saw_from_a": event_a in worker_ids,
        "worker_saw_from_b": event_b in worker_ids,
    }
    status, body = http_status(
        harness.base_w,
        "GET",
        f"{CLIENT}/rooms/{quote(room_id)}/event/{quote(event_b)}",
        chosen["member_token"],
    )
    if status != 200:
        harness.problem(f"worker event read after federation failed: {status} {body}")

    # Check A's server logs for unexpected errors.
    error_lines = []
    expected_key_fetch_errors = 0
    for log_name in ("a-master.log", "a-worker1.log", "b-master.log"):
        path = harness.work / log_name
        if path.exists():
            for line in path.read_text(errors="replace").splitlines():
                if " ERROR " in line or " CRITICAL " in line:
                    # The isolated peer has no DNS/keys for historical domains
                    # of the migrated room; those key fetches are expected.
                    if "synapse.crypto.keyring Error getting keys from " in line:
                        expected_key_fetch_errors += 1
                        continue
                    error_lines.append(f"{log_name}: {line}")
    harness.observations["server_log_errors"] = len(error_lines)
    harness.observations["expected_offline_key_fetch_errors"] = (
        expected_key_fetch_errors
    )
    if error_lines:
        harness.observations["server_log_first_errors"] = error_lines[:3]
        harness.problem(f"server logged errors: {error_lines[:3]}")
    b_log = harness.work / "b-master.log"
    if b_log.exists():
        harness.observations["peer_accepted_unverifiable_migrated_events"] = sum(
            "Accepting $" in line and "accept_unverifiable_event_ids" in line
            for line in b_log.read_text(errors="replace").splitlines()
        )
    print("federation checks finished", flush=True)


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("store", type=Path)
    parser.add_argument("dump", type=Path)
    parser.add_argument("--server-name", required=True)
    parser.add_argument("--mtxdb", type=Path, default=None)
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    if not (args.store / "db.meta").exists():
        parser.error(f"{args.store} is not an mtxdb store")
    if not args.dump.exists():
        parser.error(f"{args.dump} does not exist")
    isolate()
    work = Path(tempfile.mkdtemp(prefix="test-federation-", dir=args.store.parent))
    harness = Harness(
        work,
        args.store.resolve(),
        args.dump,
        args.server_name,
        args.mtxdb.resolve() if args.mtxdb else None,
        args.keep,
        accept_unverifiable_migrated_events=True,
    )
    try:
        harness.setup()
        print(
            f"peer: {harness.bob} @ {PEER_SERVER}; A: {harness.alice} @ {harness.server_a}",
            flush=True,
        )
        run_federation(harness)
        summary_path = work / "federation-test-summary.json"
        summary_path.write_text(json.dumps(harness.observations, indent=2) + "\n")
        print(f"summary json: {summary_path}", flush=True)
    finally:
        harness.teardown()
        if harness.problems or args.keep:
            print(f"logs and copies are in {work}", flush=True)
        else:
            shutil.rmtree(work, ignore_errors=True)
        tmp = os.environ.get(HARNESS_TMP_ENV)
        if tmp:
            shutil.rmtree(tmp, ignore_errors=True)
    for problem in harness.problems:
        print(f"PROBLEM {problem}")
    if harness.problems:
        print(f"FAILED: {len(harness.problems)} problem(s)")
    else:
        print("PASSED: isolated federation checks passed")
    raise SystemExit(bool(harness.problems))


if __name__ == "__main__":
    main()
