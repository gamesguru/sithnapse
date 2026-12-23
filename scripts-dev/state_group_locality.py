#!/usr/bin/env python3
"""Compare data layouts for the `event_to_state_group` runs on a lookup trace.

Record a trace by running Synapse with `SYNAPSE_STATE_GROUP_TRACE=/path/trace`,
then:  scripts-dev/state_group_locality.py /path/trace.*

Each layout is modelled as one fully compacted run cut into fixed-size blocks.
For every lookup batch this counts the distinct blocks holding its ids, and the
block reads left after an LRU cache shared across batches. It models neither
several runs, nor readahead, nor seek distance, and an id with no traced event
is ignored (the quotient index would reject it without a read).

Feed it the files of one server at a time.
"""

import argparse
import hashlib
import heapq
import json
import sys
from collections import OrderedDict, defaultdict
from collections.abc import Callable, Iterable
from typing import Any

Event = dict[str, Any]


def hashed(event_id: str) -> bytes:
    return hashlib.sha256(b"event_to_state_group:" + event_id.encode()).digest()[:16]


def sorted_by(key: Callable[[Event], tuple]) -> Callable[[dict[str, Event]], list[str]]:
    return lambda events: sorted(events, key=lambda i: (*key(events[i]), hashed(i)))


def room_depth_first(events: dict[str, Event]) -> list[str]:
    """Per room, Kahn's algorithm taking the most recently unlocked event
    first. Parents outside the trace are ignored. Ties go to the lowest
    (depth, state group)."""
    waiting: dict[str, int] = {}
    children: dict[str, list[str]] = defaultdict(list)
    roots: dict[str, list[tuple[int, int, str]]] = defaultdict(list)

    def rank(event_id: str) -> tuple[int, int, str]:
        return (events[event_id]["depth"], events[event_id]["sg"], event_id)

    for event_id, event in events.items():
        parents = {
            p
            for p in event["prev"]
            if p in events and events[p]["room"] == event["room"]
        }
        waiting[event_id] = len(parents)
        for parent in parents:
            children[parent].append(event_id)
        if not parents:
            heapq.heappush(roots[event["room"]], rank(event_id))

    order: list[str] = []
    for room in sorted(roots):
        heap = roots[room]
        while heap:
            stack = [heapq.heappop(heap)[2]]
            while stack:
                event_id = stack.pop()
                order.append(event_id)
                ready = []
                for child in children[event_id]:
                    waiting[child] -= 1
                    if waiting[child] == 0:
                        ready.append(child)
                # Pushed last, popped first.
                stack.extend(sorted(ready, key=rank, reverse=True))
    if len(order) != len(events):
        raise SystemExit("the traced parent graph has a cycle")
    return order


LAYOUTS: dict[str, Callable[[dict[str, Event]], list[str]]] = {
    "hash": sorted_by(lambda e: ()),
    "sg": sorted_by(lambda e: (e["sg"],)),
    "room,sg": sorted_by(lambda e: (e["room"], e["sg"])),
    "room,depth,sg": sorted_by(lambda e: (e["room"], e["depth"], e["sg"])),
    "room,dfs-kahn": room_depth_first,
}


def load(paths: Iterable[str]) -> tuple[dict[str, Event], list[dict[str, Any]]]:
    events: dict[str, Event] = {}
    lookups: list[dict[str, Any]] = []
    repoints: list[tuple[float, str, int]] = []
    undecodable = 0
    for path in paths:
        with open(path, encoding="utf-8") as source:
            for line in source:
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    undecodable += 1
                    continue
                if record["t"] == "event":
                    events[record["id"]] = record
                elif record["t"] == "repoint":
                    repoints.append((record["at"], record["id"], record["sg"]))
                elif record["t"] == "lookup":
                    lookups.append(record)
                # Other record types do not describe a lookup batch.
    # A repoint may be logged before the event record in a different file.
    # Sort stably by timestamp so equal timestamps keep their log order.
    repoints.sort(key=lambda item: item[0])
    for _, event_id, state_group in repoints:
        if event_id in events:
            events[event_id]["sg"] = state_group
    lookups.sort(key=lambda record: record["at"])
    if undecodable:
        print(f"Skipped {undecodable} undecodable trace line(s)", file=sys.stderr)
    return events, lookups


def measure(
    order: list[str],
    lookups: list[dict[str, Any]],
    per_block: int,
    cache_blocks: int,
) -> dict[str, list[int]]:
    """Per purpose: [blocks touched, reads after the cache]."""
    block = {event_id: n // per_block for n, event_id in enumerate(order)}
    cache: OrderedDict[int, None] = OrderedDict()
    totals: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for lookup in lookups:
        touched = sorted({block[i] for i in lookup["ids"] if i in block})
        for purpose in (lookup["why"], "ALL"):
            totals[purpose][0] += len(touched)
        for number in touched:
            if number in cache:
                cache.move_to_end(number)
                continue
            totals[lookup["why"]][1] += 1
            totals["ALL"][1] += 1
            cache[number] = None
            if len(cache) > cache_blocks:
                cache.popitem(last=False)
    return totals


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("traces", nargs="+")
    parser.add_argument("--per-block", type=int, default=120)
    parser.add_argument(
        "--cache-blocks",
        default="0,16,64,256",
        help="comma-separated block caches to compare; 0 is pure cold",
    )
    args = parser.parse_args()
    if args.per_block <= 0:
        parser.error("--per-block must be a positive integer")
    cache_sizes = [
        int(value) for value in args.cache_blocks.split(",") if value.strip()
    ]
    events, lookups = load(args.traces)
    if not events or not lookups:
        raise SystemExit("the trace needs both event and lookup records")

    rooms: defaultdict[str, int] = defaultdict(int)
    for event in events.values():
        rooms[event["room"]] += 1
    found = [i for lookup in lookups for i in lookup["ids"] if i in events]
    print(
        f"{len(events)} events in {len(rooms)} rooms (largest {max(rooms.values())}); "
        f"{len(lookups)} batches, {len(found)} ids with a traced event; "
        f"{args.per_block} per block, caches {cache_sizes}"
    )
    if max(rooms.values()) < 10 * args.per_block:
        print("WARNING: no room spans 10 blocks; this trace cannot separate layouts")
    print(f"{'layout':<15} {'cache':>5} {'purpose':<28} {'touched':>10} {'reads':>10}")
    for name, order_of in LAYOUTS.items():
        order = order_of(events)
        for cache_blocks in cache_sizes:
            totals = measure(order, lookups, args.per_block, cache_blocks)
            for purpose, (touched, reads) in sorted(totals.items()):
                print(
                    f"{name:<15} {cache_blocks:>5} {purpose:<28} "
                    f"{touched:>10} {reads:>10}"
                )


if __name__ == "__main__":
    main()
