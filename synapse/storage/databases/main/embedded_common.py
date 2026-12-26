from __future__ import annotations

import atexit
import json
import logging
import os
import sys
import threading
import time
import traceback
from collections import defaultdict, deque
from contextlib import contextmanager
from enum import Enum, auto
from functools import partial
from typing import IO, TYPE_CHECKING, Any, Callable, Iterable, Iterator, TypeVar

from synapse.util.timings_flush import register_periodic_flush

if TYPE_CHECKING:
    from synapse.synapse_rust.mtxdb_engine import MtxdbTransaction
    from synapse.util.clock import Clock, DelayedCallWrapper

logger = logging.getLogger(__name__)

# Module-level flag: when True, all DURABLE-tier sync() calls are suppressed.
# Set once during HomeServer init via configure_sync(); never mutated after.
_sync_disabled: bool = False

# Whether any store in this process configured an embedded engine. Set once
# during HomeServer init (see StateGroupDataStore.__init__); monotonic
# (only ever False -> True), so multi-homeserver processes sharing this
# module (e.g. Complement trial) can't unset it for each other. Lets
# maybe_sync/sync_now no-op when the engine was never configured instead of
# importing the native module and issuing FFI syncs against a never-opened
# engine.
_engine_configured: bool = False

# ── FFI boundary timing (opt-in via SYNAPSE_PG_TIMINGS=1) ────────────────
_FFI_TIMINGS: dict[str, float] = defaultdict(float)
_FFI_TIMING_COUNTS: dict[str, int] = defaultdict(int)
_FFI_COUNTERS: dict[str, int] = defaultdict(int)
_FFI_BATCH_SIZES: dict[str, deque[int]] = defaultdict(
    lambda: deque(maxlen=_FFI_LATENCY_LIMIT)
)
_FFI_LATENCY_LIMIT = 4096
_FFI_LATENCIES: dict[str, deque[float]] = defaultdict(
    lambda: deque(maxlen=_FFI_LATENCY_LIMIT)
)
_DIAGNOSTIC_TIMINGS_SUPPRESSED = 0
# Read once at import time (the pattern state/bg_updates.py and
# database.py already use): re-running os.environ.get() on every
# diagnostic call is a measurable per-event cost. Set the variable before
# the process starts; tests toggle counting via enable_ffi_counting().
_PG_TIMINGS_ENABLED: bool = bool(os.environ.get("SYNAPSE_PG_TIMINGS"))
_FFI_TIMING_LOCK: "threading.Lock | None" = (
    threading.Lock() if _PG_TIMINGS_ENABLED else None
)

_ffi_timings_file: IO[str] | None = None
if _PG_TIMINGS_ENABLED:
    _ffi_timings_path = os.environ.get("SYNAPSE_PG_TIMINGS_FILE")
    if _ffi_timings_path:
        try:
            _ffi_timings_file = open(_ffi_timings_path, "a")
        except OSError:
            pass


def _ffi_timings_print(*args: object) -> None:
    import sys

    print(*args, file=sys.stderr)
    if _ffi_timings_file is not None:
        print(*args, file=_ffi_timings_file)


def ffi_timing(tag: str, elapsed: float) -> None:
    if not _PG_TIMINGS_ENABLED or _DIAGNOSTIC_TIMINGS_SUPPRESSED:
        return
    lock = _FFI_TIMING_LOCK
    if lock is not None:
        with lock:
            _FFI_TIMINGS[tag] += elapsed
            _FFI_TIMING_COUNTS[tag] += 1
            _FFI_LATENCIES[tag].append(elapsed)
    else:
        _FFI_TIMINGS[tag] += elapsed
        _FFI_TIMING_COUNTS[tag] += 1
        _FFI_LATENCIES[tag].append(elapsed)


@contextmanager
def suppress_diagnostic_timings() -> Iterator[None]:
    """Temporarily exclude deliberately synthetic waits from diagnostics.

    Tests may hold this context across worker threads while replacing an FFI
    function with a blocking fake. This keeps the synchronization behavior
    under test while preventing the fake wait from being reported as native
    mtxdb latency.
    """
    global _DIAGNOSTIC_TIMINGS_SUPPRESSED
    _DIAGNOSTIC_TIMINGS_SUPPRESSED += 1
    try:
        yield
    finally:
        _DIAGNOSTIC_TIMINGS_SUPPRESSED -= 1


# When True, ffi_count() writes to _FFI_COUNTERS even without SYNAPSE_PG_TIMINGS.
# Only set by enable_ffi_counting() in tests; never set in production.
_ffi_counting_enabled: bool = False


def ffi_count(tag: str, count: int) -> None:
    """Record an opt-in count alongside FFI timing diagnostics.

    In production, this is a no-op unless SYNAPSE_PG_TIMINGS is set.
    Tests may activate counting via the enable_ffi_counting() context manager.
    """
    if _DIAGNOSTIC_TIMINGS_SUPPRESSED or (
        not _ffi_counting_enabled and not _PG_TIMINGS_ENABLED
    ):
        return
    lock = _FFI_TIMING_LOCK
    if lock is not None:
        with lock:
            _FFI_COUNTERS[tag] += count
    else:
        _FFI_COUNTERS[tag] += count


_T = TypeVar("_T")

# Same attempt count as `database.py`'s own retry loop
# (`MAX_NUMBER_OF_ATTEMPTS = 5`), no backoff between attempts, matching that
# convention for the same underlying mtxdb contention class.
_MAX_READ_CONTENTION_ATTEMPTS = 5


def retry_on_contention(call: Callable[[], _T], *, label: str) -> _T:
    """Retry `call` on transient mtxdb contention, re-raising the last error.

    Reads may raise `BlockingIOError` for journal/checkpoint contention.
    Writes may also raise it after their native collection-OCC retry budget is
    exhausted. `label` prefixes the diagnostic counters so the retrying call
    site stays identifiable.
    """
    for attempt in range(1, _MAX_READ_CONTENTION_ATTEMPTS + 1):
        try:
            return call()
        except BlockingIOError:
            ffi_count(f"{label}_contention_retries", 1)
            if attempt == _MAX_READ_CONTENTION_ATTEMPTS:
                ffi_count(f"{label}_contention_exhausted", 1)
                raise
    raise AssertionError("unreachable: loop always returns or raises")


def _count_sync_origin(kind: str, pools: Iterable[Pool] | None = None) -> None:
    """Count a durability-barrier request by who asked for it.

    Diagnostic only (needs SYNAPSE_PG_TIMINGS): the ``sync_origin.*`` counters
    show up in the "FFI batch counters" report, so a run reveals which call
    site issues the barriers (coalescer flush vs an explicit ``sync_now`` vs a
    direct ``maybe_sync``) and for which pools.
    """
    if not _PG_TIMINGS_ENABLED:
        return
    frame = sys._getframe(2)
    this_file = __file__
    while frame is not None and frame.f_code.co_filename == this_file:
        frame = frame.f_back  # type: ignore[assignment]
    caller = (
        f"{os.path.basename(frame.f_code.co_filename)[:-3]}.{frame.f_code.co_name}"
        if frame is not None
        else "?"
    )
    pool_tag = (
        "all" if pools is None else "+".join(sorted(p.name.lower() for p in pools))
    )
    ffi_count(f"sync_origin.{kind}.{caller}.{pool_tag}", 1)


def get_ffi_count(tag: str) -> int:
    """Return the current accumulated value of a named ffi_count counter.

    Only meaningful when SYNAPSE_PG_TIMINGS is set or inside an
    enable_ffi_counting() block.  Returns 0 for unseen or uncounted tags.
    """
    lock = _FFI_TIMING_LOCK
    if lock is not None:
        with lock:
            return _FFI_COUNTERS[tag]
    return _FFI_COUNTERS[tag]


@contextmanager
def enable_ffi_counting() -> Iterator[None]:
    """Context manager that activates ffi_count() for the duration of the block.

    Intended for tests that need to assert on hit/fallback counters without
    requiring SYNAPSE_PG_TIMINGS.  The counters start empty inside the block so
    that before/after snapshots are clean, and whatever the process had counted
    before is added back on exit, so a `SYNAPSE_PG_TIMINGS` run's totals are not
    wiped by the tests that use this.

    Not thread-safe; use only in single-threaded test code.
    """
    global _ffi_counting_enabled
    _ffi_counting_enabled = True
    earlier = dict(_FFI_COUNTERS)
    _FFI_COUNTERS.clear()
    try:
        yield
    finally:
        _ffi_counting_enabled = False
        for tag, count in earlier.items():
            _FFI_COUNTERS[tag] += count


def ffi_batch_size(tag: str, size: int) -> None:
    """Record an opt-in batch-size sample for FFI diagnostics."""
    if not _PG_TIMINGS_ENABLED or _DIAGNOSTIC_TIMINGS_SUPPRESSED:
        return
    lock = _FFI_TIMING_LOCK
    if lock is not None:
        with lock:
            _FFI_BATCH_SIZES[tag].append(size)
    else:
        _FFI_BATCH_SIZES[tag].append(size)


# ── Reactor-lag probe (opt-in via SYNAPSE_PG_TIMINGS=1) ──────────────────
#
# Every timer above brackets the duration of a call this module knows
# about. None of them can see time spent *before* a call starts -- e.g. a
# txn.call_after callback (an event-JSON sync, a coalescer flush, sync_now)
# blocking the Twisted reactor thread delays every other pending reactor
# callback in the process, including unrelated tests' code that never
# touches mtxdb. That delay is invisible to ffi_timing/mirror_timing and
# shows up only as unexplained wall-clock time elsewhere. This probe makes
# it visible directly: a sampler thread posts callbacks at a fixed interval,
# and the probe separates sampler wake lateness from callback dispatch delay.
# When a prior callback is still pending, it also snapshots the main thread's
# stack to show what is occupying it. This is diagnostic evidence, not by
# itself proof that a particular subsystem caused the delay.
_REACTOR_LAG_INTERVAL_SECS: float = 0.1
_REACTOR_LAG_RECORDS: deque[tuple[float, float, float]] = deque(
    maxlen=_FFI_LATENCY_LIMIT
)
_REACTOR_LAG_STACKS: deque[tuple[float, str]] = deque(maxlen=256)
_reactor_lag_probe_started: bool = False


def start_reactor_lag_probe(
    call_from_thread: Callable[[Callable[[], None]], None],
) -> Callable[[], None] | None:
    """Start an opt-in probe for sampler and Trial-reactor callback delays.

    No-op unless SYNAPSE_PG_TIMINGS is set. Idempotent -- a second call
    is a no-op. A sampler thread posts timestamped callbacks via
    ``call_from_thread`` so the probe doesn't leave a recurring DelayedCall
    in Trial's reactor (which its per-test leak check would correctly reject).
    """
    global _reactor_lag_probe_started
    if not _PG_TIMINGS_ENABLED:
        return None
    if _reactor_lag_probe_started:
        return None
    _reactor_lag_probe_started = True

    stop_event = threading.Event()

    pending_lock = threading.Lock()
    pending_callbacks = 0
    main_thread_id = threading.main_thread().ident

    def _record_lag(expected: float, posted_at: float) -> None:
        nonlocal pending_callbacks
        delivered_at = time.monotonic()
        with pending_lock:
            pending_callbacks -= 1
        record = (expected, posted_at, delivered_at)
        lock = _FFI_TIMING_LOCK
        if lock is not None:
            with lock:
                _REACTOR_LAG_RECORDS.append(record)
        else:
            _REACTOR_LAG_RECORDS.append(record)

    def _capture_main_stack(at: float) -> None:
        if main_thread_id is None:
            return
        frame = sys._current_frames().get(main_thread_id)
        if frame is None:
            return
        frames = traceback.extract_stack(frame, limit=12)
        signature = " <- ".join(
            f"{os.path.basename(item.filename)}:{item.lineno}:{item.name}"
            for item in frames[-8:]
        )
        _REACTOR_LAG_STACKS.append((at, signature))

    def _sample() -> None:
        nonlocal pending_callbacks
        expected = time.monotonic() + _REACTOR_LAG_INTERVAL_SECS
        while not stop_event.wait(max(0.0, expected - time.monotonic())):
            posted_at = time.monotonic()
            with pending_lock:
                reactor_callback_pending = pending_callbacks > 0
                pending_callbacks += 1
            if reactor_callback_pending:
                # Capture the main/reactor thread while an earlier posted
                # probe callback is still waiting to run. This identifies
                # the work occupying that thread during observed dispatch lag.
                _capture_main_stack(posted_at)
            try:

                def record_expected_lag(
                    deadline: float = expected, queued_at: float = posted_at
                ) -> None:
                    _record_lag(deadline, queued_at)

                call_from_thread(record_expected_lag)
            except Exception:
                with pending_lock:
                    pending_callbacks -= 1
                logger.debug(
                    "Reactor-lag probe could not enqueue a sample", exc_info=True
                )
                return
            # Keep a fixed cadence without flooding the reactor with
            # catch-up callbacks after the sampler thread itself is delayed.
            expected = max(
                expected + _REACTOR_LAG_INTERVAL_SECS,
                time.monotonic() + _REACTOR_LAG_INTERVAL_SECS,
            )

    sampler = threading.Thread(
        target=_sample, name="synapse-reactor-lag-probe", daemon=True
    )
    sampler.start()

    def stop() -> None:
        stop_event.set()
        sampler.join(timeout=1.0)

    return stop


@contextmanager
def lock_wait_timing(lock: threading.Lock, tag: str) -> Iterator[None]:
    """Measure lock acquisition wait and hold time separately.

    Recorded as `lock_wait_<tag>` and `lock_hold_<tag>` in the FFI timing
    report. No timing calls are made unless SYNAPSE_PG_TIMINGS is enabled.
    """
    if not _PG_TIMINGS_ENABLED:
        with lock:
            yield
        return
    start = time.monotonic()
    lock.acquire()
    acquired = time.monotonic()
    try:
        yield
    finally:
        held = time.monotonic() - acquired
        lock.release()
        ffi_timing(f"lock_wait_{tag}", acquired - start)
        ffi_timing(f"lock_hold_{tag}", held)


def _print_ffi_timings() -> None:
    """Flush cumulative FFI diagnostics when enabled and timings exist.

    With SYNAPSE_TIMINGS_RUN_DIR set, replace this process's JSON snapshot
    and ignore filesystem errors. Otherwise, print summaries; totals exclude
    ``:cpu`` spans already represented by their wall-time spans.
    """
    if not _PG_TIMINGS_ENABLED:
        return
    lock = _FFI_TIMING_LOCK
    if lock is None:
        return
    with lock:
        if not _FFI_TIMINGS:
            return
        timings = dict(_FFI_TIMINGS)
        counts = dict(_FFI_TIMING_COUNTS)
        counters = dict(_FFI_COUNTERS)
        batch_sizes = {k: sorted(v) for k, v in _FFI_BATCH_SIZES.items() if v}
        latencies = {k: sorted(v) for k, v in _FFI_LATENCIES.items() if v}
        reactor_lag_records = list(_REACTOR_LAG_RECORDS)
        reactor_lag_stacks = list(_REACTOR_LAG_STACKS)

    run_dir = os.environ.get("SYNAPSE_TIMINGS_RUN_DIR")
    if run_dir:
        tmp_path = os.path.join(
            run_dir, f"ffi_{os.getpid()}.{threading.get_ident()}.tmp"
        )
        final_path = os.path.join(run_dir, f"ffi_{os.getpid()}.json")
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(
                    {
                        "timings": timings,
                        "counts": counts,
                        "counters": counters,
                        "batch_sizes": batch_sizes,
                        "latencies": latencies,
                        "reactor_lag_records": reactor_lag_records,
                        "reactor_lag_stacks": reactor_lag_stacks,
                    },
                    f,
                )
            os.replace(tmp_path, final_path)
        except OSError:
            pass
        return

    _ffi_timings_print("\n=== FFI boundary timings ===")
    has_hist = bool(latencies)
    if has_hist:
        _ffi_timings_print(
            f"  {'':50s}  {'total':>10s}  {'calls':>6s}  {'avg':>12s}  {'p50':>11s}  {'p95':>11s}  {'p99':>11s}",
        )
    else:
        _ffi_timings_print(
            f"  {'':50s}  {'total':>10s}  {'calls':>6s}  {'avg':>12s}",
        )

    def _percentile(sorted_vals: list[float], p: float) -> float:
        if not sorted_vals:
            return 0.0
        idx = int(len(sorted_vals) * p)
        idx = min(idx, len(sorted_vals) - 1)
        return sorted_vals[idx]

    for tag in sorted(timings):
        total_s = timings[tag]
        count = counts[tag]
        total_ms = total_s * 1000
        avg_ms = (total_s / count) * 1000 if count else 0.0
        if tag in latencies:
            s = latencies[tag]
            p50_ms = _percentile(s, 0.50) * 1000
            p95_ms = _percentile(s, 0.95) * 1000
            p99_ms = _percentile(s, 0.99) * 1000
            _ffi_timings_print(
                f"  {tag:50s}  {total_ms:8.1f}ms  {count:6d}  {avg_ms:10.3f}ms  {p50_ms:9.3f}ms  {p95_ms:9.3f}ms  {p99_ms:9.3f}ms",
            )
        else:
            _ffi_timings_print(
                f"  {tag:50s}  {total_ms:8.1f}ms  {count:6d}  {avg_ms:10.3f}ms",
            )
    _ffi_timings_print("")
    for label, excluded in (
        ("TOTAL (all measured spans)", None),
        ("TOTAL (excluding engine open)", "embedded_engine_open"),
    ):
        # `<tag>:cpu` rows are the thread cpu time of a span already counted
        # under `<tag>`; leave them out of the totals.
        total_s = sum(
            elapsed
            for tag, elapsed in timings.items()
            if tag != excluded and not tag.endswith(":cpu")
        )
        total_count = sum(
            count
            for tag, count in counts.items()
            if tag != excluded and not tag.endswith(":cpu")
        )
        total_ms = total_s * 1000
        total_avg_ms = (total_s / total_count) * 1000 if total_count else 0.0
        _ffi_timings_print(
            f"  {label:50s}  {total_ms:8.1f}ms  {total_count:6d}  {total_avg_ms:10.3f}ms",
        )
    _ffi_timings_print("==============================")
    _ffi_timings_print("")
    batch_timings = {
        tag: (total_s, counts.get(tag, 0), latencies.get(tag, []))
        for tag, total_s in timings.items()
        if tag.endswith("_batch")
    }
    if batch_timings:
        _ffi_timings_print("=== FFI batch timings ===")
        _ffi_timings_print(
            f"  {'operation':40s}  {'total':>10s}  {'items':>9s}  {'batches':>8s}  {'avg/batch':>12s}  {'p50':>9s}  {'p95':>9s}  {'p99':>9s}"
        )
        for tag, (total_s, batch_count, samples) in sorted(batch_timings.items()):
            operation = tag[:-6]
            request_count = next(
                (
                    counters[key]
                    for key in (
                        f"{operation}_items_requested",
                        f"{operation}_event_ids_requested",
                        f"{operation}_node_hashes_requested",
                    )
                    if key in counters
                ),
                0,
            )
            samples = sorted(samples)
            p50 = _percentile(samples, 0.50) * 1000
            p95 = _percentile(samples, 0.95) * 1000
            p99 = _percentile(samples, 0.99) * 1000
            avg_ms = (total_s / batch_count) * 1000 if batch_count else 0.0
            _ffi_timings_print(
                f"  {operation:40s}  {total_s * 1000:8.1f}ms  {request_count:9,d}  {batch_count:8,d}  {avg_ms:10.3f}ms  {p50:7.3f}ms  {p95:7.3f}ms  {p99:7.3f}ms"
            )
        _ffi_timings_print("========================")
        _ffi_timings_print("")
    if counters:
        auth_counters = {
            tag: value
            for tag, value in counters.items()
            if tag.startswith("auth_chain_")
        }
        if auth_counters:
            tag_width = max(50, *(len(tag) for tag in auth_counters))
            _ffi_timings_print("=== Auth chain coverage ===")
            for tag in sorted(auth_counters):
                _ffi_timings_print(f"  {tag:{tag_width}s}  {auth_counters[tag]:>12,d}")
            _ffi_timings_print("===========================")
            _ffi_timings_print("")
        _ffi_timings_print("=== FFI batch counters ===")
        non_auth_tags = [
            len(tag) for tag in counters if not tag.startswith("auth_chain_")
        ]
        tag_width = max(50, *non_auth_tags)
        for tag in sorted(counters):
            if tag.startswith("auth_chain_"):
                continue
            _ffi_timings_print(f"  {tag:{tag_width}s}  {counters[tag]:>12,d}")
        _ffi_timings_print("===========================")
        _ffi_timings_print("")
    if batch_sizes:
        _ffi_timings_print("=== FFI batch sizes ===")
        for tag, values in sorted(batch_sizes.items()):
            p50 = values[len(values) // 2]
            p95 = values[min(len(values) - 1, int(len(values) * 0.95))]
            _ffi_timings_print(
                f"  {tag:50s}  calls={len(values):,}  avg={sum(values) / len(values):.1f}  p50={p50}  p95={p95}"
            )
        _ffi_timings_print("=======================")
        _ffi_timings_print("")
    if reactor_lag_records:
        wake_lag = sorted(
            posted - expected for expected, posted, _ in reactor_lag_records
        )
        dispatch_lag = sorted(
            delivered - posted for _, posted, delivered in reactor_lag_records
        )
        end_to_end_lag = sorted(
            delivered - expected for expected, _, delivered in reactor_lag_records
        )

        def print_lag_summary(label: str, values: list[float]) -> None:
            p50 = _percentile(values, 0.50) * 1000
            p95 = _percentile(values, 0.95) * 1000
            p99 = _percentile(values, 0.99) * 1000
            worst = max(values) * 1000
            _ffi_timings_print(
                f"  {label}: p50={p50:.3f}ms p95={p95:.3f}ms "
                f"p99={p99:.3f}ms worst={worst:.3f}ms"
            )

        _ffi_timings_print("=== Reactor callback scheduling lag ===")
        _ffi_timings_print(
            f"  interval={_REACTOR_LAG_INTERVAL_SECS * 1000:.0f}ms  "
            f"samples={len(reactor_lag_records):,} (last {_FFI_LATENCY_LIMIT:,})"
        )
        print_lag_summary("sampler wake lateness", wake_lag)
        print_lag_summary("reactor dispatch delay", dispatch_lag)
        print_lag_summary("expected-to-dispatch", end_to_end_lag)
        if reactor_lag_stacks:
            stack_counts: dict[str, int] = defaultdict(int)
            for _, stack in reactor_lag_stacks:
                stack_counts[stack] += 1
            _ffi_timings_print(
                f"  main-thread stacks captured while callback pending: "
                f"{len(reactor_lag_stacks)}"
            )
            for stack, count in sorted(
                stack_counts.items(), key=lambda item: item[1], reverse=True
            )[:8]:
                _ffi_timings_print(f"    {count:>4}x {stack}")
        _ffi_timings_print("==========================================")
        _ffi_timings_print("")


if _PG_TIMINGS_ENABLED:

    def flush_ffi_timings() -> None:
        _print_ffi_timings()

    atexit.register(flush_ffi_timings)
    register_periodic_flush(flush_ffi_timings)


# ── mtxdb runtime stats (opt-in via SYNAPSE_MTXDB_STATS=1) ──────────────


# Display names for the stats keys. The keys keep their older names
# (`event_dag`); the report says `event` (event JSON). Previous-event and
# auth-chain edges share the state pool since mtxdb merged its former `Edges`
# shard into `State`.
_POOL_LABELS: dict[str, str] = {
    "event_dag": "event",
    "server_info": "server-info",
}


def _print_mtxdb_stats() -> None:
    """Report runtime stats for all three pools: state, event_dag, server_info.

    Do nothing unless SYNAPSE_MTXDB_STATS is set and stats are available.
    With SYNAPSE_TIMINGS_RUN_DIR set, replace this process's JSON snapshot
    and ignore filesystem errors; otherwise, print to stderr.
    """
    if not os.environ.get("SYNAPSE_MTXDB_STATS"):
        return
    try:
        from synapse.storage.databases.embedded_engine import get_embedded_engine

        engine = get_embedded_engine("mtxdb")
        s = engine.stats()
    except Exception:
        return

    run_dir = os.environ.get("SYNAPSE_TIMINGS_RUN_DIR")
    if run_dir:
        tmp_path = os.path.join(
            run_dir, f"mtxdb_{os.getpid()}.{threading.get_ident()}.tmp"
        )
        final_path = os.path.join(run_dir, f"mtxdb_{os.getpid()}.json")
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(s, f, default=str)
            os.replace(tmp_path, final_path)
        except OSError:
            pass
        return

    import sys

    out = sys.stderr

    def _fmt_us(us: int) -> str:
        if us < 1000:
            return f"{us}us"
        if us < 1_000_000:
            return f"{us / 1000:.1f}ms"
        return f"{us / 1_000_000:.2f}s"

    print("\n=== mtxdb runtime stats ===", file=out)
    csr_read = s.get("csr_read") or {}
    if csr_read.get("tail_reads") or csr_read.get("read_lock_waits"):
        # Where a CSR read spends its time: store read-lock wait, tail decode
        # (full = from byte 0, the cache-miss cost), and directory listings.
        print(
            "\n  [CSR reads] "
            f"lock waits={csr_read.get('read_lock_waits', 0)} "
            f"({_fmt_us(csr_read.get('read_lock_wait_nanos', 0) // 1000)}) | "
            f"tail reads={csr_read.get('tail_reads', 0)} "
            f"full decodes={csr_read.get('tail_full_decodes', 0)} "
            f"decoded={csr_read.get('tail_decoded_bytes', 0):,}B "
            f"({_fmt_us(csr_read.get('tail_decode_nanos', 0) // 1000)}) | "
            f"segment listings={csr_read.get('segment_listings', 0)} "
            f"({_fmt_us(csr_read.get('segment_listing_nanos', 0) // 1000)})",
            file=out,
        )
    for pool_name in ("state", "event_dag", "server_info"):
        ps = s.get(pool_name, {})
        if not ps:
            continue
        print(f"\n  [{_POOL_LABELS.get(pool_name, pool_name)}]", file=out)
        print(
            f"    collections: {ps.get('collection_count', 0)}  shards: {ps.get('shard_count', 0)}  index: {ps.get('index_bytes', 0):,}B",
            file=out,
        )

        if ps.get("read_refresh_sleeps"):
            print(
                f"    journal refresh retry sleeps: {ps['read_refresh_sleeps']} "
                f"({_fmt_us(ps.get('read_refresh_sleep_micros', 0))} slept)",
                file=out,
            )

        # Read counters (only meaningful when stats_enabled was true).
        gc = ps.get("get_calls", 0)
        gm = ps.get("get_misses", 0)
        gmc = ps.get("get_many_calls", 0)
        gmr = ps.get("get_many_records", 0)
        gmm = ps.get("get_many_misses", 0)
        if gc or gmc:
            hit_rate = ps.get("cache_hit_rate", 0.0)
            print(
                f"    get: {gc} calls, {gm} misses | get_many: {gmc} calls, {gmr} records, {gmm} misses",
                file=out,
            )
            refcount_inits = ps.get("refcount_inits", 0)
            refcount_existing = ps.get("refcount_existing", 0)
            if refcount_inits or refcount_existing:
                print(
                    f"    refcounts: inits={refcount_inits:,}  updates={refcount_existing:,}",
                    file=out,
                )
            print(
                f"    cache: hits={ps.get('cache_hits', 0)}  misses={ps.get('cache_misses', 0)}  rate={hit_rate:.3f}",
                file=out,
            )

        # Lossy-index candidate fan-out. The 16-bit slot tag is only a
        # candidate filter: a tag match can admit a record that full-hash
        # verification then rejects. A nonzero false_rate is extra packfile
        # read work, never a wrong result. Tracked only while stats are on.
        cr = ps.get("candidate_reads", 0)
        if cr:
            cm = ps.get("candidate_hash_mismatches", 0)
            false_rate = cm / cr
            print(
                f"    candidates: index={ps.get('index_candidates', 0):,}  reads={cr:,}  "
                f"hash_mismatches={cm:,}  false_rate={false_rate:.3f}  "
                f"frame_bytes={ps.get('candidate_frame_bytes', 0):,}",
                file=out,
            )

        # Read-miss refresh attribution, captured alongside the candidate
        # counters above so one snapshot can tell them apart: recovered > 0
        # means the tail is paying full rescans, not 16-bit tag collisions.
        mr = ps.get("miss_refreshes", 0)
        mrs = ps.get("miss_refresh_skips", 0)
        mrr = ps.get("miss_refresh_recovered", 0)
        if mr or mrs or mrr:
            print(
                f"    refreshes: rescans={mr:,}  skips={mrs:,}  recovered={mrr:,}  "
                f"retry_ids={ps.get('miss_refresh_retry_ids', 0):,}",
                file=out,
            )

        # Write / batch counters.
        pc = ps.get("put_calls", 0)
        pmc = ps.get("put_many_calls", 0)
        pmr = ps.get("put_many_records", 0)
        pmb = ps.get("put_many_bytes", 0)
        if pc or pmc:
            avg_r = pmr / pmc if pmc else 0
            avg_b = pmb / pmc if pmc else 0
            fast = ps.get("put_many_fast_path_calls", 0)
            clone = ps.get("put_many_clone_path_calls", 0)
            print(
                f"    put: {pc} calls, {ps.get('put_bytes', 0):,}B | put_many: {pmc} calls, {pmr:,} records, {pmb:,}B (avg {avg_r:.1f}r/{avg_b:.0f}B)",
                file=out,
            )
            if fast or clone:
                print(
                    f"    put_many path: fast={fast}  clone={clone}  index_clone={_fmt_us(ps.get('index_clone_time_us', 0))}",
                    file=out,
                )

        # Sync / persistence.
        sc = ps.get("sync_calls", 0)
        if sc:
            print(
                f"    sync: {sc} calls  checkpoint_writes={ps.get('checkpoint_writes', 0)}  checkpoint_skips={ps.get('checkpoint_skips', 0)}  delta_appends={ps.get('delta_appends', 0)}  invalidations={ps.get('delta_invalidations', 0)}",
                file=out,
            )

        # Shard write stats (persisted across opens).
        sw = ps.get("shard_write_count", 0)
        sb = ps.get("shard_bytes_written", 0)
        ss = ps.get("shard_sync_count", 0)
        if sw:
            print(f"    shard writes: {sw:,} records, {sb:,}B, {ss} syncs", file=out)

        # Index ops.
        ig = ps.get("index_grow_count", 0)
        ir = ps.get("index_rebuild_count", 0)
        if ig or ir:
            print(f"    index: grows={ig}  rebuilds={ir}", file=out)

        # Repack.
        rc = ps.get("repack_count", 0)
        if rc:
            print(
                f"    repack: {rc} calls, kept={ps.get('repack_kept', 0):,}, dropped={ps.get('repack_dropped', 0):,}",
                file=out,
            )

        # Open timings.
        ot = ps.get("last_open_timings")
        if ot:
            is_fresh = any(
                ot.get(k, 0) > 0
                for k in (
                    "store_meta_write_us",
                    "pool_meta_persist_us",
                    "initial_pack_create_us",
                )
            )
            init_str = ""
            if is_fresh:
                init_str = (
                    f" init(store_meta={_fmt_us(ot.get('store_meta_write_us', 0))} "
                    f"pool_persist={_fmt_us(ot.get('pool_meta_persist_us', 0))} "
                    f"pack_create={_fmt_us(ot.get('initial_pack_create_us', 0))})"
                )
            meta_unatt = ot.get("metadata_unattributed_us", 0)
            meta_unatt_str = f" unatt={_fmt_us(meta_unatt)}" if meta_unatt > 0 else ""
            print(
                f"    last open: {_fmt_us(ot.get('total_us', 0))} ("
                f"shard={_fmt_us(ot.get('shard_open_us', 0))} "
                f"discovery={_fmt_us(ot.get('shard_discovery_us', 0))} "
                f"lock={_fmt_us(ot.get('writer_lock_us', 0))} "
                f"recovery={_fmt_us(ot.get('packfile_recovery_us', 0))}/{ot.get('packfile_recovery_calls', 0)} packs "
                f"open={_fmt_us(ot.get('packfile_open_us', 0))}/{ot.get('packfile_open_calls', 0)} packs "
                f"metadata={_fmt_us(ot.get('metadata_restore_us', 0))}["
                f"pool_meta={_fmt_us(ot.get('pool_meta_restore_us', 0))} "
                f"stats={_fmt_us(ot.get('persisted_stats_restore_us', 0))}"
                f"{init_str}"
                f"{meta_unatt_str}"
                f"] "
                f"unattributed={_fmt_us(ot.get('shard_open_unattributed_us', 0))})",
                file=out,
            )
            print(
                f"      index: checkpoint={_fmt_us(ot.get('checkpoint_decode_us', 0))} fingerprint={_fmt_us(ot.get('fingerprint_us', 0))} materialization={_fmt_us(ot.get('index_materialization_us', 0))} delta={_fmt_us(ot.get('delta_replay_us', 0))} scan={_fmt_us(ot.get('full_scan_us', 0))}",
                file=out,
            )

        # Sync timings.
        st_tot = ps.get("sync_totals")
        if st_tot and st_tot.get("calls", 0) > 0:
            calls = st_tot.get("calls", 0)
            print(
                f"    sync totals ({calls} calls): {_fmt_us(st_tot.get('total_us', 0))} (flush={_fmt_us(st_tot.get('pack_flush_us', 0))} fsync={_fmt_us(st_tot.get('pack_fsync_us', 0))} sidecar={_fmt_us(st_tot.get('sidecar_us', 0))} delta={_fmt_us(st_tot.get('delta_log_us', 0))} checkpoint={_fmt_us(st_tot.get('checkpoint_us', 0))})",
                file=out,
            )
        st = ps.get("last_sync_timings")
        if st:
            print(
                f"    last sync: {_fmt_us(st.get('total_us', 0))} (flush={_fmt_us(st.get('pack_flush_us', 0))} fsync={_fmt_us(st.get('pack_fsync_us', 0))} sidecar={_fmt_us(st.get('sidecar_us', 0))} delta={_fmt_us(st.get('delta_log_us', 0))} checkpoint={_fmt_us(st.get('checkpoint_us', 0))})",
                file=out,
            )

    print("=============================\n", file=out)


if os.environ.get("SYNAPSE_MTXDB_STATS"):
    atexit.register(_print_mtxdb_stats)
    register_periodic_flush(_print_mtxdb_stats)


# ── Periodic mtxdb runtime snapshot (opt-in via SYNAPSE_MTXDB_STATS=1) ──
#
# The end-of-run report above shows totals, not their *slope*: a long
# Complement run can slow down as the store grows without any single total
# looking wrong. This emits one compact INFO line, at most once per interval,
# from the master's persist path -- so pack/shard/index growth sits next to the
# request durations it might explain, on the same thread. Gated on a monotonic
# clock, not wall time, so a clock step can neither suppress nor burst it. No
# Rust changes and nothing on the hot path beyond the gate check.
_MTXDB_SNAPSHOT_INTERVAL_SECS: float = 60.0
_mtxdb_snapshot_last: float = 0.0
_mtxdb_snapshot_prev: dict[str, dict[str, float]] = {}
_mtxdb_persist_calls = 0
_mtxdb_persist_total_secs = 0.0
_mtxdb_persist_snapshot_calls = 0
_mtxdb_persist_snapshot_total_secs = 0.0
_mtxdb_batch_calls = 0
_mtxdb_batch_total_secs = 0.0
_mtxdb_batch_snapshot_calls = 0
_mtxdb_batch_snapshot_total_secs = 0.0


def record_mtxdb_persist_timing(elapsed: float) -> None:
    """Record successful persist latency for the next diagnostic snapshot."""
    global _mtxdb_persist_calls, _mtxdb_persist_total_secs
    if os.environ.get("SYNAPSE_MTXDB_STATS"):
        _mtxdb_persist_calls += 1
        _mtxdb_persist_total_secs += elapsed


def record_mtxdb_persist_batch_timing(elapsed: float) -> None:
    """Record `_persist_event_batch` work time (queue wait excluded)."""
    global _mtxdb_batch_calls, _mtxdb_batch_total_secs
    if os.environ.get("SYNAPSE_MTXDB_STATS"):
        _mtxdb_batch_calls += 1
        _mtxdb_batch_total_secs += elapsed


def _mtxdb_snapshot_metrics(ps: dict[str, Any]) -> dict[str, float]:
    sync_totals = ps.get("sync_totals") or {}
    sync_diagnostics = ps.get("sync_diagnostics") or {}
    return {
        "index_bytes": float(ps.get("index_bytes", 0) or 0),
        "collection_count": float(ps.get("collection_count", 0) or 0),
        "shard_count": float(ps.get("shard_count", 0) or 0),
        "candidate_reads": float(ps.get("candidate_reads", 0) or 0),
        "repack_count": float(ps.get("repack_count", 0) or 0),
        "repack_kept": float(ps.get("repack_kept", 0) or 0),
        "repack_dropped": float(ps.get("repack_dropped", 0) or 0),
        "index_grow_count": float(ps.get("index_grow_count", 0) or 0),
        "index_rebuild_count": float(ps.get("index_rebuild_count", 0) or 0),
        "checkpoint_writes": float(ps.get("checkpoint_writes", 0) or 0),
        "sync_calls": float(sync_totals.get("calls", 0) or 0),
        "sync_us": float(sync_totals.get("total_us", 0) or 0),
        "fsync_us": float(sync_totals.get("pack_fsync_us", 0) or 0),
        "flush_us": float(sync_totals.get("pack_flush_us", 0) or 0),
        "sidecar_us": float(sync_totals.get("sidecar_us", 0) or 0),
        "delta_log_us": float(sync_totals.get("delta_log_us", 0) or 0),
        "sync_checkpoint_us": float(sync_totals.get("checkpoint_us", 0) or 0),
        "wal_us": float(sync_totals.get("wal_us", 0) or 0),
        "journal_lock_wait_us": float(sync_totals.get("journal_lock_wait_us", 0) or 0),
        "journal_fsync_us": float(sync_totals.get("journal_fsync_us", 0) or 0),
        "journal_sync_calls": float(sync_totals.get("journal_sync_calls", 0) or 0),
        "journal_records": float(sync_totals.get("journal_records", 0) or 0),
        "journal_waiters": float(sync_totals.get("journal_waiters", 0) or 0),
        "journal_coalesced": float(sync_totals.get("journal_coalesced", 0) or 0),
        "peak_journal_in_flight": float(
            sync_diagnostics.get("peak_journal_in_flight", 0) or 0
        ),
        "max_journal_lock_wait_us": float(
            sync_totals.get("max_journal_lock_wait_us", 0) or 0
        ),
        "max_journal_fsync_us": float(sync_totals.get("max_journal_fsync_us", 0) or 0),
        "dirty_lock_wait_us": float(sync_totals.get("dirty_lock_wait_us", 0) or 0),
        "pending_publish_age_us": float(
            sync_totals.get("pending_publish_age_us", 0) or 0
        ),
    }


def _format_mtxdb_snapshot_segment(
    pool: str, m: dict[str, float], d: dict[str, float]
) -> str:
    return (
        f"{pool}[idx={m['index_bytes'] / 1e6:.1f}MB(+{d['index_bytes'] / 1e6:.1f}MB) "
        f"col={int(m['collection_count'])}(+{int(d['collection_count'])}) "
        f"shards={int(m['shard_count'])}(+{int(d['shard_count'])}) "
        f"cand={int(m['candidate_reads'])}(+{int(d['candidate_reads'])}) "
        f"index=+{int(d['index_grow_count'])}/+{int(d['index_rebuild_count'])} "
        f"checkpoint=+{int(d['checkpoint_writes'])} "
        f"repack={int(m['repack_count'])}/{int(m['repack_kept'])}/{int(m['repack_dropped'])} "
        f"grow=+{int(d['index_grow_count'])} rebuild=+{int(d['index_rebuild_count'])} "
        f"ckpt=+{int(d['checkpoint_writes'])} "
        f"sync=+{int(d['sync_calls'])}/+{d['sync_us'] / 1000:.1f}ms "
        f"fsync=+{d['fsync_us'] / 1000:.1f}ms "
        f"phases(ms)=flush+{d['flush_us'] / 1000:.1f}/side+{d['sidecar_us'] / 1000:.1f}"
        f"/delta+{d['delta_log_us'] / 1000:.1f}/ckpt+{d['sync_checkpoint_us'] / 1000:.1f}"
        f"/wal+{d['wal_us'] / 1000:.1f} "
        f"j=lock+{d['journal_lock_wait_us'] / 1000:.1f}"
        f"/fsync+{d['journal_fsync_us'] / 1000:.1f}ms"
        f" c=+{int(d['journal_sync_calls'])}"
        f" r=+{int(d['journal_records'])}"
        f" wait=+{int(d['journal_waiters'])}"
        f" coal=+{int(d['journal_coalesced'])}"
        f" peak={int(m['peak_journal_in_flight'])}"
        f" lmax={m['max_journal_lock_wait_us'] / 1000:.1f}/{m['max_journal_fsync_us'] / 1000:.1f}ms"
        f" dirty+{d['dirty_lock_wait_us'] / 1000:.1f}ms"
        f" age_avg={d['pending_publish_age_us'] / max(d['sync_calls'], 1) / 1000:.1f}ms]"
    )


def _mtxdb_snapshot_once() -> None:
    """Log one per-pool line with absolute values and since-last deltas."""
    global _mtxdb_persist_snapshot_calls, _mtxdb_persist_snapshot_total_secs
    global _mtxdb_batch_snapshot_calls, _mtxdb_batch_snapshot_total_secs
    try:
        from synapse.storage.databases.embedded_engine import get_embedded_engine

        s = get_embedded_engine("mtxdb").stats_snapshot()
    except Exception:
        return

    def _delta(pool: str, key: str, value: float) -> float:
        prev = _mtxdb_snapshot_prev.setdefault(pool, {})
        last = prev.get(key)
        prev[key] = value
        return 0.0 if last is None else value - last

    segments: list[str] = []
    for pool in ("state", "event_dag", "server_info"):
        ps = s.get(pool, {})
        if not ps:
            continue
        m = _mtxdb_snapshot_metrics(ps)
        d = {key: _delta(pool, key, value) for key, value in m.items()}
        segments.append(_format_mtxdb_snapshot_segment(pool, m, d))

    # FFI forward-edge cost, only recorded when SYNAPSE_PG_TIMINGS is set.
    edges_us = _FFI_TIMINGS.get("ffi_event_edges_get_forward", 0.0)
    edges_calls = _FFI_TIMING_COUNTS.get("ffi_event_edges_get_forward", 0)
    if edges_calls:
        segments.append(
            f"edges_forward={edges_us / edges_calls * 1000:.2f}ms/{edges_calls}"
        )

    if segments:
        persist_calls = _mtxdb_persist_calls - _mtxdb_persist_snapshot_calls
        persist_total_secs = (
            _mtxdb_persist_total_secs - _mtxdb_persist_snapshot_total_secs
        )
        persist_avg = (
            f"{persist_total_secs / persist_calls * 1000:.1f}ms"
            if persist_calls
            else "n/a"
        )
        batch_calls = _mtxdb_batch_calls - _mtxdb_batch_snapshot_calls
        batch_total_secs = _mtxdb_batch_total_secs - _mtxdb_batch_snapshot_total_secs
        batch_avg = (
            f"{batch_total_secs / batch_calls * 1000:.1f}ms" if batch_calls else "n/a"
        )
        _mtxdb_persist_snapshot_calls = _mtxdb_persist_calls
        _mtxdb_persist_snapshot_total_secs = _mtxdb_persist_total_secs
        _mtxdb_batch_snapshot_calls = _mtxdb_batch_calls
        _mtxdb_batch_snapshot_total_secs = _mtxdb_batch_total_secs
        logger.info(
            "mtxdb snapshot: persist_total=+%.1fms/%d avg=%s "
            "persist_batch=+%.1fms/%d avg=%s %s",
            persist_total_secs * 1000,
            persist_calls,
            persist_avg,
            batch_total_secs * 1000,
            batch_calls,
            batch_avg,
            "  ".join(segments),
        )


def maybe_log_mtxdb_snapshot() -> None:
    """Emit a snapshot if opted in and an interval has elapsed.

    A cheap no-op otherwise (two env/global checks and a monotonic read), so
    it is safe to call unconditionally from the master's persist path.
    """
    global _mtxdb_snapshot_last
    if not _engine_configured or not os.environ.get("SYNAPSE_MTXDB_STATS"):
        return
    now = time.monotonic()
    if now - _mtxdb_snapshot_last < _MTXDB_SNAPSHOT_INTERVAL_SECS:
        return
    _mtxdb_snapshot_last = now
    try:
        _mtxdb_snapshot_once()
    except Exception:
        # Diagnostics must never break event persistence.
        logger.debug("mtxdb snapshot failed", exc_info=True)


@contextmanager
def mirror_timing(tag: str) -> Iterator[None]:
    """Bracket an entire mirror-helper call (Python row/metadata construction
    *and* the native call it eventually makes) under one `mirror_<tag>`
    entry in the same aggregate report `ffi_timing` feeds -- distinct from
    the narrower `ffi_<tag>` entries individual call sites record around
    just the native call itself. Diffing `mirror_<tag>` against the matching
    `ffi_<tag>` isolates the Python-side share (encoding, list/dict
    construction, `get_embedded_engine` lookup) of a given helper's cost.

    Deliberately brackets the whole containing helper rather than timing
    every sub-step (e.g. every `get_embedded_engine()` lookup) individually
    -- more, finer-grained timers add their own overhead and risk
    perturbing the very measurement they're trying to take.

    No-op (near-zero overhead: one dict lookup, no timer read) when
    `SYNAPSE_PG_TIMINGS` isn't set, same as `ffi_timing`.
    """
    if not _PG_TIMINGS_ENABLED:
        yield
        return
    start = time.monotonic()
    try:
        yield
    finally:
        ffi_timing(f"mirror_{tag}", time.monotonic() - start)


class SyncMode(Enum):
    """How the persister makes embedded writes visible and durable.

    ALWAYS: one fsync barrier per persist, before it returns. Every persisted
        event pays a whole-device flush.
    INTERVAL (the configured default): publish at the commit boundary for
        cross-process visibility and leave durability to the flush coalescer,
        so a crash can lose the writes made in the last coalescer window (and,
        with no SQL copy of the data, leave a committed SQL row without its
        mtxdb record). Needs the WAL.
    OFF: as INTERVAL, but nothing is ever fsynced (test/diagnostic only).
    """

    ALWAYS = "always"
    INTERVAL = "interval"
    OFF = "off"


_sync_mode: SyncMode = SyncMode.ALWAYS


def wal_enabled() -> bool:
    """Whether workers read what the main process commits to the write-ahead log.

    On unless ``SYNAPSE_MTXDB_WAL`` is ``0``, ``false``, ``no`` or ``off``. This is the
    same rule as ``wal_enabled_from`` in ``mtxdb_syn.rs``.
    """
    value = os.environ.get("SYNAPSE_MTXDB_WAL", "").strip().lower()
    return value not in ("0", "false", "no", "off")


def configure_sync(*, no_sync: bool, mode: SyncMode | None = None) -> None:
    """Set the module-level sync mode.  Call once during init.

    ``no_sync`` is the older boolean switch and means ``SyncMode.OFF``.
    """
    global _sync_disabled, _sync_mode
    if no_sync:
        mode = SyncMode.OFF
    elif mode is None:
        mode = SyncMode.ALWAYS
    _sync_mode = mode
    _sync_disabled = mode is SyncMode.OFF


# Opens this process's engine again, with the settings it was opened with. Set by
# `open_engine`.
_reopen_engine: Callable[[], None] | None = None


def open_engine(
    engine_name: str, path: str, is_writer: bool, flush_delay_secs: float
) -> None:
    """Open the embedded engine for this process. The writer also starts the
    group committer.

    Args:
        engine_name: the `embedded_db.engine` config value.
        path: the `embedded_db.path` config value.
        is_writer: whether to open for writing. Only one process may do so.
        flush_delay_secs: how often the group committer makes writes durable.
    """
    global _reopen_engine

    from synapse.storage.databases.embedded_engine import get_embedded_engine

    engine = get_embedded_engine(engine_name)
    started = time.monotonic()
    if is_writer:
        engine.open_client(path)
    else:
        engine.open_client_read_only(path)
    ffi_timing("embedded_engine_open", time.monotonic() - started)
    # `stats()` only counts logical reads when explicitly enabled, avoiding
    # atomic increments on the hot read path in normal deployments. Enable them
    # for the opt-in end-of-run report.
    if os.environ.get("SYNAPSE_MTXDB_STATS"):
        engine.set_stats_enabled(True)
    if is_writer:
        # Interval mode publishes committed writes and leaves the actual fsync to
        # mtxdb's shared group committer. Starting it once through the three-pool
        # binding is idempotent for a shared WAL and also supports the legacy
        # per-pool layout.
        start_background_commit(flush_delay_secs)

    # A daemon changes its working directory, so keep the absolute path.
    _reopen_engine = partial(
        open_engine, engine_name, os.path.abspath(path), is_writer, flush_delay_secs
    )


@contextmanager
def engine_closed_for_fork() -> Iterator[None]:
    """Close the embedded engine while this process forks to become a daemon, and
    open it again in the child.

    A fork does not copy the engine's threads. A child that kept using its
    parent's engine would wait forever for the group committer.

    The parent leaves without returning here. If the fork is abandoned, the engine
    stays closed, because the process is about to exit.
    """
    reopen = _reopen_engine
    if reopen is None:
        yield
        return

    from synapse.storage.databases.embedded_engine import get_embedded_engine

    get_embedded_engine("mtxdb").close_client()
    yield
    reopen()


def publishes_at_commit() -> bool:
    """Whether persists publish at the commit boundary instead of fsyncing.

    Publishing only exists with the WAL: without it there is no journal to
    publish and a read-only worker only sees the durable snapshot, so the
    per-persist barriers stay the only way to make a write visible.
    """
    return _sync_mode is not SyncMode.ALWAYS and wal_enabled()


def _set_engine_configured() -> None:
    """Record that an embedded engine was configured. Called once per store
    init when `embedded_db.engine` + `embedded_db.path` are set."""
    global _engine_configured
    _engine_configured = True


class SyncTier(Enum):
    """Classification for embedded-sidecar write visibility and durability.

    DURABLE: No SQL fallback exists, or the write uses accumulating/delta
    semantics (counters, auth-chain links, HAMT roots). Such writes need
    immediate cross-process publication and eventual durability.

    CACHE: A SQL fallback exists on the read path. A lost unflushed write
    just means a slower read via that fallback, not data loss.  sync() is
    skipped to avoid per-event fsync cost on the hottest write path.
    """

    DURABLE = auto()
    CACHE = auto()


class Pool(Enum):
    """Which of mtxdb's two writable storage pools a DURABLE write touched.

    `sync()` on the Rust side used to always fsync `state` and `event_dag`
    together, regardless of which one a given caller actually wrote to --
    e.g. an `event_json_put` (event_dag, sharded across 256 locator-bucket
    collections) forced a flush of every dirty event_dag shard on the next
    unrelated `state.py` DURABLE sync, and vice versa. Passing the pool(s) a
    call site actually dirtied to `maybe_sync` lets it call the matching
    Rust-side `sync_state` / `sync_event_dag` instead of the blanket `sync`,
    so unrelated modules stop forcing each other's flushes.

    Auth-chain and previous-event edges live in the state pool, so callers
    that write them use `STATE`.
    """

    STATE = auto()
    EVENT_DAG = auto()


def maybe_sync(tier: SyncTier, pools: Iterable[Pool] | None = None) -> None:
    """Sync mtxdb for DURABLE writes; no-op for CACHE writes.

    A DURABLE write has no SQL fallback, or uses accumulating/delta
    semantics (counters, auth-chain links, HAMT roots). This function is the
    durability path; mtxdb publishes autocommit writes when they are written.

    A CACHE write has a SQL fallback on the read path. A lost unflushed
    write just means a slower read via that fallback, not data loss.

    `pools`: which pool(s) this call site's batch actually wrote to (see
    `Pool`'s doc comment). Omit only for a generic backstop that isn't
    tied to a specific write (e.g. a periodic timer flush) -- that syncs
    every writable pool, same as before this parameter existed. A call site
    that knows what it wrote should always pass `pools` explicitly, so a
    write to one pool doesn't force a flush of another pool's unrelated
    dirty shards.
    """
    if not _engine_configured:
        return

    if tier is not SyncTier.DURABLE:
        return

    if _sync_disabled:
        # Publication happens with the mtxdb write. With durability disabled,
        # there is no sync work to perform here.
        return

    if sys._getframe(1).f_code.co_filename != __file__:
        _count_sync_origin("maybe_sync_direct", pools)

    from synapse.storage.databases.embedded_engine import get_embedded_engine

    engine = get_embedded_engine("mtxdb")
    if pools is None:
        _st = time.monotonic()
        engine.sync()
        ffi_timing("ffi_sync_all", time.monotonic() - _st)
        return
    pool_set = set(pools)
    if Pool.STATE in pool_set:
        _st = time.monotonic()
        engine.sync_state()
        ffi_timing("ffi_sync_state", time.monotonic() - _st)
    if Pool.EVENT_DAG in pool_set:
        _st = time.monotonic()
        ffi_count("event_dag_sync_requests", 1)
        try:
            engine.sync_event_dag()
        except Exception:
            ffi_count("event_dag_sync_errors", 1)
            raise
        else:
            ffi_count("event_dag_sync_completed", 1)
        finally:
            elapsed = time.monotonic() - _st
            ffi_timing("ffi_sync_event_dag", elapsed)
            ffi_timing("event_dag_sync_duration", elapsed)


_LAST_COMMIT_PHASES: dict[str, tuple[float, int]] = {}
_COMMIT_PHASES_LOCK = threading.Lock()


def record_commit_phases() -> None:
    """Record how much each mtxdb commit phase grew since the last call.

    mtxdb keeps these totals per open database, so a reopened store restarts at
    zero; a total that went backwards is taken as a fresh start. Diagnostics
    only: a no-op unless `SYNAPSE_PG_TIMINGS` is set.
    """
    if not _PG_TIMINGS_ENABLED:
        return
    from synapse.synapse_rust.mtxdb_engine import txn_commit_phases

    phases = txn_commit_phases()
    if phases is None:
        return
    with _COMMIT_PHASES_LOCK:
        for name, total, calls in phases:
            last_total, last_calls = _LAST_COMMIT_PHASES.get(name, (0.0, 0))
            if calls < last_calls or total < last_total:
                last_total, last_calls = 0.0, 0
            _LAST_COMMIT_PHASES[name] = (total, calls)
            if calls > last_calls:
                ffi_timing(f"ffi_txn_phase_{name}", total - last_total)


def _persist_txn_enabled() -> bool:
    """Whether a persist stages its embedded writes in one mtxdb transaction.

    On unless `SYNAPSE_MTXDB_PERSIST_TXN` is `0`/`false`/`no`/`off`. Off falls
    back to direct writes, which skips the per-persist group commit at the cost
    of the all-or-nothing persist. Read on every call so tests can flip it.
    """
    return os.environ.get("SYNAPSE_MTXDB_PERSIST_TXN", "1").strip().lower() not in (
        "0",
        "false",
        "no",
        "off",
    )


def begin_embedded_transaction() -> "MtxdbTransaction | None":
    """Begin an mtxdb transaction for one persist attempt, or `None`.

    Only where writes defer durability to the coalescer (`publishes_at_commit`):
    `always` keeps its per-persist barrier on directly written records. `None`
    also means the engine has no shared WAL to publish a group through, so
    callers write directly.

    The transaction is not tied to the SQL transaction: the caller commits it
    at the end of the persist body, before the SQL COMMIT, and aborts it on any
    error (see `EventsWorkerStore._persist_events_txn`).
    """
    if (
        not _engine_configured
        or not publishes_at_commit()
        or not _persist_txn_enabled()
    ):
        return None

    from synapse.storage.databases.embedded_engine import get_embedded_engine

    return get_embedded_engine("mtxdb").begin_transaction()


def request_durable() -> None:
    """Request durability for the current published boundary of every pool.

    mtxdb has already published autocommit writes when they were written, so
    this captures the current boundary. The request is non-blocking.
    """
    if not _engine_configured or _sync_disabled or not publishes_at_commit():
        return

    from synapse.storage.databases.embedded_engine import get_embedded_engine

    _st = time.monotonic()
    get_embedded_engine("mtxdb").request_durable()
    ffi_timing("ffi_request_durable", time.monotonic() - _st)


def flush_adjacency_tails() -> None:
    """Make deferred CSR adjacency appends durable.

    Interval and off modes append adjacency without a per-event fsync. The
    flush coalescer calls this at its durable barrier, so adjacency rides the
    same window as the WAL instead of costing one `sync_data()` per persisted
    event. In `always` mode the tails are already synced per append, so the
    native call is a cheap no-op.
    """
    if not _engine_configured or _sync_disabled:
        return

    from synapse.storage.databases.embedded_engine import get_embedded_engine

    _st = time.monotonic()
    get_embedded_engine("mtxdb").flush_adjacency_tails()
    ffi_timing("ffi_flush_adjacency_tails", time.monotonic() - _st)


def start_background_commit(interval_secs: float, max_pending: int = 4096) -> None:
    """Start the shared mtxdb group committer for interval-mode durability."""
    if not _engine_configured or _sync_disabled or not publishes_at_commit():
        return

    from synapse.storage.databases.embedded_engine import get_embedded_engine

    get_embedded_engine("mtxdb").start_background_commit(
        max(1, round(interval_secs * 1000)), max_pending
    )


def stop_background_commit() -> None:
    """Stop the group committer and flush its final pending durability group."""
    if not _engine_configured or _sync_disabled or not publishes_at_commit():
        return

    from synapse.storage.databases.embedded_engine import get_embedded_engine

    get_embedded_engine("mtxdb").stop_background_commit()


def checkpoint_pools() -> None:
    """Force a durable index checkpoint in every embedded pool.

    For a clean stop, after the group committer has stopped and the final sync
    has run. It moves each pool's durable baseline up to its current packs, so
    the next open does not depend on a delta log that a stop can leave behind
    the pack tail. A no-op when durability is disabled or the loaded extension
    predates `checkpoint_all`.
    """
    if not _engine_configured or _sync_disabled:
        return

    from synapse.storage.databases.embedded_engine import get_embedded_engine

    checkpoint_all = getattr(get_embedded_engine("mtxdb"), "checkpoint_all", None)
    if checkpoint_all is None:
        logger.warning(
            "The mtxdb extension has no checkpoint_all; skipping the shutdown checkpoint"
        )
        return
    checkpoint_all()


def background_commit_error() -> str | None:
    """Return a terminal group-committer error without blocking or consuming it."""
    if not _engine_configured or _sync_disabled or not publishes_at_commit():
        return None

    from synapse.storage.databases.embedded_engine import get_embedded_engine

    return get_embedded_engine("mtxdb").background_commit_error()


# ── Commit-aware flush coalescer ──────────────────────────────────────
#
# Replaces the 1-second periodic timer with event-driven debounced
# flushing.  Dirty marking happens via txn.call_after, which only fires
# after successful SQL commit.  The coalescer debounces from the first
# committed dirty write, flushes only dirty pools, clears a pool after its
# durability request succeeds, and retries on failure with backoff. In strict
# mode the request is a synchronous sync; in interval mode the native
# background committer owns the eventual fsync and reports terminal failures.
#
# Immediate barriers (maybe_sync) are retained for destructive ops
# (purge, redaction) and shutdown.


# Exported so tests can advance the reactor by slightly more than the flush
# window without coupling to a magic literal.
FLUSH_DELAY_SECS: float = 0.5

# Guards the coalescer's dirty set and debounce state. `mark_dirty` runs on the
# reactor thread (from `txn.call_after`, after a successful commit), while
# `sync_now` also runs on purge worker threads, so both can update the set
# concurrently. The lock is only held for those short in-memory sections, never
# across an fsync.
_DIRTY_LOCK = threading.Lock()
_BARRIER_CONDITION = threading.Condition(_DIRTY_LOCK)
# A barrier should finish in milliseconds. Shutdown must not wait forever for a
# wedged one (a flush blocked on a lock the closing thread holds would otherwise
# deadlock the process); after this long, log and continue best-effort.
_CLOSE_BARRIER_WAIT_SECS: float = 5.0


class _FlushCoalescer:
    """Commit-aware coalescing flush for mtxdb pools.

    Owned by the writer StateGroupDataStore and initialized with its
    clock.  Dirty marking happens via txn.call_after (after SQL commit),
    so only committed writes trigger an fsync.

    Debounces from the first committed dirty write (250-500ms) without
    resetting the timer on subsequent writes.  Flushes only dirty pools.
    Clears a pool only after its sync or durability request succeeds. Retries
    on a request or background-committer failure with backoff.
    """

    def __init__(
        self, clock: Clock, flush_delay_secs: float = FLUSH_DELAY_SECS
    ) -> None:
        from synapse.util.duration import Duration

        self._clock = clock
        self._dirty: set[Pool] = set()
        self._delayed_call: DelayedCallWrapper | None = None
        self._closed: bool = False
        self._active_sync_barriers = 0
        self._FLUSH_DELAY = Duration(seconds=flush_delay_secs)
        self._RETRY_DELAY = Duration(seconds=1.0)

    def mark_dirty(self, pool: Pool) -> None:
        """Mark a pool as dirty.  Called via txn.call_after after SQL commit.

        The debounce timer is scheduled even when fsync is disabled
        (`no_sync`) so the dirty set is still consolidated; `_do_sync_pools`
        itself no-ops under `_sync_disabled`.
        """
        with _DIRTY_LOCK:
            if self._closed:
                return
            was_clean = not self._dirty
            self._dirty.add(pool)
            if was_clean and self._delayed_call is None:
                self._delayed_call = self._clock.call_later(
                    self._FLUSH_DELAY, self._flush
                )

    def _flush(self) -> None:
        """Flush dirty pools.  Called by the delayed callback."""
        with _DIRTY_LOCK:
            self._delayed_call = None
            if self._closed:
                return
            to_flush = set(self._dirty)  # snapshot
            if not to_flush:
                return
            self._active_sync_barriers += 1
            # Take ownership before any I/O: a write that commits while the
            # flush runs re-adds its pool, so the successful result below
            # cannot discard it.
            self._dirty.difference_update(to_flush)
        try:
            ffi_count(
                "sync_origin.coalescer_flush."
                + "+".join(sorted(p.name.lower() for p in to_flush)),
                1,
            )
            try:
                # The native `request_durable` captures the WAL boundary and
                # requests durability up to it. Deferred adjacency tails need no
                # ordering against it: every edge write is journaled in the edge
                # log, which commits with the WAL, and `recover_edge_log` rebuilds
                # any tail rows a crash loses. The tails are synced by the
                # adjacency flush, which also prunes the log.
                if publishes_at_commit():
                    # All pools share a WAL in the normal layout. Publish first,
                    # then capture one boundary covering every pool; the native
                    # background committer performs the eventual shared fsync.
                    request_durable()
                    if error := background_commit_error():
                        # The native committer is terminal after an I/O error.
                        # Recover by proving the same dirty set with the strict
                        # synchronous path, then replace the failed committer.
                        logger.warning(
                            "mtxdb background committer failed; attempting strict recovery: %s",
                            error,
                        )
                        _do_sync_pools(to_flush)
                        try:
                            stop_background_commit()
                        except Exception:
                            # stop_background_commit reports the already-recorded
                            # terminal error even after strict sync succeeded.
                            logger.info(
                                "mtxdb failed committer stopped after strict recovery",
                                exc_info=True,
                            )
                        start_background_commit(self._FLUSH_DELAY.as_secs())
                else:
                    _do_sync_pools(to_flush)
                if Pool.EVENT_DAG in to_flush and not _sync_disabled:
                    # This is a successful delayed/coalesced flush. The native
                    # sync counters above record the actual pool call; this
                    # counter identifies the coalescer's contribution.
                    ffi_count("event_dag_sync_coalesced", 1)
            except Exception:
                with _DIRTY_LOCK:
                    # Re-add everything this attempt owned. Pools re-added by a
                    # concurrent write during the attempt are already here, so
                    # this only restores what the snapshot took.
                    self._dirty.update(to_flush)
                if Pool.EVENT_DAG in to_flush:
                    # This coarse batch signal is a subset of the native
                    # event_dag_sync_errors counter, not an independent error.
                    ffi_count("event_dag_sync_coalesced_errors", 1)
                logger.warning(
                    "Flush coalescer sync failed for %s, will retry",
                    to_flush,
                    exc_info=True,
                )
            # Schedule retry if still dirty
            with _BARRIER_CONDITION:
                if self._dirty and self._delayed_call is None and not self._closed:
                    self._delayed_call = self._clock.call_later(
                        self._RETRY_DELAY, self._flush
                    )
        finally:
            # Always release the barrier, including if the failure handling
            # above raised: `close` waits on this counter before it can finish.
            with _BARRIER_CONDITION:
                self._active_sync_barriers -= 1
                _BARRIER_CONDITION.notify_all()

    def sync_now(self, pools: Iterable[Pool] | None = None) -> None:
        """Immediate barrier for destructive ops and shutdown.

        Cancels any pending delayed flush and syncs the requested pools
        (or all dirty pools if None). Each pool is synced independently so a
        failure syncing one pool neither masks nor is blamed on another: only
        the pool(s) whose sync actually raised are re-marked dirty and cause a
        raise.
        """
        with _DIRTY_LOCK:
            if self._closed:
                return
            self._active_sync_barriers += 1
            if self._delayed_call is not None:
                self._delayed_call.cancel()
                self._delayed_call = None

            # Take ownership of the requested pools before the barrier, in the
            # same way as `_flush`: a write that commits during it re-adds its
            # pool, so the successful result cannot clear that newer write.
            if pools is None:
                to_flush = set(self._dirty)
                self._dirty.clear()
            else:
                to_flush = set(pools)
                self._dirty.difference_update(to_flush)

        first_exc: Exception | None = None
        try:
            # A barrier covers deferred adjacency too, whatever the pool set:
            # a caller asking for durability now must not leave an edges-only
            # window behind.
            flush_adjacency_tails()
            for pool in to_flush:
                try:
                    _do_sync_pools({pool})
                except Exception as exc:
                    with _DIRTY_LOCK:
                        self._dirty.add(pool)
                    if first_exc is None:
                        first_exc = exc
        except Exception as exc:
            # The adjacency flush failed before any requested pool's barrier
            # was attempted: keep all of them dirty so the retry covers them.
            with _DIRTY_LOCK:
                self._dirty.update(to_flush)
            first_exc = first_exc or exc
        finally:
            with _BARRIER_CONDITION:
                try:
                    if self._dirty and self._delayed_call is None and not self._closed:
                        # A pool left dirty by an unrelated write during this
                        # call (not one of our own failures) should rejoin the
                        # normal debounce cadence, not be punished with the
                        # failure backoff delay.
                        delay = (
                            self._RETRY_DELAY
                            if first_exc is not None
                            else self._FLUSH_DELAY
                        )
                        self._delayed_call = self._clock.call_later(delay, self._flush)
                except Exception:
                    # Never let a scheduling failure replace the sync error
                    # raised below, or leave the barrier counted.
                    logger.warning(
                        "Could not schedule the coalescer retry", exc_info=True
                    )
                finally:
                    self._active_sync_barriers -= 1
                    _BARRIER_CONDITION.notify_all()

        if first_exc is not None:
            raise first_exc

    def sync_event_dag_now(self) -> None:
        """Sync EVENT_DAG without clearing its dirty bit.

        Event JSON publication uses this narrower barrier so a background
        flush still covers whatever else touches the pool. Full barriers
        continue to use ``sync_now``.
        """
        with _BARRIER_CONDITION:
            if self._closed:
                return
            self._active_sync_barriers += 1
        try:
            _do_sync_pools({Pool.EVENT_DAG})
            # Do not clear EVENT_DAG here: the dirty bit may represent writes
            # this narrow barrier deliberately leaves to the shared timer.
        except Exception:
            with _DIRTY_LOCK:
                self._dirty.add(Pool.EVENT_DAG)
            # Do not cancel an already-armed timer here either: this runs
            # per persisted event, and under sustained failures (e.g. the
            # store unreachable) cancel-then-reschedule on every call would
            # perpetually push out the retry and starve `_flush` forever --
            # the same livelock shape as the success path, just triggered by
            # errors instead. `finally` below already guarantees a retry
            # gets scheduled if none exists; an existing timer, whatever its
            # delay, is left to fire on its own.
            raise
        finally:
            # Do not cancel an already-armed timer: this barrier runs per
            # persisted event, and cancel-then-reschedule on every call would
            # perpetually push out the coalescer's flush under sustained
            # traffic, starving the actual edge drain indefinitely.
            with _BARRIER_CONDITION:
                try:
                    if self._dirty and self._delayed_call is None and not self._closed:
                        self._delayed_call = self._clock.call_later(
                            self._RETRY_DELAY, self._flush
                        )
                except Exception:
                    # Keep the original sync error (if any) as the one raised.
                    logger.warning(
                        "Could not schedule the coalescer retry", exc_info=True
                    )
                finally:
                    self._active_sync_barriers -= 1
                    _BARRIER_CONDITION.notify_all()

    def close(self) -> None:
        """Flush outstanding dirty pools and shut down."""
        with _BARRIER_CONDITION:
            if self._delayed_call is not None:
                self._delayed_call.cancel()
                self._delayed_call = None
            self._closed = True
            # The wait below is a real thread wait, so the deadline must be a
            # real monotonic clock, not the injectable Synapse clock (tests use
            # a fake clock whose time does not advance while blocked).
            deadline = time.monotonic() + _CLOSE_BARRIER_WAIT_SECS
            while self._active_sync_barriers:
                wait = deadline - time.monotonic()
                if wait <= 0:
                    logger.error(
                        "Flush coalescer close timed out with %d sync barrier(s) "
                        "still active; continuing best-effort shutdown",
                        self._active_sync_barriers,
                    )
                    break
                _BARRIER_CONDITION.wait(timeout=wait)
            barriers_pending = self._active_sync_barriers > 0
            to_flush = set(self._dirty)
            remaining = set(self._dirty)
        commit_error: str | None = None
        if barriers_pending:
            # A wedged barrier may hold the locks the final flush needs, and
            # would block shutdown indefinitely. Skip the flush; the pools it
            # covers stay reported as pending below.
            if to_flush:
                logger.error(
                    "Skipping the final flush of %s: a sync barrier is still active",
                    to_flush,
                )
            to_flush = set()
        else:
            try:
                commit_error = background_commit_error()
            except Exception:
                # Shutdown is best effort, but inability to inspect the
                # committer is not evidence that its submitted boundary landed.
                logger.exception("Unable to inspect embedded committer at close")
                commit_error = "unable to inspect background committer"
        if commit_error:
            # A dirty set only describes writes not yet submitted to the
            # background committer. Any failed submitted boundary is unproven,
            # even if newer writes have since made the set non-empty, so prove
            # every pool with the strict path.
            logger.warning(
                "Embedded background committer reported a failure before close; "
                "syncing every pool strictly: %s",
                commit_error,
            )
            to_flush = set(Pool)
        if to_flush:
            flushed = False
            for attempt in range(3):
                try:
                    # A durable close covers deferred adjacency too, including
                    # when only the event DAG is dirty (its pool sync does not
                    # flush the tails).
                    flush_adjacency_tails()
                    _do_sync_pools(to_flush)
                except Exception:
                    logger.warning(
                        "Flush coalescer close sync failed (attempt %d/3)",
                        attempt + 1,
                        exc_info=True,
                    )
                else:
                    with _DIRTY_LOCK:
                        self._dirty.difference_update(to_flush)
                    flushed = True
                    break
            with _DIRTY_LOCK:
                remaining = set(self._dirty)
            if not flushed:
                remaining |= to_flush
            if remaining:
                logger.error(
                    "Unable to durably flush embedded pools during shutdown; "
                    "writes remain pending: %s",
                    remaining,
                )
        # Leave a durable checkpoint at the current packs. Best effort: a
        # failure must not turn a clean stop into an error, and the engine
        # still recovers from its journal and delta logs without it. Skip it
        # while a barrier is still in flight: it may be writing.
        if not remaining and not barriers_pending:
            try:
                checkpoint_pools()
            except Exception:
                logger.warning(
                    "Unable to checkpoint embedded pools during shutdown", exc_info=True
                )


_coalescer: _FlushCoalescer | None = None


def _do_sync_pools(pools: set[Pool]) -> None:
    """Sync specific pools.  Internal helper for the coalescer."""
    maybe_sync(SyncTier.DURABLE, pools=pools)


def _set_coalescer(c: _FlushCoalescer) -> None:
    """Set the module-level coalescer reference.  Called by StateGroupDataStore.__init__."""
    global _coalescer
    _coalescer = c


def _clear_coalescer(c: _FlushCoalescer) -> None:
    """Clear the module-level coalescer reference only if it is still ``c``.

    Identity-safe: stopping one homeserver's coalescer will not close
    another's if they share a process (e.g. Complement trial).
    """
    global _coalescer
    if _coalescer is c:
        _coalescer = None


def mark_dirty(pool: Pool) -> None:
    """Mark a pool dirty.  Called via txn.call_after after SQL commit."""
    if _coalescer is not None:
        _coalescer.mark_dirty(pool)


def sync_now(pools: Iterable[Pool] | None = None) -> None:
    """Immediate barrier for destructive ops (purge, redaction, shutdown).

    Syncs the requested pools and clears their dirty flags so a pending
    delayed flush does not redundantly re-sync them.  Falls back to
    maybe_sync if the coalescer hasn't been initialized.
    """
    if not _engine_configured:
        return

    pool_set = set(pools) if pools is not None else None
    _count_sync_origin("sync_now", pool_set)
    if _coalescer is not None:
        _coalescer.sync_now(pool_set)
    elif pool_set is not None:
        maybe_sync(SyncTier.DURABLE, pools=pool_set)


def sync_event_dag_now() -> None:
    """Sync event JSON's EVENT_DAG records without draining edge queues."""
    if not _engine_configured:
        return
    _count_sync_origin("sync_event_dag_now", [Pool.EVENT_DAG])
    if _coalescer is not None:
        _coalescer.sync_event_dag_now()
    else:
        maybe_sync(SyncTier.DURABLE, pools=[Pool.EVENT_DAG])


def close_coalescer() -> None:
    """Flush outstanding dirty pools and shut down the coalescer."""
    if _coalescer is not None:
        _coalescer.close()
        # Don't clear _coalescer here — _clear_coalescer is the
        # identity-safe path called by the owning store's stop().
        # This is a fallback for process-level teardown.
