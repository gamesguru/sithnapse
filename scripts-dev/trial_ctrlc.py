#!/usr/bin/env python
"""
Thin wrapper around `twisted.trial` that stops and prints the test summary
(counts, failures, errors) on the first Ctrl+C, instead of trial's default
behaviour. Also aggregates multi-worker diagnostics when SYNAPSE_PG_TIMINGS=1.

Usage: same arguments as `trial`, e.g.:
    python scripts-dev/trial_ctrlc.py -j 4 tests.storage.test_state

Set ``SYNAPSE_TEST_TIMINGS_FILE`` to write one compact JSONL record per
completed test, including its test ID, process ID, and elapsed milliseconds.
"""

import json
import os
import pathlib
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import IO, Any, Callable, NamedTuple, Protocol, cast

import run_header

from twisted.python import usage
from twisted.scripts.trial import Options, _getSuite, _initialDebugSetup, _makeRunner
from twisted.trial import itrial, unittest
from twisted.trial.runner import TrialRunner, _logFile, _testDirectory


class _DistributedRunner(Protocol):
    _workingDirectory: str
    _reactor: Any
    _driveWorker: Callable[..., Any]


class _TimedTest(Protocol):
    def id(self) -> str: ...


class _TestResult(Protocol):
    def startTest(self, test: object) -> None: ...

    def stopTest(self, test: object) -> None: ...


class _SqlFingerprint(NamedTuple):
    calls: int
    total_s: float
    max_s: float
    rows: int


def _install_test_timing_logging(
    result: _TestResult,
) -> IO[str] | None:
    """Add opt-in per-test JSONL timing around a Trial result.

    This deliberately wraps the result rather than the tests themselves, so
    setup/teardown and failures are included without changing test execution.
    It is enabled only when ``SYNAPSE_TEST_TIMINGS_FILE`` is set.
    """
    path = os.environ.get("SYNAPSE_TEST_TIMINGS_FILE")
    if not path:
        return None

    try:
        timing_file = open(path, "a", encoding="utf-8")
    except OSError as e:
        print(f"warning: unable to open test timings file {path}: {e}", file=sys.stderr)
        return None

    starts: dict[int, int] = {}
    start_epochs: dict[int, int] = {}
    original_start = result.startTest
    original_stop = result.stopTest

    def utc_timestamp(epoch_ns: int) -> str:
        seconds, nanoseconds = divmod(epoch_ns, 1_000_000_000)
        timestamp = datetime.fromtimestamp(seconds, timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S"
        )
        return f"{timestamp}.{nanoseconds:09d}Z"

    def start_test(test: object) -> None:
        starts[id(test)] = time.perf_counter_ns()
        start_epochs[id(test)] = time.time_ns()
        original_start(test)

    def stop_test(test: object) -> None:
        started = starts.pop(id(test), None)
        start_epoch_ns = start_epochs.pop(id(test), None)
        if started is not None:
            end_epoch_ns = time.time_ns()
            assert start_epoch_ns is not None
            record = {
                "pid": os.getpid(),
                "test": cast(_TimedTest, test).id(),
                "elapsed_ms": (time.perf_counter_ns() - started) / 1_000_000,
                "start_time_utc": utc_timestamp(start_epoch_ns),
                "start_time_epoch_ns": start_epoch_ns,
                "end_time_utc": utc_timestamp(end_epoch_ns),
                "end_time_epoch_ns": end_epoch_ns,
            }
            timing_file.write(json.dumps(record, separators=(",", ":")) + "\n")
            timing_file.flush()
        original_stop(test)

    result.startTest = start_test  # type: ignore[method-assign]
    result.stopTest = stop_test  # type: ignore[method-assign]
    return timing_file


def _flush_process_timings() -> None:
    """Flush diagnostics owned by this process before aggregating them."""
    flushers = (
        ("tests.server", "flush_pg_timings"),
        ("synapse.storage.database", "flush_table_ops"),
        ("synapse.storage.databases.state.bg_updates", "flush_state_timings"),
        ("synapse.storage.databases.state.bg_updates", "flush_node_write_stats"),
        ("synapse.storage.databases.main.embedded_common", "flush_ffi_timings"),
    )
    for module_name, function_name in flushers:
        module = sys.modules.get(module_name)
        if module is not None:
            flusher = getattr(module, function_name, None)
            if flusher is not None:
                flusher()


def _aggregate_and_print_timings(timings_dir: str) -> None:
    """Aggregate worker JSON snapshots in ``timings_dir`` into a report.

    Write to stderr and, if it can be opened, append to
    SYNAPSE_PG_TIMINGS_FILE. An unreadable directory or one with no
    process snapshots produces no report. FFI totals exclude ``:cpu``
    spans, which measure CPU time for spans already counted in wall time.
    """
    timings_path = os.environ.get("SYNAPSE_PG_TIMINGS_FILE")
    out_file = None
    if timings_path:
        try:
            out_file = open(timings_path, "a", encoding="utf-8")
        except OSError:
            pass

    def out(*args: object) -> None:
        print(*args, file=sys.stderr)
        if out_file is not None:
            print(*args, file=out_file)
            out_file.flush()

    try:
        files = os.listdir(timings_dir)
    except OSError:
        return

    lifecycle_files = [
        f for f in files if f.startswith("lifecycle_") and f.endswith(".json")
    ]
    sql_files = [f for f in files if f.startswith("sql_") and f.endswith(".json")]
    state_files = [f for f in files if f.startswith("state_") and f.endswith(".json")]
    node_files = [
        f for f in files if f.startswith("node_writes_") and f.endswith(".json")
    ]
    root_files = [
        f for f in files if f.startswith("root_writes_") and f.endswith(".json")
    ]
    ffi_files = [f for f in files if f.startswith("ffi_") and f.endswith(".json")]

    worker_pids = set()
    for fname in files:
        m = re.search(r"_(\d+)\.json$", fname)
        if m:
            worker_pids.add(m.group(1))

    if not worker_pids:
        return

    out(f"\n=== Diagnostics aggregated from {len(worker_pids)} process(es) ===")
    for line in _run_identity():
        out(line)

    proc_files = [f for f in files if f.startswith("proc_") and f.endswith(".json")]
    if proc_files:
        proc_samples: list[tuple[float, float, str]] = []
        for fname in proc_files:
            try:
                with open(os.path.join(timings_dir, fname), encoding="utf-8") as pf:
                    proc_data = json.load(pf)
                proc_samples.append(
                    (
                        float(proc_data["cpu_s"]),
                        float(proc_data["wall_s"]),
                        fname[len("proc_") : -len(".json")],
                    )
                )
            except (OSError, ValueError, KeyError):
                continue
        proc_samples = [p for p in proc_samples if p[1] > 0]
        if proc_samples:
            total_cpu = sum(p[0] for p in proc_samples)
            total_wall = sum(p[1] for p in proc_samples)
            out(
                f"  {'process cpu:':<14}{total_cpu:,.0f}s cpu over "
                f"{total_wall:,.0f}s wall in {len(proc_samples)} process(es) "
                f"(cpu/wall {total_cpu / total_wall:.2f}; off-cpu time is "
                "descheduling, I/O, lock waits or idle)"
            )
            lowest = sorted(proc_samples, key=lambda p: p[0] / p[1])[:3]
            out(
                f"  {'cpu/wall low:':<14}"
                + ", ".join(f"pid {p[2]} {p[0] / p[1]:.2f}" for p in lowest)
            )

    # 1. Lifecycle timings
    lc_lifecycle_counters: dict[str, int] = defaultdict(int)
    if lifecycle_files:
        lc_timings: dict[str, float] = defaultdict(float)
        lc_counts: dict[str, int] = defaultdict(int)
        strategies: set[str] = set()
        for fname in lifecycle_files:
            try:
                with open(
                    os.path.join(timings_dir, fname), encoding="utf-8"
                ) as lifecycle_fh:
                    data = json.load(lifecycle_fh)
                for k, v in data.get("timings", {}).items():
                    lc_timings[k] += v
                for k, v in data.get("counts", {}).items():
                    lc_counts[k] += v
                for k, v in data.get("counters", {}).items():
                    lc_lifecycle_counters[k] += v
                if "strategy" in data and data["strategy"]:
                    strategies.add(str(data["strategy"]))
            except Exception as e:
                out(f"Warning: failed to read {fname}: {e}")

        if lc_timings:
            strat_str = (
                f" (strategy: {', '.join(sorted(strategies))})" if strategies else ""
            )
            out(f"\n=== Postgres test-DB lifecycle timings{strat_str} ===")
            out("")
            out(f"  {'':44s}  {'total':>10s}  {'calls':>6s}  {'avg':>12s}")
            if "hs_setup_wall" in lc_timings:
                wall_s = lc_timings["hs_setup_wall"]
                wall_cnt = lc_counts["hs_setup_wall"]
                out(
                    f"  {'hs_setup_wall (outer)':44s}  {wall_s * 1000:8.1f}ms  {wall_cnt:6d}  {(wall_s / wall_cnt) * 1000:10.3f}ms"
                )
                if "create_database" in lc_timings:
                    cd_s = lc_timings["create_database"]
                    cd_cnt = lc_counts["create_database"]
                    out(
                        f"    ├── {'create_database':38s}  {cd_s * 1000:8.1f}ms  {cd_cnt:6d}  {(cd_s / cd_cnt) * 1000:10.3f}ms"
                    )
                if "db_recycle_reset" in lc_timings:
                    rr_s = lc_timings["db_recycle_reset"]
                    rr_cnt = lc_counts["db_recycle_reset"]
                    out(
                        f"    ├── {'db_recycle_reset':38s}  {rr_s * 1000:8.1f}ms  {rr_cnt:6d}  {(rr_s / rr_cnt) * 1000:10.3f}ms"
                    )
                    for sub_tag in (
                        "db_reset_connect",
                        "db_reset_terminate_backends",
                        "db_reset_catalog",
                        "db_reset_dirty_scan",
                        "db_reset_truncate",
                        "db_reset_reseed",
                        "db_reset_sequences",
                        "db_reset_close",
                    ):
                        if sub_tag in lc_timings:
                            sub_s = lc_timings[sub_tag]
                            sub_cnt = lc_counts[sub_tag]
                            out(
                                f"    │     ├── {sub_tag:32s}  {sub_s * 1000:8.1f}ms  {sub_cnt:6d}  {(sub_s / sub_cnt) * 1000:10.3f}ms"
                            )
                if "hs_setup_total" in lc_timings:
                    st_s = lc_timings["hs_setup_total"]
                    st_cnt = lc_counts["hs_setup_total"]
                    out(
                        f"    ├── {'hs_setup_total':38s}  {st_s * 1000:8.1f}ms  {st_cnt:6d}  {(st_s / st_cnt) * 1000:10.3f}ms"
                    )
                    for inner_tag in (
                        "make_conn",
                        "prepare_database",
                        "check_database",
                    ):
                        if inner_tag in lc_timings:
                            it_s = lc_timings[inner_tag]
                            it_cnt = lc_counts[inner_tag]
                            out(
                                f"    │     ├── {inner_tag:32s}  {it_s * 1000:8.1f}ms  {it_cnt:6d}  {(it_s / it_cnt) * 1000:10.3f}ms"
                            )
                    sub_inner = sum(
                        lc_timings.get(t, 0.0)
                        for t in ("make_conn", "prepare_database", "check_database")
                    )
                    store_res = max(0.0, st_s - sub_inner)
                    out(
                        f"    │     └── {'store_init (residual)':32s}  {store_res * 1000:8.1f}ms  {st_cnt:6d}  {(store_res / st_cnt) * 1000:10.3f}ms"
                    )
                sub_wall = (
                    lc_timings.get("create_database", 0.0)
                    + lc_timings.get("db_recycle_reset", 0.0)
                    + lc_timings.get("hs_setup_total", 0.0)
                )
                unatt_wall = max(0.0, wall_s - sub_wall)
                out(
                    f"    └── {'hs_unattributed':38s}  {unatt_wall * 1000:8.1f}ms  {wall_cnt:6d}  {(unatt_wall / wall_cnt) * 1000:10.3f}ms"
                )
                if "hs_shutdown" in lc_timings:
                    sd_s = lc_timings["hs_shutdown"]
                    sd_cnt = lc_counts["hs_shutdown"]
                    out(
                        f"  {'hs_shutdown (teardown)':44s}  {sd_s * 1000:8.1f}ms  {sd_cnt:6d}  {(sd_s / sd_cnt) * 1000:10.3f}ms"
                    )
                known = {
                    "hs_setup_wall",
                    "create_database",
                    "db_recycle_reset",
                    "db_reset_connect",
                    "db_reset_terminate_backends",
                    "db_reset_catalog",
                    "db_reset_dirty_scan",
                    "db_reset_truncate",
                    "db_reset_reseed",
                    "db_reset_sequences",
                    "db_reset_close",
                    "hs_setup_total",
                    "make_conn",
                    "prepare_database",
                    "check_database",
                    "hs_shutdown",
                }
                for tag in sorted(lc_timings):
                    if tag not in known:
                        t_s = lc_timings[tag]
                        cnt = lc_counts[tag]
                        out(
                            f"  {tag:44s}  {t_s * 1000:8.1f}ms  {cnt:6d}  {(t_s / cnt) * 1000:10.3f}ms"
                        )
                non_overlap = wall_s + lc_timings.get("hs_shutdown", 0.0)
                out("")
                out(
                    f"  {'TOTAL NON-OVERLAPPING LIFECYCLE':44s}  {non_overlap * 1000:8.1f}ms"
                )
            else:
                for tag in sorted(lc_timings):
                    total_s = lc_timings[tag]
                    count = lc_counts[tag]
                    total_ms = total_s * 1000
                    avg_ms = (total_s / count) * 1000 if count else 0.0
                    out(f"  {tag:44s}  {total_ms:8.1f}ms  {count:6d}  {avg_ms:10.3f}ms")
                total_s = sum(lc_timings.values())
                total_ms = total_s * 1000
                out("")
                out(f"  {'TOTAL':44s}  {total_ms:8.1f}ms")
            out("==========================================")
            out("")

    if lc_lifecycle_counters:
        out("=== DB lifecycle decision counters ===")
        tag_width = max(40, *(len(t) for t in lc_lifecycle_counters))
        for tag in sorted(lc_lifecycle_counters):
            out(f"  {tag:{tag_width}s}  {lc_lifecycle_counters[tag]:>12,d}")
        out("=" * (tag_width + 16))
        out("")

    # 2. SQL timings
    if sql_files:
        sql_ops: dict[str, float] = defaultdict(float)
        sql_counts: dict[str, int] = defaultdict(int)
        sql_rows: dict[str, int] = defaultdict(int)
        sql_scheduling_total = 0.0
        sql_scheduling_count = 0
        sql_scheduling_samples: list[float] = []
        sql_scheduling_by_label: dict[str, list[float]] = {}
        sql_slow_statements: list[tuple[float, str, int, int]] = []
        sql_fingerprints: dict[tuple[str, str, str], _SqlFingerprint] = {}
        # Older runs may still emit the per-transaction `desc-hex` name; strip
        # it here so aggregation groups by the logical description.
        txn_suffix_re = re.compile(r"-[0-9a-f]+$")
        for fname in sql_files:
            try:
                with open(os.path.join(timings_dir, fname), encoding="utf-8") as sql_fh:
                    data = json.load(sql_fh)
                for k, v in data.get("ops", {}).items():
                    sql_ops[k] += v
                for k, v in data.get("counts", {}).items():
                    sql_counts[k] += v
                for k, v in data.get("rows", {}).items():
                    sql_rows[k] += v
                scheduling = data.get("scheduling", {})
                sql_scheduling_total += scheduling.get("total", 0.0)
                sql_scheduling_count += scheduling.get("count", 0)
                sql_scheduling_samples.extend(scheduling.get("latencies", []))
                for label, (label_total, label_calls) in scheduling.get(
                    "by_label", {}
                ).items():
                    acc = sql_scheduling_by_label.setdefault(label, [0.0, 0])
                    acc[0] += label_total
                    acc[1] += label_calls
                for fingerprint in data.get("fingerprints", []):
                    key = (
                        str(fingerprint.get("table", "")),
                        txn_suffix_re.sub("", str(fingerprint.get("txn", "(unnamed)"))),
                        str(fingerprint.get("sql", "")),
                    )
                    prev = sql_fingerprints.get(key, _SqlFingerprint(0, 0.0, 0.0, 0))
                    sql_fingerprints[key] = _SqlFingerprint(
                        prev.calls + int(fingerprint.get("calls", 0)),
                        prev.total_s + float(fingerprint.get("total_s", 0.0)),
                        max(prev.max_s, float(fingerprint.get("max_s", 0.0))),
                        prev.rows + int(fingerprint.get("rows", 0)),
                    )
                for elapsed, text, payload, rowcount in data.get("slow_statements", []):
                    sql_slow_statements.append((elapsed, text, payload, rowcount))
            except Exception as e:
                out(f"Warning: failed to read {fname}: {e}")

        if sql_ops:
            ranked = sorted(sql_ops.items(), key=lambda kv: kv[1], reverse=True)
            rendered = []
            for table, total_s in ranked[:30]:
                count = sql_counts.get(table, 0)
                rows = sql_rows.get(table, 0)
                rendered.append(
                    (
                        table,
                        f"{total_s * 1000:.1f}ms",
                        f"{count:d}",
                        f"{rows:d}",
                        f"{(total_s / count) * 1000 if count else 0.0:.3f}ms",
                    )
                )
            total_time_s = sum(sql_ops.values())
            total_count = sum(sql_counts.values())
            total_rows = sum(sql_rows.values())
            total_row = (
                "TOTAL",
                f"{total_time_s * 1000:.1f}ms",
                f"{total_count:d}",
                f"{total_rows:d}",
                f"{(total_time_s / total_count) * 1000 if total_count else 0.0:.3f}ms",
            )
            table_width = max(40, *(len(row[0]) for row in rendered), len("TOTAL"))
            total_width = max(
                len("total"), *(len(row[1]) for row in rendered), len(total_row[1])
            )
            calls_width = max(
                len("calls"), *(len(row[2]) for row in rendered), len(total_row[2])
            )
            rows_width = max(
                len("rows"), *(len(row[3]) for row in rendered), len(total_row[3])
            )
            avg_width = max(
                len("avg"), *(len(row[4]) for row in rendered), len(total_row[4])
            )
            out("\n=== Per-table SQL timing (top 30) ===")
            out(
                f"  {'table':{table_width}s}  {'total':>{total_width}s}  {'calls':>{calls_width}s}  {'rows':>{rows_width}s}  {'avg':>{avg_width}s}"
            )
            for table, total_text, count_text, rows_text, avg_text in rendered:
                out(
                    f"  {table:{table_width}s}  {total_text:>{total_width}s}  {count_text:>{calls_width}s}  {rows_text:>{rows_width}s}  {avg_text:>{avg_width}s}"
                )
            out("")
            out(
                f"  {total_row[0]:{table_width}s}  {total_row[1]:>{total_width}s}  {total_row[2]:>{calls_width}s}  {total_row[3]:>{rows_width}s}  {total_row[4]:>{avg_width}s}"
            )
            out("=====================================")
            out("")

        if sql_fingerprints:
            ranked_fingerprints = sorted(
                sql_fingerprints.items(), key=lambda item: item[1].total_s, reverse=True
            )
            out("=== SQL statement fingerprints (top 20 by total across workers) ===")
            for (table, txn, sql), fp in ranked_fingerprints[:20]:
                avg_ms = fp.total_s * 1000 / fp.calls if fp.calls else 0.0
                out(
                    f"  {fp.total_s * 1000:9.1f}ms  calls={fp.calls:>8,d}  "
                    f"avg={avg_ms:7.3f}ms  max={fp.max_s * 1000:8.1f}ms  "
                    f"rows={fp.rows:>9,d}  [{table}] {txn}: {sql[:240]}"
                )
            out("")
            event_fingerprints = [
                item for item in ranked_fingerprints if item[0][0] == "events"
            ]
            if event_fingerprints:
                out("=== events SQL fingerprints (top 15 by total across workers) ===")
                for (_table, txn, sql), fp in event_fingerprints[:15]:
                    avg_ms = fp.total_s * 1000 / fp.calls if fp.calls else 0.0
                    out(
                        f"  {fp.total_s * 1000:9.1f}ms  calls={fp.calls:>8,d}  "
                        f"avg={avg_ms:7.3f}ms  max={fp.max_s * 1000:8.1f}ms  "
                        f"rows={fp.rows:>9,d}  {txn}: {sql[:240]}"
                    )
                out("")

        if sql_slow_statements:
            sql_slow_statements.sort(key=lambda entry: entry[0], reverse=True)
            out("=== Slowest SQL statements (all processes) ===")
            for elapsed, text, payload, rowcount in sql_slow_statements[:10]:
                out(
                    f"  {elapsed * 1000:9.1f}ms  sent={payload:>9,d}B  "
                    f"rows={rowcount:>6,d}  {text}"
                )
            out("")

        if sql_scheduling_count and sql_scheduling_samples:
            sql_scheduling_samples.sort()

            def _sql_sched_percentile(p: float) -> float:
                idx = min(
                    int(len(sql_scheduling_samples) * p),
                    len(sql_scheduling_samples) - 1,
                )
                return sql_scheduling_samples[idx]

            out("\n=== SQL pool scheduling delay (not query execution) ===")
            out(
                f"  total={sql_scheduling_total * 1000:.1f}ms  "
                f"calls={sql_scheduling_count:,}  "
                f"avg={sql_scheduling_total * 1000 / sql_scheduling_count:.3f}ms  "
                f"p50={_sql_sched_percentile(0.50) * 1000:.3f}ms  "
                f"p95={_sql_sched_percentile(0.95) * 1000:.3f}ms  "
                f"p99={_sql_sched_percentile(0.99) * 1000:.3f}ms  "
                f"max={sql_scheduling_samples[-1] * 1000:.3f}ms  "
                f"samples={len(sql_scheduling_samples):,} (capped per process)"
            )
            out("  transactions by scheduling delay (all labels):")
            for label, (label_total, label_calls) in sorted(
                sql_scheduling_by_label.items(),
                key=lambda kv: kv[1][0],
                reverse=True,
            ):
                out(
                    f"  {label_total * 1000:10.1f}ms  calls={int(label_calls):>8,d}  "
                    f"avg={label_total * 1000 / label_calls:7.3f}ms  {label}"
                )
            out("======================================================")
            out("")

    # 3. State store mtxdb-vs-SQL
    if state_files:
        st_timings: dict[str, float] = defaultdict(float)
        st_counts: dict[str, int] = defaultdict(int)
        st_counters: dict[str, int] = defaultdict(int)
        for fname in state_files:
            try:
                with open(
                    os.path.join(timings_dir, fname), encoding="utf-8"
                ) as state_fh:
                    data = json.load(state_fh)
                for k, v in data.get("timings", {}).items():
                    st_timings[k] += v
                for k, v in data.get("counts", {}).items():
                    st_counts[k] += v
                for k, v in data.get("counters", {}).items():
                    st_counters[k] += v
            except Exception as e:
                out(f"Warning: failed to read {fname}: {e}")

        if st_timings:
            out("\n=== State store mtxdb-vs-SQL timings ===")
            out(f"  {'':40s}  {'total':>10s}  {'calls':>6s}  {'avg':>12s}")
            embedded_tags = sorted(t for t in st_timings if t.endswith("_embedded"))
            sql_tags = sorted(t for t in st_timings if t.endswith("_sql"))
            other_tags = sorted(
                t for t in st_timings if not t.endswith(("_embedded", "_sql"))
            )

            def _print_tag_group(label: str, tags: list[str]) -> None:
                if not tags:
                    return
                out(f"  -- {label} --")
                for tag in tags:
                    total_s = st_timings[tag]
                    count = st_counts[tag]
                    total_ms = total_s * 1000
                    avg_ms = (total_s / count) * 1000 if count else 0.0
                    out(f"  {tag:40s}  {total_ms:8.1f}ms  {count:6d}  {avg_ms:10.3f}ms")

            def _print_subtotal(label: str, tags: list[str]) -> None:
                total_s = sum(st_timings[tag] for tag in tags)
                count = sum(st_counts[tag] for tag in tags)
                total_ms = total_s * 1000
                avg_ms = (total_s / count) * 1000 if count else 0.0
                out(f"  {label:40s}  {total_ms:8.1f}ms  {count:6d}  {avg_ms:10.3f}ms")

            _print_tag_group("hits (embedded)", embedded_tags)
            out("")
            _print_subtotal("SUB-TOTAL (hits embedded)", embedded_tags)
            out("")
            _print_tag_group("misses (sql)", sql_tags)
            out("")
            _print_tag_group("other", other_tags)

            total_time_s = sum(st_timings.values())
            total_count = sum(st_counts.values())
            total_ms = total_time_s * 1000
            avg_ms = (total_time_s / total_count) * 1000 if total_count else 0.0
            out("")
            out(
                f"  {'TOTAL':40s}  {total_ms:8.1f}ms  {total_count:6d}  {avg_ms:10.3f}ms"
            )
            out("=========================================")
            out("")

        if st_counters:
            out("=== State mirror diagnostics ===")
            for tag in sorted(st_counters):
                out(f"  {tag:50s}  {st_counters[tag]:>12,d}")
            out("================================")
            out("")

    # 4. Node write diagnostics
    if node_files:
        tot_calls = 0
        tot_nodes = 0
        tot_bytes = 0
        tot_time = 0.0
        lat_dist: dict[str, int] = defaultdict(int)
        size_dist: dict[str, int] = defaultdict(int)
        for fname in node_files:
            try:
                with open(
                    os.path.join(timings_dir, fname), encoding="utf-8"
                ) as node_fh:
                    data = json.load(node_fh)
                tot_calls += data.get("calls", 0)
                tot_nodes += data.get("total_nodes", 0)
                tot_bytes += data.get("total_bytes", 0)
                tot_time += data.get("total_time", 0.0)
                for k, v in data.get("lat_buckets", {}).items():
                    lat_dist[k] += v
                for k, v in data.get("size_buckets", {}).items():
                    size_dist[k] += v
            except Exception as e:
                out(f"Warning: failed to read {fname}: {e}")

        if tot_calls > 0:
            out("\n=== put_state_hamt_nodes batch diagnostics ===")
            out(f"  calls:                    {tot_calls}")
            out(f"  total nodes:              {tot_nodes}")
            out(f"  total bytes:              {tot_bytes:,}")
            out(f"  total time:               {tot_time * 1000:.1f}ms")
            out(f"  avg nodes/call:           {tot_nodes / tot_calls:.1f}")
            out(f"  avg bytes/call:           {tot_bytes / tot_calls:.0f}")
            out(f"  avg time/call:            {(tot_time / tot_calls) * 1000:.3f}ms")
            if tot_nodes:
                out(f"  avg bytes/node:           {tot_bytes / tot_nodes:.0f}")
            out("")
            out("  Latency distribution:")
            for b in ("<0.1ms", "<0.25ms", "<0.5ms", "<1ms", ">=1ms"):
                cnt = lat_dist.get(b, 0)
                pct = (cnt / tot_calls) * 100.0 if tot_calls else 0.0
                out(f"    {b:15s}  {cnt:5d}  ({pct:5.1f}%)")
            out("")
            out("  Batch-size distribution:")
            for b in ("1", "2-5", "6-20", "21-100", ">100"):
                cnt = size_dist.get(b, 0)
                pct = (cnt / tot_calls) * 100.0 if tot_calls else 0.0
                out(f"    {b:15s}  {cnt:5d}  ({pct:5.1f}%)")
            out("=============================================")
            out("")

    if root_files:
        root_calls = root_count = root_bytes = 0
        root_time = 0.0
        for fname in root_files:
            try:
                with open(
                    os.path.join(timings_dir, fname), encoding="utf-8"
                ) as root_fh:
                    data = json.load(root_fh)
                root_calls += data.get("calls", 0)
                root_count += data.get("total_roots", 0)
                root_bytes += data.get("total_bytes", 0)
                root_time += data.get("total_time", 0.0)
            except Exception as e:
                out(f"Warning: failed to read {fname}: {e}")
        if root_calls:
            out("=== HAMT write comparison ===")
            out(f"  {'metric':24s}  {'nodes':>14s}  {'roots':>14s}")
            node_calls = tot_calls if node_files else 0
            node_records = tot_nodes if node_files else 0
            node_bytes = tot_bytes if node_files else 0
            node_time = tot_time if node_files else 0.0
            out(f"  {'calls':24s}  {node_calls:14,d}  {root_calls:14,d}")
            out(f"  {'records':24s}  {node_records:14,d}  {root_count:14,d}")
            out(f"  {'bytes':24s}  {node_bytes:14,d}  {root_bytes:14,d}")
            out(
                f"  {'total time (ms)':24s}  {node_time * 1000:14.1f}  "
                f"{root_time * 1000:14.1f}"
            )
            node_avg = node_time / node_calls * 1000 if node_calls else 0.0
            out(
                f"  {'avg time/call (ms)':24s}  {node_avg:14.3f}  {root_time / root_calls * 1000:14.3f}"
            )
            out("===============================")
            out("")

    # 5. FFI boundary timings
    if ffi_files:
        ffi_timings: dict[str, float] = defaultdict(float)
        ffi_counts: dict[str, int] = defaultdict(int)
        ffi_counters: dict[str, int] = defaultdict(int)
        ffi_batch_sizes: dict[str, list[int]] = defaultdict(list)
        ffi_latencies: dict[str, list[float]] = defaultdict(list)
        for fname in ffi_files:
            try:
                with open(os.path.join(timings_dir, fname), encoding="utf-8") as ffi_fh:
                    data = json.load(ffi_fh)
                for k, v in data.get("timings", {}).items():
                    ffi_timings[k] += v
                for k, v in data.get("counts", {}).items():
                    ffi_counts[k] += v
                for k, v in data.get("counters", {}).items():
                    ffi_counters[k] += v
                for k, v in data.get("batch_sizes", {}).items():
                    ffi_batch_sizes[k].extend(v)
                for k, v in data.get("latencies", {}).items():
                    ffi_latencies[k].extend(v)
            except Exception as e:
                out(f"Warning: failed to read {fname}: {e}")

        if ffi_timings:
            out("\n=== FFI boundary timings ===")
            # Percentiles are meaningful alongside total/count only when all
            # calls are represented in the bounded latency sample.
            has_hist = any(
                tag in ffi_latencies
                and len(ffi_latencies[tag]) == ffi_counts.get(tag, 0)
                for tag in ffi_timings
            )
            if has_hist:
                out(
                    f"  {'':50s}  {'total':>10s}  {'calls':>6s}  {'avg':>12s}  {'p50':>11s}  {'p95':>11s}  {'p99':>11s}"
                )
            else:
                out(f"  {'':50s}  {'total':>10s}  {'calls':>6s}  {'avg':>12s}")

            def _pct(s: list[float], p: float) -> float:
                if not s:
                    return 0.0
                idx = min(int(len(s) * p), len(s) - 1)
                return s[idx]

            for tag in sorted(ffi_timings):
                total_s = ffi_timings[tag]
                count = ffi_counts[tag]
                total_ms = total_s * 1000
                avg_ms = (total_s / count) * 1000 if count else 0.0
                if has_hist:
                    if tag in ffi_latencies and len(ffi_latencies[tag]) == count:
                        s = sorted(ffi_latencies[tag])
                        p50_ms = _pct(s, 0.50) * 1000
                        p95_ms = _pct(s, 0.95) * 1000
                        p99_ms = _pct(s, 0.99) * 1000
                        percentiles = (
                            f"{p50_ms:9.3f}ms  {p95_ms:9.3f}ms  {p99_ms:9.3f}ms"
                        )
                    else:
                        percentiles = f"{'n/a':>9s}     {'n/a':>9s}     {'n/a':>9s}"
                    out(
                        f"  {tag:50s}  {total_ms:8.1f}ms  {count:6d}  {avg_ms:10.3f}ms  {percentiles}"
                    )
                else:
                    out(f"  {tag:50s}  {total_ms:8.1f}ms  {count:6d}  {avg_ms:10.3f}ms")

            out("")
            for label, excluded in (
                ("TOTAL (all measured spans)", None),
                ("TOTAL (excluding engine open)", "embedded_engine_open"),
            ):
                # `<tag>:cpu` rows are the thread cpu time of a span already
                # counted under `<tag>`; leave them out of the totals.
                total_s = sum(
                    elapsed
                    for tag, elapsed in ffi_timings.items()
                    if tag != excluded and not tag.endswith(":cpu")
                )
                total_count = sum(
                    count
                    for tag, count in ffi_counts.items()
                    if tag != excluded and not tag.endswith(":cpu")
                )
                total_ms = total_s * 1000
                total_avg_ms = (total_s / total_count) * 1000 if total_count else 0.0
                out(
                    f"  {label:50s}  {total_ms:8.1f}ms  {total_count:6d}  {total_avg_ms:10.3f}ms"
                )
            out("==============================")
            out("")
            batch_timings = {
                tag: (total_s, ffi_counts.get(tag, 0), ffi_latencies.get(tag, []))
                for tag, total_s in ffi_timings.items()
                if tag.endswith("_batch")
            }
            if batch_timings:
                out("=== FFI batch timings ===")
                out(
                    f"  {'operation':40s}  {'total':>10s}  {'items':>9s}  {'batches':>8s}  {'avg/batch':>12s}  {'p50':>9s}  {'p95':>9s}  {'p99':>9s}"
                )
                for tag, (total_s, batch_count, samples) in sorted(
                    batch_timings.items()
                ):
                    operation = tag[:-6]
                    request_count = next(
                        (
                            ffi_counters[key]
                            for key in (
                                f"{operation}_items_requested",
                                f"{operation}_event_ids_requested",
                                f"{operation}_node_hashes_requested",
                            )
                            if key in ffi_counters
                        ),
                        0,
                    )
                    samples = sorted(samples)
                    p50 = _pct(samples, 0.50) * 1000
                    p95 = _pct(samples, 0.95) * 1000
                    p99 = _pct(samples, 0.99) * 1000
                    avg_ms = (total_s / batch_count) * 1000 if batch_count else 0.0
                    out(
                        f"  {operation:40s}  {total_s * 1000:8.1f}ms  {request_count:9,d}  {batch_count:8,d}  {avg_ms:10.3f}ms  {p50:7.3f}ms  {p95:7.3f}ms  {p99:7.3f}ms"
                    )
                out("========================")
                out("")
            if ffi_counters:
                auth_counters = {
                    tag: value
                    for tag, value in ffi_counters.items()
                    if tag.startswith("auth_chain_")
                }
                if auth_counters:
                    tag_width = max(50, *(len(tag) for tag in auth_counters))
                    out("=== Auth chain coverage ===")
                    for tag in sorted(auth_counters):
                        out(f"  {tag:{tag_width}s}  {auth_counters[tag]:>12,d}")
                    out("===========================")
                    out("")
                out("=== FFI batch counters ===")
                tag_width = max(
                    50,
                    *(
                        len(tag)
                        for tag in ffi_counters
                        if not tag.startswith("auth_chain_")
                    ),
                )
                for tag in sorted(ffi_counters):
                    if tag.startswith("auth_chain_"):
                        continue
                    out(f"  {tag:{tag_width}s}  {ffi_counters[tag]:>12,d}")
                out("===========================")
                out("")
            if ffi_batch_sizes:
                out("=== FFI batch sizes ===")
                for tag, values in sorted(ffi_batch_sizes.items()):
                    values.sort()
                    p50 = values[len(values) // 2]
                    p95 = values[min(len(values) - 1, int(len(values) * 0.95))]
                    out(
                        f"  {tag:50s}  calls={len(values):,}  avg={sum(values) / len(values):.1f}  p50={p50}  p95={p95}"
                    )
                out("=======================")
                out("")


def _flatten_container_timings(root: str) -> str:
    """Merge per-container timing directories into one flat directory.

    Complement writes ``<root>/<container>/<kind>_<pid>.json``. Every container
    has its own PID namespace, so PIDs repeat across containers; give each
    container a distinct numeric prefix so ``_aggregate_and_print_timings`` (which
    expects one flat directory keyed by PID) sees every process.
    """
    flat = tempfile.mkdtemp(prefix="synapse_timings_flat_")
    containers = sorted(
        d for d in os.listdir(root) if os.path.isdir(os.path.join(root, d))
    )
    for index, container in enumerate(containers):
        cdir = os.path.join(root, container)
        for fname in os.listdir(cdir):
            m = re.fullmatch(r"(.+)_(\d+)\.json", fname)
            if not m:
                continue
            kind, pid = m.group(1), int(m.group(2))
            shutil.copyfile(
                os.path.join(cdir, fname),
                os.path.join(flat, f"{kind}_{index:05d}{pid:07d}.json"),
            )
    return flat


# mtxdb's OperationLatency: fixed, non-cumulative buckets (upper bounds).
_LATENCY_BUCKETS = ("<50us", "<100us", "<250us", "<1ms", "<10ms", ">=10ms")
_LATENCY_OPS = ("get", "get_many", "get_many_with_refresh", "put", "put_many")


def _latency_percentile(buckets: list[int], quantile: float) -> str:
    """The upper bound of the bucket the given quantile falls in."""
    total = sum(buckets)
    if not total:
        return "-"
    seen = 0
    for count, bound in zip(buckets, _LATENCY_BUCKETS):
        seen += count
        if seen >= total * quantile:
            return bound
    return _LATENCY_BUCKETS[-1]


def _print_mtxdb_engine_stats(timings_dir: str) -> None:
    """Sum the per-process mtxdb engine stats (``mtxdb_<pid>.json``)."""
    totals: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    latencies: dict[str, dict[str, Any]] = defaultdict(
        lambda: defaultdict(
            lambda: {
                "calls": 0,
                "total_us": 0,
                "max_us": 0,
                "buckets": [0] * len(_LATENCY_BUCKETS),
            }
        )
    )
    durability: dict[str, Any] = {
        "durable_requests": 0,
        "durable_waits_already_durable": 0,
        "durable_wait": {
            "calls": 0,
            "total_us": 0,
            "max_us": 0,
            "buckets": [],
        },
        "sync_requests": 0,
        "sync_waiters": 0,
        "sync_coalesced": 0,
        "commits": 0,
        "commit_records": 0,
        "max_commit_records": 0,
        "staged_publish_refused": 0,
    }
    # Process-global CSR read-path counters (one set per process, not per pool).
    csr_read: dict[str, float] = {
        "read_lock_waits": 0,
        "read_lock_wait_nanos": 0,
        "tail_reads": 0,
        "tail_full_decodes": 0,
        "tail_decoded_bytes": 0,
        "tail_decode_nanos": 0,
        "segment_listings": 0,
        "segment_listing_nanos": 0,
    }
    processes = 0
    # Which process paid for index rebuilds / journal refreshes. Summed totals
    # cannot tell a writer's rebuild from a read-only worker's refresh, or
    # attribute either to a worker role; keep the per-file breakdown.
    per_process_suspects: list[
        tuple[str, dict[str, tuple[Any, Any, Any, Any, Any]]]
    ] = []
    for fname in sorted(os.listdir(timings_dir)):
        if not (fname.startswith("mtxdb_") and fname.endswith(".json")):
            continue
        try:
            with open(os.path.join(timings_dir, fname), encoding="utf-8") as fh:
                data = json.load(fh)
        except Exception as e:
            print(f"Warning: failed to read {fname}: {e}", file=sys.stderr)
            continue
        processes += 1
        suspects: dict[str, tuple[Any, Any, Any, Any, Any]] = {}
        for pool_name in ("state", "event_dag"):
            ps = data.get(pool_name)
            if not isinstance(ps, dict):
                continue
            rebuilds = ps.get("index_rebuild_count", 0) or 0
            refreshes = ps.get("read_refreshes", 0) or 0
            miss_refreshes = ps.get("miss_refreshes", 0) or 0
            miss_refresh_skips = ps.get("miss_refresh_skips", 0) or 0
            miss_refresh_recovered = ps.get("miss_refresh_recovered", 0) or 0
            # `read_refreshes` is the normal journal-tail scan every read-only
            # worker does; flagging it makes every healthy worker a "suspect".
            # Only surface a process that rebuilt an index or whose miss path
            # had to refresh/skip/recover.
            if (
                rebuilds
                or miss_refreshes
                or miss_refresh_skips
                or miss_refresh_recovered
            ):
                suspects[pool_name] = (
                    rebuilds,
                    refreshes,
                    miss_refreshes,
                    miss_refresh_skips,
                    miss_refresh_recovered,
                )
        if suspects:
            per_process_suspects.append((fname, suspects))
        csr = data.get("csr_read")
        if isinstance(csr, dict):
            for key in csr_read:
                value = csr.get(key, 0)
                if isinstance(value, (int, float)):
                    csr_read[key] += value
        # RuntimeStats exposes the same JournalCoordinator through each pool
        # when the pools share a WAL. Use one representative pool per process;
        # summing all three would triple-count every journal-wide counter.
        representative = data.get("event_dag") or data.get("state")
        if isinstance(representative, dict):
            src = representative.get("durability")
            if isinstance(src, dict):
                for key in (
                    "durable_requests",
                    "durable_waits_already_durable",
                    "sync_requests",
                    "sync_waiters",
                    "sync_coalesced",
                    "commits",
                    "commit_records",
                    "staged_publish_refused",
                ):
                    value = src.get(key, 0)
                    if isinstance(value, (int, float)):
                        durability[key] += value
                durability["max_commit_records"] = max(
                    durability["max_commit_records"],
                    src.get("max_commit_records", 0) or 0,
                )
                wait = src.get("durable_wait")
                if isinstance(wait, dict):
                    into = durability["durable_wait"]
                    into["calls"] += wait.get("calls", 0) or 0
                    into["total_us"] += wait.get("total_us", 0) or 0
                    into["max_us"] = max(into["max_us"], wait.get("max_us", 0) or 0)
                    buckets = wait.get("buckets", [])
                    if len(into["buckets"]) < len(buckets):
                        into["buckets"].extend(
                            [0] * (len(buckets) - len(into["buckets"]))
                        )
                    for i, count in enumerate(buckets):
                        into["buckets"][i] += count
        for pool, ps in data.items():
            if not isinstance(ps, dict):
                continue
            for op in _LATENCY_OPS:
                lat = ps.get(f"{op}_latency")
                if isinstance(lat, dict) and lat.get("calls"):
                    into = latencies[pool][op]
                    into["calls"] += lat["calls"]
                    into["total_us"] += lat.get("total_us", 0)
                    into["max_us"] = max(into["max_us"], lat.get("max_us", 0))
                    for i, count in enumerate(lat.get("buckets", [])):
                        into["buckets"][i] += count
            acc = totals[pool]
            for key in (
                "get_calls",
                "get_misses",
                "cache_hits",
                "cache_misses",
                "put_many_fast_path_calls",
                "put_many_clone_path_calls",
                "index_clone_time_us",
                "index_grow_count",
                "index_rebuild_count",
                "read_refreshes",
                "read_refresh_bytes",
                "read_refresh_sleeps",
                "read_refresh_sleep_micros",
                "miss_refreshes",
                "miss_refresh_skips",
                "miss_refresh_recovered",
                "miss_refresh_retry_ids",
                "miss_refresh_fp_errors",
            ):
                acc[key] += ps.get(key, 0) or 0
            for key, value in (ps.get("sync_totals") or {}).items():
                if isinstance(value, (int, float)):
                    acc[f"sync_{key}"] += value
    if not totals:
        return

    def fmt(us: float) -> str:
        if us < 1000:
            return f"{us:.0f}us"
        if us < 1_000_000:
            return f"{us / 1000:.1f}ms"
        return f"{us / 1_000_000:.2f}s"

    err = sys.stderr
    print(
        f"\n=== mtxdb runtime stats (summed over {processes} process(es)) ===", file=err
    )
    for pool in ("state", "event_dag", "server_info"):
        pool_totals = totals.get(pool)
        if not pool_totals:
            continue
        # The stats keys keep their older names; the report says `event`.
        # Auth-chain and previous-event edges share the state pool.
        label = {"event_dag": "event"}.get(pool, pool)
        print(f"\n  [{label}]", file=err)
        print(
            f"    get: {pool_totals['get_calls']:,.0f} calls, {pool_totals['get_misses']:,.0f} misses"
            f" | cache: {pool_totals['cache_hits']:,.0f} hits, {pool_totals['cache_misses']:,.0f} misses",
            file=err,
        )
        # Write-path tail suspects: the first put_many after an open copies a
        # memory-mapped index, a full index grows, and a failed grow rebuilds.
        # Print unconditionally: a read-only worker with no put_many still has
        # to report `rebuilds=0` rather than silently omitting the counter, so
        # "no rebuilds" and "counter never printed" cannot be confused.
        print(
            f"    put_many path: fast={pool_totals['put_many_fast_path_calls']:,.0f}"
            f" clone={pool_totals['put_many_clone_path_calls']:,.0f}"
            f" index_clone={fmt(pool_totals['index_clone_time_us'])}"
            f" | index grows={pool_totals['index_grow_count']:,.0f}"
            f" rebuilds={pool_totals['index_rebuild_count']:,.0f}",
            file=err,
        )
        # The pools share one journal, so a physical commit is counted once, by
        # whichever call performed it; the rest found their target already
        # committed ("coalesced"). Real commits = calls that reached the journal
        # minus the coalesced ones.
        journal_calls = pool_totals.get("sync_journal_sync_calls", 0)
        coalesced = pool_totals.get("sync_journal_coalesced", 0)
        if journal_calls:
            commits = max(journal_calls - coalesced, 0)
            fsync_us = pool_totals.get("sync_journal_fsync_us", 0)
            records = pool_totals.get("sync_journal_records", 0)
            print(
                f"    journal: {journal_calls:,.0f} sync calls -> {commits:,.0f} real commits,"
                f" {coalesced:,.0f} coalesced"
                f" | fsync total={fmt(fsync_us)}"
                f" avg={fmt(fsync_us / commits) if commits else '-'}"
                f" max={fmt(pool_totals.get('sync_max_journal_fsync_us', 0))}"
                f" | records/commit={records / commits if commits else 0:,.1f}",
                file=err,
            )
        pool_latencies = latencies.get(pool)
        if pool_latencies:
            print(
                "    latency  (calls, avg, max | counts per "
                + " ".join(_LATENCY_BUCKETS)
                + " | p50/p95/p99 upper bound)",
                file=err,
            )
            for op in _LATENCY_OPS:
                lat = pool_latencies.get(op)
                if not lat or not lat["calls"]:
                    continue
                print(
                    f"      {op:<22s}{lat['calls']:>9,d} calls"
                    f"  avg={fmt(lat['total_us'] / lat['calls'])}"
                    f"  max={fmt(lat['max_us'])}"
                    f" | {' '.join(f'{c:,d}' for c in lat['buckets'])}"
                    f" | {'/'.join(_latency_percentile(lat['buckets'], q) for q in (0.5, 0.95, 0.99))}",
                    file=err,
                )
        calls = pool_totals.get("sync_calls", 0)
        if calls:
            print(
                f"    sync ({calls:,.0f} calls): total={fmt(pool_totals.get('sync_total_us', 0))}"
                f" flush={fmt(pool_totals.get('sync_pack_flush_us', 0))}"
                f" fsync={fmt(pool_totals.get('sync_pack_fsync_us', 0))}"
                f" sidecar={fmt(pool_totals.get('sync_sidecar_us', 0))}"
                f" delta={fmt(pool_totals.get('sync_delta_log_us', 0))}"
                f" checkpoint={fmt(pool_totals.get('sync_checkpoint_us', 0))}",
                file=err,
            )
        refreshes = pool_totals.get("read_refreshes", 0)
        refresh_sleeps = pool_totals.get("read_refresh_sleeps", 0)
        miss_refreshes = pool_totals.get("miss_refreshes", 0)
        miss_refresh_skips = pool_totals.get("miss_refresh_skips", 0)
        miss_refresh_recovered = pool_totals.get("miss_refresh_recovered", 0)
        if refreshes or refresh_sleeps or miss_refreshes or miss_refresh_skips:
            print(
                f"    reads: journal refreshes={refreshes:,.0f}"
                f" scanned={pool_totals.get('read_refresh_bytes', 0):,.0f}B"
                f" | refresh retry sleeps={refresh_sleeps:,.0f}"
                f" total={fmt(pool_totals.get('read_refresh_sleep_micros', 0))}"
                f" | miss refreshes={miss_refreshes:,.0f}"
                f" skips={miss_refresh_skips:,.0f}"
                f" recovered={miss_refresh_recovered:,.0f}"
                f" retry_ids={pool_totals.get('miss_refresh_retry_ids', 0):,.0f}"
                f" fp_errors={pool_totals.get('miss_refresh_fp_errors', 0):,.0f}",
                file=err,
            )
    if per_process_suspects:
        print(
            f"\n  [per-process rebuild/refresh suspects;"
            f" {len(per_process_suspects)} of {processes} process(es)]",
            file=err,
        )
        for fname, suspects in per_process_suspects:
            parts = [
                f"{pool}: rebuilds={rebuilds:,.0f} journal_refreshes={refreshes:,.0f}"
                f" miss_refreshes={miss_refreshes:,.0f}"
                f" skips={miss_refresh_skips:,.0f}"
                f" recovered={miss_refresh_recovered:,.0f}"
                for pool, (
                    rebuilds,
                    refreshes,
                    miss_refreshes,
                    miss_refresh_skips,
                    miss_refresh_recovered,
                ) in suspects.items()
            ]
            print(f"    {fname}: " + " | ".join(parts), file=err)
    if csr_read["tail_reads"] or csr_read["read_lock_waits"]:
        print(
            f"\n  [csr reads; process-wide, summed over {processes} process(es)]",
            file=err,
        )
        print(
            f"    store lock: {csr_read['read_lock_waits']:,.0f} acquisitions"
            f" wait total={fmt(csr_read['read_lock_wait_nanos'] / 1000)}",
            file=err,
        )
        print(
            f"    tail: {csr_read['tail_reads']:,.0f} reads,"
            f" {csr_read['tail_full_decodes']:,.0f} full decodes (byte 0),"
            f" decoded={csr_read['tail_decoded_bytes']:,}B"
            f" total={fmt(csr_read['tail_decode_nanos'] / 1000)}",
            file=err,
        )
        print(
            f"    segment listings: {csr_read['segment_listings']:,.0f}"
            f" total={fmt(csr_read['segment_listing_nanos'] / 1000)}",
            file=err,
        )
    if (
        any(durability[key] for key in durability if key != "durable_wait")
        or durability["durable_wait"]["calls"]
    ):
        wait = durability["durable_wait"]
        buckets = wait["buckets"]
        wait_shape = " ".join(f"{count:,d}" for count in buckets) if buckets else "-"
        commits = durability["commits"]
        print("\n  [journal durability; one shared coordinator per process]", file=err)
        print(
            f"    durable: {durability['durable_requests']:,.0f} requests"
            f" | waits blocked={wait['calls']:,.0f} already-durable={durability['durable_waits_already_durable']:,.0f}"
            f" | wait total={fmt(wait['total_us'])} max={fmt(wait['max_us'])}",
            file=err,
        )
        print(
            f"    sync: requests={durability['sync_requests']:,.0f}"
            f" waiters={durability['sync_waiters']:,.0f} coalesced={durability['sync_coalesced']:,.0f}"
            f" | real commits={commits:,.0f}"
            f" | records/commit={durability['commit_records'] / commits if commits else 0:,.1f}"
            f" max records/commit={durability['max_commit_records']:,.0f}",
            file=err,
        )
        print(
            f"    durable-wait buckets: {wait_shape}"
            f" | staged publish refused (legacy pending): {durability['staged_publish_refused']:,.0f}",
            file=err,
        )
    print("===============================\n", file=err)


# Complement starts the baseline before its run (complement.sh exports the path);
# this process only aggregates afterwards, so a fresh one would show no load
# change and no pressure. Trial has no such file and starts its own.
_BASELINE = (
    run_header.Baseline.load_from(os.environ["RUN_HEADER_STATE"])
    if os.environ.get("RUN_HEADER_STATE")
    else run_header.Baseline()
)


def _run_identity() -> list[str]:
    """Lines naming the code, pin and settings a run was made with, so a log
    can be attributed to a commit later instead of remembered."""
    jobs = "-"
    if os.environ.get("RUN_HEADER_WORKERS"):
        jobs = f"-p{os.environ['RUN_HEADER_WORKERS']} (go test)"
    for i, arg in enumerate(sys.argv):
        if arg == "-j" and i + 1 < len(sys.argv):
            jobs = f"-j{sys.argv[i + 1]}"
        elif arg.startswith("-j") and arg[2:].isdigit():
            jobs = arg
    return [
        *run_header.header_lines(
            [
                ("workers", jobs),
                (
                    "sync mode",
                    os.environ.get("SYNAPSE_TEST_MTXDB_SYNC_MODE")
                    or os.environ.get("PASS_SYNAPSE_MTXDB_SYNC", "(unset)"),
                ),
                (
                    "persist txn",
                    os.environ.get("SYNAPSE_MTXDB_PERSIST_TXN", "(unset, on)"),
                ),
            ]
        ),
        *run_header.load_lines(_BASELINE),
    ]


def aggregate_container_timings(root: str) -> None:
    """Print the combined report for a Complement run's timing directory."""
    flat = _flatten_container_timings(root)
    try:
        _aggregate_and_print_timings(flat)
        _print_mtxdb_engine_stats(flat)
    finally:
        shutil.rmtree(flat, ignore_errors=True)


def _preserve_failure_logs(working_dir: str) -> None:
    """Copy each test.log under the trial working directory into a new
    `res/logs/<date>-trial-failure-<rev>-<time>/` directory, with a manifest.

    A failed test's server-side traceback lives only in these files, and the
    next run reuses (and overwrites) the working directory. The destination is
    unique per run, so later reruns never replace it. Nothing is committed.
    """
    logs = sorted(pathlib.Path(working_dir).rglob("test.log"))
    if not logs:
        return
    repo = pathlib.Path(__file__).resolve().parent.parent
    try:
        rev = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=repo,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        rev = "unknown"
    stamp = time.strftime("%Y-%m-%d-%H%M%S")
    dest = repo / "res" / "logs" / f"{stamp}-trial-failure-{rev}"
    dest.mkdir(parents=True, exist_ok=True)
    manifest = {}
    for i, log in enumerate(logs):
        rel = log.relative_to(working_dir)
        name = f"{i:02d}-" + "_".join(rel.parts)
        shutil.copy2(log, dest / name)
        manifest[name] = str(log)
    (dest / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    sys.stderr.write(f"Preserved {len(logs)} test.log file(s) in {dest}\n")


def run() -> None:
    config = Options()
    try:
        config.parseOptions()
    except usage.error as ue:
        raise SystemExit(f"{sys.argv[0]}: {ue}")

    _initialDebugSetup(config)
    if config["dry-run"]:
        raise SystemExit(f"{sys.argv[0]}: --dry-run is not supported by this wrapper")
    if config["profile"]:
        raise SystemExit(f"{sys.argv[0]}: --profile is not supported by this wrapper")

    timings_dir: str | None = None
    if os.environ.get("SYNAPSE_PG_TIMINGS") and config["jobs"] is not None:
        timings_dir = tempfile.mkdtemp(prefix="synapse_timings_")
        os.environ["SYNAPSE_TIMINGS_RUN_DIR"] = timings_dir

    trialRunner = _makeRunner(config)
    # Trial's default `_trial_temp` path is relative.  Distributed workers
    # chdir into their own subdirectories, so an accidentally removed or
    # inaccessible parent CWD can otherwise turn later `abspath()` calls into
    # cascading FileNotFoundErrors.  Resolve the runner-owned path once before
    # any worker is spawned.
    if config["jobs"] is not None:
        distributed_runner = cast(_DistributedRunner, trialRunner)
        distributed_runner._workingDirectory = os.path.abspath(
            distributed_runner._workingDirectory
        )
    else:
        assert isinstance(trialRunner, TrialRunner)
        trialRunner.workingDirectory = os.path.abspath(trialRunner.workingDirectory)
    suite = _getSuite(config)

    reactor_lag_probe_stop = None
    if os.environ.get("SYNAPSE_PG_TIMINGS") and config["jobs"] is None:
        # Measure lag on Trial's real reactor, not on the fake per-test
        # reactors passed into most homeservers by Synapse's test harness.
        from twisted.internet import reactor

        from synapse.storage.databases.main.embedded_common import (
            start_reactor_lag_probe,
        )

        call_from_thread = cast(
            Callable[[Callable[[], None]], None],
            cast(Any, reactor).callFromThread,
        )
        reactor_lag_probe_stop = start_reactor_lag_probe(call_from_thread)

    interrupted = False
    successful = False
    timing_file: IO[str] | None = None

    try:
        if config["jobs"] is not None:
            # Twisted's distributed runner doesn't expose a shouldStop flag.
            # Its driver hands each worker the whole remaining suite, though,
            # so stop each driver after its current test when interrupted.
            from twisted.python.failure import Failure

            distributed_runner = cast(_DistributedRunner, trialRunner)
            distributed_runner_type: Any = type(distributed_runner)
            original_drive_worker = distributed_runner_type._driveWorker

            # DistTrialRunner calls `_driveWorker` once per worker process,
            # but ALL of those calls share the same `DistReporter` instance
            # for a given run pass (it's created once in runAsync() and bound
            # via `partial(driveWorker, result, testCases)` before being
            # handed to every worker). Installing the timing hook on every
            # call would wrap startTest/stopTest N times for N workers, so
            # each test completion would emit N nested JSONL records instead
            # of one. Key on id(result) so each distinct result object (one
            # per run pass; more than one only under --until-failure) is
            # wrapped exactly once regardless of how many workers share it.
            distributed_timing_files: list[IO[str]] = []
            installed_result_ids: set[int] = set()

            async def drive_worker(
                runner: Any, result: Any, test_cases: Any, worker: Any
            ) -> None:
                if id(result) not in installed_result_ids:
                    installed_result_ids.add(id(result))
                    worker_timing_file = _install_test_timing_logging(result)
                    if worker_timing_file is not None:
                        distributed_timing_files.append(worker_timing_file)
                for case in test_cases:
                    if interrupted:
                        break
                    try:
                        await worker.run(case, result)
                    except Exception:
                        result.original.addError(case, Failure())

            # DistTrialRunner uses __slots__ (no instance __dict__), so ordinary
            # assignment is blocked by the attrs-generated __setattr__.  Bypass
            # that by writing directly into the class's namespace via
            # type.__setattr__, which goes through the metaclass (plain `type`).
            type.__setattr__(distributed_runner_type, "_driveWorker", drive_worker)

            def on_distributed_sigint(signum: int, frame: object) -> None:
                nonlocal interrupted
                if interrupted:
                    signal.signal(signal.SIGINT, signal.default_int_handler)
                    raise KeyboardInterrupt()
                interrupted = True
                sys.stderr.write(
                    "\nInterrupted -- finishing tests already running, then "
                    "printing results so far (Ctrl+C again to abort immediately)...\n"
                )

            # SIGINT from the terminal is sent to the whole process group.
            # Ignored dispositions survive exec, unlike Python signal handlers,
            # so temporarily ignore it while Twisted forks its worker processes.
            distributed_reactor: Any = distributed_runner._reactor
            original_spawn_process = distributed_reactor.spawnProcess
            original_start_running = distributed_reactor.startRunning

            def spawn_process(*args: Any, **kwargs: Any) -> Any:
                previous = signal.signal(signal.SIGINT, signal.SIG_IGN)
                try:
                    return original_spawn_process(*args, **kwargs)
                finally:
                    signal.signal(signal.SIGINT, previous)

            def start_running(*args: Any, **kwargs: Any) -> Any:
                result = original_start_running(*args, **kwargs)
                signal.signal(signal.SIGINT, on_distributed_sigint)
                return result

            distributed_reactor.spawnProcess = spawn_process
            distributed_reactor.startRunning = start_running
            previous_handler = signal.signal(signal.SIGINT, on_distributed_sigint)
            try:
                testResult = trialRunner.run(suite)
                successful = testResult.wasSuccessful()
            except KeyboardInterrupt:
                interrupted = True
            finally:
                signal.signal(signal.SIGINT, previous_handler)
                distributed_reactor.spawnProcess = original_spawn_process
                distributed_reactor.startRunning = original_start_running
                type.__setattr__(
                    distributed_runner_type, "_driveWorker", original_drive_worker
                )
                for f in distributed_timing_files:
                    f.close()
        else:
            assert isinstance(trialRunner, TrialRunner)
            test = unittest.decorate(suite, itrial.ITestCase)
            result = trialRunner._makeResult()
            timing_file = _install_test_timing_logging(result)

            def onSigint(signum: int, frame: object) -> None:
                nonlocal interrupted
                if interrupted:
                    signal.signal(signal.SIGINT, signal.default_int_handler)
                    raise KeyboardInterrupt()
                interrupted = True
                result.shouldStop = True
                sys.stderr.write(
                    "\nInterrupted -- finishing the current test, then printing "
                    "results so far (Ctrl+C again to abort immediately)...\n"
                )

            previousHandler = signal.signal(signal.SIGINT, onSigint)
            try:
                with (
                    _testDirectory(trialRunner.workingDirectory),
                    _logFile(trialRunner.logfile),
                ):
                    test.run(result)
            except KeyboardInterrupt:
                interrupted = True
            finally:
                signal.signal(signal.SIGINT, previousHandler)
                result.done()
            successful = result.wasSuccessful()
    finally:
        if timing_file is not None:
            timing_file.close()
        if reactor_lag_probe_stop is not None:
            reactor_lag_probe_stop()
        if timings_dir:
            try:
                _flush_process_timings()
                _aggregate_and_print_timings(timings_dir)
            finally:
                shutil.rmtree(timings_dir, ignore_errors=True)

    if not successful and not interrupted:
        try:
            _preserve_failure_logs(
                cast(_DistributedRunner, trialRunner)._workingDirectory
                if config["jobs"] is not None
                else cast(TrialRunner, trialRunner).workingDirectory
            )
        except Exception as e:  # never mask the test result
            sys.stderr.write(f"Could not preserve failure logs: {e}\n")

    sys.exit(130 if interrupted else int(not successful))


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--aggregate-timings":
        aggregate_container_timings(sys.argv[2])
        sys.exit(0)
    run()
