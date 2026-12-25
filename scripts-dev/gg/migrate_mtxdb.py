#!/usr/bin/env python3
"""Historical two-phase runner for the obsolete SHA-256 de-salt migration.

Superseded by `mtxdb migrate-synapse` (BLAKE3 inline event records, single
State-pool locator, mtxdb-only). Do not use this runner for the current
format migration.

This is the one entry point for the migration from the deployed Synapse
`4db1a920f` build (mtxdb `b8895b7f`, salted keys) to the target build.  The
individual migration scripts already contain the migration logic and their own
read-back checks; this module only orders them, enforces the safety gates and
records enough state to resume.

The upgrade has two commands because it uses two different builds:

    # Before installing the new build, with every Synapse process stopped.
    python scripts-dev/gg/migrate_mtxdb.py export \
        --old-config prod-4db1a920f.yaml \
        --new-config target.yaml \
        --run-dir /var/tmp/mtxdb-migration \
        --store-backup /var/backups/mtxdb-2026-11-29 \
        --sql-backup /var/backups/synapse-2026-11-29.sql \
        --apply

    # After installing the new build, still stopped.
    python scripts-dev/gg/migrate_mtxdb.py apply \
        --run-dir /var/tmp/mtxdb-migration \
        --store-backup /var/backups/mtxdb-2026-11-29 \
        --sql-backup /var/backups/synapse-2026-11-29.sql \
        --apply

Both commands print their full plan and every safety check without writing
anything unless `--apply` is passed.  `apply` reads the export recorded by
`export`, verifies its SHA-256 and never runs `dump-old` again.  A step is
recorded as done only after its own output has been checked, so an interrupted
run resumes at the first unrecorded step.

Backups: both the mtxdb root and the SQL database are required, checked while
every Synapse process and SQL client is stopped, and recorded with their
sizes/hashes.  Restore-testing both is part of the rehearsal; this tool does not
restore them itself.

Rehearsal: `--rehearsal --live-config <prod config>` additionally resolves the
live config and refuses if either the resolved store or the SQL identity is the
live one.  Both migration configs must point at the copies.

Schema: the first edge step is an explicit `schema-upgrade` (the edge tool with
`--upgrade-schema`), because a pre-migration database still has deltas pending.
The later edge dry runs omit that flag and are read-only.

Auth: `export --auth-check --old-mtxdb <cli>` records a per-room baseline.
`apply --auth-check` compares the post-upgrade counts with it and stops on any
difference unless `--accept-auth-diff` explicitly acknowledges the review.

Index acceleration is not cleaned up: the target build rejects the old
`MTXI0001` checkpoint and rebuilds it from the packs.  Before any read-only
target probe, `apply` runs a ledgered writable `mtxdb sync -t all` bootstrap
step so the target checkpoint and shared-WAL coverage are rebuilt first.

State-group export and the older `event_json` dump/restore pair are deliberately
not part of this migration.  Emergency recovery (`recover_mtxdb.py`) is a
separate tool.
"""

# This is a single-file, one-shot migration runner with an inline executable
# safety self-test. Keep the unavoidable module-size exemption here; command
# complexity exemptions are local to the orchestration functions below.
# pylint: disable=too-many-lines

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DEV = REPO_ROOT / "scripts-dev"
MTXDB_SCRIPTS = SCRIPTS_DEV / "mtxdb"
DUMP = MTXDB_SCRIPTS / "dump_desalt-001-4db1a920f-11c6125cab.py"
RESTORE = MTXDB_SCRIPTS / "restore_desalt-001-4db1a920f-11c6125cab.py"
EDGES = MTXDB_SCRIPTS / "mtxdb_edges_rebuild.py"
VERIFY = SCRIPTS_DEV / "gg" / "verify_mtxdb.py"

STATE_FORMAT = 1
STATE_FILE = "state.json"
EXPORT_FILE = "desalt.jsonl"
EXPORT_FORMAT = "sithnapse-desalt-dump/v1"

# Synapse entry points that must all be stopped.  The process scan also treats
# any process whose command line names one of the migration configs as live.
SYNAPSE_ENTRY_POINTS = (
    "synapse.app.homeserver",
    "synapse.app.generic_worker",
    "synapse.app.user_dir",
    "synapse.app.media_repository",
    "synapse.app.event_creator",
    "synapse.app.admin",
    "synapse.app.phone_stats_home",
    "synapse.app.pusher",
    "synapse.app.frontend_proxy",
    "synapse.app.synchrotron",
    "synapse.app.client_reader",
    "synapse.app.federation_reader",
    "synapse.app.federation_sender",
    "synapse.app.notify",
    "synapse.app.receipts",
    "synapse.app.sliding_sync",
    "synapse.app.background_worker",
    "synapse_homeserver",
    "synapse_worker",
)

MANUAL_GATES = (
    "mtxdb room check --auth and compare-room-state still need an operator to "
    "read their counts; the commands are in the runbook.",
)


def _manual_gates(state: Mapping[str, Any]) -> list[str]:
    store = state.get("store_path", "<store>")
    mtxdb = state.get("mtxdb") or "mtxdb"
    return [
        f"enumerate SQL events and run: {mtxdb} room check --auth --dir {store} "
        '"<room-id>"',
        "compare-room-state on the rooms from the earlier incident, against "
        "the scratch start",
    ]


class MigrationError(RuntimeError):
    """A safety gate or a verification check refused to continue."""


@dataclass(frozen=True)
class Step:
    """One unit of work in the apply phase."""

    name: str
    argv: tuple[str, ...]
    why: str
    check: str


@dataclass
class StepResult:
    """What a step produced, enough to run its checker."""

    returncode: int
    stdout: str
    stderr: str
    argv: tuple[str, ...]


@dataclass(frozen=True)
class ExportInfo:
    """A verified export file."""

    path: Path
    sha256: str
    size: int
    counts: Mapping[str, int]


@dataclass(frozen=True)
class BuildInfo:
    """Which FFI generation the selected interpreter exposes."""

    build: str
    synapse_version: str | None
    synapse_file: str | None


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        _fsync_directory(path.parent)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def _fsync_directory(path: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise MigrationError(f"{path}: expected a JSON object")
    return data


def _save_state(path: Path, state: dict[str, Any]) -> None:
    _atomic_write(
        path,
        (json.dumps(state, indent=2, sort_keys=True) + "\n").encode("utf-8"),
    )


def _quote(part: str) -> str:
    if part and all(ch.isalnum() or ch in "-_./:=@%+" for ch in part):
        return part
    return "'" + part.replace("'", "'\\''") + "'"


def _command(argv: Sequence[str]) -> str:
    return " ".join(_quote(part) for part in argv)


def _pool_dirs(store: Path) -> Iterable[Path]:
    for entry in sorted(store.iterdir()):
        if entry.is_dir() and (
            entry.name.startswith("mtpl-") or entry.name.startswith("mtgr-")
        ):
            yield entry


def _run_process(
    argv: Sequence[str],
    *,
    cwd: Path,
    stdout_path: Path,
    stderr_path: Path,
    env: Mapping[str, str] | None = None,
) -> StepResult:
    argv = tuple(argv)
    print(f"+ {_command(argv)}", flush=True)
    with (
        stdout_path.open("w", encoding="utf-8") as out,
        stderr_path.open("w", encoding="utf-8") as err,
    ):
        completed = subprocess.run(
            argv,
            cwd=cwd,
            stdout=out,
            stderr=err,
            env={**os.environ, **(env or {})},
            check=False,
        )
    return StepResult(
        returncode=completed.returncode,
        stdout=stdout_path.read_text(encoding="utf-8", errors="replace"),
        stderr=stderr_path.read_text(encoding="utf-8", errors="replace"),
        argv=argv,
    )


def _json_stdout(result: StepResult) -> dict[str, Any]:
    text = result.stdout.strip()
    if not text:
        raise MigrationError(
            f"{result.argv[0] if result.argv else 'step'} printed no JSON result"
        )
    try:
        data = json.loads(text)
    except json.JSONDecodeError as error:
        raise MigrationError(
            f"expected a JSON result from {_command(result.argv)}, got: {text[:400]}"
        ) from error
    if not isinstance(data, dict):
        raise MigrationError(f"expected a JSON object, got {type(data).__name__}")
    return data


# ---------------------------------------------------------------------------
# Config resolution, build detection, and safety gates
# ---------------------------------------------------------------------------


_RESOLVE_PROBE = r"""
import json
import sys

sys.path.insert(0, {scripts!r})
from _common import embedded_database, sql_connection

engine, path, namespace = embedded_database({config!r})
result = {{
    "engine": engine,
    "store": str(path),
    "namespace": namespace,
    "sql_identity": None,
    "other_sql_connections": [],
}}
try:
    name, connection = sql_connection({config!r})
    try:
        cursor = connection.cursor()
        if name == "psycopg2":
            params = connection.get_dsn_parameters()
            result["sql_identity"] = {{
                "engine": "psycopg2",
                "host": params.get("host"),
                "port": params.get("port"),
                "dbname": params.get("dbname"),
            }}
            cursor.execute(
                "SELECT pid, application_name, client_addr::text "
                "FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "AND pid <> pg_backend_pid()"
            )
            result["other_sql_connections"] = [
                {{
                    "pid": row[0],
                    "application_name": row[1],
                    "client_addr": row[2],
                }}
                for row in cursor.fetchall()
            ]
        else:
            cursor.execute("PRAGMA database_list")
            row = cursor.fetchone()
            result["sql_identity"] = {{
                "engine": "sqlite3",
                "database": row[2] if row else None,
            }}
        if name == "psycopg2":
            cursor.execute("SELECT to_regclass('edge_backend')")
            row = cursor.fetchone()
            exists = row is not None and row[0] is not None
        else:
            cursor.execute(
                "SELECT 1 FROM sqlite_master "
                "WHERE type = 'table' AND name = 'edge_backend'"
            )
            exists = cursor.fetchone() is not None
        if exists:
            cursor.execute("SELECT backend FROM edge_backend WHERE lock = 'X'")
            row = cursor.fetchone()
            result["edge_backend"] = str(row[0]) if row else "sql"
        else:
            result["edge_backend"] = None
    finally:
        connection.close()
except Exception as error:
    result["sql_error"] = repr(error)
print(json.dumps(result))
"""


_BUILD_PROBE = r"""
import json
import inspect

result = {"synapse_version": None, "synapse_file": None}
try:
    import synapse
    result["synapse_version"] = getattr(synapse, "__version__", None)
    result["synapse_file"] = getattr(synapse, "__file__", None)
    from synapse.synapse_rust import mtxdb_engine
except BaseException as error:
    print(json.dumps({"ok": False, "error": repr(error)}))
    raise SystemExit(3)

try:
    parameters = tuple(inspect.signature(mtxdb_engine.event_json_get).parameters)
except BaseException as error:
    print(
        json.dumps(
            {"ok": False, "error": f"cannot inspect event_json_get: {error!r}"}
        )
    )
    raise SystemExit(3)

if parameters == ("namespace", "event_ids"):
    build = "old"
elif parameters == ("event_ids",):
    build = "new"
else:
    print(
        json.dumps(
            {
                "ok": False,
                "error": f"unexpected event_json_get signature: {parameters!r}",
            }
        )
    )
    raise SystemExit(3)
print(json.dumps({"ok": True, "build": build, **result}))
"""


def _step_env(store: Path) -> dict[str, str]:
    """Force every subprocess onto the store recorded by export.

    The config is still passed so each script reads its own settings, but the
    environment overrides make a stale exported shell or a config edited
    between phases fail against the same absolute path instead of silently
    opening a different store.
    """
    literal = str(store)
    return {
        "SYNAPSE_EMBEDDED_DB_ENGINE": "mtxdb",
        "SYNAPSE_EMBEDDED_DB_PATH": literal,
        "SYNAPSE_MTXDB_PATH": literal,
    }


def resolve_store(
    python: str,
    config: Path,
    *,
    working_dir: Path,
    env: Mapping[str, str] | None = None,
    run: Callable[..., StepResult] = _run_process,
) -> dict[str, Any]:
    """Resolve the store exactly as Synapse does, including env overrides."""
    with tempfile.TemporaryDirectory(prefix="migrate-mtxdb-resolve-") as raw:
        root = Path(raw)
        result = run(
            (
                python,
                "-c",
                _RESOLVE_PROBE.format(
                    scripts=str(MTXDB_SCRIPTS), config=str(config.resolve())
                ),
            ),
            cwd=working_dir,
            env=env,
            stdout_path=root / "stdout",
            stderr_path=root / "stderr",
        )
    if result.returncode:
        detail = result.stderr.strip() or result.stdout.strip()
        raise MigrationError(f"could not resolve the store from {config}: {detail}")
    data = _json_stdout(result)
    if not isinstance(data.get("store"), str):
        raise MigrationError(f"{config}: store resolution returned no path")
    # `embedded_database` already absolutises against the process working
    # directory; resolve again so symlinks compare consistently.
    data["store"] = str(Path(data["store"]).resolve())
    return data


def detect_build(
    python: str,
    *,
    working_dir: Path,
    env: Mapping[str, str] | None = None,
    run: Callable[..., StepResult] = _run_process,
) -> BuildInfo:
    """Classify the interpreter by the FFI arity, without opening a store."""
    with tempfile.TemporaryDirectory(prefix="migrate-mtxdb-build-") as raw:
        root = Path(raw)
        result = run(
            (python, "-c", _BUILD_PROBE),
            cwd=working_dir,
            env=env,
            stdout_path=root / "stdout",
            stderr_path=root / "stderr",
        )
    if result.returncode:
        detail = result.stderr.strip() or result.stdout.strip()
        raise MigrationError(f"could not inspect the build at {python}: {detail}")
    data = _json_stdout(result)
    if not data.get("ok") or data.get("build") not in ("old", "new"):
        raise MigrationError(f"could not classify the build at {python}: {data}")
    return BuildInfo(
        build=str(data["build"]),
        synapse_version=data.get("synapse_version"),
        synapse_file=data.get("synapse_file"),
    )


def _manifest_hash(path: Path) -> tuple[int, int, str]:
    """Return `(entries, bytes, digest)` for a file or directory backup.

    For a directory the digest covers names and sizes, not every byte: a full
    store backup can be large and the checksum is there to detect a swapped or
    truncated backup, not to be a second content copy.
    """
    if path.is_file():
        size = path.stat().st_size
        return 1, size, _sha256_file(path)
    entries = 0
    total = 0
    digest = hashlib.sha256()
    for child in sorted(path.rglob("*")):
        if not child.is_file():
            continue
        stat = child.stat()
        relative = child.relative_to(path).as_posix()
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        digest.update(str(stat.st_size).encode("ascii"))
        digest.update(b"\n")
        entries += 1
        total += stat.st_size
    return entries, total, digest.hexdigest()


def _looks_like_mtxdb_root(path: Path) -> bool:
    if (path / "db.meta").is_file():
        return True
    return any(
        child.is_dir()
        and (child.name.startswith("mtpl-") or child.name.startswith("mtgr-"))
        for child in path.iterdir()
    )


def inspect_store_backup(backup: Path, store: Path) -> dict[str, Any]:
    """Require an existing, non-empty mtxdb snapshot outside the live store."""
    path = backup.expanduser().resolve()
    if not path.exists():
        raise MigrationError(f"store backup does not exist: {path}")
    if path == store or store in path.parents or path in store.parents:
        raise MigrationError(f"store backup must be outside the live store: {path}")
    if path.is_dir():
        if not any(path.iterdir()):
            raise MigrationError(f"store backup directory is empty: {path}")
        # A copy of the store root has db.meta/pools at the top; a parent
        # directory holding one labelled copy is also accepted.
        if not _looks_like_mtxdb_root(path) and not any(
            child.is_dir() and _looks_like_mtxdb_root(child) for child in path.iterdir()
        ):
            raise MigrationError(
                f"store backup does not look like an mtxdb root copy: {path}"
            )
    elif path.stat().st_size == 0:
        raise MigrationError(f"store backup file is empty: {path}")
    entries, size, digest = _manifest_hash(path)
    return {
        "path": str(path),
        "kind": "dir" if path.is_dir() else "file",
        "entries": entries,
        "bytes": size,
        "manifest_sha256": digest,
    }


def inspect_sql_backup(backup: Path) -> dict[str, Any]:
    """Require an existing, non-empty SQL dump or snapshot directory."""
    path = backup.expanduser().resolve()
    if not path.exists():
        raise MigrationError(f"SQL backup does not exist: {path}")
    if path.is_dir():
        if not any(path.iterdir()):
            raise MigrationError(f"SQL backup directory is empty: {path}")
    elif path.stat().st_size == 0:
        raise MigrationError(f"SQL backup file is empty: {path}")
    entries, size, digest = _manifest_hash(path)
    return {
        "path": str(path),
        "kind": "dir" if path.is_dir() else "file",
        "entries": entries,
        "bytes": size,
        "manifest_sha256": digest,
    }


def _lock_paths(store: Path) -> Iterable[Path]:
    yield store / ".mtxdb.wal.lock"
    yield store / ".mtxdb.lock"
    for pool in _pool_dirs(store):
        yield pool / ".mtxdb.lock"


def assert_server_stopped(store: Path) -> None:
    """Fail if any store lock is held.

    The locks are kernel `flock`s owned by the open file description, so a
    stale marker left by a crash still opens cleanly.  Test the lock itself
    rather than the marker's contents.
    """
    for path in _lock_paths(store):
        if not path.exists():
            continue
        try:
            fd = os.open(path, os.O_RDWR)
        except OSError as error:
            raise MigrationError(f"cannot inspect lock {path}: {error}") from error
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise MigrationError(
                    f"{path} is held by a running server; stop every Synapse "
                    "process before migrating"
                ) from error
        finally:
            os.close(fd)


def _proc_cmdlines(proc_root: Path) -> Iterable[tuple[int, list[str]]]:
    for entry in sorted(proc_root.iterdir()):
        if not entry.name.isdigit():
            continue
        try:
            raw = (entry / "cmdline").read_bytes()
        except OSError:
            continue
        parts = [
            part.decode("utf-8", errors="replace") for part in raw.split(b"\0") if part
        ]
        if parts:
            yield int(entry.name), parts


def _ancestor_pids(pid: int | None = None) -> set[int]:
    ancestors: set[int] = set()
    current = os.getpid() if pid is None else pid
    while current > 1:
        ancestors.add(current)
        try:
            stat = Path(f"/proc/{current}/stat").read_text(encoding="utf-8")
        except OSError:
            break
        # The second field is `(comm)`, which may contain spaces; parse after
        # the last `)` so the ppid field lines up.
        start = stat.rfind(")") + 2
        fields = stat[start:].split()
        if len(fields) < 2:
            break
        current = int(fields[1])
    ancestors.add(1)
    return ancestors


def find_synapse_processes(
    configs: Sequence[Path],
    *,
    proc_root: Path = Path("/proc"),
) -> list[tuple[int, str]]:
    """Every live process that looks like Synapse or names a migration config."""
    excluded = _ancestor_pids()
    wanted = [str(config.resolve()) for config in configs]
    matches: list[tuple[int, str]] = []
    for pid, parts in _proc_cmdlines(proc_root):
        if pid in excluded:
            continue
        joined = " ".join(parts)
        if "migrate_mtxdb.py" in joined:
            continue
        if any(entry in joined for entry in SYNAPSE_ENTRY_POINTS) or any(
            config in joined for config in wanted
        ):
            matches.append((pid, joined[:500]))
    return matches


def assert_synapse_stopped(
    configs: Sequence[Path],
    *,
    proc_root: Path = Path("/proc"),
) -> None:
    """Fail if any Synapse process is still running.

    A free mtxdb lock only proves the mtxdb writer stopped.  Workers and the
    SQL side can still be live, so scan process command lines as well.
    """
    matches = find_synapse_processes(configs, proc_root=proc_root)
    if matches:
        detail = "\n".join(f"  pid {pid}: {command}" for pid, command in matches)
        raise MigrationError(
            "Synapse processes are still running; stop every worker before "
            f"migrating:\n{detail}"
        )


def assert_no_sql_clients(resolved: Mapping[str, Any]) -> None:
    """Fail if the SQL probe found another connection to the same database."""
    others = resolved.get("other_sql_connections") or []
    if others:
        raise MigrationError(
            "other SQL clients are still connected to the migration database: "
            + json.dumps(others)
        )


def inspect_backups(
    store_backup: Path, sql_backup: Path, store: Path
) -> dict[str, Any]:
    """Inspect both halves of the backup while everything is stopped."""
    store_record = inspect_store_backup(store_backup, store)
    sql_record = inspect_sql_backup(sql_backup)
    return {"checked_at": _now(), "store": store_record, "sql": sql_record}


def assert_live_data_untouched(
    target: Mapping[str, Any],
    live: Mapping[str, Any] | None,
) -> None:
    """In rehearsal mode, refuse if a target config is the live one."""
    if live is None:
        return
    if target.get("store") == live.get("store"):
        raise MigrationError(
            "rehearsal config points at the live mtxdb store; use the copy"
        )
    target_sql = target.get("sql_identity")
    live_sql = live.get("sql_identity")
    if target_sql and live_sql and target_sql == live_sql:
        raise MigrationError(
            "rehearsal config points at the live SQL database; use the copy"
        )


# ---------------------------------------------------------------------------
# Export
# ---------------------------------------------------------------------------


def _validate_export(path: Path, store: Path) -> ExportInfo:
    if not path.is_file():
        raise MigrationError(f"export not found: {path}")
    with path.open("r", encoding="utf-8") as handle:
        first = handle.readline().strip()
        last = ""
        for line in handle:
            last = line.strip()
    if not first or not last:
        raise MigrationError(f"{path}: export is empty")
    try:
        header = json.loads(first)
        footer = json.loads(last)
    except json.JSONDecodeError as error:
        raise MigrationError(f"{path}: export framing is not JSON") from error
    if header.get("type") != "header" or header.get("format") != EXPORT_FORMAT:
        raise MigrationError(f"{path}: unknown export format")
    if footer.get("type") != "end" or not isinstance(footer.get("counts"), dict):
        raise MigrationError(f"{path}: export has no matching end record")
    source = header.get("source_path")
    if not isinstance(source, str):
        raise MigrationError(f"{path}: export header has no source_path")
    if Path(source).resolve() != store:
        raise MigrationError(f"{path}: export was read from {source}, not {store}")
    counts = footer["counts"]
    if not all(isinstance(value, int) for value in counts.values()):
        raise MigrationError(f"{path}: export counts are not integers")
    return ExportInfo(
        path=path,
        sha256=_sha256_file(path),
        size=path.stat().st_size,
        counts=counts,
    )


# pylint: disable=too-many-arguments
def _new_state(
    *,
    store: Path,
    old_config: Path,
    new_config: Path,
    working_dir: Path,
    old_python: str,
    backups: Mapping[str, Any],
    old_build: BuildInfo,
    edge_backend: str | None,
    sql_identity: Any,
    rehearsal: Mapping[str, Any] | None,
) -> dict[str, Any]:
    return {
        "format": STATE_FORMAT,
        "phase": "prepared",
        "created_at": _now(),
        "store_path": str(store),
        "old_config": str(old_config.resolve()),
        "new_config": str(new_config.resolve()),
        "working_dir": str(working_dir.resolve()),
        "old_python": old_python,
        "old_build": old_build.__dict__,
        "edge_backend": edge_backend,
        "sql_identity": sql_identity,
        "rehearsal": dict(rehearsal) if rehearsal else None,
        "backups": dict(backups),
        "export": None,
        "auth_baseline": None,
        "auth_diff": None,
        "steps": {},
    }


# Dependencies are injectable so the sequencing safety checks are testable
# without live Synapse or SQL services.
# pylint: disable=too-many-arguments,too-many-locals
# pylint: disable=too-many-branches,too-many-statements
def command_export(
    args: argparse.Namespace,
    *,
    resolve: Callable[..., dict[str, Any]] = resolve_store,
    detect: Callable[..., BuildInfo] = detect_build,
    stopped: Callable[[Path], None] = assert_server_stopped,
    processes: Callable[[Sequence[Path]], None] = assert_synapse_stopped,
    sql_clients: Callable[[Mapping[str, Any]], None] = assert_no_sql_clients,
    run: Callable[..., StepResult] = _run_process,
) -> int:
    """Export phase: verify the stopped old store and write the run state."""
    old_config = Path(args.old_config).resolve()
    new_config = Path(args.new_config).resolve()
    working_dir = Path(args.working_dir).resolve()
    run_dir = Path(args.run_dir).resolve()
    old_python = args.old_python

    old = resolve(old_python, old_config, working_dir=working_dir, run=run)
    new = resolve(old_python, new_config, working_dir=working_dir, run=run)
    if old["store"] != new["store"]:
        raise MigrationError(
            f"old and new configs resolve different stores: "
            f"{old['store']} != {new['store']}"
        )
    store = Path(old["store"])
    env = _step_env(store)
    if args.store:
        override = Path(args.store).expanduser().resolve()
        if override != store:
            raise MigrationError(
                f"--store {override} does not match the config's {store}"
            )

    live: dict[str, Any] | None = None
    if args.rehearsal:
        if not args.live_config:
            raise MigrationError("--rehearsal needs --live-config")
        live = resolve(
            old_python,
            Path(args.live_config).resolve(),
            working_dir=working_dir,
            run=run,
        )
        assert_live_data_untouched(old, live)
        assert_live_data_untouched(new, live)

    # Every check that proves nothing is still serving the store or the SQL
    # database runs before either backup is trusted or the dump starts.
    stopped(store)
    processes((old_config, new_config))
    sql_clients(old)
    sql_clients(new)
    backups = inspect_backups(Path(args.store_backup), Path(args.sql_backup), store)

    old_build = detect(old_python, working_dir=working_dir, env=env, run=run)
    if old_build.build != "old":
        raise MigrationError(
            f"{old_python} exposes the new FFI; run export with the deployed "
            "4db1a920f build"
        )

    state_path = run_dir / STATE_FILE
    if state_path.exists():
        state = _load_json(state_path)
        if state.get("store_path") != str(store):
            raise MigrationError(
                f"{state_path} belongs to {state.get('store_path')}, not {store}"
            )
        if state.get("export"):
            raise MigrationError(
                f"{state_path} already records an export; once apply has "
                "started the original export must be reused, not replaced"
            )
        if state.get("phase") in ("applying", "done"):
            raise MigrationError(
                f"{state_path} is already {state.get('phase')}; refusing to export"
            )
    else:
        if run_dir.exists() and any(run_dir.iterdir()):
            raise MigrationError(
                f"{run_dir} is not empty but has no {STATE_FILE}; refusing to "
                "reuse a directory this tool did not create"
            )
        # A dry run must leave the filesystem alone; apply creates the run
        # directory here, before any auth probe writes its output into it.
        if args.apply:
            run_dir.mkdir(parents=True, exist_ok=True)
        state = _new_state(
            store=store,
            old_config=old_config,
            new_config=new_config,
            working_dir=working_dir,
            old_python=old_python,
            backups=backups,
            old_build=old_build,
            edge_backend=old.get("edge_backend"),
            sql_identity=old.get("sql_identity"),
            rehearsal=_rehearsal_record(args, live),
        )
        if args.apply:
            _save_state(run_dir / STATE_FILE, state)

    baseline: dict[str, Any] | None = None
    if args.auth_check:
        if not args.old_mtxdb:
            raise MigrationError("--auth-check on export needs --old-mtxdb")
        # The probes write stdout/stderr files, so only apply captures them; a
        # dry run must not create files in the run directory it just rejected
        # as non-empty or left missing.
        if args.apply:
            baseline = _capture_auth_counts(
                old_python,
                old_config,
                store,
                (
                    # The probes run from the working directory.
                    str(Path(args.old_mtxdb).resolve())
                    if Path(args.old_mtxdb).exists()
                    else args.old_mtxdb
                ),
                env=env,
                run=run,
                run_dir=run_dir,
                prefix="auth-baseline",
                working_dir=working_dir,
            )

    state.update(
        {
            "old_config": str(old_config),
            "new_config": str(new_config),
            "working_dir": str(working_dir),
            "old_python": old_python,
            "old_build": old_build.__dict__,
            "edge_backend": old.get("edge_backend"),
            "sql_identity": old.get("sql_identity"),
            "rehearsal": _rehearsal_record(args, live),
            "backups": backups,
        }
    )
    if baseline is not None:
        state["auth_baseline"] = baseline

    dump_path = run_dir / EXPORT_FILE
    argv = (
        old_python,
        str(DUMP),
        "--config",
        str(old_config),
        "--output",
        str(dump_path),
    )
    if not args.apply:
        _print_plan(
            "export",
            [
                Step(
                    "dump-old",
                    argv,
                    "read the old salted store with the deployed build",
                    "dump",
                )
            ],
            extra=[
                f"store: {store}",
                f"store backup: {backups['store']['path']} "
                f"({backups['store']['kind']})",
                f"SQL backup: {backups['sql']['path']} ({backups['sql']['kind']})",
                f"old build: {old_build.synapse_version} ({old_build.synapse_file})",
                f"edge backend: {old.get('edge_backend')!r}",
                "rehearsal: " + ("yes" if live else "no"),
                "auth baseline: "
                + (
                    "captured"
                    if baseline
                    else ("would capture with --apply" if args.auth_check else "off")
                ),
                f"export: {dump_path}",
            ],
        )
        return 0

    if dump_path.exists():
        raise MigrationError(
            f"{dump_path} already exists but is not recorded in {state_path}; "
            "move it aside before exporting"
        )
    state["phase"] = "exporting"
    _save_state(state_path, state)

    result = run(
        argv,
        cwd=working_dir,
        env=env,
        stdout_path=run_dir / "dump-old.stdout",
        stderr_path=run_dir / "dump-old.stderr",
    )
    if result.returncode:
        raise MigrationError(
            f"dump-old failed with {result.returncode}; see "
            f"{run_dir / 'dump-old.stderr'}"
        )
    export = _validate_export(dump_path, store)
    state["export"] = {
        "path": str(export.path),
        "sha256": export.sha256,
        "size": export.size,
        "counts": dict(export.counts),
        "completed_at": _now(),
    }
    state["phase"] = "exported"
    _save_state(state_path, state)
    print(f"exported {export.counts} to {export.path} (sha256 {export.sha256})")
    return 0


def _rehearsal_record(
    args: argparse.Namespace, live: Mapping[str, Any] | None
) -> dict[str, Any] | None:
    if live is None:
        return None
    return {
        "live_config": str(Path(args.live_config).resolve()),
        "live_store": live.get("store"),
        "live_sql_identity": live.get("sql_identity"),
    }


# ---------------------------------------------------------------------------
# Apply
# ---------------------------------------------------------------------------


def _edge_source(edge_backend: str | None) -> str:
    """Map the recorded marker to the rebuild source before deltas drop it."""
    if edge_backend == "sql":
        return "sql-edges"
    return "event-json"


BOOTSTRAP_STEP = "bootstrap-checkpoint"


def _bootstrap_step(store: Path, mtxdb: str) -> Step:
    """The first writable open of a deployed store with the target mtxdb.

    A store written by the deployed build carries an `MTXI0001` index
    checkpoint beside a reclaimed shared WAL.  The target build cannot read
    that checkpoint, and a read-only open cannot rebuild it, so every
    read-only probe (the restore preflight or `room check --auth`) fails with
    "read-committed reload failed" until one writable open
    rewrites the checkpoint to `MTXI0002` and reclaims the WAL.  This must run
    before the first read-only probe, with `--mtxdb` set to the target build's
    CLI, and only after the store backup is verified.
    """
    binary = str(Path(mtxdb).resolve()) if Path(mtxdb).exists() else mtxdb
    return Step(
        BOOTSTRAP_STEP,
        (binary, "--dir", str(store), "sync", "-t", "all"),
        "rewrite the deployed MTXI0001 checkpoint with a writable open of the "
        "target mtxdb, before any read-only probe",
        "checkpoint-bootstrap",
    )


def _apply_steps(state: Mapping[str, Any], args: argparse.Namespace) -> list[Step]:
    new = str(state["new_python"])
    new_config = str(state["new_config"])
    source = _edge_source(state.get("edge_backend"))
    steps: list[Step] = [
        Step(
            "restore-new",
            (
                new,
                str(RESTORE),
                "--config",
                new_config,
                "--input",
                str(state["export"]["path"]),
            ),
            "write the unsalted records with the target build and read them back",
            "exit",
        ),
        Step(
            "schema-upgrade",
            (
                new,
                str(EDGES),
                "--config",
                new_config,
                "--source",
                source,
                "--rekey-complete",
                "--upgrade-schema",
                "--dry-run",
            ),
            "apply pending SQL schema deltas explicitly; this step writes schema",
            "schema",
        ),
        Step(
            "auth-edges",
            (
                new,
                "-m",
                "synapse._scripts.auth_edges_migrate",
                "--config",
                new_config,
            ),
            "import SQL auth edges and flip auth_chain_backend to mtxdb",
            "auth",
        ),
        Step(
            "status-dry",
            (
                new,
                "-m",
                "synapse._scripts.event_status_migrate",
                "--config",
                new_config,
                "--dry-run",
            ),
            "require zero locator-status differences after the restore",
            "status",
        ),
        Step(
            "edges-preflight",
            (
                new,
                str(EDGES),
                "--config",
                new_config,
                "--source",
                source,
                "--rekey-complete",
                "--dry-run",
            ),
            "count mismatched rooms before the destructive rebuild (read-only)",
            "edges-preflight",
        ),
        Step(
            "edges-write",
            (
                new,
                str(EDGES),
                "--config",
                new_config,
                "--source",
                source,
                "--rekey-complete",
            ),
            "rebuild CSR event adjacency through the runtime writer",
            "edges-write",
        ),
        Step(
            "edges-verify",
            (
                new,
                str(EDGES),
                "--config",
                new_config,
                "--source",
                source,
                "--rekey-complete",
                "--dry-run",
            ),
            "require no room still needing a rebuild",
            "edges-verify",
        ),
    ]
    if args.verify_ids:
        steps.append(
            Step(
                "verify-bodies",
                (
                    new,
                    "-I",
                    str(VERIFY),
                    str(state["store_path"]),
                    str(Path(args.verify_ids).resolve()),
                ),
                "open a throwaway copy writable and read event bodies back",
                "exit",
            )
        )
    if args.auth_check:
        steps.append(
            Step(
                "auth-check",
                (
                    "<auth-check>",
                    new,
                    new_config,
                    str(state["store_path"]),
                    (
                        str(Path(args.mtxdb).resolve())
                        if Path(args.mtxdb).exists()
                        else args.mtxdb
                    ),
                ),
                "compare mtxdb room auth counts with the export baseline",
                "auth-check",
            )
        )
    return steps


def _check_exit(step: Step, result: StepResult) -> dict[str, Any]:
    if result.returncode:
        raise MigrationError(
            f"{step.name} failed with {result.returncode}: {result.stderr[-2000:]}"
        )
    return {}


def _check_checkpoint_bootstrap(step: Step, result: StepResult) -> dict[str, Any]:
    """Require the target CLI to have rewritten every persisted checkpoint."""
    _check_exit(step, result)
    try:
        store = Path(step.argv[step.argv.index("--dir") + 1])
    except (ValueError, IndexError) as error:
        raise MigrationError(f"{step.name} has no --dir store argument") from error

    # A pool with no packfiles is skipped by `mtxdb sync -t all` and keeps its
    # old checkpoint; the target build still opens the store read-only. Only
    # pack-backed pools must have been rewritten.
    checkpoints = [
        pool / "index.checkpoint"
        for pool in _pool_dirs(store)
        if (pool / "index.checkpoint").is_file() and any(pool.glob("pack_*.pack"))
    ]
    if not checkpoints:
        raise MigrationError(
            f"{step.name} left no pack-backed index checkpoints in {store}"
        )
    wrong = []
    for path in checkpoints:
        magic = path.read_bytes()[:8]
        if magic != b"MTXI0002":
            wrong.append((path, magic))
    if wrong:
        path, magic = wrong[0]
        raise MigrationError(
            f"{step.name} did not rewrite {path} to MTXI0002 "
            f"(found {magic!r}); pass the target build's mtxdb CLI with --mtxdb"
        )
    return {"checkpoints": len(checkpoints), "magic": "MTXI0002"}


def _check_auth(step: Step, result: StepResult) -> dict[str, Any]:
    _check_exit(step, result)
    return _json_stdout(result)


def _check_status(step: Step, result: StepResult) -> dict[str, Any]:
    _check_exit(step, result)
    data = _json_stdout(result)
    mismatched = data.get("mismatched")
    written = data.get("written")
    if mismatched != 0:
        raise MigrationError(
            f"{step.name} reports {mismatched!r} locator-status differences"
        )
    if written != 0:
        raise MigrationError(f"{step.name} wrote {written!r} locators during a dry run")
    return data


def _check_edges_common(step: Step, result: StepResult) -> dict[str, Any]:
    _check_exit(step, result)
    data = _json_stdout(result)
    if data.get("rooms_not_rebuilt") != 0:
        raise MigrationError(
            f"{step.name} left {data.get('rooms_not_rebuilt')!r} rooms needing "
            "a rebuild"
        )
    if data.get("events_without_body") != 0:
        raise MigrationError(
            f"{step.name} found {data.get('events_without_body')!r} events "
            "without a readable body"
        )
    return data


def _check_edges_preflight(step: Step, result: StepResult) -> dict[str, Any]:
    return _check_edges_common(step, result)


def _check_edges_write(step: Step, result: StepResult) -> dict[str, Any]:
    data = _check_edges_common(step, result)
    if data.get("mismatches_after_write") != 0:
        raise MigrationError(
            f"{step.name} reports {data.get('mismatches_after_write')!r} "
            "CSR mismatches after writing"
        )
    return data


def _check_edges_verify(step: Step, result: StepResult) -> dict[str, Any]:
    data = _check_edges_common(step, result)
    if data.get("events_needing_rebuild") != 0:
        raise MigrationError(
            f"{step.name} still finds {data.get('events_needing_rebuild')!r} "
            "events needing a rebuild"
        )
    return data


CHECKS: dict[str, Callable[[Step, StepResult], dict[str, Any]]] = {
    "exit": _check_exit,
    "checkpoint-bootstrap": _check_checkpoint_bootstrap,
    "auth": _check_auth,
    "status": _check_status,
    "schema": _check_edges_preflight,
    "edges-preflight": _check_edges_preflight,
    "edges-write": _check_edges_write,
    "edges-verify": _check_edges_verify,
}


def _parse_auth_counts(text: str) -> dict[str, int]:
    """Read the `label: count` lines from `mtxdb room check --auth`."""
    counts: dict[str, int] = {}
    for line in text.splitlines():
        if ":" not in line:
            continue
        key, _, value = line.partition(":")
        value = value.strip()
        if value.isdigit():
            counts[key.strip()] = int(value)
    return counts


# pylint: disable=too-many-arguments
def _capture_auth_counts(
    python: str,
    config: Path,
    store: Path,
    mtxdb: str,
    *,
    env: Mapping[str, str] | None,
    run: Callable[..., StepResult],
    run_dir: Path,
    prefix: str,
    working_dir: Path,
) -> dict[str, Any]:
    """Run the per-room auth checker and keep its counts as a baseline."""
    rooms = _list_rooms(python, config, run=run, env=env, working_dir=working_dir)
    per_room: dict[str, dict[str, int]] = {}
    for index, room in enumerate(rooms):
        result = run(
            (mtxdb, "room", "check", "--auth", "--dir", str(store), room),
            cwd=working_dir,
            env=env,
            stdout_path=run_dir / f"{prefix}-{index}.stdout",
            stderr_path=run_dir / f"{prefix}-{index}.stderr",
        )
        if result.returncode:
            raise MigrationError(
                f"{prefix} failed for {room} with {result.returncode}: "
                f"{result.stderr[-1000:]}"
            )
        parsed = _parse_auth_counts(result.stdout)
        if not parsed:
            raise MigrationError(
                f"{prefix} returned no parseable auth counts for {room}"
            )
        per_room[room] = parsed
    return {"captured_at": _now(), "rooms": per_room}


def _compare_auth_counts(
    baseline: Mapping[str, Any],
    after: Mapping[str, Any],
) -> dict[str, Any]:
    before_rooms = baseline.get("rooms") or {}
    after_rooms = after.get("rooms") or {}
    differences: dict[str, Any] = {}
    for room in sorted(set(before_rooms) | set(after_rooms)):
        before = before_rooms.get(room)
        current = after_rooms.get(room)
        if before != current:
            differences[room] = {"before": before, "after": current}
    return {"captured_at": _now(), "differences": differences}


# Dependencies are injectable so interruptions and resume behavior can be
# tested without touching a real store or SQL database.
# pylint: disable=too-many-arguments,too-many-locals
# pylint: disable=too-many-branches,too-many-statements
def command_apply(
    args: argparse.Namespace,
    *,
    detect: Callable[..., BuildInfo] = detect_build,
    stopped: Callable[[Path], None] = assert_server_stopped,
    processes: Callable[[Sequence[Path]], None] = assert_synapse_stopped,
    sql_clients: Callable[[Mapping[str, Any]], None] = assert_no_sql_clients,
    run: Callable[..., StepResult] = _run_process,
    resolve: Callable[..., dict[str, Any]] = resolve_store,
) -> int:
    """Apply phase: bootstrap, restore, schema upgrade and edge rebuild."""
    run_dir = Path(args.run_dir).resolve()
    state_path = run_dir / STATE_FILE
    if not state_path.is_file():
        raise MigrationError(f"no export state at {state_path}; run export first")
    state = _load_json(state_path)
    if state.get("format") != STATE_FORMAT:
        raise MigrationError(f"{state_path}: unsupported state format")
    if state.get("phase") not in ("exported", "applying", "done"):
        raise MigrationError(
            f"{state_path}: phase is {state.get('phase')!r}; finish export first"
        )
    export_record = state.get("export")
    if not isinstance(export_record, dict):
        raise MigrationError(f"{state_path}: no verified export recorded")
    export_path = Path(export_record["path"])
    actual = _sha256_file(export_path) if export_path.is_file() else None
    if actual != export_record.get("sha256"):
        raise MigrationError(
            f"{export_path}: export checksum changed; refusing to apply a "
            "different export"
        )
    store = Path(state["store_path"])
    if not store.is_dir():
        raise MigrationError(f"store is missing: {store}")
    env = _step_env(store)

    stopped(store)
    processes((Path(state["old_config"]), Path(state["new_config"])))
    if args.new_python:
        state["new_python"] = args.new_python
    new_python = str(state.get("new_python") or sys.executable)
    working_dir = Path(state["working_dir"])
    new = resolve(
        new_python,
        Path(state["new_config"]),
        working_dir=working_dir,
        env=env,
        run=run,
    )
    if new["store"] != str(store):
        raise MigrationError(
            f"the new config now resolves {new['store']}, not the exported {store}"
        )
    if state.get("sql_identity") and new.get("sql_identity") != state.get(
        "sql_identity"
    ):
        raise MigrationError(
            "the new config now resolves a different SQL database than export"
        )
    sql_clients(new)
    rehearsal = state.get("rehearsal")
    if rehearsal:
        live = resolve(
            new_python,
            Path(rehearsal["live_config"]),
            working_dir=working_dir,
            run=run,
        )
        assert_live_data_untouched(new, live)
    backups = inspect_backups(Path(args.store_backup), Path(args.sql_backup), store)
    recorded_backups = state.get("backups")
    if not isinstance(recorded_backups, dict):
        recorded_backups = {}
    for name in ("store", "sql"):
        recorded = recorded_backups.get(name)
        if not isinstance(recorded, dict):
            recorded = {}
        current = backups[name]
        fields = ("path", "kind", "entries", "bytes", "manifest_sha256")
        if any(recorded.get(field) != current.get(field) for field in fields):
            raise MigrationError(
                f"{name} backup differs from the export evidence in {state_path}; "
                "refusing migration writes"
            )

    bootstrap = _bootstrap_step(store, args.mtxdb)
    bootstrap_record = state.get("steps", {}).get(BOOTSTRAP_STEP)
    bootstrapped = isinstance(bootstrap_record, dict) and bool(
        bootstrap_record.get("done")
    )
    if args.apply and not bootstrapped:
        # Writable open first: the restore preflight opens read-only and cannot
        # rewrite the deployed checkpoint or recover its reclaimed WAL prefix.
        state["phase"] = "applying"
        state["backups"] = backups
        state["mtxdb"] = args.mtxdb
        _save_state(state_path, state)
        result = run(
            bootstrap.argv,
            cwd=working_dir,
            env=env,
            stdout_path=run_dir / f"{bootstrap.name}.stdout",
            stderr_path=run_dir / f"{bootstrap.name}.stderr",
        )
        detail = CHECKS[bootstrap.check](bootstrap, result)
        state.setdefault("steps", {})[BOOTSTRAP_STEP] = {
            "done": True,
            "finished_at": _now(),
            "detail": detail,
        }
        _save_state(state_path, state)
        print(f"done {BOOTSTRAP_STEP}")
        bootstrapped = True

    build = detect(new_python, working_dir=working_dir, env=env, run=run)
    if build.build != "new":
        raise MigrationError(
            f"{new_python} still exposes the old FFI; install the target "
            "build before apply"
        )
    state["new_build"] = build.__dict__
    state["backups"] = backups
    state["mtxdb"] = args.mtxdb

    steps = _apply_steps(state, args)
    if not args.apply:
        done = state.get("steps", {})
        # The bootstrap remains first in the plan; build detection inspects
        # the FFI signature without opening the store.
        if not bootstrapped:
            steps = [bootstrap, *steps]
        _print_plan(
            "apply",
            steps,
            extra=[
                f"store: {store}",
                f"export: {export_path} (sha256 {export_record['sha256']})",
                f"store backup: {backups['store']['path']}",
                f"SQL backup: {backups['sql']['path']}",
                f"edge source: {_edge_source(state.get('edge_backend'))}",
                f"already done: {', '.join(sorted(done)) or 'none'}",
            ],
        )
        return 0

    state["phase"] = "applying"
    _save_state(state_path, state)
    for step in steps:
        record = state.setdefault("steps", {}).get(step.name)
        if isinstance(record, dict) and record.get("done"):
            print(f"skip {step.name} (recorded done)")
            continue
        if step.check == "auth-check":
            if not state.get("auth_baseline"):
                raise MigrationError(
                    "apply --auth-check needs the export baseline; re-export "
                    "with --auth-check and --old-mtxdb"
                )
            after = _capture_auth_counts(
                new_python,
                Path(state["new_config"]),
                store,
                (
                    str(Path(args.mtxdb).resolve())
                    if Path(args.mtxdb).exists()
                    else args.mtxdb
                ),
                env=env,
                run=run,
                run_dir=run_dir,
                prefix="auth-after",
                working_dir=working_dir,
            )
            diff = _compare_auth_counts(state["auth_baseline"], after)
            state["auth_diff"] = diff
            _save_state(state_path, state)
            if diff["differences"] and not args.accept_auth_diff:
                raise MigrationError(
                    "auth counts changed; review "
                    f"{run_dir / 'state.json'} and rerun with "
                    "--accept-auth-diff once the differences are explained"
                )
            detail = {"differences": len(diff["differences"])}
        else:
            result = run(
                step.argv,
                cwd=working_dir,
                env=env,
                stdout_path=run_dir / f"{step.name}.stdout",
                stderr_path=run_dir / f"{step.name}.stderr",
            )
            detail = CHECKS[step.check](step, result)
        state["steps"][step.name] = {
            "done": True,
            "finished_at": _now(),
            "detail": detail,
        }
        _save_state(state_path, state)
        print(f"done {step.name}")

    state["phase"] = "done"
    state["completed_at"] = _now()
    _save_state(state_path, state)
    print(f"migration complete; evidence in {run_dir}")
    for gate in _manual_gates(state):
        print(f"manual gate: {gate}")
    return 0


_LIST_ROOMS_PROBE = r"""
import json
import sys

sys.path.insert(0, {scripts!r})
from _common import sql_connection

name, connection = sql_connection({config!r})
try:
    cursor = connection.cursor()
    cursor.execute("SELECT DISTINCT room_id FROM events ORDER BY room_id")
    print(json.dumps([str(row[0]) for row in cursor.fetchall()]))
finally:
    connection.close()
"""


def _list_rooms(
    python: str,
    config: Path,
    *,
    run: Callable[..., StepResult],
    env: Mapping[str, str] | None = None,
    working_dir: Path | None = None,
) -> list[str]:
    if working_dir is None:
        working_dir = Path.cwd()
    with tempfile.TemporaryDirectory(prefix="migrate-mtxdb-rooms-") as raw:
        root = Path(raw)
        result = run(
            (
                python,
                "-c",
                _LIST_ROOMS_PROBE.format(
                    scripts=str(MTXDB_SCRIPTS), config=str(config)
                ),
            ),
            cwd=working_dir,
            env=env,
            stdout_path=root / "stdout",
            stderr_path=root / "stderr",
        )
    if result.returncode:
        raise MigrationError(f"could not list rooms: {result.stderr.strip()}")
    data = json.loads(result.stdout)
    if not isinstance(data, list) or not all(isinstance(room, str) for room in data):
        raise MigrationError("room listing returned an unexpected shape")
    return data


# ---------------------------------------------------------------------------
# Plan / status output
# ---------------------------------------------------------------------------


def _print_plan(command: str, steps: Sequence[Step], *, extra: Sequence[str]) -> None:
    print(f"{command} plan (nothing written; pass --apply to run)")
    for line in extra:
        print(f"  {line}")
    for index, step in enumerate(steps, 1):
        print(f"{index}. {step.name}: {step.why}")
        if step.argv[0] not in ("<auth-check>",):
            print(f"   $ {_command(step.argv)}")
    print("\nManual gates:")
    for gate in MANUAL_GATES:
        print(f"  {gate}")


def command_status(args: argparse.Namespace) -> int:
    """Print the recorded step state of a run directory."""
    run_dir = Path(args.run_dir).resolve()
    state_path = run_dir / STATE_FILE
    if not state_path.is_file():
        raise MigrationError(f"no state at {state_path}")
    state = _load_json(state_path)
    print(f"phase: {state.get('phase')}")
    print(f"store: {state.get('store_path')}")
    print(f"old config: {state.get('old_config')}")
    print(f"new config: {state.get('new_config')}")
    export = state.get("export") or {}
    if export:
        print(f"export: {export.get('path')} sha256={export.get('sha256')}")
        print(f"counts: {export.get('counts')}")
    done = state.get("steps") or {}
    print("steps:")
    for name, record in sorted(done.items()):
        print(f"  {name}: {record.get('finished_at', 'done')}")
    if state.get("phase") != "done":
        print(
            "next: run apply with the same --run-dir, --store-backup and --sql-backup"
        )
    return 0


# ---------------------------------------------------------------------------
# Self-test
# ---------------------------------------------------------------------------


def _write_test_dump(path: Path, store: Path) -> None:
    counts = {
        "event": 1,
        "event_to_state_group": 0,
        "state_group_refcount": 0,
        "room_index": 0,
        "root": 0,
    }
    lines = [
        json.dumps(
            {
                "type": "header",
                "format": EXPORT_FORMAT,
                "source_path": str(store),
            }
        ),
        json.dumps({"type": "event", "event_id": "$a", "room_id": "!r:x", "value": ""}),
        json.dumps({"type": "end", "counts": counts}),
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


# Keep the executable migration scenario together so its order and resume
# assertions can be reviewed in one place.
# pylint: disable=too-many-locals,too-many-branches,too-many-statements
def _self_test() -> int:
    with tempfile.TemporaryDirectory(prefix="migrate-mtxdb-selftest-") as raw:
        assert os.getppid() in _ancestor_pids(), "parent PID should be discovered"
        root = Path(raw)
        store = root / "store"
        pool = store / "mtpl-state"
        pool.mkdir(parents=True)
        (store / "db.meta").write_bytes(b"meta")
        (pool / "wal.bin").write_bytes(b"x")
        (pool / "pack_0000000000000001.pack").write_bytes(b"pack")
        store_backup = root / "store-backup"
        (store_backup / "mtpl-state").mkdir(parents=True)
        (store_backup / "db.meta").write_bytes(b"meta")
        sql_backup = root / "synapse.sql"
        sql_backup.write_bytes(b"sql dump")

        # Backups: both halves are required and a store-shaped copy is checked.
        assert inspect_store_backup(store_backup, store)["kind"] == "dir"
        assert inspect_sql_backup(sql_backup)["kind"] == "file"
        for bad in (root / "missing", root / "empty", store / "inside"):
            if bad.name == "empty":
                bad.mkdir()
            elif bad.name == "inside":
                bad.mkdir()
            try:
                inspect_store_backup(bad, store)
            except MigrationError:
                pass
            else:
                raise AssertionError(f"store backup {bad} should be rejected")
        (root / "empty").mkdir(exist_ok=True)
        try:
            inspect_sql_backup(root / "empty")
        except MigrationError:
            pass
        else:
            raise AssertionError("an empty SQL backup must be rejected")

        # A stale mtxdb marker is not a running server; a held flock is.
        lock = store / ".mtxdb.wal.lock"
        lock.write_text("stale\n")
        assert_server_stopped(store)
        fd = os.open(lock, os.O_RDWR)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                assert_server_stopped(store)
            except MigrationError:
                pass
            else:
                raise AssertionError("a held lock must refuse to continue")
        finally:
            os.close(fd)

        # The process scan catches Synapse and config-named processes but
        # ignores this tool.
        proc = root / "proc"
        for pid, cmdline in (
            (4242, "python -m synapse.app.homeserver --config /srv/homeserver.yaml"),
            (4243, "python scripts-dev/gg/migrate_mtxdb.py apply"),
            (4244, "python something.py --config /srv/homeserver.yaml"),
            (4245, "python -m synapse.app.generic_worker"),
        ):
            entry = proc / str(pid)
            entry.mkdir(parents=True)
            (entry / "cmdline").write_bytes(
                b"\0".join(part.encode() for part in cmdline.split())
            )
        matches = dict(
            find_synapse_processes([Path("/srv/homeserver.yaml")], proc_root=proc)
        )
        assert set(matches) == {4242, 4244, 4245}, matches

        # Rehearsal must refuse the live store and the live SQL identity.
        live = {"store": str(store), "sql_identity": {"dbname": "live"}}
        try:
            assert_live_data_untouched({"store": str(store)}, live)
        except MigrationError:
            pass
        else:
            raise AssertionError("a live store must be refused in rehearsal")
        try:
            assert_live_data_untouched(
                {"store": "/copy", "sql_identity": {"dbname": "live"}}, live
            )
        except MigrationError:
            pass
        else:
            raise AssertionError("a live SQL identity must be refused")

        # Count parsing and the auth diff keep per-room detail.
        counts = _parse_auth_counts("edge mismatches: 2\nshort ids: 7\n")
        assert counts == {"edge mismatches": 2, "short ids": 7}, counts
        diff = _compare_auth_counts(
            {"rooms": {"!r:x": {"edge mismatches": 0}}},
            {"rooms": {"!r:x": {"edge mismatches": 2}}},
        )
        assert "!r:x" in diff["differences"], diff

        # Checkers reject a zero exit with dirty counts.
        def result(payload: Mapping[str, Any], code: int = 0) -> StepResult:
            return StepResult(code, json.dumps(payload), "", ("fake",))

        step = Step("status-dry", ("fake",), "", "status")
        try:
            _check_status(step, result({"mismatched": 1, "written": 0}))
        except MigrationError:
            pass
        else:
            raise AssertionError("status differences must fail")
        _check_status(step, result({"mismatched": 0, "written": 0}))

        step = Step("edges-preflight", ("fake",), "", "edges-preflight")
        _check_edges_preflight(
            step,
            result(
                {
                    "rooms_not_rebuilt": 0,
                    "events_without_body": 0,
                    "events_needing_rebuild": 7,
                }
            ),
        )
        try:
            _check_edges_verify(
                step,
                result(
                    {
                        "rooms_not_rebuilt": 0,
                        "events_without_body": 0,
                        "events_needing_rebuild": 1,
                    }
                ),
            )
        except MigrationError:
            pass
        else:
            raise AssertionError("a room still needing a rebuild must fail")
        try:
            _check_edges_preflight(
                step,
                result(
                    {
                        "rooms_not_rebuilt": 1,
                        "events_without_body": 0,
                        "events_needing_rebuild": 0,
                    }
                ),
            )
        except MigrationError:
            pass
        else:
            raise AssertionError("a room that could not be rebuilt must fail")

        # Export/apply ledger.
        config = root / "homeserver.yaml"
        config.write_text(
            f"embedded_db:\n  engine: mtxdb\n  path: {store}\n", encoding="utf-8"
        )
        run_dir = root / "migration"
        export_args = argparse.Namespace(
            old_config=str(config),
            new_config=str(config),
            run_dir=str(run_dir),
            store_backup=str(store_backup),
            sql_backup=str(sql_backup),
            old_python="python3",
            store=None,
            working_dir=str(root),
            rehearsal=False,
            live_config=None,
            auth_check=True,
            old_mtxdb="mtxdb",
            apply=True,
        )

        def fake_resolve(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            return {
                "store": str(store),
                "sql_identity": {"engine": "sqlite3", "database": "test"},
                "other_sql_connections": [],
                "edge_backend": "sql",
            }

        auth_calls = [0]

        def fake_run(argv: Sequence[str], **_kwargs: Any) -> StepResult:
            joined = " ".join(argv)
            if "dump_desalt" in joined:
                output = Path(argv[argv.index("--output") + 1])
                _write_test_dump(output, store)
                return StepResult(0, "", "", tuple(argv))
            if "-c" in argv:
                return StepResult(0, json.dumps(["!r:x"]), "", tuple(argv))
            if argv[0] == "mtxdb":
                auth_calls[0] += 1
                return StepResult(
                    0,
                    "edge mismatches: 0\nshort ids: 7\n",
                    "",
                    tuple(argv),
                )
            return StepResult(0, "", "", tuple(argv))

        def fake_detect(*_args: Any, **_kwargs: Any) -> BuildInfo:
            return BuildInfo("old", "test", "/test/old")

        # A realistic runner opens the output paths it is given. The auth
        # probes must only run after the run directory exists, and never
        # during a dry run.
        def writing_run(
            argv: Sequence[str],
            *,
            stdout_path: Path,
            stderr_path: Path,
            **kwargs: Any,
        ) -> StepResult:
            payload = fake_run(argv, **kwargs)
            stdout_path.write_text(payload.stdout, encoding="utf-8")
            stderr_path.write_text(payload.stderr, encoding="utf-8")
            return payload

        missing_dir = root / "missing-run"
        dry_args = argparse.Namespace(
            **{**vars(export_args), "run_dir": str(missing_dir), "apply": False}
        )
        command_export(
            dry_args,
            resolve=fake_resolve,
            detect=fake_detect,
            stopped=lambda _store: None,
            processes=lambda _configs: None,
            sql_clients=lambda _resolved: None,
            run=writing_run,
        )
        assert not missing_dir.exists(), "a dry run must not create the run dir"

        empty_dir = root / "empty-run"
        empty_dir.mkdir()
        empty_args = argparse.Namespace(
            **{**vars(export_args), "run_dir": str(empty_dir)}
        )
        command_export(
            empty_args,
            resolve=fake_resolve,
            detect=fake_detect,
            stopped=lambda _store: None,
            processes=lambda _configs: None,
            sql_clients=lambda _resolved: None,
            run=writing_run,
        )
        empty_state = _load_json(empty_dir / STATE_FILE)
        assert empty_state["phase"] == "exported", empty_state
        assert empty_state["auth_baseline"]["rooms"]["!r:x"]["short ids"] == 7

        # A failed auth probe must leave a run directory that can be resumed.
        def failing_probe(argv: Sequence[str], **kwargs: Any) -> StepResult:
            if argv[0] == "mtxdb":
                writing_run(argv, **kwargs)
                return StepResult(1, "", "probe failed", tuple(argv))
            return writing_run(argv, **kwargs)

        try:
            command_export(
                export_args,
                resolve=fake_resolve,
                detect=fake_detect,
                stopped=lambda _store: None,
                processes=lambda _configs: None,
                sql_clients=lambda _resolved: None,
                run=failing_probe,
            )
        except MigrationError as error:
            assert "auth-baseline failed" in str(error), error
        else:
            raise AssertionError("a failed auth probe must stop the export")

        command_export(
            export_args,
            resolve=fake_resolve,
            detect=fake_detect,
            stopped=lambda _store: None,
            processes=lambda _configs: None,
            sql_clients=lambda _resolved: None,
            run=fake_run,
        )
        state = _load_json(run_dir / STATE_FILE)
        assert state["phase"] == "exported", state
        assert state["auth_baseline"]["rooms"]["!r:x"]["short ids"] == 7
        assert state["backups"]["store"]["path"] == str(store_backup.resolve())

        try:
            command_export(
                export_args,
                resolve=fake_resolve,
                detect=fake_detect,
                stopped=lambda _store: None,
                processes=lambda _configs: None,
                sql_clients=lambda _resolved: None,
                run=fake_run,
            )
        except MigrationError as error:
            assert "already records an export" in str(error), error
        else:
            raise AssertionError("re-exporting must be refused")

        apply_args = argparse.Namespace(
            run_dir=str(run_dir),
            store_backup=str(store_backup),
            sql_backup=str(sql_backup),
            new_python="python3",
            verify_ids=None,
            mtxdb="mtxdb",
            auth_check=True,
            accept_auth_diff=False,
            apply=True,
        )

        def new_detect(*_args: Any, **_kwargs: Any) -> BuildInfo:
            recorded = _load_json(run_dir / STATE_FILE)
            assert recorded.get("steps", {}).get(BOOTSTRAP_STEP, {}).get("done")
            return BuildInfo("new", "test", "/test/new")

        # The planned order upgrades the index before restore's read-only
        # preflight, then applies the schema before auth-edge ownership.
        planned_state = dict(state)
        planned_state["new_python"] = "python3"
        planned = _apply_steps(planned_state, apply_args)
        names = [step.name for step in planned]
        assert names[0] == "restore-new", names
        assert "schema-upgrade" in names, names
        assert not any("quarantine" in name for name in names), names
        assert names.index("schema-upgrade") < names.index("auth-edges")

        calls: list[str] = []
        fail_on = "edges-write"

        def step_run(argv: Sequence[str], **_kwargs: Any) -> StepResult:
            joined = " ".join(argv)
            if "-c" in argv:
                return StepResult(0, json.dumps(["!r:x"]), "", tuple(argv))
            if "sync" in argv and "-t" in argv:
                calls.append(BOOTSTRAP_STEP)
                (store / "mtpl-state" / "index.checkpoint").write_bytes(
                    b"MTXI0002" + bytes(96)
                )
                return StepResult(0, "", "", tuple(argv))
            if argv[0] == "mtxdb":
                return StepResult(
                    0, "edge mismatches: 0\nshort ids: 7\n", "", tuple(argv)
                )
            if "dump_desalt" in joined:
                name = "dump-old"
            elif "restore_desalt" in joined:
                name = "restore-new"
            elif "auth_edges_migrate" in joined:
                name = "auth-edges"
            elif "event_status_migrate" in joined:
                name = "status-dry"
            elif "mtxdb_edges_rebuild" in joined:
                if "--upgrade-schema" in argv:
                    name = "schema-upgrade"
                elif "--dry-run" in argv:
                    name = (
                        "edges-verify" if "edges-write" in calls else "edges-preflight"
                    )
                else:
                    name = "edges-write"
            else:
                name = argv[0]
            calls.append(name)
            if name == fail_on:
                return StepResult(1, "", "injected failure", tuple(argv))
            payloads = {
                "auth-edges": {"rooms": 1, "state_events": 1, "auth_edges": 1},
                "status-dry": {"mismatched": 0, "written": 0},
                "schema-upgrade": {
                    "rooms_not_rebuilt": 0,
                    "events_without_body": 0,
                    "events_needing_rebuild": 1,
                },
                "edges-preflight": {
                    "rooms_not_rebuilt": 0,
                    "events_without_body": 0,
                    "events_needing_rebuild": 1,
                },
                "edges-write": {
                    "rooms_not_rebuilt": 0,
                    "events_without_body": 0,
                    "mismatches_after_write": 0,
                },
                "edges-verify": {
                    "rooms_not_rebuilt": 0,
                    "events_without_body": 0,
                    "events_needing_rebuild": 0,
                },
            }
            return StepResult(0, json.dumps(payloads.get(name, {})), "", tuple(argv))

        try:
            command_apply(
                apply_args,
                detect=new_detect,
                resolve=fake_resolve,
                run=step_run,
                stopped=lambda _store: None,
                processes=lambda _configs: None,
                sql_clients=lambda _resolved: None,
            )
        except MigrationError as error:
            assert "edges-write" in str(error), error
        else:
            raise AssertionError("the injected failure must stop apply")
        interrupted = _load_json(run_dir / STATE_FILE)
        assert interrupted["phase"] == "applying"
        assert interrupted["steps"]["edges-preflight"]["done"]
        # The writable bootstrap runs first, before build detection or any
        # other read-only probe, and is recorded so a resume skips it.
        assert calls[0] == BOOTSTRAP_STEP, calls
        assert calls.count(BOOTSTRAP_STEP) == 1, calls
        assert interrupted["steps"][BOOTSTRAP_STEP]["done"]
        assert "sync" in _bootstrap_step(Path("/s"), "mtxdb").argv
        bootstrap_step = _bootstrap_step(store, "mtxdb")
        checkpoint = store / "mtpl-state" / "index.checkpoint"
        good_checkpoint = checkpoint.read_bytes()
        assert good_checkpoint[:8] == b"MTXI0002"
        _check_checkpoint_bootstrap(
            bootstrap_step, StepResult(0, "", "", bootstrap_step.argv)
        )
        # A pool without packfiles keeps its old checkpoint and is ignored.
        no_pack = store / "mtpl-srvinfo"
        no_pack.mkdir()
        (no_pack / "index.checkpoint").write_bytes(b"MTXI0001" + bytes(96))
        _check_checkpoint_bootstrap(
            bootstrap_step, StepResult(0, "", "", bootstrap_step.argv)
        )
        checkpoint.write_bytes(b"MTXI0001" + good_checkpoint[8:])
        try:
            _check_checkpoint_bootstrap(
                bootstrap_step, StepResult(0, "", "", bootstrap_step.argv)
            )
        except MigrationError:
            pass
        else:
            raise AssertionError("an unwritten MTXI0001 checkpoint must fail")
        finally:
            checkpoint.write_bytes(good_checkpoint)
        assert "edges-write" not in interrupted["steps"]

        # Resume skips completed steps and never re-exports.
        fail_on = ""
        calls.clear()
        command_apply(
            apply_args,
            detect=new_detect,
            resolve=fake_resolve,
            run=step_run,
            stopped=lambda _store: None,
            processes=lambda _configs: None,
            sql_clients=lambda _resolved: None,
        )
        resumed = _load_json(run_dir / STATE_FILE)
        assert resumed["phase"] == "done"
        assert "dump-old" not in calls, calls
        assert "restore-new" not in calls, calls
        assert calls == ["edges-write", "edges-verify"], calls

        # A changed export is refused.
        with (run_dir / EXPORT_FILE).open("a", encoding="utf-8") as handle:
            handle.write("\n")
        try:
            command_apply(
                apply_args,
                detect=new_detect,
                resolve=fake_resolve,
                run=step_run,
                stopped=lambda _store: None,
                processes=lambda _configs: None,
                sql_clients=lambda _resolved: None,
            )
        except MigrationError as error:
            assert "checksum" in str(error), error
        else:
            raise AssertionError("a changed export must be refused")

        # The old build is refused for apply.
        state = _load_json(run_dir / STATE_FILE)
        state["export"]["sha256"] = _sha256_file(run_dir / EXPORT_FILE)
        _save_state(run_dir / STATE_FILE, state)
        try:
            command_apply(
                apply_args,
                detect=lambda *_a, **_k: BuildInfo("old", "test", "/test/old"),
                resolve=fake_resolve,
                run=step_run,
                stopped=lambda _store: None,
                processes=lambda _configs: None,
                sql_clients=lambda _resolved: None,
            )
        except MigrationError as error:
            assert "old FFI" in str(error), error
        else:
            raise AssertionError("apply must refuse the old build")

        # A changed SQL identity is refused.
        try:
            command_apply(
                apply_args,
                detect=new_detect,
                resolve=lambda *_a, **_k: {
                    "store": str(store),
                    "sql_identity": {"engine": "sqlite3", "database": "other"},
                },
                run=step_run,
                stopped=lambda _store: None,
                processes=lambda _configs: None,
                sql_clients=lambda _resolved: None,
            )
        except MigrationError as error:
            assert "SQL database" in str(error), error
        else:
            raise AssertionError("a changed SQL identity must be refused")

        # A store that moves after export is refused.
        try:
            command_apply(
                apply_args,
                detect=new_detect,
                resolve=lambda *_a, **_k: {
                    "store": str(root / "moved-store"),
                    "sql_identity": {"engine": "sqlite3", "database": "test"},
                },
                run=step_run,
                stopped=lambda _store: None,
                processes=lambda _configs: None,
                sql_clients=lambda _resolved: None,
            )
        except MigrationError as error:
            assert "not the exported" in str(error), error
        else:
            raise AssertionError("a moved store must be refused")

        # A step that succeeds but whose ledger write fails reruns on resume.
        saved = _load_json(run_dir / STATE_FILE)
        saved["phase"] = "applying"
        saved["steps"].pop("edges-write", None)
        saved["steps"].pop("edges-verify", None)
        _save_state(run_dir / STATE_FILE, saved)
        calls.clear()
        original_save = _save_state

        def failing_save(path: Path, state: dict[str, Any]) -> None:
            record = state.get("steps", {}).get("edges-write")
            if isinstance(record, dict) and record.get("done"):
                raise OSError("injected ledger failure")
            original_save(path, state)

        globals()["_save_state"] = failing_save
        try:
            command_apply(
                apply_args,
                detect=new_detect,
                resolve=fake_resolve,
                run=step_run,
                stopped=lambda _store: None,
                processes=lambda _configs: None,
                sql_clients=lambda _resolved: None,
            )
        except OSError as error:
            assert "injected ledger failure" in str(error), error
        else:
            raise AssertionError("a failed ledger write must surface")
        finally:
            globals()["_save_state"] = original_save

        on_disk = _load_json(run_dir / STATE_FILE)
        assert "edges-write" not in on_disk["steps"], on_disk["steps"]

        # The step reruns because it was never recorded as done.
        calls.clear()
        command_apply(
            apply_args,
            detect=new_detect,
            resolve=fake_resolve,
            run=step_run,
            stopped=lambda _store: None,
            processes=lambda _configs: None,
            sql_clients=lambda _resolved: None,
        )
        assert "edges-write" in calls, calls
        finished = _load_json(run_dir / STATE_FILE)
        assert finished["phase"] == "done"
        assert finished["steps"]["edges-write"]["done"]

    print("self-test: ok")
    return 0


def _common_export_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--old-config", required=True)
    parser.add_argument("--new-config", required=True)
    parser.add_argument("--run-dir", required=True)
    parser.add_argument("--store-backup", required=True)
    parser.add_argument("--sql-backup", required=True)
    parser.add_argument("--old-python", default=sys.executable)
    parser.add_argument(
        "--store",
        default=None,
        help="override the resolved store (it must match the configs)",
    )
    parser.add_argument(
        "--working-dir",
        default=".",
        help="directory the server runs from; relative paths resolve against it",
    )
    parser.add_argument(
        "--rehearsal",
        action="store_true",
        help="require --live-config and refuse a config pointing at live data",
    )
    parser.add_argument("--live-config", default=None)
    parser.add_argument(
        "--auth-check",
        action="store_true",
        help="record a per-room auth baseline with --old-mtxdb",
    )
    parser.add_argument("--old-mtxdb", default=None)
    parser.add_argument("--apply", action="store_true")


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser."""
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n", maxsplit=1)[0])
    sub = ap.add_subparsers(dest="command", required=True)

    export = sub.add_parser("export", help="phase 1, with the deployed old build")
    _common_export_args(export)
    export.set_defaults(func=command_export)

    apply = sub.add_parser("apply", help="phase 2, with the target new build")
    apply.add_argument("--run-dir", required=True)
    apply.add_argument("--store-backup", required=True)
    apply.add_argument("--sql-backup", required=True)
    apply.add_argument("--new-python", default=sys.executable)
    apply.add_argument("--verify-ids", default=None)
    apply.add_argument("--mtxdb", default="mtxdb")
    apply.add_argument("--auth-check", action="store_true")
    apply.add_argument("--accept-auth-diff", action="store_true")
    apply.add_argument("--apply", action="store_true")
    apply.set_defaults(func=command_apply)

    status = sub.add_parser("status", help="show recorded progress")
    status.add_argument("--run-dir", required=True)
    status.set_defaults(func=command_status)

    self_test = sub.add_parser("self-test", help="run the built-in tests")
    self_test.set_defaults(func=lambda _args: _self_test())
    return ap


def main(argv: list[str] | None = None) -> int:
    """Entry point."""
    args = build_parser().parse_args(argv)
    try:
        return int(args.func(args))
    except MigrationError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
