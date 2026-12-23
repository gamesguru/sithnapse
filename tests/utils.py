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

import atexit
import logging
import os
import signal
import sys
import tempfile
import time
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from types import FrameType, TracebackType
from typing import (
    Generator,
    Literal,
    TypeVar,
    overload,
)

from synapse.api.constants import EventTypes
from synapse.api.room_versions import RoomVersions
from synapse.config.homeserver import HomeServerConfig
from synapse.config.server import DEFAULT_ROOM_VERSION
from synapse.server import HomeServer
from synapse.storage.database import LoggingDatabaseConnection
from synapse.storage.databases.main import embedded_common
from synapse.storage.engines import create_engine
from synapse.storage.prepare_database import prepare_database

try:
    import authlib  # noqa: F401

    HAS_AUTHLIB = True
except ImportError:
    HAS_AUTHLIB = False

logger = logging.getLogger(__name__)

# set this to True to run the tests against postgres instead of sqlite.
#
# When running under postgres, we first create a base database with the name
# POSTGRES_BASE_DB and update it to the current schema. Then, for each test case, we
# create another unique database, using the base database as a template.
USE_POSTGRES_FOR_TESTS = os.environ.get("SYNAPSE_POSTGRES", False)
LEAVE_DB = os.environ.get("SYNAPSE_LEAVE_DB", False)

# If scripts-dev/start_test_postgres.sh's RAM-disk cluster is up, connect to
# that instead of requiring `eval "$(scripts-dev/start_test_postgres.sh)"`
# every time -- but only as a fallback: any of SYNAPSE_POSTGRES_HOST/_USER/
# _PORT set explicitly always wins over this, same as every other var here.
# Announced below (not silent) specifically because a test run silently
# talking to a different Postgres than the one you think you configured is
# exactly the kind of thing that's maddening to debug.
FAST_PG_SOCKET_DIR = "/tmp/synapse-pgtest"
FAST_PG_PORT = 5433
HAS_FAST_PG = os.path.exists(f"{FAST_PG_SOCKET_DIR}/.s.PGSQL.{FAST_PG_PORT}")
USE_FAST_PG = HAS_FAST_PG and "SYNAPSE_POSTGRES_HOST" not in os.environ

POSTGRES_USER = os.environ.get(
    "SYNAPSE_POSTGRES_USER", "postgres" if USE_FAST_PG else None
)
POSTGRES_HOST = os.environ.get(
    "SYNAPSE_POSTGRES_HOST", FAST_PG_SOCKET_DIR if USE_FAST_PG else None
)
POSTGRES_PASSWORD = os.environ.get("SYNAPSE_POSTGRES_PASSWORD", None)
POSTGRES_PORT = (
    int(os.environ["SYNAPSE_POSTGRES_PORT"])
    if "SYNAPSE_POSTGRES_PORT" in os.environ
    else (FAST_PG_PORT if USE_FAST_PG else None)
)

if USE_POSTGRES_FOR_TESTS and USE_FAST_PG:
    print(
        f"tests/utils.py: using the RAM-disk test Postgres at "
        f"{FAST_PG_SOCKET_DIR} (found its socket) -- set SYNAPSE_POSTGRES_HOST "
        f"explicitly to use a different one.",
        file=sys.stderr,
    )
POSTGRES_BASE_DB = "_synapse_unit_tests_base_%s" % (os.getpid(),)
POSTGRES_CREATE_DB_STRATEGY = ""
POSTGRES_CLONE_STRATEGY_NAME = "DEFAULT"


def get_postgres_clone_strategy() -> tuple[str, str]:
    """Return (create_db_clause, strategy_name), e.g. (' STRATEGY = FILE_COPY', 'FILE_COPY')."""
    return POSTGRES_CREATE_DB_STRATEGY, POSTGRES_CLONE_STRATEGY_NAME


# When debugging a specific test, it's occasionally useful to write the
# DB to disk and query it with the sqlite CLI.
SQLITE_PERSIST_DB = os.environ.get("SYNAPSE_TEST_PERSIST_SQLITE_DB") is not None

# Every test homeserver runs with the embedded engine (mtxdb). Event
# adjacency now lives only in mtxdb's CSR store -- the SQL `event_edges` path
# was removed -- and the forward lookup runs during ordinary room creation, so
# a homeserver that never opened a store fails with "mtxdb not opened". The
# engine is just a local file, so no "is a server reachable" check is needed;
# config/database.py opens it directly. Tests of the missing-engine config
# error exercise DatabaseConfig directly instead of creating a homeserver.
#
# Deliberately *not* falling back to the bare deployment switches
# (SYNAPSE_EMBEDDED_DB_ENGINE / SYNAPSE_EMBEDDED_DB_PATH / SYNAPSE_MTXDB):
# unit tests inherit the process environment, and a shell configured for
# running a real homeserver (e.g. SYNAPSE_EMBEDDED_DB_PATH pointing at a
# production store) must not have `trial` silently open and mutate that
# store. Only the SYNAPSE_TEST_-prefixed, test-only variables are honoured
# here. SYNAPSE_TEST_MTXDB is a shorthand alias for
# the common case of just wanting the mtxdb engine, without spelling out the name.
# Event adjacency is CSR-backed and has no SQL fallback, so every test
# homeserver must have an mtxdb store even when a test run did not explicitly
# opt into exercising the embedded state/event-json backend.
EMBEDDED_DB_ENGINE = os.environ.get("SYNAPSE_TEST_EMBEDDED_DB_ENGINE", "mtxdb")
if os.environ.get("SYNAPSE_TEST_MTXDB"):
    EMBEDDED_DB_ENGINE = "mtxdb"

EMBEDDED_DB_PATH = os.environ.get("SYNAPSE_TEST_EMBEDDED_DB_PATH")
_embedded_db_path_is_tmp = EMBEDDED_DB_PATH is None
if _embedded_db_path_is_tmp:
    EMBEDDED_DB_PATH = tempfile.mkdtemp()
elif EMBEDDED_DB_PATH is not None:
    # `trial --jobs=N` (see .github/workflows/tests.yml's trial-mtxdb job)
    # forks N worker *processes* that all inherit the same
    # SYNAPSE_TEST_EMBEDDED_DB_PATH env var. mtxdb takes an exclusive
    # lock on its storage directory, so N workers all opening the literal
    # configured path meant only the first ever succeeded -- every other
    # worker's very first homeserver setup failed with "Failed to open
    # embedded mtxdb engine" and every test in it errored. Namespace the
    # configured path by pid so each worker process gets its own
    # subdirectory instead of racing for the same one; a single-process
    # run (no --jobs) just gets a `pid-<n>` subdir of the configured path,
    # which is harmless.
    EMBEDDED_DB_PATH = os.path.join(EMBEDDED_DB_PATH, f"pid-{os.getpid()}")
    os.makedirs(EMBEDDED_DB_PATH, exist_ok=True)

    # Reap stale pid-* subdirs left behind by dead trial workers (crashed
    # or SIGKILL'd before their own cleanup could run).  Only touches
    # dirs whose PID is no longer alive; never touches our own dir or
    # non-pid-* entries.
    import shutil

    _parent_dir = os.path.dirname(EMBEDDED_DB_PATH)
    _reaped = 0
    if os.path.isdir(_parent_dir):
        for _entry in os.listdir(_parent_dir):
            if _entry.startswith("pid-") and _entry != f"pid-{os.getpid()}":
                try:
                    _pid = int(_entry[4:])
                except ValueError:
                    continue
                try:
                    os.kill(_pid, 0)
                except ProcessLookupError:
                    shutil.rmtree(os.path.join(_parent_dir, _entry), ignore_errors=True)
                    _reaped += 1
                except PermissionError:
                    pass  # alive but not ours
    if _reaped:
        print(f"Reaped {_reaped} stale pid-* dirs from {_parent_dir}", file=sys.stderr)

# Durability (fsync) is pointless for the throwaway store trial gives each
# test homeserver: it is created fresh and torn down on exit, so there is no
# crash to recover from. Default `no_sync` on so tests don't pay thousands of
# synchronous fsyncs. A truthy SYNAPSE_TEST_MTXDB_NO_SYNC keeps that on; a
# falsey value (0/false/no/off/empty) turns it off when specifically exercising
# the durable path (or writing a crash-recovery test). This is the same
# variable and value semantics scripts-dev/complement.sh forwards into
# Complement containers, so one rule covers both harnesses -- only the *unset*
# default differs: trial defaults no_sync on (stores are torn down instantly),
# Complement/production defaults sync on (it approximates a real deployment).
_no_sync_env = os.environ.get("SYNAPSE_TEST_MTXDB_NO_SYNC")
_no_sync_off = _no_sync_env is not None and _no_sync_env.strip().lower() in (
    "",
    "0",
    "false",
    "no",
    "off",
)
EMBEDDED_DB_NO_SYNC = not _no_sync_off
if EMBEDDED_DB_NO_SYNC:
    # The test harness turns durability off on purpose (see above), which
    # WorkerConfig otherwise rejects for a worker deployment because a crash
    # could lose data that another worker already read. Trial's stores are
    # thrown away, so opt in explicitly, exactly as a test-only run must.
    os.environ.setdefault("SYNAPSE_TEST_MTXDB_ALLOW_UNSAFE_OFF", "1")

# synapse/config/workers.py requires the write-ahead journal
# (SYNAPSE_MTXDB_WAL) whenever the embedded engine is on *and* the
# deployment is multi-process (worker_app set or a non-empty instance_map --
# see WorkerConfig.read_config's embedded_db_engine guards): with no SQL
# fallback for the data it owns, a committed write can be reported absent by
# a read-only worker until a checkpoint rewrite refreshes its index (and
# that rewrite can be deferred), and the WAL's get_read_committed overlay is
# the only read path that closes that window independently of the
# checkpoint rewrite. This is a visibility requirement, not a durability
# one -- a single process never goes through that cross-process gate at
# all, so the check is worker-conditional, not blanket.
#
# Trial's test homeservers are single-process, so that check never actually
# requires this. Default WAL on anyway, the same rule
# scripts-dev/complement.sh applies to containers, purely so every
# embedded-engine trial run exercises the WAL path Complement and
# production both use by default, not because leaving it off would fail
# validation here. Only the TEST_-scoped variable is honoured; an explicit
# falsey override clears any SYNAPSE_MTXDB_WAL this process inherited
# (rather than merely skipping the on-default), so it's still possible to
# exercise the single-process WAL-off path deterministically regardless of
# the shell's own environment.
_wal_env = os.environ.get("SYNAPSE_TEST_MTXDB_WAL")
_wal_off = _wal_env is not None and _wal_env.strip().lower() in (
    "",
    "0",
    "false",
    "no",
    "off",
)
if _wal_off:
    os.environ.pop("SYNAPSE_MTXDB_WAL", None)
elif EMBEDDED_DB_ENGINE:
    os.environ["SYNAPSE_MTXDB_WAL"] = "1"

if EMBEDDED_DB_ENGINE:
    print(
        f"Embedded DB engine: {EMBEDDED_DB_ENGINE} at {EMBEDDED_DB_PATH}"
        f"{' (no_sync)' if EMBEDDED_DB_NO_SYNC else ''}",
        file=sys.stderr,
    )

if _embedded_db_path_is_tmp and not (
    os.environ.get("SYNAPSE_TEST_KEEP_EMBEDDED_DB_PATH")
    or os.environ.get("SYNAPSE_TEST_MTXDB_KEEP_ROOTS")
):
    # Clean up an auto-created store (set e.g. when debugging a failure and
    # you want to inspect the store afterwards). An explicitly-configured
    # `SYNAPSE_TEST_EMBEDDED_DB_PATH` is never touched.
    import shutil

    def _cleanup_embedded_db(path: str) -> None:
        shutil.rmtree(path, ignore_errors=True)

    assert EMBEDDED_DB_PATH is not None
    atexit.register(_cleanup_embedded_db, EMBEDDED_DB_PATH)

# Roots handed to individual test homeservers (see `default_config`). An
# explicitly-configured `SYNAPSE_TEST_EMBEDDED_DB_PATH` is never removed as a
# whole, so without this a long-lived worker would accumulate one root per
# homeserver forever.
_EMBEDDED_DB_PER_HOMESERVER_ROOTS: set[str] = set()


def _keep_embedded_db_roots() -> bool:
    """Whether per-homeserver roots should be left on disk for debugging."""
    return bool(
        os.environ.get("SYNAPSE_TEST_KEEP_EMBEDDED_DB_PATH")
        or os.environ.get("SYNAPSE_TEST_MTXDB_KEEP_ROOTS")
    )


def release_embedded_homeserver_root(path: str | None) -> None:
    """Forget and (unless asked to keep it) remove a per-homeserver root.

    Only roots this process created and handed to a homeserver are removed, so
    an explicitly-configured `SYNAPSE_TEST_EMBEDDED_DB_PATH` is never touched.
    Safe to call more than once: callers can release a root both from the
    cleanup that closes its client and from the atexit fallback.
    """
    if not path or path not in _EMBEDDED_DB_PER_HOMESERVER_ROOTS:
        return
    _EMBEDDED_DB_PER_HOMESERVER_ROOTS.discard(path)
    if _keep_embedded_db_roots():
        return
    import shutil

    shutil.rmtree(path, ignore_errors=True)


if EMBEDDED_DB_ENGINE:

    def _cleanup_per_homeserver_roots() -> None:
        for root in list(_EMBEDDED_DB_PER_HOMESERVER_ROOTS):
            release_embedded_homeserver_root(root)

    atexit.register(_cleanup_per_homeserver_roots)

_EMBEDDED_DB_TEMPLATE: str | None = None
_EMBEDDED_DB_TEMPLATE_FAILED = False
_SKIP_EMBEDDED_DB_ROOT_CREATION: ContextVar[bool] = ContextVar(
    "skip_embedded_db_root_creation", default=False
)


@contextmanager
def without_embedded_db_root_creation() -> Generator[None, None, None]:
    """Build a worker config without copying an unused writer database root."""
    token = _SKIP_EMBEDDED_DB_ROOT_CREATION.set(True)
    try:
        yield
    finally:
        _SKIP_EMBEDDED_DB_ROOT_CREATION.reset(token)


def _embedded_db_template(parent: str) -> str | None:
    """An empty, closed mtxdb root, created once per process in a subprocess.

    Creating a store fsyncs its descriptor, WAL and their directories (about
    8 syncs, ~95ms on a slow disk), and every test homeserver needs its own
    root. Copying a pre-built empty root costs no fsyncs. The subprocess keeps
    the template out of this process's global store handle.
    """
    global _EMBEDDED_DB_TEMPLATE, _EMBEDDED_DB_TEMPLATE_FAILED
    if _EMBEDDED_DB_TEMPLATE is not None or _EMBEDDED_DB_TEMPLATE_FAILED:
        return _EMBEDDED_DB_TEMPLATE
    import subprocess

    template = os.path.join(parent, ".empty-template")
    try:
        subprocess.run(
            [
                sys.executable,
                "-c",
                "import sys;"
                "from synapse.synapse_rust import mtxdb_engine as e;"
                "e.open_client(sys.argv[1]);e.close_client()",
                template,
            ],
            check=True,
            capture_output=True,
            timeout=120,
        )
    except Exception:
        # Fall back to letting each homeserver create its own root.
        _EMBEDDED_DB_TEMPLATE_FAILED = True
        return None
    _EMBEDDED_DB_TEMPLATE = template
    return template


def _new_embedded_homeserver_root(parent: str) -> str:
    """A fresh per-homeserver root, copied from the empty template when possible."""
    root = os.path.join(parent, uuid.uuid4().hex)
    template = _embedded_db_template(parent)
    if template is not None:
        import shutil

        shutil.copytree(template, root)
    return root


# the dbname we will connect to in order to create the base database.
POSTGRES_DBNAME_FOR_INITIAL_CREATE = "postgres"


def _drain_template_background_updates_postgres() -> None:
    """Pre-drain all background schema updates on POSTGRES_BASE_DB.

    This runs all pending index creations and data updates once on the empty
    template database, then cleanly shuts down so all sessions on POSTGRES_BASE_DB
    are closed. Every clone created from POSTGRES_BASE_DB will inherit an empty
    background_updates table and pre-created indexes.
    """
    from unittest.mock import Mock, patch

    from twisted.internet.defer import ensureDeferred
    from twisted.trial.unittest import SynchronousTestCase

    from synapse.config.homeserver import HomeServerConfig
    from synapse.storage.controllers.purge_events import PurgeEventsStorageController

    from tests.server import (
        TestHomeServer,
        ThreadedMemoryReactorClock,
        make_fake_db_pool,
    )

    reactor = ThreadedMemoryReactorClock()
    raw_config = default_config(server_name="test-template-draining", parse=False)
    raw_config["database"] = {
        "name": "psycopg2",
        "args": {
            "database": POSTGRES_BASE_DB,
            "user": POSTGRES_USER,
            "host": POSTGRES_HOST,
            "port": POSTGRES_PORT,
            "password": POSTGRES_PASSWORD,
            "cp_min": 1,
            "cp_max": 1,
        },
    }
    config = HomeServerConfig()
    config.parse_config_dict(raw_config, "", "")

    hs = TestHomeServer("test-template-draining", config=config, reactor=reactor)
    hs.tls_server_context_factory = Mock()

    with patch("synapse.storage.database.make_pool", side_effect=make_fake_db_pool):
        hs.setup()

    # Register controller background updates (e.g. state group deletion)
    PurgeEventsStorageController(hs, hs.get_datastores())

    from synapse.logging.context import LoggingContext

    stor = hs.get_datastores().main
    with LoggingContext(
        name="drain_template_bg_updates", server_name="test-template-draining"
    ):
        d = ensureDeferred(stor.db_pool.updates.run_background_updates(False))

        while not d.called or d.paused:
            time.sleep(0.001)
            reactor.advance(0.01)

        stc = SynchronousTestCase()
        stc.successResultOf(d)

    d_sd = ensureDeferred(hs.shutdown())
    while not d_sd.called or d_sd.paused:
        time.sleep(0.001)
        reactor.advance(0.01)
    stc.successResultOf(d_sd)

    # The drain homeserver is a one-off and does not go through
    # `HomeserverTestCase.tearDown`, so release its embedded store here.
    # Otherwise the first real test would find this root already open and
    # (correctly) refuse to open its own.
    if EMBEDDED_DB_ENGINE:
        from synapse.synapse_rust import mtxdb_engine

        mtxdb_engine.close_client(durable=False)
        release_embedded_homeserver_root(config.database.embedded_db_path)


def setupdb() -> None:
    # If we're using PostgreSQL, set up the db once
    if USE_POSTGRES_FOR_TESTS:
        # create a PostgresEngine
        db_engine = create_engine({"name": "psycopg2", "args": {}})
        # connect to postgres to create the base database.
        db_conn = db_engine.module.connect(
            user=POSTGRES_USER,
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            password=POSTGRES_PASSWORD,
            dbname=POSTGRES_DBNAME_FOR_INITIAL_CREATE,
        )
        db_engine.attempt_to_set_autocommit(db_conn, autocommit=True)
        cur = db_conn.cursor()
        cur.execute("DROP DATABASE IF EXISTS %s;" % (POSTGRES_BASE_DB,))
        cur.execute(
            "CREATE DATABASE %s ENCODING 'UTF8' LC_COLLATE='C' LC_CTYPE='C' "
            "template=template0;" % (POSTGRES_BASE_DB,)
        )

        global POSTGRES_CREATE_DB_STRATEGY, POSTGRES_CLONE_STRATEGY_NAME
        raw_strategy = os.environ.get("SYNAPSE_POSTGRES_CLONE_STRATEGY", "auto").strip()
        override = raw_strategy.upper()
        if override in ("FILE_COPY", "WAL_LOG"):
            POSTGRES_CREATE_DB_STRATEGY = f" STRATEGY = {override}"
            POSTGRES_CLONE_STRATEGY_NAME = override
        elif override in ("DEFAULT", "NONE", "OFF"):
            POSTGRES_CREATE_DB_STRATEGY = ""
            POSTGRES_CLONE_STRATEGY_NAME = "DEFAULT"
        elif override in ("AUTO", ""):
            # Auto-detect: PostgreSQL 15+ introduces STRATEGY = FILE_COPY
            cur.execute("SHOW server_version_num;")
            row = cur.fetchone()
            server_version = int(row[0]) if row else 0
            if server_version >= 150000:
                import psycopg2

                probe_db = f"_synapse_probe_strat_{os.getpid()}"
                probe_created = False
                try:
                    cur.execute(
                        f"CREATE DATABASE {probe_db} WITH TEMPLATE template0 STRATEGY = FILE_COPY;"
                    )
                    probe_created = True
                    POSTGRES_CREATE_DB_STRATEGY = " STRATEGY = FILE_COPY"
                    POSTGRES_CLONE_STRATEGY_NAME = "FILE_COPY"
                except psycopg2.Error as e:
                    try:
                        db_conn.rollback()
                    except psycopg2.Error:
                        pass
                    # Only treat syntax errors as capability fallback (PostgreSQL < 15 syntax);
                    # propagate any operational failures (permissions, disk space, catalog errors).
                    if e.pgcode == "42601":  # syntax_error
                        POSTGRES_CREATE_DB_STRATEGY = ""
                        POSTGRES_CLONE_STRATEGY_NAME = "DEFAULT"
                    else:
                        raise
                finally:
                    if probe_created:
                        try:
                            cur.execute(f"DROP DATABASE IF EXISTS {probe_db};")
                        except psycopg2.Error as cleanup_err:
                            logger.warning(
                                "Failed to drop probe database %s: %s",
                                probe_db,
                                cleanup_err,
                            )
                            raise
            else:
                POSTGRES_CREATE_DB_STRATEGY = ""
                POSTGRES_CLONE_STRATEGY_NAME = "DEFAULT"
        else:
            raise ValueError(
                f"Invalid SYNAPSE_POSTGRES_CLONE_STRATEGY={raw_strategy!r}. "
                "Expected one of: AUTO, FILE_COPY, WAL_LOG, DEFAULT."
            )

        cur.close()
        db_conn.close()

        # Set up in the db
        db_conn = db_engine.module.connect(
            dbname=POSTGRES_BASE_DB,
            user=POSTGRES_USER,
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            password=POSTGRES_PASSWORD,
        )
        logging_conn = LoggingDatabaseConnection(
            conn=db_conn,
            engine=db_engine,
            default_txn_name="tests",
            server_name="test_server",
        )
        prepare_database(logging_conn, db_engine, None)
        logging_conn.close()

        # Pre-drain all 50+ background schema updates (index creations, data
        # migrations over empty tables) once on the template database. Every
        # test clone will then inherit a database where all indexes already
        # exist and background_updates is already empty, avoiding running 50+
        # updates in every single test (~750k queries across the full suite).
        _drain_template_background_updates_postgres()

        def _cleanup() -> None:
            db_conn = db_engine.module.connect(
                user=POSTGRES_USER,
                host=POSTGRES_HOST,
                port=POSTGRES_PORT,
                password=POSTGRES_PASSWORD,
                dbname=POSTGRES_DBNAME_FOR_INITIAL_CREATE,
            )
            db_engine.attempt_to_set_autocommit(db_conn, autocommit=True)
            cur = db_conn.cursor()
            cur.execute("DROP DATABASE IF EXISTS %s;" % (POSTGRES_BASE_DB,))
            cur.close()
            db_conn.close()

        atexit.register(_cleanup)


@overload
def default_config(
    *,
    server_name: str,
    parse: Literal[False] = ...,
) -> dict[str, object]: ...


@overload
def default_config(
    *,
    server_name: str,
    parse: Literal[True],
) -> HomeServerConfig: ...


def default_config(
    *,
    server_name: str,
    parse: bool = False,
) -> dict[str, object] | HomeServerConfig:
    """
    Create a reasonable test config.

    Args:
        server_name: homeserver name
        parse: TODO
    """
    config_dict = {
        "server_name": server_name,
        # Setting this to an empty list turns off federation sending.
        "federation_sender_instances": [],
        "media_store_path": "media",
        # the test signing key is just an arbitrary ed25519 key to keep the config
        # parser happy
        "signing_key": "ed25519 a_lPym qvioDNmfExFBRPgdTU+wtFYKq4JfwFRv7sYVgWvmgJg",
        # Disable trusted key servers, otherwise unit tests might try to actually
        # reach out to matrix.org.
        "trusted_key_servers": [],
        "event_cache_size": 1,
        "enable_registration": True,
        "enable_registration_captcha": False,
        "macaroon_secret_key": "not even a little secret",
        "password_providers": [],
        "worker_app": None,
        "block_non_admin_invites": False,
        "federation_domain_whitelist": None,
        "filter_timeline_limit": 5000,
        "user_directory_search_all_users": False,
        "user_consent_server_notice_content": None,
        "block_events_without_consent_error": None,
        "user_consent_at_registration": False,
        "user_consent_policy_name": "Privacy Policy",
        "media_storage_providers": [],
        "autocreate_auto_join_rooms": True,
        "auto_join_rooms": [],
        "limit_usage_by_mau": False,
        "hs_disabled": False,
        "hs_disabled_message": "",
        "max_mau_value": 50,
        "mau_trial_days": 0,
        "mau_stats_only": False,
        "mau_limits_reserved_threepids": [],
        "admin_contact": None,
        "rc_message": {"per_second": 10000, "burst_count": 10000},
        "rc_registration": {"per_second": 10000, "burst_count": 10000},
        "rc_login": {
            "address": {"per_second": 10000, "burst_count": 10000},
            "account": {"per_second": 10000, "burst_count": 10000},
            "failed_attempts": {"per_second": 10000, "burst_count": 10000},
        },
        "rc_joins": {
            "local": {"per_second": 10000, "burst_count": 10000},
            "remote": {"per_second": 10000, "burst_count": 10000},
        },
        "rc_joins_per_room": {"per_second": 10000, "burst_count": 10000},
        "rc_invites": {
            "per_room": {"per_second": 10000, "burst_count": 10000},
            "per_user": {"per_second": 10000, "burst_count": 10000},
            "per_issuer": {"per_second": 10000, "burst_count": 10000},
        },
        "rc_room_creation": {"per_second": 10000, "burst_count": 10000},
        "rc_3pid_validation": {"per_second": 10000, "burst_count": 10000},
        "rc_presence": {"per_user": {"per_second": 10000, "burst_count": 10000}},
        "saml2_enabled": False,
        "public_baseurl": None,
        "default_identity_server": None,
        "key_refresh_interval": 24 * 60 * 60 * 1000,
        "old_signing_keys": {},
        "tls_fingerprints": [],
        "use_frozen_dicts": False,
        # We need a sane default_room_version, otherwise attempts to create
        # rooms will fail.
        "default_room_version": DEFAULT_ROOM_VERSION,
        # disable user directory updates, because they get done in the
        # background, which upsets the test runner. Setting this to an
        # (obviously) fake worker name disables updating the user directory.
        "update_user_directory_from_worker": "does_not_exist_worker_name",
        "caches": {"global_factor": 1, "sync_response_cache_duration": 0},
        "listeners": [{"port": 0, "type": "http"}],
    }

    if (
        EMBEDDED_DB_ENGINE
        and EMBEDDED_DB_PATH
        and not _SKIP_EMBEDDED_DB_ROOT_CREATION.get()
    ):
        # Each test homeserver has its own fresh SQL database, so its
        # state_group sequence restarts at 1. Give each one its own mtxdb
        # root so those ids cannot collide now that keys are unsalted.
        # `HomeserverTestCase.tearDown` closes the global client after every
        # test, so the next homeserver actually opens this path.
        homeserver_root = _new_embedded_homeserver_root(EMBEDDED_DB_PATH)
        _EMBEDDED_DB_PER_HOMESERVER_ROOTS.add(homeserver_root)
        config_dict["embedded_db"] = {
            "engine": EMBEDDED_DB_ENGINE,
            "path": homeserver_root,
            "no_sync": EMBEDDED_DB_NO_SYNC,
            # Tests rely on FLUSH_DELAY_SECS to know exactly how far to
            # advance the reactor to drain the coalescer. Pin the runtime
            # value to match it explicitly rather than letting production's
            # rotational-disk auto-tuning (synapse.config.database) pick a
            # different delay when SYNAPSE_TEST_EMBEDDED_DB_PATH happens to
            # sit on a physical HDD.
            "flush_delay_secs": embedded_common.FLUSH_DELAY_SECS,
        }

    if parse:
        config = HomeServerConfig()
        config.parse_config_dict(config_dict, "", "")
        return config

    return config_dict


def mock_getRawHeaders(headers=None):  # type: ignore[no-untyped-def]
    headers = headers if headers is not None else {}

    def getRawHeaders(name, default=None):  # type: ignore[no-untyped-def]
        # If the requested header is present, the real twisted function returns
        # List[str] if name is a str and List[bytes] if name is a bytes.
        # This mock doesn't support that behaviour.
        # Fortunately, none of the current callers of mock_getRawHeaders() provide a
        # headers dict, so we don't encounter this discrepancy in practice.
        return headers.get(name, default)

    return getRawHeaders


async def create_room(hs: HomeServer, room_id: str, creator_id: str) -> None:
    """Creates and persist a creation event for the given room"""

    persistence_store = hs.get_storage_controllers().persistence
    assert persistence_store is not None
    store = hs.get_datastores().main
    event_builder_factory = hs.get_event_builder_factory()
    event_creation_handler = hs.get_event_creation_handler()

    await store.store_room(
        room_id=room_id,
        room_creator_user_id=creator_id,
        is_public=False,
        room_version=RoomVersions.V1,
    )

    builder = event_builder_factory.for_room_version(
        RoomVersions.V1,
        {
            "type": EventTypes.Create,
            "state_key": "",
            "sender": creator_id,
            "room_id": room_id,
            "content": {},
        },
    )

    event, unpersisted_context = await event_creation_handler.create_new_client_event(
        builder
    )
    context = await unpersisted_context.persist(event)

    await persistence_store.persist_event(event, context)


T = TypeVar("T")


def checked_cast(type: type[T], x: object) -> T:
    """A version of typing.cast that is checked at runtime.

    We have our own function for this for two reasons:

    1. typing.cast itself is deliberately a no-op at runtime, see
       https://docs.python.org/3/library/typing.html#typing.cast
    2. To help workaround a mypy-zope bug https://github.com/Shoobx/mypy-zope/issues/91
       where mypy would erroneously consider `isinstance(x, type)` to be false in all
       circumstances.

    For this to make sense, `T` needs to be something that `isinstance` can check; see
        https://docs.python.org/3/library/functions.html?highlight=isinstance#isinstance
        https://docs.python.org/3/glossary.html#term-abstract-base-class
        https://docs.python.org/3/library/typing.html#typing.runtime_checkable
    for more details.
    """
    assert isinstance(x, type)
    return x


class TestTimeout(Exception):
    pass


class test_timeout:
    """
    FIXME: This implementation is not robust against other code tight-looping and
    preventing the signals propagating and timing out the test. You may need to add
    `time.sleep(0.1)` to your code in order to allow this timeout to work correctly.

    ```py
    with test_timeout(3):
        while True:
            my_checking_func()
            time.sleep(0.1)
    ```

    Args:
        seconds: How long to allow the block to run for before raising
            `TestTimeout`.
        error_message: Extra text to append to the `TestTimeout` message.
        cpu_time: If `True`, `seconds` is a budget of CPU time (user + system,
            across all threads) consumed by the process rather than wall-clock
            time. Useful for performance-regression tests, as time spent
            blocked on I/O (e.g. waiting on the database) or lost to a loaded
            CI machine doesn't count against the budget. Note that a block
            which hangs while consuming *no* CPU will never trip this variant.
    """

    def __init__(
        self,
        seconds: float,
        error_message: str | None = None,
        *,
        cpu_time: bool = False,
    ) -> None:
        self.error_message = f"Test timed out after {seconds}s of {'CPU' if cpu_time else 'wall-clock'} time"
        if error_message is not None:
            self.error_message += f": {error_message}"
        self.seconds = seconds
        self.cpu_time = cpu_time

    def handle_timeout(self, signum: int, frame: FrameType | None) -> None:
        raise TestTimeout(self.error_message)

    def __enter__(self) -> None:
        if self.cpu_time:
            # `ITIMER_PROF` counts down against process CPU time (user +
            # system) and delivers `SIGPROF` when it expires.
            signal.signal(signal.SIGPROF, self.handle_timeout)
            signal.setitimer(signal.ITIMER_PROF, self.seconds)
        else:
            signal.signal(signal.SIGALRM, self.handle_timeout)
            signal.setitimer(signal.ITIMER_REAL, self.seconds)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        signal.setitimer(signal.ITIMER_PROF if self.cpu_time else signal.ITIMER_REAL, 0)
