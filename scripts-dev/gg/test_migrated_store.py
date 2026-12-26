#!/usr/bin/env python3
"""Start this checkout's Synapse on copies of a converted store and its SQL dump,
and compare what it serves with the SQL.

    .venv/bin/python scripts-dev/gg/test_migrated_store.py STORE DUMP --server-name NAME

STORE is the directory `mtxdb migrate-synapse --to` wrote and DUMP the plain-text
`pg_dump` of the same moment. Neither is changed: the store is copied, and the dump
is loaded into a private Postgres that only listens on a socket in the work directory.

The server believes it is NAME, so it runs in a network namespace that has nothing but
a loopback interface, with a throwaway signing key and federation sending turned off.
"""

import argparse
import hashlib
import hmac
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import psycopg2

REPO = Path(__file__).resolve().parents[2]
URL = "http://127.0.0.1:8008"
ADMIN = "/_synapse/admin/v1"
CLIENT = "/_matrix/client/v3"
_INSIDE = "TEST_MIGRATED_STORE_ISOLATED"
# How many events of each room to look up the historical state of.
_STATE_SAMPLES = 20
# The roles a dump gives its tables to, which have to exist to load it.
_ROLE = re.compile(r'^(?:ALTER .* OWNER|GRANT .*) TO "?([^";\s]+)"?.*;$')


def isolate() -> None:
    """Run this script again without any network but loopback."""
    if os.environ.get(_INSIDE):
        return
    # Loopback needs root in the namespace to come up, and Postgres refuses root.
    script = (
        'ip link set lo up && exec unshare --map-user="$0" --map-group="$1" "${@:2}"'
    )
    ids = [str(os.getuid()), str(os.getgid())]
    command = ["unshare", "-rn", "bash", "-c", script, *ids, sys.executable, *sys.argv]
    os.execvpe("unshare", command, {**os.environ, _INSIDE: "1"})


def request(method: str, path: str, token: str | None = None, body: Any = None) -> Any:
    data = None if body is None else json.dumps(body).encode()
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    call = urllib.request.Request(URL + path, data, headers, method=method)
    with urllib.request.urlopen(call, timeout=300) as response:
        return json.load(response)


def quote(value: str) -> str:
    return urllib.parse.quote(value, safe="")


def execute(*command: object, log: Path | None = None) -> None:
    """Run a command, with what it prints in `log`, and fail if it does."""
    with (log or Path(os.devnull)).open("a") as out:
        subprocess.run([str(part) for part in command], check=True, stdout=out)


class Database:
    """A private Postgres holding the dump."""

    def __init__(self, work: Path, dump: Path) -> None:
        self.data = work / "pg"
        self.args = {"user": "test", "dbname": "synapse", "host": str(work)}
        options = ["-U", "test", "--auth=trust", "--locale=C", "--encoding=UTF8"]
        execute("initdb", "-D", self.data, *options)
        # Everything here is a copy, so it need not survive a crash.
        settings = f"-k '{work}' -c listen_addresses= -c fsync=off"
        server_log = work / "postgres.log"
        execute(
            "pg_ctl", "-D", self.data, "-l", server_log, "-w", "-o", settings, "start"
        )
        try:
            with dump.open(encoding="utf-8", errors="replace") as lines:
                owners = {
                    match[1]
                    for line in lines
                    if (match := _ROLE.search(line)) is not None
                }
            psql = [
                "psql",
                "-X",
                "-q",
                "-v",
                "ON_ERROR_STOP=1",
                "-h",
                work,
                "-U",
                "test",
            ]
            for role in sorted(owners - {"test", "postgres", "PUBLIC"}):
                execute(*psql, "-d", "postgres", "-c", f'CREATE ROLE "{role}"')
            create = "CREATE DATABASE synapse TEMPLATE template0"
            execute(*psql, "-d", "postgres", "-c", create)
            execute(*psql, "-d", "synapse", "-f", dump, log=work / "load.log")
        except BaseException:
            try:
                self.stop()
            except Exception:
                pass
            raise

    def query(self, sql: str, *args: Any) -> list[tuple]:
        connection = psycopg2.connect(
            user=self.args["user"], dbname=self.args["dbname"], host=self.args["host"]
        )
        try:
            with connection.cursor() as cursor:
                cursor.execute(sql, args)
                return cursor.fetchall()
        finally:
            connection.close()

    def stop(self) -> None:
        execute("pg_ctl", "-D", self.data, "-m", "immediate", "stop")


class Server:
    def __init__(self, work: Path, server_name: str, database: Database) -> None:
        self.work = work
        self.secret = secrets.token_hex()
        key = work / "signing.key"
        generate = REPO / "synapse/_scripts/generate_signing_key.py"
        execute(sys.executable, generate, "-o", key)
        handler = {"class": "logging.FileHandler", "filename": f"{work}/server.log"}
        plain = "%(asctime)s %(levelname)s %(name)s %(message)s"
        logging = {
            "version": 1,
            "formatters": {"plain": {"format": plain}},
            "handlers": {"file": {**handler, "formatter": "plain"}},
            "root": {"level": "INFO", "handlers": ["file"]},
        }
        # JSON is YAML too.
        (work / "log.yaml").write_text(json.dumps(logging))
        config = {
            "server_name": server_name,
            "report_stats": False,
            "signing_key_path": str(key),
            "log_config": f"{work}/log.yaml",
            "media_store_path": f"{work}/media",
            "pid_file": f"{work}/server.pid",
            "registration_shared_secret": self.secret,
            "macaroon_secret_key": secrets.token_hex(),
            "trusted_key_servers": [],
            "send_federation": False,
            "start_pushers": False,
            "federation_domain_whitelist": [],
            "embedded_db": {"engine": "mtxdb", "path": f"{work}/mtxdb"},
            "database": {"name": "psycopg2", "args": database.args},
            "rc_message": {"per_second": 1000, "burst_count": 1000},
            "listeners": [
                {
                    "port": 8008,
                    "bind_addresses": ["127.0.0.1"],
                    "type": "http",
                    "resources": [{"names": ["client"]}],
                }
            ],
        }
        (work / "server.yaml").write_text(json.dumps(config, indent=2))
        self.start()

    def start(self) -> None:
        command = [sys.executable, "-m", "synapse.app.homeserver"]
        env = {**os.environ, "SYNAPSE_MTXDB_WAL": "1"}
        env.pop("SYNAPSE_EMBEDDED_DB_PATH", None)
        env.pop("SYNAPSE_MTXDB_PATH", None)
        with (self.work / "server.out").open("a") as out:
            self.process = subprocess.Popen(
                [*command, "-c", self.work / "server.yaml"],
                cwd=REPO,
                env=env,
                stdout=out,
                stderr=out,
            )
        while True:
            if self.process.poll() is not None:
                tail = (self.work / "server.out").read_text()[-3000:]
                raise RuntimeError(f"the server did not start:\n{tail}")
            try:
                request("GET", "/_matrix/client/versions")
                return
            except (urllib.error.URLError, ConnectionError):
                time.sleep(0.5)

    def stop(self) -> None:
        self.process.terminate()
        if self.process.wait(timeout=120) != 0:
            raise RuntimeError("the server did not stop cleanly")

    def register_admin(self) -> str:
        path = f"{ADMIN}/register"
        nonce = request("GET", path)["nonce"]
        user, password = f"migration-test-{secrets.token_hex(4)}", secrets.token_hex()
        message = "\0".join([nonce, user, password, "admin"]).encode()
        mac = hmac.new(self.secret.encode(), message, hashlib.sha1).hexdigest()
        body = {"nonce": nonce, "username": user, "password": password}
        result = request("POST", path, body={**body, "admin": True, "mac": mac})
        return result["access_token"]


class Checks:
    def __init__(self, database: Database, token: str) -> None:
        self.database = database
        self.token = token
        self.problems: list[str] = []

    def problem(self, room_id: str, text: str) -> None:
        self.problems.append(f"{room_id}: {text}")

    def compare(self, room_id: str, what: str, served: set, expected: set) -> None:
        if served != expected:
            missing, extra = expected - served, served - expected
            self.problem(
                room_id,
                f"{what}: {len(missing)} missing, {len(extra)} unexpected, "
                f"e.g. {sorted(missing or extra)[:3]}",
            )

    def timeline(self, room_id: str) -> list[dict]:
        """Every event the server returns when paging back from the end."""
        events: list[dict] = []
        path = f"{ADMIN}/rooms/{quote(room_id)}/messages?dir=b&limit=500"
        token = ""
        while True:
            page = request("GET", path + token, self.token)
            events += page["chunk"]
            # A page can be empty at a gap in the history and still have more behind it.
            next_token = f"&from={quote(page['end'])}" if "end" in page else token
            if next_token == token:
                return events
            token = next_token

    def withheld(self, event_ids: set[str]) -> set[str]:
        """Which of these the server is right not to serve: redactions that do not
        apply, or that were themselves redacted."""
        applies = """
            {t}.rejection_reason IS NULL AND {t}.room_id = {e}.room_id
            AND {e}.rejection_reason IS NULL AND {t}.type != 'm.room.create'
            AND (NOT {r}.recheck OR substr({t}.sender, strpos({t}.sender, ':'))
                = substr({e}.sender, strpos({e}.sender, ':')))
        """
        rows = self.database.query(
            f"""
            SELECT e.event_id FROM events e
            WHERE e.event_id = ANY(%s) AND e.type = 'm.room.redaction' AND (
                NOT EXISTS (
                    SELECT 1 FROM redactions r JOIN events t ON t.event_id = r.redacts
                    WHERE r.event_id = e.event_id AND {applies.format(e="e", r="r", t="t")}
                ) OR EXISTS (
                    SELECT 1 FROM redactions o JOIN events oe ON oe.event_id = o.event_id
                    WHERE o.redacts = e.event_id AND o.have_censored AND {applies.format(e="oe", r="o", t="e")}
                )
            )
            """,
            list(event_ids),
        )
        return {row[0] for row in rows}

    def room(self, room_id: str) -> str:
        """Compare one room with the SQL. Returns a summary of it."""
        query = self.database.query
        current = {
            row[0]
            for row in query(
                "SELECT event_id FROM current_state_events WHERE room_id = %s", room_id
            )
        }
        room = f"{ADMIN}/rooms/{quote(room_id)}"
        state = request("GET", f"{room}/state", self.token)["state"]
        self.compare(
            room_id, "current state", {event["event_id"] for event in state}, current
        )

        stored = [
            row[0]
            for row in query(
                "SELECT event_id FROM events WHERE room_id = %s AND NOT outlier"
                " AND rejection_reason IS NULL ORDER BY topological_ordering,"
                " stream_ordering",
                room_id,
            )
        ]
        events = self.timeline(room_id)
        served = {event["event_id"] for event in events}
        withheld = self.withheld(set(stored) - served)
        self.compare(room_id, "timeline", served, set(stored) - withheld)

        # The state at an event comes from the converted state trees. At the only
        # forward extremity it is the current state, unless the server left the room.
        extremities = (
            "SELECT event_id FROM event_forward_extremities WHERE room_id = %s"
        )
        ends = [row[0] for row in query(extremities, room_id)]
        samples = [event_id for event_id in stored if event_id in served]
        step = max(1, len(samples) // _STATE_SAMPLES)
        for event_id in {*samples[::step], *served.intersection(ends)}:
            path = f"{room}/context/{quote(event_id)}?limit=0"
            try:
                context = request("GET", path, self.token)
            except urllib.error.HTTPError as error:
                self.problem(room_id, f"state at {event_id}: HTTP {error.code}")
                continue
            at_event = {event["event_id"] for event in context["state"]}
            if ends == [event_id] and current:
                self.compare(room_id, "state at the last event", at_event, current)
            elif not any(e["type"] == "m.room.create" for e in context["state"]):
                self.problem(room_id, f"state at {event_id} has no create event")
        redacted = sum("redacted_because" in e.get("unsigned", {}) for e in events)
        summary = f"{len(events)} events, {redacted} redacted, {len(current)} state"
        if withheld:
            summary += f", {len(withheld)} redactions that do not apply left out"
        return summary

    def send(self, room_id: str) -> str | None:
        """Send a message as a local member, if one may. Returns its event id."""
        members = self.database.query(
            "SELECT user_id FROM local_current_membership JOIN users ON name = user_id"
            " WHERE room_id = %s AND membership = 'join' AND deactivated = 0"
            " AND appservice_id IS NULL ORDER BY user_id",
            room_id,
        )
        for (user_id,) in members:
            login = f"{ADMIN}/users/{quote(user_id)}/login"
            token = request("POST", login, self.token, {})["access_token"]
            path = f"{CLIENT}/rooms/{quote(room_id)}/send/m.room.message/migration-test"
            body = {"msgtype": "m.text", "body": "migration test"}
            try:
                return request("PUT", path, token, body)["event_id"]
            except urllib.error.HTTPError as error:
                if error.code != 403:
                    self.problem(room_id, f"sending a message: HTTP {error.code}")
                    return None
        return None


def run(work: Path, args: argparse.Namespace) -> list[str]:
    print("copying the store and loading the SQL dump", flush=True)
    shutil.copytree(args.store, work / "mtxdb")
    database = Database(work, args.dump.resolve())
    try:
        rooms = database.query(
            "SELECT room_id FROM events WHERE NOT outlier GROUP BY 1 ORDER BY count(*)"
        )
        print("starting the server", flush=True)
        server = Server(work, args.server_name, database)
        try:
            checks = Checks(database, server.register_admin())
            for (room_id,) in rooms:
                print(f"{room_id}: {checks.room(room_id)}", flush=True)
            sent = {room_id: checks.send(room_id) for (room_id,) in rooms}
            print("restarting the server", flush=True)
            server.stop()
            server.start()
            for room_id, event_id in sent.items():
                if event_id and event_id not in {
                    event["event_id"] for event in checks.timeline(room_id)[:50]
                }:
                    checks.problem(room_id, "the message sent is gone after a restart")
            print(f"sent a message in {sum(map(bool, sent.values()))} rooms")
            if not any(sent.values()):
                checks.problems.append("no message could be sent in any room")
        finally:
            if server.process.poll() is None:
                server.stop()
    finally:
        database.stop()
    log = (work / "server.log").read_text(errors="replace").splitlines()
    errors = [line for line in log if " ERROR " in line or " CRITICAL " in line]
    if errors:
        # Not a failure: with no network, some are expected.
        print(f"the server logged {len(errors)} errors, first: {errors[0][:300]}")
    return checks.problems


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("store", type=Path)
    parser.add_argument("dump", type=Path)
    parser.add_argument("--server-name", required=True)
    parser.add_argument("--keep", action="store_true", help="keep the work directory")
    args = parser.parse_args()
    if not (args.store / "db.meta").exists():
        parser.error(f"{args.store} is not an mtxdb store")
    if not args.dump.exists():
        parser.error(f"{args.dump} does not exist")
    isolate()

    # Private data: only for this user, and removed after a pass. The path is short
    # because a socket's may be at most 107 bytes.
    os.umask(0o077)
    work = Path(tempfile.mkdtemp(prefix="test-", dir=args.store.resolve().parent))
    problems = ["interrupted"]
    try:
        problems = run(work, args)
    finally:
        if problems or args.keep:
            print(f"logs and copies are in {work}")
        else:
            shutil.rmtree(work)
    for problem in problems:
        print(f"PROBLEM {problem}")
    print("FAILED" if problems else "PASSED: the server serves what the SQL says")
    raise SystemExit(bool(problems))


if __name__ == "__main__":
    main()
