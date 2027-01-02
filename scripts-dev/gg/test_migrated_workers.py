#!/usr/bin/env python3
"""Exercise workers, purge, crash recovery, WAL reclaim and rejoin on copies.

    .venv/bin/python scripts-dev/gg/test_migrated_workers.py STORE DUMP \
        --server-name sith.nutra.tk [--mtxdb PATH] [--keep]

STORE is a converted mtxdb store and DUMP the matching plain-text pg_dump.
Both are only read. A copy of the store and dump is used in a private Postgres.

Inside an isolated network namespace this starts:
  * the migrated server (master + one generic_worker) on SHA-256-free BLAKE3 data,
  * a fresh local countries peer used only to drive a real invite/join/rejoin,
  * a tiny Redis pub/sub stub for worker replication (no Redis binary is needed).

The rejoin room is created on A, old messages are written before B joins, then
the local user leaves and A purges the room. Because B never received the old
messages, they cannot be fetched back over federation; seeing any of them after
rejoin would be a deleted-record resurrection.

All temporary data, SQL dumps and logs are private and removed after a pass
unless --keep is passed.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from pathlib import Path
from statistics import mean
from typing import Any

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_migrated_store import ADMIN, CLIENT, Database, quote  # noqa: E402

REPO = Path(__file__).resolve().parents[2]
INSIDE = "MTXDB_WORKER_TEST_INSIDE"
HARNESS_TMP_ENV = "MTXDB_WORKER_HARNESS_TMP"
SERVER_A_ENV = "MTXDB_WORKER_SERVER_A"
PEER_SERVER = "remote.test:8449"

# Fixed ports inside the isolated namespace.
MASTER_PORT = 18008
WORKER_PORT = 18009
MASTER_REPLICATION_PORT = 19093
WORKER_REPLICATION_PORT = 19094
REDIS_PORT = 16379
FEDERATION_A_PORT = 8448
PEER_CLIENT_PORT = 18018
FEDERATION_B_PORT = 8449


def _arg_value(flag: str, default: str | None = None) -> str | None:
    if flag in sys.argv:
        index = sys.argv.index(flag)
        if index + 1 < len(sys.argv):
            return sys.argv[index + 1]
    return default


def isolate() -> None:
    """Re-exec in a private net/mount space with loopback and a fake DNS map."""
    if os.environ.get(INSIDE):
        return
    server_a = _arg_value("--server-name", "sith.nutra.tk") or "sith.nutra.tk"
    tmp = Path(tempfile.mkdtemp(prefix="mtxdb-worker-hosts-"))
    (tmp / "hosts").write_text(f"127.0.0.1 localhost {server_a} remote.test\n")
    (tmp / "nsswitch.conf").write_text("hosts: files dns\n")
    cert = tmp / "tls-cert.pem"
    key = tmp / "tls-key.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-days",
            "2",
            "-subj",
            "/CN=localhost",
            "-addext",
            f"subjectAltName=DNS:localhost,DNS:remote.test,DNS:{server_a},IP:127.0.0.1",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    wellknown = tmp / "wellknown.py"
    wellknown.write_text(
        "import json, ssl, sys\n"
        "from http.server import BaseHTTPRequestHandler, HTTPServer\n"
        "target = sys.argv[3]\n"
        "class H(BaseHTTPRequestHandler):\n"
        "    def do_GET(self):\n"
        "        body = json.dumps({'m.server': target}).encode()\n"
        "        self.send_response(200)\n"
        "        self.send_header('Content-Type', 'application/json')\n"
        "        self.send_header('Content-Length', str(len(body)))\n"
        "        self.end_headers()\n"
        "        try: self.wfile.write(body)\n"
        "        except BrokenPipeError: pass\n"
        "    def log_message(self, *a): pass\n"
        "ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)\n"
        "ctx.load_cert_chain(sys.argv[1], sys.argv[2])\n"
        "srv = HTTPServer(('127.0.0.1', 443), H)\n"
        "srv.socket = ctx.wrap_socket(srv.socket, server_side=True)\n"
        "srv.serve_forever()\n"
    )
    os.environ[HARNESS_TMP_ENV] = str(tmp)
    os.environ[SERVER_A_ENV] = server_a
    os.environ["MTXDB_WORKER_TLS_CERT"] = str(cert)
    os.environ["MTXDB_WORKER_TLS_KEY"] = str(key)
    script = (
        'mount --bind "$' + HARNESS_TMP_ENV + '/hosts" /etc/hosts && '
        'mount --bind "$' + HARNESS_TMP_ENV + '/nsswitch.conf" /etc/nsswitch.conf && '
        "ip link set lo up && "
        '{ python3 "$' + HARNESS_TMP_ENV + '/wellknown.py" '
        '"$MTXDB_WORKER_TLS_CERT" "$MTXDB_WORKER_TLS_KEY" '
        '"$' + SERVER_A_ENV + ':8448" >/dev/null 2>&1 & '
        'echo $! > "$' + HARNESS_TMP_ENV + '/wellknown.pid"; } && '
        'exec unshare --map-user="$0" --map-group="$1" "${@:2}"'
    )
    ids = [str(os.getuid()), str(os.getgid())]
    command = [
        "unshare",
        "-rn",
        "-m",
        "bash",
        "-c",
        script,
        *ids,
        sys.executable,
        *sys.argv,
    ]
    os.execvpe("unshare", command, {**os.environ, INSIDE: "1"})


# ---------------------------------------------------------------------------
# Small local helpers
# ---------------------------------------------------------------------------


def server_errors(log: str) -> list[str]:
    """Error lines in a Synapse log that the test did not cause itself.

    Stopping a server drops its Redis connection, and replication commands still
    queued on it then fail. Leave those out, but only after a SIGTERM and before
    the next start.
    """
    lines = log.splitlines()
    errors = []
    stopping = False
    for i, line in enumerate(lines):
        if "Received SIGTERM, shutting down" in line:
            stopping = True
        elif "Synapse now listening on" in line:
            stopping = False
        if " ERROR " not in line and " CRITICAL " not in line:
            continue
        if stopping and "Background process 'send-cmd' threw" in line:
            # The exception is the first line after the traceback's indented ones.
            rest = (x for x in lines[i + 2 :] if not x.startswith(" "))
            if next(rest, "") == "txredisapi.ConnectionError: Lost connection":
                continue
        errors.append(line)
    return errors


class FakeRedis:
    """Enough of RESP for txredisapi pub/sub and Synapse's external cache."""

    def __init__(self, port: int) -> None:
        self.store: dict[bytes, bytes] = {}
        self.lock = threading.Lock()
        self.clients: dict[socket.socket, set[bytes]] = {}
        self.commands: dict[str, int] = {}
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(("127.0.0.1", port))
        self.server.listen(100)
        self.running = True
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while self.running:
            try:
                conn, _ = self.server.accept()
            except OSError:
                return
            threading.Thread(target=self._client, args=(conn,), daemon=True).start()

    @staticmethod
    def _read_command(f: Any) -> list[bytes] | None:
        first = f.readline()
        if not first:
            return None
        if first[:1] == b"*":
            n = int(first[1:].strip())
            args: list[bytes] = []
            for _ in range(n):
                hdr = f.readline()
                if hdr[:1] != b"$":
                    raise ValueError(f"bad RESP bulk header: {hdr!r}")
                length = int(hdr[1:].strip())
                data = f.read(length)
                f.read(2)
                args.append(data)
            return args
        return first.strip().split()

    @staticmethod
    def _bulk(data: bytes) -> bytes:
        return b"$%d\r\n%s\r\n" % (len(data), data)

    @classmethod
    def _array(cls, items: list[Any]) -> bytes:
        out = b"*%d\r\n" % len(items)
        for item in items:
            if isinstance(item, int):
                out += b":%d\r\n" % item
            elif isinstance(item, bytes):
                out += cls._bulk(item)
            else:
                out += cls._bulk(str(item).encode())
        return out

    def _client(self, conn: socket.socket) -> None:
        f = conn.makefile("rb")
        subscribed: set[bytes] = set()
        with self.lock:
            self.clients[conn] = subscribed
        try:
            while True:
                try:
                    args = self._read_command(f)
                except EOFError:
                    break
                if args is None:
                    break
                cmd = args[0].upper().decode("ascii", "replace")
                with self.lock:
                    self.commands[cmd] = self.commands.get(cmd, 0) + 1
                if cmd == "PING":
                    conn.sendall(b"+PONG\r\n")
                elif cmd == "QUIT":
                    conn.sendall(b"+OK\r\n")
                    break
                elif cmd in ("AUTH", "SELECT"):
                    conn.sendall(b"+OK\r\n")
                elif cmd == "SET":
                    with self.lock:
                        self.store[args[1]] = args[2]
                    conn.sendall(b"+OK\r\n")
                elif cmd == "GET":
                    with self.lock:
                        value = self.store.get(args[1])
                    conn.sendall(b"$-1\r\n" if value is None else self._bulk(value))
                elif cmd == "DEL":
                    removed = 0
                    with self.lock:
                        for key in args[1:]:
                            if self.store.pop(key, None) is not None:
                                removed += 1
                    conn.sendall(b":%d\r\n" % removed)
                elif cmd == "INFO":
                    conn.sendall(self._bulk(b"redis_version:7.0.0\r\n"))
                elif cmd == "SUBSCRIBE":
                    channels = args[1:]
                    with self.lock:
                        subscribed.update(channels)
                    for channel in channels:
                        conn.sendall(
                            self._array([b"subscribe", channel, len(subscribed)])
                        )
                elif cmd in ("PSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE"):
                    conn.sendall(
                        self._array(
                            [cmd.lower().encode(), args[1] if len(args) > 1 else b"", 0]
                        )
                    )
                elif cmd == "PUBLISH":
                    channel, message = args[1], args[2]
                    payload = self._array([b"message", channel, message])
                    with self.lock:
                        targets = [
                            client
                            for client, subs in list(self.clients.items())
                            if channel in subs
                        ]
                    sent = 0
                    for client in targets:
                        try:
                            client.sendall(payload)
                            sent += 1
                        except OSError:
                            pass
                    conn.sendall(b":%d\r\n" % sent)
                else:
                    conn.sendall(b"-ERR unknown command\r\n")
        except Exception as exc:
            print(f"fake redis client error: {exc!r}", flush=True)
        finally:
            with self.lock:
                self.clients.pop(conn, None)
            try:
                conn.close()
            except OSError:
                pass

    def stop(self) -> None:
        self.running = False
        try:
            self.server.close()
        except OSError:
            pass
        with self.lock:
            sockets = list(self.clients)
        for conn in sockets:
            try:
                conn.close()
            except OSError:
                pass


class Proc:
    def __init__(
        self,
        name: str,
        work: Path,
        config: dict[str, Any],
        module: str,
        port: int,
        env: dict[str, str],
    ) -> None:
        self.name = name
        self.work = work
        self.port = port
        self.log_path = work / f"{name}.log"
        self.out_path = work / f"{name}.out"
        self.config_path = work / f"{name}.yaml"
        self.config_path.write_text(json.dumps(config, indent=2))
        self.out = self.out_path.open("a")
        self.process = subprocess.Popen(
            [sys.executable, "-m", module, "-c", str(self.config_path)],
            cwd=REPO,
            env=env,
            stdout=self.out,
            stderr=self.out,
        )

    def wait_ready(self, timeout: float = 240) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.process.poll() is not None:
                out = self.out_path.read_text(errors="replace")[-5000:]
                log = (
                    self.log_path.read_text(errors="replace")[-5000:]
                    if self.log_path.exists()
                    else ""
                )
                raise RuntimeError(f"{self.name} exited:\n{out}\n--- log ---\n{log}")
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{self.port}/_matrix/client/versions",
                    timeout=5,
                ) as response:
                    if response.status == 200:
                        return
            except Exception:
                time.sleep(0.5)
        raise RuntimeError(f"{self.name} did not become ready")

    def wait_log(self, needle: str, timeout: float = 120) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(
                    f"{self.name} exited while waiting for log {needle!r}"
                )
            if self.log_path.exists() and needle in self.log_path.read_text(
                errors="replace"
            ):
                return
            time.sleep(0.25)
        raise RuntimeError(f"{self.name} did not log {needle!r}")

    def stop(self) -> None:
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=90)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=30)
        self.out.close()

    def kill(self) -> None:
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=30)
        self.out.close()


def make_log(work: Path, name: str) -> str:
    path = work / f"{name}-log.yaml"
    path.write_text(
        json.dumps(
            {
                "version": 1,
                "disable_existing_loggers": False,
                "formatters": {
                    "plain": {
                        "format": "%(asctime)s %(levelname)s %(name)s %(message)s"
                    }
                },
                "handlers": {
                    "file": {
                        "class": "logging.FileHandler",
                        "filename": str(work / f"{name}.log"),
                        "formatter": "plain",
                    }
                },
                "root": {"level": "INFO", "handlers": ["file"]},
            }
        )
    )
    return str(path)


def http(
    base: str,
    method: str,
    path: str,
    token: str | None = None,
    body: Any = None,
    timeout: float = 300,
) -> Any:
    data = None if body is None else json.dumps(body).encode()
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    request = urllib.request.Request(base + path, data, headers, method=method)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def http_status(
    base: str,
    method: str,
    path: str,
    token: str | None = None,
    body: Any = None,
    timeout: float = 60,
) -> tuple[int, Any]:
    try:
        return 200, http(base, method, path, token, body, timeout)
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = raw.decode(errors="replace")
        return error.code, parsed


def wait_until(
    predicate: Any,
    timeout: float = 90,
    interval: float = 0.25,
    description: str = "condition",
) -> Any:
    deadline = time.time() + timeout
    last: Any = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise TimeoutError(f"timed out waiting for {description}; last={last!r}")


def register_admin(
    base: str, secret: str, username: str, server_name: str
) -> tuple[str, str]:
    nonce = http(base, "GET", f"{ADMIN}/register")["nonce"]
    password = secrets.token_hex()
    message = "\0".join([nonce, username, password, "admin"]).encode()
    mac = hmac.new(secret.encode(), message, hashlib.sha1).hexdigest()
    body = {
        "nonce": nonce,
        "username": username,
        "password": password,
        "admin": True,
        "mac": mac,
    }
    result = http(base, "POST", f"{ADMIN}/register", body=body)
    return result["access_token"], f"@{username}:{server_name}"


def login_as(base: str, admin_token: str, user_id: str) -> str:
    return http(
        base,
        "POST",
        f"{ADMIN}/users/{quote(user_id)}/login",
        admin_token,
        {},
    )["access_token"]


def parse_collection_lifecycle(path: Path) -> dict[str, Any]:
    raw = path.read_bytes()
    if len(raw) < 16 or raw[:8] != b"MTXLIFE1":
        return {"entries": {}, "deleted": [], "error": "bad lifecycle header"}
    if zlib.crc32(raw[:-4]) & 0xFFFFFFFF != int.from_bytes(raw[-4:], "little"):
        return {"entries": {}, "deleted": [], "error": "bad lifecycle checksum"}
    count = int.from_bytes(raw[8:12], "little")
    if len(raw) != 12 + count * 21 + 4:
        return {"entries": {}, "deleted": [], "error": "bad lifecycle length"}
    entries: dict[str, Any] = {}
    for i in range(count):
        offset = 12 + i * 21
        collection = raw[offset : offset + 16].hex()
        floor = int.from_bytes(raw[offset + 16 : offset + 20], "little")
        state_byte = raw[offset + 20]
        entries[collection] = {
            "floor": floor,
            "state": "deleted" if state_byte == 1 else "live",
        }
    return {
        "entries": entries,
        "deleted": sorted(
            collection
            for collection, entry in entries.items()
            if entry["state"] == "deleted"
        ),
    }


def ledger_state(store: Path) -> dict[str, Any]:
    state: dict[str, Any] = {}
    for pool in ("mtpl-event", "mtpl-state", "mtpl-srvinfo"):
        path = store / pool / "collection.lifecycle"
        if path.exists():
            parsed = parse_collection_lifecycle(path)
            state[pool] = {
                "exists": True,
                "bytes": path.stat().st_size,
                "entries": parsed["entries"],
                "deleted": parsed["deleted"],
            }
            if "error" in parsed:
                state[pool]["error"] = parsed["error"]
        else:
            state[pool] = {
                "exists": False,
                "bytes": None,
                "entries": {},
                "deleted": [],
            }
    wal = store / "wal.bin"
    state["wal_bytes"] = wal.stat().st_size if wal.exists() else None
    return state


def pg_query(host: Path, dbname: str, sql: str, *args: Any) -> list[tuple]:
    conn = psycopg2.connect(user="test", dbname=dbname, host=str(host))
    try:
        with conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()
    finally:
        conn.close()


def summarize_ms(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"count": 0}
    ordered = sorted(values)

    def pct(p: float) -> float:
        index = min(len(ordered) - 1, int(round((len(ordered) - 1) * p)))
        return ordered[index]

    return {
        "count": len(ordered),
        "mean_ms": round(mean(ordered), 3),
        "p50_ms": round(pct(0.50), 3),
        "p95_ms": round(pct(0.95), 3),
        "max_ms": round(ordered[-1], 3),
    }


# ---------------------------------------------------------------------------
# Helper process modes (run before isolate() in the child)
# ---------------------------------------------------------------------------


def status_helper_main(argv: list[str]) -> None:
    store, ids_path, iterations = argv[0], Path(argv[1]), int(argv[2])
    ids = json.loads(ids_path.read_text())
    from synapse.storage.databases.main.embedded_event_status import (
        get_event_statuses,
    )
    from synapse.synapse_rust import mtxdb_engine

    mtxdb_engine.open_client_read_only(store)
    print("READY", flush=True)
    line = sys.stdin.readline()
    if line.strip() != "go":
        return
    timings = []
    for index in range(iterations):
        started = time.perf_counter()
        found = get_event_statuses(ids)
        elapsed = time.perf_counter() - started
        timings.append(
            {
                "iteration": index,
                "seconds": round(elapsed, 6),
                "requested": len(ids),
                "returned": len(found),
            }
        )
    print(json.dumps({"timings": timings}), flush=True)
    mtxdb_engine.close_client(durable=False)


def sync_helper_main(argv: list[str]) -> None:
    store = argv[0]
    from synapse.synapse_rust import mtxdb_engine

    mtxdb_engine.open_client(store)
    mtxdb_engine.sync()
    mtxdb_engine.checkpoint_all()
    mtxdb_engine.close_client(durable=True)
    print("SYNCED", flush=True)


def readonly_probe_main(argv: list[str]) -> None:
    """A long-lived read-only handle, like a worker's mtxdb handle.

    It opens before the purge and keeps the same handle across the writer's
    sync/recheckpoint/WAL reclaim, then answers production read probes.
    """
    store = argv[0]
    from synapse.storage.databases.main.embedded_event_edges import (
        get_event_edges_backward_batch,
    )
    from synapse.storage.databases.main.embedded_event_json import (
        get_event_json_batch,
    )
    from synapse.storage.databases.main.embedded_event_status import (
        get_event_statuses,
    )
    from synapse.synapse_rust import mtxdb_engine

    mtxdb_engine.open_client_read_only(store)
    print("READY", flush=True)
    for line in sys.stdin:
        command = line.strip()
        if command == "exit":
            break
        if not command.startswith("probe "):
            print(json.dumps({"error": f"unknown command {command!r}"}), flush=True)
            continue
        ids_path = Path(command.split(" ", 1)[1])
        ids = json.loads(ids_path.read_text())
        bodies = get_event_json_batch("mtxdb", ids)
        statuses = get_event_statuses(ids)
        edges = get_event_edges_backward_batch(ids)
        print(
            json.dumps(
                {
                    "bodies": sorted(bodies),
                    "statuses": sorted(statuses),
                    "edges": sorted(edges),
                }
            ),
            flush=True,
        )
    mtxdb_engine.close_client(durable=False)


# ---------------------------------------------------------------------------
# Main test
# ---------------------------------------------------------------------------


class Harness:
    def __init__(
        self,
        work: Path,
        store: Path,
        dump: Path,
        server_a: str,
        mtxdb_cli: Path | None,
        keep: bool,
        allow_partial_state: bool = True,
        accept_unverifiable_migrated_events: bool = False,
    ) -> None:
        self.work = work
        self.source_store = store
        self.source_dump = dump
        self.server_a = server_a
        self.mtxdb_cli = mtxdb_cli
        self.keep = keep
        self.allow_partial_state = allow_partial_state
        self.accept_unverifiable_migrated_events = accept_unverifiable_migrated_events
        self.problems: list[str] = []
        self.observations: dict[str, Any] = {}
        self.master: Proc | None = None
        self.worker: Proc | None = None
        self.peer: Proc | None = None
        self.probe: subprocess.Popen[str] | None = None
        self.redis: FakeRedis | None = None
        self.database: Database | None = None
        self.env: dict[str, str] = {}
        self.worker_token = ""
        self.master_token = ""

    def problem(self, text: str) -> None:
        self.problems.append(text)
        print(f"PROBLEM {text}", flush=True)

    # -- process management -------------------------------------------------

    def _proc(self, name: str, config: dict[str, Any], module: str, port: int) -> Proc:
        return Proc(name, self.work, config, module, port, self.env)

    def start_master_a(self) -> None:
        self.master = self._proc(
            "a-master", self.master_a_cfg, "synapse.app.homeserver", MASTER_PORT
        )
        self.master.wait_ready()
        self.master.wait_log("REPLICATE successfully sent")

    def start_worker_a(self) -> None:
        self.worker = self._proc(
            "a-worker1", self.worker_a_cfg, "synapse.app.generic_worker", WORKER_PORT
        )
        self.worker.wait_ready()
        self.worker.wait_log("REPLICATE successfully sent")

    def start_peer_b(self) -> None:
        self.peer = self._proc(
            "b-master", self.peer_b_cfg, "synapse.app.homeserver", PEER_CLIENT_PORT
        )
        self.peer.wait_ready()

    # -- query helpers ------------------------------------------------------

    def q_a(self, sql: str, *args: Any) -> list[tuple]:
        assert self.database is not None
        return self.database.query(sql, *args)

    def q_b(self, sql: str, *args: Any) -> list[tuple]:
        return pg_query(self.work, "remote", sql, *args)

    # -- setup --------------------------------------------------------------

    def setup(self) -> None:
        print(f"work directory: {self.work}", flush=True)
        os.umask(0o077)
        shutil.copytree(self.source_store, self.work / "mtxdb-a")
        self.database = Database(self.work, self.source_dump.resolve())
        accept_ids: list[str] = []
        if self.accept_unverifiable_migrated_events:
            accept_ids = [
                row[0]
                for row in self.database.query(
                    "SELECT event_id FROM events ORDER BY stream_ordering"
                )
            ]
        conn = psycopg2.connect(user="test", dbname="postgres", host=str(self.work))
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("CREATE DATABASE remote TEMPLATE template0")
        conn.close()

        self.redis = FakeRedis(REDIS_PORT)
        key_a = self.work / "a.signing.key"
        key_b = self.work / "b.signing.key"
        for key in (key_a, key_b):
            subprocess.run(
                [
                    sys.executable,
                    str(REPO / "synapse/_scripts/generate_signing_key.py"),
                    "-o",
                    str(key),
                ],
                check=True,
            )
        cert = Path(os.environ["MTXDB_WORKER_TLS_CERT"])
        tls_key = Path(os.environ["MTXDB_WORKER_TLS_KEY"])
        secret_a = secrets.token_hex()
        secret_b = secrets.token_hex()
        self.secret_a = secret_a
        self.secret_b = secret_b
        common_a = {
            "server_name": self.server_a,
            "report_stats": False,
            "signing_key_path": str(key_a),
            "media_store_path": str(self.work / "media-a"),
            "registration_shared_secret": secret_a,
            "macaroon_secret_key": secrets.token_hex(),
            "trusted_key_servers": [],
            "send_federation": True,
            "start_pushers": False,
            "federation_verify_certificates": False,
            "federation_domain_whitelist": [self.server_a, PEER_SERVER],
            "federation_ip_range_blacklist": [],
            "embedded_db": {"engine": "mtxdb", "path": str(self.work / "mtxdb-a")},
            "database": {"name": "psycopg2", "args": self.database.args},
            "rc_message": {"per_second": 1000, "burst_count": 1000},
            "redis": {"enabled": True, "host": "127.0.0.1", "port": REDIS_PORT},
            "instance_map": {
                "main": {"host": "127.0.0.1", "port": MASTER_REPLICATION_PORT},
                "worker1": {"host": "127.0.0.1", "port": WORKER_REPLICATION_PORT},
            },
            "stream_writers": {"events": ["master"]},
            "tls_certificate_path": str(cert),
            "tls_private_key_path": str(tls_key),
        }
        (self.work / "media-a").mkdir(exist_ok=True)
        self.master_a_cfg = {
            **common_a,
            "log_config": make_log(self.work, "a-master"),
            "pid_file": str(self.work / "a-master.pid"),
            "listeners": [
                {
                    "port": MASTER_PORT,
                    "bind_addresses": ["127.0.0.1"],
                    "type": "http",
                    "resources": [{"names": ["client"]}],
                },
                {
                    "port": FEDERATION_A_PORT,
                    "bind_addresses": ["127.0.0.1"],
                    "type": "http",
                    "tls": True,
                    "resources": [{"names": ["federation"]}],
                },
                {
                    "port": MASTER_REPLICATION_PORT,
                    "bind_addresses": ["127.0.0.1"],
                    "type": "http",
                    "resources": [{"names": ["replication"]}],
                },
            ],
        }
        self.worker_a_cfg = {
            **common_a,
            "worker_app": "synapse.app.generic_worker",
            "worker_name": "worker1",
            "worker_log_config": make_log(self.work, "a-worker1"),
            "worker_listeners": [
                {
                    "port": WORKER_PORT,
                    "bind_addresses": ["127.0.0.1"],
                    "type": "http",
                    "resources": [{"names": ["client"]}],
                },
                {
                    "port": WORKER_REPLICATION_PORT,
                    "bind_addresses": ["127.0.0.1"],
                    "type": "http",
                    "resources": [{"names": ["replication"]}],
                },
            ],
        }
        (self.work / "media-b").mkdir(exist_ok=True)
        self.peer_b_cfg = {
            "server_name": PEER_SERVER,
            "public_baseurl": f"https://{PEER_SERVER}/",
            "report_stats": False,
            "signing_key_path": str(key_b),
            "media_store_path": str(self.work / "media-b"),
            "registration_shared_secret": secret_b,
            "macaroon_secret_key": secrets.token_hex(),
            "trusted_key_servers": [],
            "send_federation": True,
            "start_pushers": False,
            "federation_verify_certificates": False,
            "federation_domain_whitelist": [self.server_a, PEER_SERVER],
            "federation_ip_range_blacklist": [],
            "embedded_db": {"engine": "mtxdb", "path": str(self.work / "mtxdb-b")},
            "database": {
                "name": "psycopg2",
                "args": {"user": "test", "dbname": "remote", "host": str(self.work)},
            },
            "rc_message": {"per_second": 1000, "burst_count": 1000},
            "federation": {
                "allow_partial_state": self.allow_partial_state,
                "accept_unverifiable_event_ids": accept_ids,
            },
            "tls_certificate_path": str(cert),
            "tls_private_key_path": str(tls_key),
            "log_config": make_log(self.work, "b-master"),
            "pid_file": str(self.work / "b-master.pid"),
            "listeners": [
                {
                    "port": PEER_CLIENT_PORT,
                    "bind_addresses": ["127.0.0.1"],
                    "type": "http",
                    "resources": [{"names": ["client"]}],
                },
                {
                    "port": FEDERATION_B_PORT,
                    "bind_addresses": ["127.0.0.1"],
                    "type": "http",
                    "tls": True,
                    "resources": [{"names": ["federation"]}],
                },
            ],
        }
        self.env = dict(os.environ)
        # These override the config file, so A and B would share one store.
        self.env.pop("SYNAPSE_EMBEDDED_DB_PATH", None)
        self.env.pop("SYNAPSE_MTXDB_PATH", None)
        self.base_a = f"http://127.0.0.1:{MASTER_PORT}"
        self.base_w = f"http://127.0.0.1:{WORKER_PORT}"
        self.base_b = f"http://127.0.0.1:{PEER_CLIENT_PORT}"

        print("starting A master", flush=True)
        self.start_master_a()
        self.master_token, self.alice = register_admin(
            self.base_a, self.secret_a, "alice", self.server_a
        )
        print("starting A worker", flush=True)
        self.start_worker_a()
        print("starting peer B", flush=True)
        self.start_peer_b()
        self.peer_token, self.bob = register_admin(
            self.base_b, self.secret_b, "bob", PEER_SERVER
        )

    # -- verification and measurements -------------------------------------

    def verify_worker_migrated(self) -> None:
        print("checking worker state against SQL for migrated rooms", flush=True)
        rows = self.q_a(
            "SELECT room_id FROM events WHERE NOT outlier GROUP BY 1 ORDER BY count(*)"
        )
        checked = 0
        skipped: list[str] = []
        for (room_id,) in rows:
            members = self.q_a(
                "SELECT user_id FROM local_current_membership JOIN users ON name = user_id"
                " WHERE room_id = %s AND membership = 'join' AND deactivated = 0"
                " AND appservice_id IS NULL ORDER BY user_id",
                room_id,
            )
            if not members:
                skipped.append(room_id)
                continue
            token = login_as(self.base_a, self.master_token, members[0][0])
            status, state = http_status(
                self.base_w, "GET", f"{CLIENT}/rooms/{quote(room_id)}/state", token
            )
            if status != 200:
                self.problem(f"worker state {room_id}: HTTP {status} {state}")
                continue
            expected = {
                row[0]
                for row in self.q_a(
                    "SELECT event_id FROM current_state_events WHERE room_id = %s",
                    room_id,
                )
            }
            served = {event["event_id"] for event in state}
            if served != expected:
                missing = expected - served
                extra = served - expected
                self.problem(
                    f"worker state {room_id}: {len(missing)} missing, "
                    f"{len(extra)} extra"
                )
            else:
                checked += 1
        self.observations["migrated_worker_rooms_checked"] = checked
        self.observations["migrated_worker_rooms_skipped_no_local_member"] = skipped
        print(f"worker state matched in {checked} rooms", flush=True)

    def load_and_status_measurements(self, load_room: str) -> None:
        print("measuring worker reads and status reads under write load", flush=True)
        largest = self.q_a(
            "SELECT room_id FROM events WHERE NOT outlier GROUP BY 1"
            " ORDER BY count(*) DESC LIMIT 1"
        )[0][0]
        member = self.q_a(
            "SELECT user_id FROM local_current_membership JOIN users ON name = user_id"
            " WHERE room_id = %s AND membership = 'join' AND deactivated = 0"
            " AND appservice_id IS NULL ORDER BY user_id LIMIT 1",
            largest,
        )[0][0]
        member_token = login_as(self.base_a, self.master_token, member)
        event_ids = [
            row[0]
            for row in self.q_a(
                "SELECT event_id FROM events WHERE room_id = %s"
                " ORDER BY stream_ordering",
                largest,
            )
        ]
        sample_event = self.q_a(
            "SELECT event_id FROM events WHERE room_id = %s AND NOT outlier"
            " AND rejection_reason IS NULL ORDER BY stream_ordering DESC LIMIT 1",
            largest,
        )[0][0]
        ids_path = self.work / "status-ids.json"
        ids_path.write_text(json.dumps(event_ids))

        status_iterations = 5
        helper = subprocess.Popen(
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--status-helper",
                str(self.work / "mtxdb-a"),
                str(ids_path),
                str(status_iterations),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=self.env,
        )
        assert helper.stdout is not None and helper.stdin is not None
        ready = helper.stdout.readline().strip()
        if ready != "READY":
            error = helper.stderr.read() if helper.stderr else ""
            raise RuntimeError(f"status helper failed to start: {ready!r} {error}")

        stop = threading.Event()
        started = threading.Event()
        write_times: list[float] = []
        write_errors: list[str] = []
        get_times: list[float] = []
        get_errors: list[str] = []
        msg_times: list[float] = []
        msg_errors: list[str] = []

        def writer(worker_index: int) -> None:
            started.wait()
            counter = 0
            while not stop.is_set():
                txn = f"load-{worker_index}-{counter}-{secrets.token_hex(2)}"
                started_at = time.perf_counter()
                status, result = http_status(
                    self.base_a,
                    "PUT",
                    f"{CLIENT}/rooms/{quote(load_room)}/send/m.room.message/{txn}",
                    self.master_token,
                    {"msgtype": "m.text", "body": f"load {txn}"},
                    timeout=120,
                )
                elapsed = (time.perf_counter() - started_at) * 1000
                if status == 200:
                    write_times.append(elapsed)
                else:
                    write_errors.append(f"HTTP {status}: {str(result)[:120]}")
                counter += 1

        def worker_get() -> None:
            started.wait()
            while not stop.is_set():
                started_at = time.perf_counter()
                status, result = http_status(
                    self.base_w,
                    "GET",
                    f"{CLIENT}/rooms/{quote(largest)}/event/{quote(sample_event)}",
                    member_token,
                    timeout=120,
                )
                elapsed = (time.perf_counter() - started_at) * 1000
                if status == 200:
                    get_times.append(elapsed)
                else:
                    get_errors.append(f"HTTP {status}: {str(result)[:120]}")

        def worker_messages() -> None:
            started.wait()
            while not stop.is_set():
                started_at = time.perf_counter()
                status, result = http_status(
                    self.base_w,
                    "GET",
                    f"{CLIENT}/rooms/{quote(largest)}/messages?dir=b&limit=50",
                    member_token,
                    timeout=120,
                )
                elapsed = (time.perf_counter() - started_at) * 1000
                if status == 200:
                    msg_times.append(elapsed)
                else:
                    msg_errors.append(f"HTTP {status}: {str(result)[:120]}")

        writers = [
            threading.Thread(target=writer, args=(i,), daemon=True) for i in range(4)
        ]
        readers = [
            threading.Thread(target=worker_get, daemon=True),
            threading.Thread(target=worker_messages, daemon=True),
        ]
        for thread in [*writers, *readers]:
            thread.start()
        started.set()
        helper.stdin.write("go\n")
        helper.stdin.flush()
        duration = 12.0
        time.sleep(duration)
        stop.set()
        for thread in [*writers, *readers]:
            thread.join(timeout=120)
        stdout, stderr = helper.communicate(timeout=120)
        if helper.returncode != 0:
            raise RuntimeError(f"status helper exited {helper.returncode}: {stderr}")
        status_data = json.loads(stdout.strip().splitlines()[-1])
        status_seconds = [entry["seconds"] * 1000 for entry in status_data["timings"]]
        self.observations["load_test"] = {
            "duration_seconds": duration,
            "write_count": len(write_times),
            "write_errors": len(write_errors),
            "write_first_errors": write_errors[:3],
            "write_latency": summarize_ms(write_times),
            "worker_get_latency": summarize_ms(get_times),
            "worker_get_errors": len(get_errors),
            "worker_get_first_errors": get_errors[:3],
            "worker_messages_latency": summarize_ms(msg_times),
            "worker_messages_errors": len(msg_errors),
            "worker_messages_first_errors": msg_errors[:3],
            "status_room": largest,
            "status_event_count": len(event_ids),
            "status_iterations": status_iterations,
            "status_read_latency": summarize_ms(status_seconds),
            "status_timings": status_data["timings"],
        }
        for label, errors in (
            ("write", write_errors),
            ("worker get", get_errors),
            ("worker messages", msg_errors),
        ):
            if errors:
                self.problem(f"load test {label} errors: {errors[0]}")
        if not write_times:
            self.problem("load test produced no writes")
        if not get_times or not msg_times:
            self.problem("load test produced no worker reads")
        print(
            "load test: writes=%d worker_get=%d worker_messages=%d status=%d"
            % (len(write_times), len(get_times), len(msg_times), len(status_seconds)),
            flush=True,
        )

    # -- WAL reclaim on a running server -----------------------------------

    def verify_running_reclaim(self) -> None:
        """The running master must shrink the WAL by itself under writes.

        The purge scenario also reclaims the WAL, but only after stopping the
        master, which would hide a server that never reclaims: its WAL grows to
        256 MiB and then every write fails.
        """
        print("writing until the running master reclaims its WAL", flush=True)
        room = http(
            self.base_a,
            "POST",
            f"{CLIENT}/createRoom",
            self.master_token,
            {"preset": "private_chat", "name": "worker WAL test"},
        )["room_id"]
        wal = self.work / "mtxdb-a" / "wal.bin"
        stop = threading.Event()
        errors: list[str] = []
        sent: list[str] = []

        def writer() -> None:
            while not stop.is_set():
                status, result = http_status(
                    self.base_a,
                    "PUT",
                    f"{CLIENT}/rooms/{quote(room)}/send/m.room.message/"
                    f"{secrets.token_hex(8)}",
                    self.master_token,
                    # Close to the 64 KiB event limit.
                    {"msgtype": "m.text", "body": secrets.token_hex(28000)},
                    timeout=60,
                )
                if status == 200:
                    sent.append(result["event_id"])
                else:
                    errors.append(f"HTTP {status}: {str(result)[:120]}")
                    time.sleep(0.1)

        writers = [threading.Thread(target=writer, daemon=True) for _ in range(6)]
        for thread in writers:
            thread.start()
        peak = last = wal.stat().st_size
        shrank = False
        deadline = time.monotonic() + 180
        # Give up well below the 256 MiB cap, where requests start to hang.
        while (
            not shrank
            and not errors
            and peak < 192 << 20
            and time.monotonic() < deadline
        ):
            time.sleep(0.25)
            size = wal.stat().st_size
            peak = max(peak, size)
            # Only a reclaim of a WAL that passed the 64 MiB trigger counts.
            shrank = peak > 64 << 20 and size < last // 2
            last = size
        stop.set()
        for thread in writers:
            thread.join(timeout=120)
        self.observations["running_reclaim"] = {
            "messages": len(sent),
            "errors": errors[:3],
            "wal_peak_bytes": peak,
            "wal_bytes_after": wal.stat().st_size,
        }
        print(
            f"running reclaim: {json.dumps(self.observations['running_reclaim'])}",
            flush=True,
        )
        if errors:
            self.problem(f"writes failed while the WAL grew: {errors[0]}")
        if not shrank:
            # Nothing after this is worth running: the WAL is about to fill up.
            raise RuntimeError(
                f"running master never reclaimed its WAL (peak {peak} bytes)"
            )
        for event_id in (sent[0], sent[-1]) if sent else ():
            status, body = http_status(
                self.base_w,
                "GET",
                f"{CLIENT}/rooms/{quote(room)}/event/{quote(event_id)}",
                self.master_token,
            )
            if status != 200:
                self.problem(f"worker lost {event_id} after the reclaim: {status}")

    # -- purge/rejoin scenario ---------------------------------------------

    def run_rejoin_scenario(self) -> None:
        assert (
            self.master is not None
            and self.worker is not None
            and self.peer is not None
        )
        store = self.work / "mtxdb-a"
        ledger_before = ledger_state(store)
        self.observations["ledger"] = {"before": ledger_before}
        print(f"ledger before: {json.dumps(ledger_before)}", flush=True)
        if any(
            ledger_before[pool]["deleted"]
            for pool in ("mtpl-event", "mtpl-state", "mtpl-srvinfo")
        ):
            self.problem("converted store unexpectedly has deleted collections")

        # Create a local room and write old messages before B joins, so B can
        # never hand those messages back later.
        created = http(
            self.base_a,
            "POST",
            f"{CLIENT}/createRoom",
            self.master_token,
            {"preset": "public_chat", "name": "worker purge rejoin test"},
        )
        room_id = created["room_id"]
        old_events: list[str] = []
        for index in range(5):
            event = http(
                self.base_a,
                "PUT",
                f"{CLIENT}/rooms/{quote(room_id)}/send/m.room.message/old-{index}",
                self.master_token,
                {"msgtype": "m.text", "body": f"old local message {index}"},
            )
            old_events.append(event["event_id"])
        status, body = http_status(
            self.base_w,
            "GET",
            f"{CLIENT}/rooms/{quote(room_id)}/event/{quote(old_events[0])}",
            self.master_token,
        )
        if status != 200:
            self.problem(f"worker could not read pre-purge event: {status} {body}")
        self.observations["rejoin_room"] = {
            "room_id": room_id,
            "old_event_ids": old_events,
        }
        # Start the long-lived read-only probe now, before the purge.
        sample_event = self.q_a(
            "SELECT event_id FROM events WHERE room_id != %s AND NOT outlier"
            " AND rejection_reason IS NULL AND type = 'm.room.message'"
            " ORDER BY stream_ordering DESC LIMIT 1",
            room_id,
        )[0][0]
        probe_ids_path = self.work / "probe-ids.json"
        probe_ids_path.write_text(json.dumps([*old_events, sample_event]))
        self.probe = subprocess.Popen(
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--readonly-probe",
                str(self.work / "mtxdb-a"),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=self.env,
        )
        assert self.probe.stdout is not None and self.probe.stdin is not None
        if self.probe.stdout.readline().strip() != "READY":
            error = self.probe.stderr.read() if self.probe.stderr else ""
            raise RuntimeError(f"read-only probe failed to start: {error}")
        self.observations["rejoin_room"]["probe_sample_event"] = sample_event

        # B joins A's public room; state only, no old messages.
        status, body = http_status(
            self.base_b,
            "POST",
            f"{CLIENT}/join/{quote(room_id)}?server_name={quote(self.server_a)}",
            self.peer_token,
            {},
        )
        if status != 200:
            raise RuntimeError(f"peer B could not join A room: {status} {body}")
        wait_until(
            lambda: self.q_b(
                "SELECT membership FROM local_current_membership"
                " WHERE room_id=%s AND user_id=%s",
                room_id,
                self.bob,
            )
            == [("join",)],
            description="peer B joined room",
        )
        old_on_b = self.q_b(
            "SELECT count(*) FROM events WHERE event_id = ANY(%s)", old_events
        )[0][0]
        self.observations["rejoin_room"]["old_event_count_on_peer"] = old_on_b
        if old_on_b:
            self.problem("peer B unexpectedly has old A-only messages")

        # Give B permission to invite after A's user leaves.
        status, admin_state = http_status(
            self.base_a,
            "GET",
            f"{ADMIN}/rooms/{quote(room_id)}/state",
            self.master_token,
        )
        if status != 200:
            raise RuntimeError(f"could not read room state: {status} {admin_state}")
        power_event = next(
            event
            for event in admin_state["state"]
            if event["type"] == "m.room.power_levels"
        )
        power_content = dict(power_event["content"])
        users = dict(power_content.get("users", {}))
        # This fork forbids listing the room creator (they always have 100).
        users.pop(self.alice, None)
        users[self.bob] = 100
        power_content["users"] = users
        status, body = http_status(
            self.base_a,
            "PUT",
            f"{CLIENT}/rooms/{quote(room_id)}/state/m.room.power_levels/",
            self.master_token,
            power_content,
        )
        if status != 200:
            raise RuntimeError(
                f"power levels update failed: {status} {body}; content={power_content}"
            )
        wait_until(
            lambda: self._peer_power_levels_has_bob(room_id),
            description="peer B saw power level update",
        )

        # Alice leaves, wait for B to observe the leave, then purge A's room.
        http(
            self.base_a,
            "POST",
            f"{CLIENT}/rooms/{quote(room_id)}/leave",
            self.master_token,
            {},
        )
        wait_until(
            lambda: self._peer_membership(room_id, self.alice) == "leave",
            description="peer B saw Alice leave",
        )
        status, purge_result = http_status(
            self.base_a,
            "DELETE",
            f"{ADMIN}/rooms/{quote(room_id)}",
            self.master_token,
            {"purge": True, "block": False, "force_purge": True},
        )
        if status != 200:
            raise RuntimeError(f"purge failed: {status} {purge_result}")
        remaining = self.q_a("SELECT count(*) FROM events WHERE room_id=%s", room_id)[
            0
        ][0]
        queued = self.q_a(
            "SELECT count(*) FROM embedded_purge_cleanup WHERE room_id=%s", room_id
        )[0][0]
        if remaining != 0:
            self.problem(f"SQL still has {remaining} events after purge")
        if queued != 0:
            self.problem(f"embedded_purge_cleanup still has {queued} rows after purge")
        ledger_after_purge = ledger_state(store)
        self.observations["ledger"]["after_purge"] = ledger_after_purge
        print(
            f"ledger after purge: {json.dumps(ledger_after_purge)}; "
            f"queue={queued} sql_events={remaining}",
            flush=True,
        )
        if not any(
            set(ledger_after_purge[pool]["deleted"])
            - set(ledger_before[pool]["deleted"])
            for pool in ("mtpl-event", "mtpl-state")
        ):
            self.problem("purge did not mark a collection deleted in either pool")
        self.observations["purge"] = {
            "sql_events_after": remaining,
            "embedded_purge_cleanup_after": queued,
            "result": purge_result,
        }

        # 1. SIGKILL master right after purge cleanup/ledger are durable.
        worker_pid_before = self.worker.process.pid
        print("killing A master after purge", flush=True)
        self.master.kill()
        self.start_master_a()
        queue_after_kill = self.q_a(
            "SELECT count(*) FROM embedded_purge_cleanup WHERE room_id=%s", room_id
        )[0][0]
        events_after_kill = self.q_a(
            "SELECT count(*) FROM events WHERE room_id=%s", room_id
        )[0][0]
        ledger_after_purge_kill = ledger_state(store)
        self.observations["ledger"]["after_purge_kill_restart"] = (
            ledger_after_purge_kill
        )
        self.observations["purge_kill_restart"] = {
            "queue": queue_after_kill,
            "sql_events": events_after_kill,
            "worker_kept_pid": self.worker.process.pid == worker_pid_before,
        }
        if queue_after_kill or events_after_kill:
            self.problem(
                "purge crash restart left queue/events: "
                f"queue={queue_after_kill} events={events_after_kill}"
            )
        if self.worker.process.pid != worker_pid_before:
            self.problem("worker did not stay alive across the purge crash test")

        # 2. Graceful stop master, force checkpoint + WAL reclaim while the
        # same worker stays live, then restart master. The worker's first read
        # of the purged room happens only after reclaim.
        wal_before = ledger_state(store)["wal_bytes"]
        print("syncing and reclaiming WAL with live worker", flush=True)
        self.master.stop()
        sync_out = subprocess.run(
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--sync-helper",
                str(store),
            ],
            capture_output=True,
            text=True,
            timeout=300,
            cwd=REPO,
        )
        if sync_out.returncode != 0:
            self.problem(f"sync helper failed: {sync_out.stderr[-500:]}")
        reclaim_out: dict[str, Any] = {"returncode": None, "stdout": "", "stderr": ""}
        if self.mtxdb_cli is not None:
            result = subprocess.run(
                [str(self.mtxdb_cli), "--dir", str(store), "reclaim-wal"],
                capture_output=True,
                text=True,
                timeout=300,
            )
            reclaim_out = {
                "returncode": result.returncode,
                "stdout": result.stdout,
                "stderr": result.stderr,
            }
            if result.returncode != 0:
                self.problem(f"reclaim-wal failed: {result.stderr[-500:]}")
        self.start_master_a()
        ledger_after_reclaim = ledger_state(store)
        self.observations["ledger"]["after_checkpoint_reclaim"] = ledger_after_reclaim
        self.observations["checkpoint_reclaim"] = {
            "wal_bytes_before": wal_before,
            "wal_bytes_after": ledger_after_reclaim["wal_bytes"],
            "sync_helper": {
                "returncode": sync_out.returncode,
                "stdout": sync_out.stdout[-2000:],
                "stderr": sync_out.stderr[-2000:],
            },
            "reclaim_wal": reclaim_out,
            "worker_kept_pid": self.worker.process.pid == worker_pid_before,
        }
        print(
            f"WAL bytes: {wal_before} -> {ledger_after_reclaim['wal_bytes']}; "
            f"reclaim rc={reclaim_out['returncode']}",
            flush=True,
        )
        if self.worker.process.pid != worker_pid_before:
            self.problem("worker did not stay alive across checkpoint/reclaim")
        status, body = http_status(
            self.base_w,
            "GET",
            f"{CLIENT}/rooms/{quote(room_id)}/messages?dir=b&limit=5",
            self.master_token,
        )
        self.observations["worker_purged_read_after_reclaim"] = {
            "status": status,
            "body": body,
        }
        if status not in (403, 404):
            self.problem(
                f"worker still read purged room after reclaim: {status} {body}"
            )
        assert self.probe is not None and self.probe.stdin is not None
        self.probe.stdin.write(f"probe {probe_ids_path}\n")
        self.probe.stdin.flush()
        assert self.probe.stdout is not None
        probe_result = json.loads(self.probe.stdout.readline())
        self.observations["readonly_probe_after_reclaim"] = probe_result
        print(f"readonly probe after reclaim: {json.dumps(probe_result)}", flush=True)
        old_present = [
            old_id
            for old_id in old_events
            if old_id in probe_result["bodies"]
            or old_id in probe_result["statuses"]
            or old_id in probe_result["edges"]
        ]
        if old_present:
            self.problem(f"read-only handle still sees old events: {old_present}")
        if (
            sample_event not in probe_result["bodies"]
            or sample_event not in probe_result["statuses"]
        ):
            self.problem("read-only handle lost the live sample event after reclaim")

        # 3. Rejoin the same room ID via B: B invites Alice, A receives the
        # invite, Alice joins. Old local-only messages must not come back.
        status, body = http_status(
            self.base_b,
            "POST",
            f"{CLIENT}/rooms/{quote(room_id)}/invite",
            self.peer_token,
            {"user_id": self.alice},
        )
        if status != 200:
            raise RuntimeError(f"peer B re-invite failed: {status} {body}")
        wait_until(
            lambda: self.q_a("SELECT count(*) FROM events WHERE room_id=%s", room_id)[
                0
            ][0]
            > 0,
            description="A stored re-invite",
        )
        joined = http(
            self.base_a,
            "POST",
            f"{CLIENT}/join/{quote(room_id)}?server_name={quote(PEER_SERVER)}",
            self.master_token,
            {},
        )
        wait_until(
            lambda: self.q_a(
                "SELECT membership FROM local_current_membership"
                " WHERE room_id=%s AND user_id=%s",
                room_id,
                self.alice,
            )
            == [("join",)],
            description="Alice rejoined same room",
        )
        ledger_after_rejoin = ledger_state(store)
        self.observations["ledger"]["after_rejoin"] = ledger_after_rejoin
        self.observations["rejoin"] = {"join_result": joined}
        print(f"ledger after rejoin: {json.dumps(ledger_after_rejoin)}", flush=True)
        state_lifecycle = ledger_after_rejoin["mtpl-state"]
        if not any(
            entry["state"] == "live" for entry in state_lifecycle["entries"].values()
        ):
            self.problem("rejoin did not record a live lifecycle entry in State pool")
        old_state_ids = set(ledger_after_purge["mtpl-state"]["deleted"])
        new_state_ids = set(ledger_after_rejoin["mtpl-state"]["deleted"])
        self.observations["rejoin"]["state_tombstones_cleared"] = sorted(
            old_state_ids - new_state_ids
        )
        if not (old_state_ids - new_state_ids):
            self.problem(
                "rejoin did not clear any State-pool deleted-collection marker"
            )

        # One new federated message after rejoin, then kill both processes.
        new_event = http(
            self.base_b,
            "PUT",
            f"{CLIENT}/rooms/{quote(room_id)}/send/m.room.message/post-rejoin",
            self.peer_token,
            {"msgtype": "m.text", "body": "new after rejoin"},
        )["event_id"]
        self.observations["rejoin"]["new_event_id"] = new_event
        wait_until(
            lambda: self.q_a(
                "SELECT count(*) FROM events WHERE event_id=%s", new_event
            )[0][0]
            == 1,
            description="A received new message after rejoin",
        )
        wait_until(
            lambda: new_event in self._worker_message_ids(room_id),
            description="worker saw new message after rejoin",
        )
        old_in_a = self.q_a(
            "SELECT event_id FROM events WHERE event_id = ANY(%s)", old_events
        )
        old_set = {row[0] for row in old_in_a}
        if old_set:
            self.problem(f"old events present in A SQL after rejoin: {old_set}")
        status, body = http_status(
            self.base_w,
            "GET",
            f"{CLIENT}/rooms/{quote(room_id)}/event/{quote(old_events[0])}",
            self.master_token,
        )
        if status == 200:
            self.problem("worker returned old purged event after rejoin")

        # 4. SIGKILL master and worker right after rejoin, restart both.
        print("killing A master and worker after rejoin", flush=True)
        self.master.kill()
        self.worker.kill()
        self.start_master_a()
        self.start_worker_a()
        ledger_final = ledger_state(store)
        self.observations["ledger"]["after_rejoin_kill_restart"] = ledger_final
        old_after_restart = self.q_a(
            "SELECT event_id FROM events WHERE event_id = ANY(%s)", old_events
        )
        new_after_restart = self.q_a(
            "SELECT count(*) FROM events WHERE event_id=%s", new_event
        )[0][0]
        queue_final = self.q_a(
            "SELECT count(*) FROM embedded_purge_cleanup WHERE room_id=%s", room_id
        )[0][0]
        self.observations["rejoin_kill_restart"] = {
            "old_events_in_sql": [row[0] for row in old_after_restart],
            "new_event_in_sql": new_after_restart,
            "embedded_purge_cleanup": queue_final,
        }
        if old_after_restart:
            self.problem(
                f"old events returned after rejoin crash restart: {old_after_restart}"
            )
        if new_after_restart != 1:
            self.problem("new event disappeared after rejoin crash restart")
        if queue_final != 0:
            self.problem("purge queue not empty after final restart")
        status, body = http_status(
            self.base_w,
            "GET",
            f"{CLIENT}/rooms/{quote(room_id)}/event/{quote(old_events[0])}",
            self.master_token,
        )
        if status == 200:
            self.problem("worker returned old event after rejoin crash restart")
        worker_ids = self._worker_message_ids(room_id)
        if any(old_id in worker_ids for old_id in old_events):
            self.problem("worker timeline contains old purged events after restart")
        if new_event not in worker_ids:
            self.problem("worker timeline lost new event after restart")
        ledger_final_without_wal = {
            key: value for key, value in ledger_final.items() if key != "wal_bytes"
        }
        ledger_rejoin_without_wal = {
            key: value
            for key, value in ledger_after_rejoin.items()
            if key != "wal_bytes"
        }
        if ledger_final_without_wal != ledger_rejoin_without_wal:
            self.problem("ledger changed across rejoin crash restart")
        print("purge/rejoin scenario finished", flush=True)

    def _peer_power_levels_has_bob(self, room_id: str) -> bool:
        status, body = http_status(
            self.base_b,
            "GET",
            f"{CLIENT}/rooms/{quote(room_id)}/state/m.room.power_levels/",
            self.peer_token,
        )
        if status != 200 or not isinstance(body, dict):
            return False
        return body.get("users", {}).get(self.bob) == 100

    def _peer_membership(self, room_id: str, user_id: str) -> str | None:
        status, body = http_status(
            self.base_b,
            "GET",
            f"{CLIENT}/rooms/{quote(room_id)}/state/m.room.member/{quote(user_id)}",
            self.peer_token,
        )
        if status != 200 or not isinstance(body, dict):
            return None
        return body.get("membership")

    def _worker_message_ids(self, room_id: str) -> set[str]:
        status, body = http_status(
            self.base_w,
            "GET",
            f"{CLIENT}/rooms/{quote(room_id)}/messages?dir=b&limit=100",
            self.master_token,
            timeout=60,
        )
        if status != 200:
            return set()
        return {event["event_id"] for event in body.get("chunk", [])}

    # -- run/cleanup --------------------------------------------------------

    def teardown(self) -> None:
        if self.probe is not None:
            try:
                if self.probe.poll() is None and self.probe.stdin is not None:
                    self.probe.stdin.write("exit\n")
                    self.probe.stdin.flush()
                    self.probe.wait(timeout=10)
                elif self.probe.poll() is None:
                    self.probe.kill()
                    self.probe.wait(timeout=10)
            except Exception:
                try:
                    self.probe.kill()
                except Exception:
                    pass
        for proc in (self.worker, self.master, self.peer):
            if proc is not None:
                try:
                    proc.stop()
                except Exception as exc:
                    print(f"error stopping {proc.name}: {exc}", flush=True)
        if self.redis is not None:
            self.redis.stop()
        if self.database is not None:
            try:
                self.database.stop()
            except Exception as exc:
                print(f"error stopping postgres: {exc}", flush=True)
        helper_pid = os.environ.get(HARNESS_TMP_ENV)
        if helper_pid:
            try:
                pid = int((Path(helper_pid) / "wellknown.pid").read_text())
                os.kill(pid, signal.SIGKILL)
            except Exception:
                pass

    def run(self) -> None:
        try:
            self.setup()
            self.verify_worker_migrated()
            created = http(
                self.base_a,
                "POST",
                f"{CLIENT}/createRoom",
                self.master_token,
                {"preset": "public_chat", "name": "worker load test"},
            )
            load_room = created["room_id"]
            self.load_and_status_measurements(load_room)
            self.verify_running_reclaim()
            self.run_rejoin_scenario()
            # Verify no server errors in A logs.
            error_lines = []
            for log_name in ("a-master.log", "a-worker1.log"):
                path = self.work / log_name
                if path.exists():
                    error_lines += [
                        f"{log_name}: {line}"
                        for line in server_errors(path.read_text(errors="replace"))
                    ]
            self.observations["server_log_errors"] = len(error_lines)
            if error_lines:
                self.problem(f"server logged errors: {error_lines[:3]}")
            summary_path = self.work / "worker-test-summary.json"
            summary_path.write_text(json.dumps(self.observations, indent=2) + "\n")
            print(f"summary json: {summary_path}", flush=True)
        finally:
            self.teardown()


def main() -> None:
    if len(sys.argv) >= 2 and sys.argv[1] == "--status-helper":
        status_helper_main(sys.argv[2:])
        return
    if len(sys.argv) >= 2 and sys.argv[1] == "--sync-helper":
        sync_helper_main(sys.argv[2:])
        return
    if len(sys.argv) >= 2 and sys.argv[1] == "--readonly-probe":
        readonly_probe_main(sys.argv[2:])
        return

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
    work = Path(tempfile.mkdtemp(prefix="test-workers-", dir=args.store.parent))
    harness = Harness(
        work,
        args.store.resolve(),
        args.dump,
        args.server_name,
        args.mtxdb.resolve() if args.mtxdb else None,
        args.keep,
    )
    try:
        harness.run()
    finally:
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
        print("PASSED: worker, purge, crash, reclaim and rejoin checks passed")
    raise SystemExit(bool(harness.problems))


if __name__ == "__main__":
    main()
