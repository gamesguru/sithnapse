"""Tests for the local migration rehearsal helper."""

import importlib.util
import os
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[2] / "scripts-dev/gg/test_migrated_store.py"


def _load_tool() -> ModuleType:
    spec = importlib.util.spec_from_file_location("migrated_store_tool", SCRIPT)
    assert spec is not None and spec.loader is not None
    tool = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tool)
    return tool


class MigrationRehearsalToolTests(unittest.TestCase):
    tool: ModuleType

    def setUp(self) -> None:
        if not SCRIPT.exists():
            self.skipTest("scripts-dev/gg is absent")
        self.tool = _load_tool()

    def test_database_stops_after_load_failure(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            dump = work / "dump.sql"
            dump.write_text("", encoding="utf-8")
            failure = RuntimeError("loading failed")

            def execute(*args: object, **kwargs: object) -> None:
                if "-f" in args:
                    raise failure

            with mock.patch.object(self.tool, "execute", side_effect=execute) as run:
                with self.assertRaises(RuntimeError) as caught:
                    self.tool.Database(work, dump)
            self.assertIs(caught.exception, failure)
            self.assertTrue(
                any(
                    call.args[:1] == ("pg_ctl",) and "stop" in call.args
                    for call in run.call_args_list
                )
            )

    def test_server_ignores_inherited_store_paths(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            server = object.__new__(self.tool.Server)
            server.work = Path(directory)
            with (
                mock.patch.dict(
                    os.environ,
                    {
                        "SYNAPSE_EMBEDDED_DB_PATH": "/wrong",
                        "SYNAPSE_MTXDB_PATH": "/wrong",
                    },
                ),
                mock.patch.object(self.tool.subprocess, "Popen") as popen,
                mock.patch.object(self.tool, "request", return_value={}),
            ):
                popen.return_value.poll.return_value = None
                server.start()
            env = popen.call_args.kwargs["env"]
            self.assertNotIn("SYNAPSE_EMBEDDED_DB_PATH", env)
            self.assertNotIn("SYNAPSE_MTXDB_PATH", env)
            self.assertEqual(env["SYNAPSE_MTXDB_WAL"], "1")
