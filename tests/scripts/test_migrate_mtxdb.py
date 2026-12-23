#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright (C) 2026 New Vector, Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#

"""Tests for the two-phase mtxdb de-salt migration runner.

The runner's own `self-test` covers the safety gates, the checks that refuse a
zero exit status with non-clean counts, and an interrupted `apply` that resumes
without re-exporting.  Running it from the normal test suite keeps that
coverage from rotting; the end-to-end handoff still needs the rehearsal on a
snapshot of prod's store.
"""

import importlib.util
import sys
from pathlib import Path
from types import ModuleType
from unittest import TestCase

RUNNER = Path(__file__).parents[2] / "scripts-dev" / "gg" / "migrate_mtxdb.py"


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("migrate_mtxdb", RUNNER)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # `@dataclass` resolves string annotations through `sys.modules`, so the
    # module must be registered before it executes.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class MigrateMtxdbTestCase(TestCase):
    def setUp(self) -> None:
        if not Path("/proc").is_dir():
            self.skipTest("procfs is unavailable")
        if not RUNNER.exists():
            self.skipTest("scripts-dev/gg is absent")
        self.runner = _load()

    def test_self_test(self) -> None:
        self.assertEqual(self.runner._self_test(), 0)
