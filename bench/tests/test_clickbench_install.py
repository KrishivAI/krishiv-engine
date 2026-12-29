# SPDX-License-Identifier: Apache-2.0
"""bench/clickbench/install: queries.sql appears only when make-queries.py succeeds."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

INSTALL = Path(__file__).resolve().parents[1] / "clickbench" / "install"


def _script(path: Path, body: str) -> None:
    path.write_text(f"#!/bin/sh\n{body}\n")
    path.chmod(0o755)


def test_a_failed_query_generation_is_retried_on_the_next_install(tmp_path: Path) -> None:
    entry, stubs = tmp_path / "entry", tmp_path / "bin"
    (entry / "venv" / "bin").mkdir(parents=True)
    stubs.mkdir()
    shutil.copy(INSTALL, entry / "install")
    _script(entry / "venv" / "bin" / "python", "exit 0")
    _script(stubs / "uv", "exit 0")  # no package is installed
    env = {**os.environ, "PATH": f"{stubs}{os.pathsep}{os.environ['PATH']}"}

    def install() -> int:
        return subprocess.run([str(entry / "install")], env=env, check=False, capture_output=True).returncode

    queries = entry / "queries.sql"
    _script(entry / "make-queries.py", "exit 1")
    assert install() != 0
    assert not queries.exists()

    queries.write_text("")  # left by the script as it was before
    _script(entry / "make-queries.py", "echo 'SELECT 1;'")
    assert install() == 0
    assert queries.read_text() == "SELECT 1;\n"
