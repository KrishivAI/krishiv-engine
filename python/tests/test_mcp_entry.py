# SPDX-License-Identifier: Apache-2.0
"""``krishiv-mcp``: the MCP server of the wheel (I11 slice 3, ADR 0025)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from krishiv import _native

pytestmark = pytest.mark.skipif(not _native.__mcp__, reason="a build without the `mcp` feature")

FIXTURE = Path(__file__).resolve().parents[2] / "crates/krishiv-mcp/tests/fixtures/tool-names.json"
HANDSHAKE = "2025-11-25"


def _run(args: list[str], messages: list[dict], timeout: float = 60) -> subprocess.CompletedProcess[str]:
    """The server started as the console script runs it (`python -m krishiv._mcp`), fed `messages`."""
    stdin = "".join(json.dumps(m) + "\n" for m in messages)
    return subprocess.run(
        [sys.executable, "-W", "always", "-m", "krishiv._mcp", *args],
        input=stdin,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def _handshake() -> list[dict]:
    return [
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": HANDSHAKE,
                "capabilities": {},
                "clientInfo": {"name": "wheel-test", "version": "0"},
            },
        },
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
    ]


def _is_root() -> bool:
    return hasattr(os, "geteuid") and os.geteuid() == 0


def test_the_wheel_serves_the_handshake_and_the_tool_list_of_the_cli_build(tmp_path: Path) -> None:
    done = _run(["--data", str(tmp_path), "--allow-root"], _handshake())
    assert done.returncode == 0, done.stderr
    # Nothing but protocol messages on stdout.
    replies = [json.loads(line) for line in done.stdout.splitlines() if line.strip()]
    assert all(r.get("jsonrpc") == "2.0" for r in replies), done.stdout
    by_id = {r["id"]: r for r in replies if "id" in r}
    assert by_id[1]["result"]["protocolVersion"] == HANDSHAKE
    assert by_id[1]["result"]["serverInfo"]["name"] == "krishiv-mcp"
    names = sorted(t["name"] for t in by_id[2]["result"]["tools"])
    assert names == json.loads(FIXTURE.read_text(encoding="utf-8"))


def test_a_missing_data_directory_exits_non_zero_with_the_clis_message(tmp_path: Path) -> None:
    missing = tmp_path / "nope"
    done = _run(["--data", str(missing), "--allow-root"], [])
    assert done.returncode == 1
    assert done.stdout == ""
    assert f"krishiv mcp: --data {missing} is not a directory" in done.stderr


def test_data_is_required(tmp_path: Path) -> None:
    done = _run([], [])
    assert done.returncode == 2
    assert done.stdout == ""
    assert "--data" in done.stderr


@pytest.mark.skipif(not _is_root(), reason="the refusal is for the root user")
def test_root_is_refused_without_allow_root(tmp_path: Path) -> None:
    done = _run(["--data", str(tmp_path)], [])
    assert done.returncode == 1
    assert done.stdout == ""
    assert "krishiv mcp: refusing to run as root; pass --allow-root to override" in done.stderr


def test_the_console_script_is_declared() -> None:
    text = (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    assert 'krishiv-mcp = "krishiv._mcp:main"' in text
