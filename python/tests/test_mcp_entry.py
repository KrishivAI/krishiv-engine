# SPDX-License-Identifier: Apache-2.0
"""``krishiv-mcp``: the MCP server of the wheel (I11 slice 3, ADR 0025)."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from krishiv import _native

needs_mcp = pytest.mark.skipif(not getattr(_native, "__mcp__", False), reason="a build without the `mcp` feature")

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


@needs_mcp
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


@needs_mcp
@pytest.mark.skipif(os.name != "posix", reason="SIGINT delivery to a child is POSIX")
def test_sigint_stops_the_server(tmp_path: Path) -> None:
    # SIGINT back to its default in the child: a background job of a shell inherits it ignored.
    child = subprocess.Popen(
        [sys.executable, "-m", "krishiv._mcp", "--data", str(tmp_path), "--allow-root"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
    )
    try:
        assert child.stdin is not None
        child.stdin.write(json.dumps(_handshake()[0]).encode() + b"\n")
        child.stdin.flush()
        assert child.stdout is not None
        child.stdout.readline()  # the server is up and reading
        child.send_signal(signal.SIGINT)
        # stdin stays open: only the signal can end it, and by the default action.
        assert child.wait(timeout=10) == -signal.SIGINT
    finally:
        if child.poll() is None:
            child.kill()
        for pipe in (child.stdin, child.stdout, child.stderr):
            if pipe:
                pipe.close()


@needs_mcp
def test_a_missing_data_directory_exits_non_zero_with_the_clis_message(tmp_path: Path) -> None:
    missing = tmp_path / "nope"
    done = _run(["--data", str(missing), "--allow-root"], [])
    assert done.returncode == 1
    assert done.stdout == ""
    assert f"krishiv mcp: --data {missing} is not a directory" in done.stderr


@needs_mcp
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


@needs_mcp
def test_the_console_script_is_declared() -> None:
    text = (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    assert 'krishiv-mcp = "krishiv._mcp:main"' in text


# In-process tests: they run on a build without the `mcp` feature too, and they are what the diff coverage sees.
def _inproc(monkeypatch: pytest.MonkeyPatch, *, has_mcp: bool, calls: list[tuple[str, bool]]) -> None:

    monkeypatch.setattr(_native, "__mcp__", has_mcp, raising=False)
    monkeypatch.setattr(
        _native, "_mcp_main", lambda data, allow_root: calls.append((data, allow_root)) or 0, raising=False
    )


def test_main_passes_the_arguments_to_the_native_server(monkeypatch: pytest.MonkeyPatch) -> None:
    from krishiv import _mcp

    calls: list[tuple[str, bool]] = []
    _inproc(monkeypatch, has_mcp=True, calls=calls)
    assert _mcp.main(["--data", "/d", "--allow-root"]) == 0
    assert _mcp.main(["--data", "/e"]) == 0
    assert calls == [("/d", True), ("/e", False)]


def test_main_without_the_mcp_feature_says_so_on_stderr(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from krishiv import _mcp

    calls: list[tuple[str, bool]] = []
    _inproc(monkeypatch, has_mcp=False, calls=calls)
    assert _mcp.main(["--data", "/d"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "this build of krishiv has no MCP server" in captured.err
    assert calls == []


def test_main_requires_data(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    from krishiv import _mcp

    _inproc(monkeypatch, has_mcp=True, calls=[])
    with pytest.raises(SystemExit) as exit_info:
        _mcp.main([])
    assert exit_info.value.code == 2
    assert "--data" in capsys.readouterr().err
