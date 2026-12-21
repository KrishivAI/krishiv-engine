# SPDX-License-Identifier: Apache-2.0
"""``krishiv-mcp``: the MCP server over stdio, from the wheel (ADR 0025).

``krishiv-mcp --data DIR`` serves the read-only query tools over the files under ``DIR`` to an
agent client that started it; it is the same server as ``krishiv mcp`` of the command line, and
refuses to start as root without ``--allow-root``. Standard output carries protocol messages only:
Python warnings and every error go to standard error.
"""

from __future__ import annotations

import argparse
import signal
import sys
from typing import TYPE_CHECKING

from krishiv import _native

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = ["main"]


def main(argv: Sequence[str] | None = None) -> int:
    """Runs the server until the client closes stdin; the process exit code (0 clean, else 1).

    Sets SIGINT to its default action for the whole process and does not restore the old handler, so
    call it only from a process that is this server (the console script), on the main thread.
    """
    parser = argparse.ArgumentParser(
        prog="krishiv-mcp",
        description="Serve Krishiv's read-only query tools over MCP on stdio.",
    )
    parser.add_argument("--data", required=True, help="the directory whose files the tools query")
    parser.add_argument("--allow-root", action="store_true", help="run even as the root user")
    args = parser.parse_args(argv)
    if not _native.__mcp__:
        print("krishiv mcp: this build of krishiv has no MCP server", file=sys.stderr)
        return 1
    # This process is the server and nothing else: Python's own SIGINT handler only sets a flag
    # while the native call holds the thread, so Ctrl-C or a client's SIGINT would not stop it.
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    return _native._mcp_main(args.data, args.allow_root)


if __name__ == "__main__":
    sys.exit(main())
