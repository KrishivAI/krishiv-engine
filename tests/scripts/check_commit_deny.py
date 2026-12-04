#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check the `git commit -n` deny patterns in .claude/settings.json.

Every spelling of `-n` / `--no-verify` must match a deny pattern; normal signed
commits (including messages that mention `-n`-like text mid-word) must not.
Claude Code globs: `*` matches any characters, everything else is literal.
"""

import json
import re
import sys
from pathlib import Path

MUST_BLOCK = [
    "git commit -n",
    "git commit -n -m x",
    'git commit -s -n -m "x"',
    'git commit -m "x" -n',
    'git commit -nm "x"',
    'git commit -snm "x"',
    "git commit -asn -m x",
    "git commit -qn -m x",
    'git commit -nm"x"',
    "git commit -nmtmsg",
    "git commit -snmfix",
    "git commit -snF msg.txt",
    "git commit -snFmsg.txt",
    "cd a && git commit -sn -m x",
    "git commit --no-verify -m x",
    "git commit -s --no-verify",
]
MUST_ALLOW = [
    'git commit -s -m "xtask: pgo (build-amd64 adds KRISHIV_PGO_CHECK)"',
    'git commit -s -m "ci: a name -namespace and -nightly flag"',
    'git commit -sm "ci: x"',
    'git commit -a -s -m "x"',
    "git commit -s --amend --no-edit",
    "git commit -s -F msg.txt",
]


def glob(pat: str) -> re.Pattern:
    return re.compile("".join(".*" if c == "*" else "." if c == "?" else re.escape(c) for c in pat) + r"\Z", re.S)


def main() -> int:
    deny = json.loads(Path(".claude/settings.json").read_text())["permissions"]["deny"]
    pats = [glob(p[5:-1]) for p in deny if p.startswith("Bash(") and ("commit" in p or "no-verify" in p)]
    bad = 0
    for cmd in MUST_BLOCK:
        if not any(p.match(cmd) for p in pats):
            print(f"not blocked: {cmd}")
            bad += 1
    for cmd in MUST_ALLOW:
        if any(p.match(cmd) for p in pats):
            print(f"wrongly blocked: {cmd}")
            bad += 1
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
