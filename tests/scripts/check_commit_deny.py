#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check the `git commit -n` deny patterns in .claude/settings.json.

A hook-skipping `-n` can sit in any cluster of git commit's short options, with
an argument-taking option attached after it (`-snF msg.txt`, `-qnmfix`). The
deny list therefore holds one prefix pattern per cluster that can precede the
`n`, and this script enumerates the same clusters, so the two cannot drift.
`--print` writes the patterns the list must hold.

The patterns are a backstop, not a parser. They fail closed: a commit message
holding ` -n` after a space is refused too (reword it). Clusters with more than
`MAX_PREFIX` letters before the `n`, repeated letters and `git -C <dir> commit`
are not covered.

Claude Code globs: `*` matches any characters, everything else is literal.
"""

import json
import re
import sys
from itertools import permutations
from pathlib import Path

# git commit's short options that take no argument (`-S` takes an optional one).
# `-z` (implies `--dry-run`) makes no commit. `-p` is not generated either, though
# with changes already staged `git commit -pn` commits unattended: see KNOWN_GAPS.
FLAGS = "asqveSio"
# Short options that take an argument, which may be attached to the cluster.
WITH_ARGUMENT = "mFCct"
MAX_PREFIX = 3

PREFIXES = ["".join(p) for k in range(MAX_PREFIX + 1) for p in permutations(FLAGS, k)]
PATTERNS = [f"Bash(*git commit* -{prefix}n*)" for prefix in PREFIXES] + [
    # Within `-n*` above; listed by name by owner decision (2026-12-05).
    "Bash(*git commit* -nm*)",
    "Bash(*git commit* --no-veri*)",
]

MUST_BLOCK = [
    'git commit -s -n -m "x"',
    'git commit -m "x" -n',
    "cd a && git commit -sn -m x",
    "git commit --no-verify -m x",
    "git commit -nmtmsg",
    "git commit -s --no-verif",
    # Fail closed: message text that looks like the flag.
    'git commit -s -m "see the -nm flag"',
]
# Spellings that skip the hooks and that the patterns do not refuse. Listed apart
# from the generated set, so a clean run does not read as full coverage.
KNOWN_GAPS = [
    "git commit -asqvn -m x",
    "git commit -ssn -m x",
    "git commit -pn -m x",
    "git -C dir commit -n -m x",
]
MUST_ALLOW = [
    'git commit -s -m "xtask: pgo (build-amd64 adds KRISHIV_PGO_CHECK)"',
    'git commit -sm "ci: x"',
    'git commit -a -s -m "x"',
    "git commit -s --amend --no-edit",
    "git commit -s -F msg.txt",
]


def clusters() -> list[str]:
    """Every enumerated spelling of a commit that skips the hooks with `-n`."""
    commands = []
    for prefix in PREFIXES:
        base = f"git commit -{prefix}n"
        commands += [base, f"{base} -m x"]
        commands += [f"{base}{flag}" for flag in FLAGS if flag not in prefix]
        for option in WITH_ARGUMENT:
            commands += [f"{base}{option}x", f"{base}{option} x", f'{base}{option}"x"']
    return commands


def glob(pat: str) -> re.Pattern[str]:
    return re.compile("".join(".*" if c == "*" else re.escape(c) for c in pat) + r"\Z", re.S)


def main() -> int:
    if "--print" in sys.argv[1:]:
        print("\n".join(PATTERNS))
        return 0
    deny = json.loads(Path(".claude/settings.json").read_text())["permissions"]["deny"]
    pats = [glob(p[5:-1]) for p in deny if p.startswith("Bash(") and ("commit" in p or "no-verify" in p)]
    bad = 0
    for pattern in sorted(set(PATTERNS) - set(deny)):
        print(f"missing from the deny list: {pattern}")
        bad += 1
    for cmd in MUST_BLOCK + clusters():
        if not any(p.match(cmd) for p in pats):
            print(f"not blocked: {cmd}")
            bad += 1
    for cmd in MUST_ALLOW:
        if any(p.match(cmd) for p in pats):
            print(f"wrongly blocked: {cmd}")
            bad += 1
    for cmd in KNOWN_GAPS:
        if any(p.match(cmd) for p in pats):
            print(f"now blocked, move it to MUST_BLOCK: {cmd}")
            bad += 1
        else:
            print(f"known gap (not blocked): {cmd}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
