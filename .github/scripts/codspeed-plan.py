#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Plan the CodSpeed shards.

Reads the named shards from `.github/codspeed-shards.json`, finds every
bench target of the workspace (`cargo metadata`, so targets Cargo discovers
from `benches/` count too), and prints the job matrix as JSON. A
target in no named shard runs in a final `catch-all` shard, so a new
benchmark is measured without editing the workflow. A target listed in two
shards, or listed but not a bench target, fails the plan: either would be
reported twice or break the build.

A target whose `required-features` are not all on by its package's default
features is not built by a default workspace build, so it is neither planned
nor reported missing. A target in `EXCLUDED` is never planned, whatever its
features.
"""

import json
import os
import subprocess
import sys
from collections import Counter

# SlateDB reads run background tasks that an instruction count does not measure
# well; `state_get` numbers come from a quiet box.
EXCLUDED = {"state_get"}


def default_features(features: dict[str, list[str]]) -> set[str]:
    """The package's own features that `default` turns on, directly or not."""
    on: set[str] = set()
    todo = ["default"]
    while todo:
        name = todo.pop()
        if name in features and name not in on:
            on.add(name)
            todo += features[name]
    return on


def built_benches(packages: list[dict]) -> set[str]:
    """Bench targets to measure that a default-feature build compiles, from `cargo metadata`."""
    names: set[str] = set()
    for package in packages:
        on = default_features(package["features"])
        for target in package["targets"]:
            if "bench" in target["kind"] and set(target.get("required-features", [])) <= on:
                names.add(target["name"])
    return names - EXCLUDED


def bench_targets() -> set[str]:
    """Bench targets of the workspace, auto-discovered ones included."""
    out = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--format-version", "1", "--locked"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return built_benches(json.loads(out)["packages"])


def plan(shards: dict[str, list[str]], existing: set[str]) -> tuple[list[dict], list[str]]:
    errors = []
    listed = Counter(name for names in shards.values() for name in names)
    repeated = sorted(n for n, c in listed.items() if c > 1)
    unknown = sorted(set(listed) - existing)
    if repeated:
        errors.append(f"benchmark targets in more than one shard: {', '.join(repeated)}")
    if unknown:
        errors.append(f"benchmark targets in a shard but not a bench target: {', '.join(unknown)}")
    empty = sorted(shard for shard, names in shards.items() if not names)
    if empty:
        # `cargo codspeed build --workspace` without `--bench` runs every
        # default benchmark, so an empty shard would duplicate the others.
        errors.append(f"shards without a benchmark target: {', '.join(empty)}")
    matrix = [
        {"shard": shard, "bench_flags": " ".join(f"--bench {n}" for n in names)}
        for shard, names in shards.items()
        if names
    ]
    rest = sorted(existing - set(listed))
    if rest:
        matrix.append(
            {
                "shard": "catch-all",
                "bench_flags": " ".join(f"--bench {n}" for n in rest),
            }
        )
    return matrix, errors


def main() -> int:
    with open(".github/codspeed-shards.json") as f:
        shards = json.load(f)
    matrix, errors = plan(shards, bench_targets())
    for e in errors:
        print(f"::error::{e}")
    if errors:
        return 1
    text = json.dumps({"include": matrix})
    print(text)
    out = os.environ.get("GITHUB_OUTPUT")
    if out:
        with open(out, "a") as f:
            f.write(f"matrix={text}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
