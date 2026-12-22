#!/usr/bin/env python3
"""Generate the table of Spark's registered SQL configs and what `spark.conf.get` answers for an unset one
(acceptance SV-3, ADR 0008).

Nothing is transcribed: a one-off throw-away container of the default profile's release (image pinned by
digest below) runs `spark-shell` with `spark_sql_defaults.scala`, which lists every entry `SQLConf` registers
(internal and static ones included) with its default. The rows go to
`crates/krishiv-common/src/config/spark_defaults_table.rs`. `config::spark_default` reads it: a key Krishiv
does not register itself, that the client reads unset, answers Spark's default (`Config.get`, SQL `SET key`,
the embedded `spark.conf.get`) instead of `SQL_CONF_NOT_FOUND`. Krishiv's own entries are asked first.

The same run lists the Spark config entries that are not SQL ones (`spark.executor.memory`, `spark.ui.port`): the
keys of `ConfigEntry.knownConfigs` once a query has run, minus the SQL keys. They go to
`crates/krishiv-common/src/config/spark_core_keys_table.rs`; `config::is_spark_core_key` reads it, and a session
refuses to change them at runtime as Spark does (`CANNOT_MODIFY_CONFIG`, not `spark.default.parallelism`, and not
while `spark.sql.legacy.setCommandRejectsSparkCoreConfs` is false). The list is the default profile's release (4.3.0)
only and is read under every profile: a core key first registered after 3.5 is refused in a 3.5 session too. It
comes from a `spark-shell` run (`local[1]`); a Connect server loads more objects, whose `spark.connect.*` keys are
Krishiv's own entries.

A default Spark computes from its host (`createWithDefaultFunction`: a path, the JVM's zone) is not a Spark
default a client can expect anywhere: those keys are listed in `HOST_DEFAULTS` and answer no value.

The same run records what `${key}` reads for each entry when its key is unset: Spark's `VariableSubstitution`
asks `getConfString(key, "")`, which runs the entry's converter on the empty text, so most typed entries refuse it
(`INVALID_CONF_VALUE.*`). The refusals go to `crates/krishiv-common/src/config/spark_empty_text_table.rs`;
`config::spark_empty_text` reads it. A release whose error has no class (3.5's `IllegalArgumentException`) keeps
the class of the default profile's release where that release refuses the key too (a known difference).

Every supported release is run (images pinned as in `gen_legacy_settings.py`): the default profile's release
(4.3.0) gives the table, and each older one the rows it answers differently, or does not register
(`SPARK_SQL_DEFAULTS_BEFORE`); a session reads the rows of its profile's release.

Usage (from the repo root; needs docker; about five minutes):

    python3 tests/scripts/gen_spark_sql_defaults.py

Output is deterministic.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCALA = Path(__file__).resolve().parent / "spark_sql_defaults.scala"
OUT = ROOT / "crates/krishiv-common/src/config/spark_defaults_table.rs"
EMPTY_OUT = ROOT / "crates/krishiv-common/src/config/spark_empty_text_table.rs"
CORE_OUT = ROOT / "crates/krishiv-common/src/config/spark_core_keys_table.rs"

# One release per supported profile line, pinned by digest as in gen_legacy_settings.py. The default profile's
# (SparkProfile::default(), 4.3) is the base table; the others are stored as their differences from it.
IMAGES = {
    "3.5.9": "apache/spark:3.5.9@sha256:af02a459c8706e031c835c16f9db3c463816776e2543dd0f828af65606bcf392",
    "4.0.5": "apache/spark:4.0.5@sha256:45eb1b8261a89bc7692be05aa4664676856f1c886cecc7b97b4e10f635b45b3c",
    "4.1.4": "apache/spark:4.1.4@sha256:847f91f8bb2f28d632064dfe632d423020f8fd60b27c7704c0e5bf5b0c6432c7",
    "4.2.1": "apache/spark:4.2.1@sha256:0cb70cf0193ec81c93c6c47078208512bbe659dd9dc89535dd2773826f0ea2bf",
    "4.3.0": "apache/spark:4.3.0@sha256:3dedc5c8665a6f472e2f0a3a828207a79a30785090ef325d3af219cb90a73d63",
}
RELEASE = "4.3.0"

# Defaults that depend on the host the release runs on (the JVM zone, the working directory); found by reading the
# run's `function` rows and its path-valued rows (each one named, never a pattern).
HOST_DEFAULTS: frozenset[str] = frozenset({"spark.sql.session.timeZone", "spark.sql.warehouse.dir"})

Row = tuple[str, str, str, bool]


def read_release(image: str) -> tuple[list[Row], list[str], dict[str, list[str]]]:
    """(key, kind, value, static) rows of the SQL entries, the keys of the other entries, and each SQL entry's
    `@@V` outcome fields (after the key). The script goes in
    on stdin (`-I` runs silently on 4.x); a cold container can stall, so it is tried twice."""
    stderr = ""
    for attempt in range(2):
        # A named container: on a timeout `subprocess.run` kills the Docker CLI, not the JVM, so the attempt's
        # container is removed by name before the retry.
        name = f"krishiv-sparkdefaults-{os.getpid()}-{attempt}"
        cmd = ["docker", "run", "--rm", "-i", "--name", name, "--entrypoint", ""]
        cmd += ["-e", "HOME=/tmp", "-e", "TZ=UTC", image]
        cmd += ["/opt/spark/bin/spark-shell", "--master", "local[1]"]
        try:
            done = subprocess.run(
                cmd, input=SCALA.read_text(encoding="utf-8"), capture_output=True, text=True, check=False, timeout=900
            )
        except subprocess.TimeoutExpired:
            stderr = "timed out after 900 s"
            subprocess.run(["docker", "rm", "-f", name], capture_output=True, check=False)
            continue
        stderr = done.stderr
        # the REPL echoes a prompt before a line (`scala> @@END`)
        lines = [ln[ln.index("@@") :] for ln in done.stdout.splitlines() if "@@" in ln]
        printed = {ln[:3] for ln in lines}
        if {"@@E", "@@C", "@@V"} <= printed and "@@END" in lines:
            rows: list[Row] = []
            core: list[str] = []
            empty: dict[str, list[str]] = {}
            for ln in lines:
                if ln.startswith("@@E\t"):
                    _, key, kind, value, static = ln.split("\t")[:5]
                    rows.append((key, kind, unescape(value), static == "true"))
                elif ln.startswith("@@C\t"):
                    core.append(ln.split("\t")[1])
                elif ln.startswith("@@V\t"):
                    _, key, *outcome = ln.split("\t")
                    empty[key] = outcome
            return rows, core, empty
    raise SystemExit(f"{image}: no registry printed:\n{stderr[-1500:]}")


def unescape(s: str) -> str:
    """The probe's text back: it writes a backslash, tab, line feed and carriage return as two characters."""
    out, i = [], 0
    while i < len(s):
        if s[i] == "\\" and i + 1 < len(s):
            out.append({"\\": "\\", "t": "\t", "n": "\n", "r": "\r"}[s[i + 1]])
            i += 2
        else:
            out.append(s[i])
            i += 1
    return "".join(out)


def rust_str(s: str) -> str:
    esc = s.replace("\\", "\\\\").replace('"', '\\"').replace("\t", "\\t").replace("\n", "\\n")
    return '"' + esc.replace("\r", "\\r") + '"'


# The value type of each core key an entry falls back to, read from Spark 4.2/4.3 `config/package.scala` and
# `SparkConf` (the unit comes with the entry: `timeConf(SECONDS)`, `bytesConf(BYTE)`). A core key not listed
# stops the generator: its converter must be read from Spark, never guessed from the text of its default.
# A core key with a `checkValue` also needs its entry in CORE_CHECKS (crates/krishiv-session/src/conf.rs).
CORE_TYPES = {
    "spark.buffer.size": "Int",
    "spark.memory.offHeap.enabled": "Bool",
    "spark.python.daemon.killWorkerOnFlushFailure": "Bool",
    "spark.python.worker.faulthandler.enabled": "Bool",
    "spark.python.worker.idleTimeoutSeconds": "TimeSeconds",
    "spark.python.worker.killOnIdleTimeout": "Bool",
    "spark.python.worker.tracebackDumpIntervalSeconds": "TimeSeconds",
    "spark.redaction.string.regex": "Text",
    "spark.shuffle.spill.maxSizeInBytesForSpillThreshold": "Bytes",
}


def core_type(target: str) -> str:
    """The converter of an entry that falls back to the core key `target`."""
    try:
        return CORE_TYPES[target]
    except KeyError:
        raise SystemExit(
            f"core key {target!r} has no converter in CORE_TYPES: read its entry in Spark "
            "(and add its checkValue to CORE_CHECKS in crates/krishiv-session/src/conf.rs)"
        ) from None


def entry(key: str, kind: str, value: str, static: bool) -> str:
    """The Rust `(SparkDefault, static)` of a row."""
    if kind == "fallback":
        d = f"SparkDefault::Fallback({rust_str(value)})"
    elif kind.startswith("core-"):
        # `core-value:<target>` / `core-none:<target>`: a fallback to an entry that is not a SQL one.
        answer, target = kind.removeprefix("core-").split(":", 1)
        unset = f"Some({rust_str(value)})" if answer == "value" else "None"
        d = f"SparkDefault::CoreFallback({rust_str(target)}, {unset}, CoreType::{core_type(target)})"
    elif kind == "none" or key in HOST_DEFAULTS:
        d = "SparkDefault::NoValue"
    else:
        d = f"SparkDefault::Value({rust_str(value)})"
    return f"{d}, {'true' if static else 'false'}"


def refusal(key: str, outcome: list[str]) -> str | None:
    """The Rust `EmptyRefusal` of an `@@V` outcome, `None` when the entry takes the empty text, or `"java"` for an
    error without a class (resolved by the caller)."""
    kind = outcome[0]
    if kind == "ok":
        return None
    if kind == "java":
        return "java"
    cls = outcome[1]
    params = dict(p.split("=", 1) for p in outcome[2:])
    params = {k: unescape(v) for k, v in params.items()}
    if params.get("confName") != key or params.get("confValue") != "":
        raise SystemExit(f"{key}: unexpected parameters of {cls}: {params}")
    if cls == "INVALID_CONF_VALUE.TYPE_MISMATCH":
        return f"EmptyRefusal::TypeMismatch({rust_str(params['confType'])})"
    if cls == "INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS":
        return f"EmptyRefusal::OutOfRangeOfOptions({rust_str(params['confOptions'])})"
    if cls == "INVALID_CONF_VALUE.REQUIREMENT":
        return f"EmptyRefusal::Requirement({rust_str(params['confRequirement'])})"
    if cls == "INVALID_CONF_VALUE.TIME_ZONE":
        return "EmptyRefusal::TimeZone"
    raise SystemExit(f"{key}: no EmptyRefusal for {cls} {params}: add one")


def unclassed(outcome: list[str]) -> str:
    """`EmptyRefusal::Unclassed` of a `java` outcome: Spark's message."""
    return f"EmptyRefusal::Unclassed({rust_str(unescape(outcome[2]))})"


def write_empty(runs: dict[str, tuple[list[Row], list[str], dict[str, list[str]]]]) -> None:
    """The empty-text table: the default profile's release, then each older release's differences."""
    # A fallback entry reads its parent (`SparkDefault::Fallback`): its own row would name the parent's refusal.
    fallbacks = {(release, key) for release, (r, _, _) in runs.items() for key, kind, _, _ in r if kind == "fallback"}
    base_empty = runs[RELEASE][2]
    base: dict[str, str] = {}
    for key, outcome in base_empty.items():
        if (RELEASE, key) in fallbacks:
            continue
        r = refusal(key, outcome)
        if r is not None:
            base[key] = unclassed(outcome) if r == "java" else r
    out = [
        "// SPDX-License-Identifier: Apache-2.0",
        "// @generated by tests/scripts/gen_spark_sql_defaults.py from the Spark releases "
        + ", ".join(IMAGES)
        + ". Do not edit.",
        "",
        f"/// Every SQL config entry of Spark {RELEASE} whose converter refuses the empty text, sorted by key: what",
        "/// `${key}` raises when the key is unset. An entry not listed takes it (`${key}` reads nothing).",
        "pub(super) const SPARK_EMPTY_TEXT: &[(&str, EmptyRefusal)] = &[",
    ]
    out += [f"    ({rust_str(k)}, {base[k]})," for k in sorted(base)]
    out += [
        "];",
        "",
        f"/// The entries an older release treats differently from {RELEASE}, sorted by release line and key: `None`",
        "/// for an entry that takes the empty text there. A release whose error has no class keeps the class of",
        f"/// {RELEASE} where {RELEASE} refuses the key too. Keys a release does not register are not listed",
        "/// (`SPARK_SQL_DEFAULTS_BEFORE` says so).",
        "#[rustfmt::skip]",
        "pub(super) const SPARK_EMPTY_TEXT_BEFORE: &[(&str, &str, Option<EmptyRefusal>)] = &[",
    ]
    for release, (_, _, empty) in runs.items():
        if release == RELEASE:
            continue
        line = ".".join(release.split(".")[:2])
        for key in sorted(empty):
            if (release, key) in fallbacks:
                continue
            r = refusal(key, empty[key])
            if r == "java":
                r = base.get(key) or unclassed(empty[key])
            if r != base.get(key):
                out.append(f"    ({rust_str(line)}, {rust_str(key)}, {'None' if r is None else f'Some({r})'}),")
    out.append("];")
    EMPTY_OUT.write_text("\n".join(out) + "\n", encoding="utf-8")
    print(f"{len(base)} refusals -> {EMPTY_OUT.relative_to(ROOT)}", file=sys.stderr)


def main() -> None:
    runs = {}
    for release, image in IMAGES.items():
        runs[release] = read_release(image)
        print(f"Spark {release}: {len(runs[release][0])} SQL config entries", file=sys.stderr)
    rows, core, _ = runs[RELEASE]
    write_empty(runs)
    for release, (r, _, _) in runs.items():
        for key, kind, value, _ in r:
            if kind == "function" and key not in HOST_DEFAULTS:
                print(f"{release}: computed default, check it is not host-specific: {key} = {value}", file=sys.stderr)
    base = {k: entry(k, kind, v, st) for k, kind, v, st in rows}
    out = [
        "// SPDX-License-Identifier: Apache-2.0",
        "// @generated by tests/scripts/gen_spark_sql_defaults.py from the Spark releases "
        + ", ".join(IMAGES)
        + ". Do not edit.",
        "",
        f"/// Every SQL config entry Spark {RELEASE} registers, sorted by key: the key, what `spark.conf.get` answers",
        "/// for it unset, and whether it is a static (`StaticSQLConf`) key.",
        "pub(super) const SPARK_SQL_DEFAULTS: &[(&str, SparkDefault, bool)] = &[",
    ]
    out += [f"    ({rust_str(k)}, {base[k]})," for k in sorted(base)]
    out += [
        "];",
        "",
        f"/// The rows an older release answers differently from {RELEASE}, sorted by release line and key: `None` for",
        "/// a key that release does not register.",
        "#[rustfmt::skip]",
        "pub(super) const SPARK_SQL_DEFAULTS_BEFORE: &[OlderRow] = &[",
    ]
    deltas = 0
    for release, (r, _, _) in runs.items():
        if release == RELEASE:
            continue
        line = ".".join(release.split(".")[:2])
        theirs = {k: entry(k, kind, v, st) for k, kind, v, st in r}
        for k in sorted(set(base) | set(theirs)):
            if k not in theirs:
                out.append(f"    ({rust_str(line)}, {rust_str(k)}, None),")
            elif base.get(k) != theirs[k]:
                out.append(f"    ({rust_str(line)}, {rust_str(k)}, Some(({theirs[k]}))),")
            else:
                continue
            deltas += 1
    out.append("];")
    OUT.write_text("\n".join(out) + "\n", encoding="utf-8")
    print(f"{len(rows)} entries, {deltas} older-release rows -> {OUT.relative_to(ROOT)}", file=sys.stderr)
    core_out = [
        "// SPDX-License-Identifier: Apache-2.0",
        f"// @generated by tests/scripts/gen_spark_sql_defaults.py from the Spark release {RELEASE}. Do not edit.",
        "",
        f"/// Every Spark {RELEASE} config entry that is not a SQL one, sorted: the keys Spark refuses to change at",
        "/// runtime (`CANNOT_MODIFY_CONFIG`).",
        "pub(super) const SPARK_CORE_KEYS: &[&str] = &[",
    ]
    core_out += [f"    {rust_str(k)}," for k in sorted(set(core))]
    core_out.append("];")
    CORE_OUT.write_text("\n".join(core_out) + "\n", encoding="utf-8")
    print(f"{len(set(core))} core keys -> {CORE_OUT.relative_to(ROOT)}", file=sys.stderr)


if __name__ == "__main__":
    main()
