"""Dataset of the ``gharchive`` suite (VARIANT shredding, 0.4 VS-7): one hour of GH Archive events.

GH Archive publishes every public GitHub event as newline-delimited JSON, one ``YYYY-MM-DD-H.json.gz`` file per hour.
Events differ by ``type`` (``PushEvent``, ``WatchEvent`` ...) in their ``payload``, which is the shape variant shredding
is for: the top-level fields and ``actor``/``repo`` are shared by every row, ``payload`` is not.

The real source is **sha-pinned**: ``bench/datasets/gharchive-pin.json`` names the hour file, its URL and the SHA-256 of
the compressed bytes. ``fetch`` refuses a file whose digest differs. Until the first recorded download the pin holds no
digest; ``krishiv-datasets gharchive --fetch --record-pin`` then downloads once, prints the digest and writes it
into the pin, which is committed. A synthetic mode (``--synthetic ROWS``) writes GH Archive-shaped events from a
seeded generator for tests, CI and runs without network access; its directory is named ``synthetic-<rows>`` so it
is never mistaken for the real hour.

Output ``$KRISHIV_DATA/gharchive/<name>-v2/``:

* ``events.parquet``: ``id`` (string), ``type`` (string), ``created_at`` (string) and ``raw`` (the event's JSON text,
  one row per event, in file order; a row group every ``ROW_GROUP_ROWS`` events, so a file of N events has at least
  N / ``ROW_GROUP_ROWS`` row groups, which the row-group pruning measure (K2) needs once VS1b prunes on extracted
  paths). Plain Parquet, no VARIANT: the two converters below parse ``raw`` themselves.
* ``MANIFEST.json``: row count and a content digest (SHA-256 over each ``raw`` line's length and UTF-8 bytes,
  independent of the Parquet encoder), the pin and the library versions.
* ``convert-spark.scala`` and ``convert-krishiv.sql``: the two conversions to a VARIANT table, ``events_spark/`` (Spark
  4.3 with its default shredding) and ``events_krishiv/`` (Krishiv with Spark 4.3's inference), which the
  ``gharchive`` queries read.

A directory is never regenerated in place; a generator change is a new ``GENERATOR_VERSION`` and a new directory.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import shutil
import tempfile
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from .paths import data_root

GENERATOR_VERSION = "v2"
SEED = 20261218
CHUNK = 100_000  # rows per synthetic RNG stream and per batch written
ROW_GROUP_ROWS = 10_000  # rows per row group of events.parquet; the converters' own row groups differ (see the docs)
MANIFEST = "MANIFEST.json"
PIN_FILE = Path(__file__).resolve().parents[2] / "datasets" / "gharchive-pin.json"

SCHEMA = pa.schema([("id", pa.string()), ("type", pa.string()), ("created_at", pa.string()), ("raw", pa.string())])

# Event types with GH Archive's rough hourly shares; each has its own payload shape.
_TYPES = [
    ("PushEvent", 0.50),
    ("WatchEvent", 0.12),
    ("CreateEvent", 0.10),
    ("IssueCommentEvent", 0.07),
    ("PullRequestEvent", 0.07),
    ("IssuesEvent", 0.04),
    ("ForkEvent", 0.04),
    ("DeleteEvent", 0.03),
    ("PullRequestReviewEvent", 0.03),
]
_P = np.array([p for _, p in _TYPES]) / sum(p for _, p in _TYPES)
_NAMES = [n for n, _ in _TYPES]
SYNTHETIC_HOUR = "2024-01-15T12"
_USERS, _REPOS = 5_000, 2_000


def dataset_dir(name: str) -> Path:
    return data_root() / "gharchive" / f"{name}-{GENERATOR_VERSION}"


def synthetic_name(rows: int) -> str:
    return f"synthetic-{rows}"


# ---------------------------------------------------------------- synthetic events
def _event(rng: np.random.Generator, index: int) -> dict[str, Any]:
    """Event ``index`` of a synthetic hour: GH Archive's envelope with a payload of the event's type."""
    t = _NAMES[int(rng.choice(len(_NAMES), p=_P))]
    actor = int(rng.integers(0, _USERS))
    repo = int(rng.integers(0, _REPOS))
    sec = int(rng.integers(0, 3600))
    ev: dict[str, Any] = {
        "id": str(40_000_000_000 + index),
        "type": t,
        "actor": {
            "id": 1_000_000 + actor,
            "login": f"user{actor}",
            "gravatar_id": "",
            "url": f"https://api.github.com/users/user{actor}",
            "avatar_url": f"https://avatars.githubusercontent.com/u/{1_000_000 + actor}?",
        },
        "repo": {
            "id": 5_000_000 + repo,
            "name": f"org{repo % 200}/repo{repo}",
            "url": f"https://api.github.com/repos/org{repo % 200}/repo{repo}",
        },
        "payload": _payload(rng, t, index),
        "public": True,
        "created_at": f"2024-01-15T12:{sec // 60:02d}:{sec % 60:02d}Z",
    }
    if rng.random() < 0.15:  # an organisation, on a minority of events as in the real feed
        o = int(rng.integers(0, 200))
        ev["org"] = {"id": 9_000_000 + o, "login": f"org{o}", "url": f"https://api.github.com/orgs/org{o}"}
    return ev


def _payload(rng: np.random.Generator, t: str, index: int) -> dict[str, Any]:
    if t == "PushEvent":
        n = int(rng.integers(1, 6))
        return {
            "repository_id": 5_000_000 + int(rng.integers(0, _REPOS)),
            "push_id": 17_000_000_000 + index,
            "size": n,
            "distinct_size": n if rng.random() < 0.9 else max(n - 1, 0),
            "ref": f"refs/heads/{['main', 'dev', 'fix', 'feature'][int(rng.integers(0, 4))]}",
            "head": f"{int(rng.integers(0, 2**62)):x}".rjust(40, "0"),
            "before": f"{int(rng.integers(0, 2**62)):x}".rjust(40, "0"),
            "commits": [
                {
                    "sha": f"{int(rng.integers(0, 2**62)):x}".rjust(40, "0"),
                    "author": {"email": f"u{int(rng.integers(0, _USERS))}@example.com", "name": "dev"},
                    "message": f"change {int(rng.integers(0, 10**6))}",
                    "distinct": bool(rng.random() < 0.9),
                }
                for _ in range(n)
            ],
        }
    if t == "WatchEvent":
        return {"action": "started"}
    if t == "CreateEvent":
        return {
            "ref": "main" if rng.random() < 0.3 else None,
            "ref_type": ["repository", "branch", "tag"][index % 3],
            "master_branch": "main",
            "description": None if rng.random() < 0.5 else "a project",
            "pusher_type": "user",
        }
    if t in ("IssueCommentEvent", "IssuesEvent"):
        issue = {
            "number": int(rng.integers(1, 5000)),
            "state": "open" if rng.random() < 0.7 else "closed",
            "title": f"issue {index}",
            "comments": int(rng.integers(0, 40)),
            "labels": [{"name": "bug"}] if rng.random() < 0.2 else [],
        }
        return {
            "action": ["created", "opened", "closed"][index % 3],
            "issue": issue,
            "comment": {"id": 1_800_000_000 + index, "body": "text " * int(rng.integers(1, 30))}
            if t == "IssueCommentEvent"
            else None,
        }
    if t == "ForkEvent":
        return {"forkee": {"id": 6_000_000 + index, "fork": True, "stargazers_count": 0, "private": False}}
    if t == "DeleteEvent":
        return {"ref": "old", "ref_type": "branch", "pusher_type": "user"}
    return {
        "action": ["opened", "closed", "reviewed"][index % 3],
        "number": int(rng.integers(1, 5000)),
        "pull_request": {
            "id": 7_000_000 + index,
            "merged": bool(rng.random() < 0.3),
            "additions": int(rng.integers(0, 2000)),
            "deletions": int(rng.integers(0, 800)),
            "changed_files": int(rng.integers(1, 40)),
        },
    }


def synthetic_lines(rows: int) -> Iterator[bytes]:
    """The synthetic hour's ``rows`` events as compact JSON lines; each chunk draws from its own RNG stream."""
    for c in range(-(-rows // CHUNK)):
        rng = np.random.default_rng([SEED, c])
        for i in range(c * CHUNK, min(rows, (c + 1) * CHUNK)):
            yield json.dumps(_event(rng, i), separators=(",", ":")).encode()


# ---------------------------------------------------------------- the pinned real hour
def read_pin() -> dict[str, Any]:
    return json.loads(PIN_FILE.read_text())


def sha256_path(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def check_pin(path: Path, pin: dict[str, Any]) -> None:
    """Raises unless ``path`` is the pinned file: the digest must exist and equal the file's."""
    want = pin.get("sha256")
    if not want:
        raise ValueError(f"{PIN_FILE} holds no sha256 yet; run once with --record-pin and commit the pin")
    got = sha256_path(path)
    if got != want:
        raise ValueError(f"{path}: sha256 {got} differs from the pinned {want}")


def fetch(dest: Path, pin: dict[str, Any]) -> Path:
    """Downloads the pinned hour to ``dest``. The caller checks the digest (``check_pin``) or records it."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    req = urllib.request.Request(pin["url"], headers={"User-Agent": "krishiv-bench"})
    part = dest.with_name(dest.name + ".part")
    try:
        with urllib.request.urlopen(req, timeout=300) as r, open(part, "wb") as f:
            shutil.copyfileobj(r, f)
        part.replace(dest)
    finally:
        part.unlink(missing_ok=True)
    return dest


def source_lines(path: Path) -> Iterator[bytes]:
    with gzip.open(path, "rb") as f:
        for line in f:
            line = line.rstrip(b"\r\n")
            if line:
                yield line


# ---------------------------------------------------------------- writing
def line_digest(h: Any, line: bytes) -> None:
    h.update(len(line).to_bytes(4, "little"))
    h.update(line)


def _batches(lines: Iterator[bytes], h: Any) -> Iterator[pa.RecordBatch]:
    ids: list[str] = []
    types: list[str] = []
    times: list[str] = []
    raws: list[str] = []
    for line in lines:
        ev = json.loads(line)
        line_digest(h, line)
        ids.append(str(ev["id"]))
        types.append(ev["type"])
        times.append(ev["created_at"])
        raws.append(line.decode())
        if len(raws) == CHUNK:
            yield pa.record_batch([ids, types, times, raws], schema=SCHEMA)
            ids, types, times, raws = [], [], [], []
    if raws:
        yield pa.record_batch([ids, types, times, raws], schema=SCHEMA)


def generate(name: str, lines: Iterator[bytes], origin: dict[str, Any], out: Path | None = None) -> Path:
    """Writes the dataset ``name`` from ``lines``; refuses an existing directory."""
    final = out or dataset_dir(name)
    if final.exists():
        raise FileExistsError(f"{final} exists; a dataset is never regenerated in place")
    final.parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(prefix=final.name + ".", suffix=".tmp", dir=final.parent))
    try:
        _write(lines, origin, tmp)
        if final.exists():
            raise FileExistsError(f"{final} was created by another generator while this one ran")
        tmp.rename(final)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    return final


def _write(lines: Iterator[bytes], origin: dict[str, Any], tmp: Path) -> None:
    h = hashlib.sha256()
    rows = 0
    with pq.ParquetWriter(tmp / "events.parquet", SCHEMA, compression="zstd") as w:
        for batch in _batches(lines, h):
            w.write_batch(batch, row_group_size=ROW_GROUP_ROWS)
            rows += batch.num_rows
    manifest = {
        "generator": "krishiv_bench.gharchive_data",
        "generator_version": GENERATOR_VERSION,
        "origin": origin,
        "libs": {"numpy": np.__version__, "pyarrow": pa.__version__},
        "tables": {"events": {"rows": rows, "content_sha256": h.hexdigest()}},
    }
    (tmp / MANIFEST).write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    (tmp / "convert-spark.scala").write_text(SPARK_CONVERT)
    (tmp / "convert-krishiv.sql").write_text(KRISHIV_CONVERT)


def generate_synthetic(rows: int, out: Path | None = None) -> Path:
    if rows <= 0:
        raise ValueError(f"--synthetic must be a positive row count (got {rows})")
    origin = {"kind": "synthetic", "rows": rows, "seed": SEED, "hour": SYNTHETIC_HOUR}
    return generate(synthetic_name(rows), synthetic_lines(rows), origin, out)


def generate_real(path: Path, pin: dict[str, Any], out: Path | None = None) -> Path:
    """The pinned hour from its downloaded file ``path`` (digest checked first)."""
    check_pin(path, pin)
    origin = {"kind": "gharchive", "hour": pin["hour"], "url": pin["url"], "sha256": pin["sha256"]}
    return generate(pin["hour"], source_lines(path), origin, out)


def verify(root: Path) -> list[str]:
    """Recomputes the content digest of ``root``'s ``raw`` column against its manifest; the problems found."""
    want = json.loads((root / MANIFEST).read_text())["tables"]["events"]
    h = hashlib.sha256()
    rows = 0
    for batch in pq.ParquetFile(root / "events.parquet").iter_batches(batch_size=CHUNK, columns=["raw"]):
        for s in batch.column(0).to_pylist():
            line_digest(h, s.encode())
        rows += batch.num_rows
    if rows != want["rows"]:
        return [f"events: {rows} rows, manifest says {want['rows']}"]
    if h.hexdigest() != want["content_sha256"]:
        return ["events: content digest differs from the manifest"]
    return []


# ---------------------------------------------------------------- the two conversions
SPARK_CONVERT = """\
// SPDX-License-Identifier: Apache-2.0
// Spark 4.3 with its default VARIANT shredding writes events_spark/ from events.parquet. Run in this directory.
// The container runs as root, so Spark finds its user (a host uid missing from the image fails the login with
// "Invalid UID"); the second command hands the output back to the host user:
//   docker run --rm -u 0 -v "$PWD:/d" apache/spark:4.3.0 /opt/spark/bin/spark-shell \\
//     --conf spark.ui.enabled=false -i /d/convert-spark.scala
//   docker run --rm -u 0 -v "$PWD:/d" apache/spark:4.3.0 sh -c "chown -R $(id -u):$(id -g) /d/events_spark"
// Defaults on purpose: spark.sql.variant.writeShredding.enabled and inferShreddingSchema are true from 4.1. The
// row groups are 1 MiB (Spark's default is 128 MiB, which would write one row group for the whole file), so a
// statistics let a selective path read skip most of them once the scan prunes on extracted paths (VS1b).
spark.sparkContext.hadoopConfiguration.setInt("parquet.block.size", 1 << 20)
spark.read.parquet("/d/events.parquet").selectExpr("id", "parse_json(raw) AS v")
  .coalesce(1).write.mode("errorifexists").parquet("/d/events_spark")
"""

KRISHIV_CONVERT = """\
-- SPDX-License-Identifier: Apache-2.0
-- Krishiv writes events_krishiv/ from events.parquet with Spark 4.3's shredding inference (field statistics on). Run
-- from this directory:
--   krishiv sql --conf krishiv.io.parquet.variant.shredding.fieldStatistics=true -f convert-krishiv.sql
CREATE TABLE events_krishiv USING parquet LOCATION 'events_krishiv' AS
SELECT id, parse_json(raw) AS v FROM parquet.`events.parquet`;
"""
