# SPDX-License-Identifier: Apache-2.0
"""A stateful streaming query with a checkpoint location goes on in a new process.

The installed package must keep the state on disk (the `streaming-state` feature, on by default).
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

#: Each run is one process: it starts the query, waits for more rows than the run before saw, and prints the counts.
_SCRIPT = """
import sys, time
from krishiv.sql import SparkSession
from krishiv.sql import functions as F

checkpoint, seen = sys.argv[1], int(sys.argv[2])
spark = SparkSession.builder.getOrCreate()
ticks = spark.readStream.format("rate-micro-batch").option("rowsPerBatch", 6).load()
counts = ticks.groupBy((F.col("value") % 3).alias("k")).agg(
    F.count("value").alias("n"), F.sum("value").alias("total")
)
query = (
    counts.writeStream.outputMode("complete")
    .format("memory")
    .queryName("counts")
    .option("checkpointLocation", checkpoint)
    # Slow enough that the first progress entry is still among the 100 kept when it is read.
    .trigger(processingTime="100 milliseconds")
    .start()
)
deadline = time.monotonic() + 60
while True:
    rows = spark.sql("SELECT k, n, total FROM counts").collect()
    if len(rows) == 3 and all(row.n > seen for row in rows) and query.recentProgress:
        break
    assert query.exception() is None, query.exception()
    assert time.monotonic() < deadline, rows
    time.sleep(0.05)
first_batch = query.recentProgress[0]["batchId"]
query.stop()
# Group k holds k, k + 3, k + 6 and so on. A run that lost the state would sum later values only.
for row in rows:
    assert row.total == row.n * row.k + 3 * (row.n * (row.n - 1) // 2), rows
print(max(row.n for row in rows), first_batch)
"""


def _run(checkpoint: Path, seen: int) -> tuple[int, int]:
    """The highest count and the first batch id of one run."""
    run = subprocess.run(
        [sys.executable, "-c", _SCRIPT, str(checkpoint), str(seen)],
        capture_output=True,
        text=True,
        timeout=240,
        check=False,
    )
    assert run.returncode == 0, run.stderr
    count, first_batch = run.stdout.split()
    return int(count), int(first_batch)


def test_counts_go_on_after_a_restart(tmp_path: Path) -> None:
    checkpoint = tmp_path / "checkpoint"
    count, first_batch = _run(checkpoint, 3)
    assert first_batch == 0
    markers = (checkpoint / "commits").iterdir()
    committed = max(int(m.name.removesuffix(".json")) for m in markers if m.name[0].isdigit())
    # More than the first run counted, so the second run has both its state and new rows.
    again, resumed = _run(checkpoint, count)
    assert again > count
    # A run that ignored the checkpoint would begin at batch 0 again.
    # A stop can leave a manifest without its marker; the next start commits it, so its first new batch is one later.
    assert resumed in (committed + 1, committed + 2)
