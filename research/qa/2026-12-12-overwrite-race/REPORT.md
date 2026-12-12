# RACE-1: concurrent overwrites of a plain Parquet directory (2026-12-12)

Engine row RACE-1, run by sonnet-14. Engine commit `6f0d3b62a` (main, 2026-12-12), debug build.

## Verdict

**Two parts, and the second one fails.**

1. **Krishiv readers: no duplicates, no mixed or partial results.** In 480 racing runs (local filesystem and
   MinIO/S3, protocols `AUTO` and `LOG`, six scenarios, 20 runs each) Krishiv always read exactly the outcome the writers'
   return codes explain. The loser of an overwrite race failed with `KRISHIV_CONCURRENT_COMMIT` (SQLSTATE 40001)
   in 399 of 480 runs. In the other 81 nothing conflicted: 80 are S3b (the overwrite finishes first and the append
   commits after it) and one S1s run had the writers in sequence. The control
   `NONE` (Spark's plain commit) gave duplicate, mixed or partial results as expected.
2. **The directory is not safe for any reader that ignores `_krishiv_log/`, Spark included. This is a bug.**
   An overwrite that loses the race returns an error but **leaves all the files it wrote in the directory**.
   Those files are in no log entry, so Krishiv hides them, but Spark lists them. In the retry scenario (the
   LinkedIn case: a retry starts while the first run is still writing) **Spark 4.2.0 read 40,000 rows for
   20,000 distinct ids in 160 of 160 runs** (`AUTO` and `LOG`, local and S3). The orphans stay until the next
   successful overwrite sweeps them (checked: 23 files before, 11 after).

So the docs' claim (the commit log stops two writers taking one version, and Krishiv readers see only
committed files) holds. What nobody had written down is that a failed overwrite is not cleaned up, and
that `docs/concepts/known-differences.md` tells users that Spark reads the directory as it is. Anyone
reading such a directory with Spark, Trino, DuckDB or pandas after a lost race sees duplicates.

## Where it comes from

`DirectoryWrite::commit_with_attempts` (`crates/krishiv-io/src/commit.rs`) runs
`commit_keyed(state.base, &entry).await?` and returns the error as it is. The only error path that calls
`delete_new_files` is a failed listing before the commit. A conflicting commit (`CommitLog::commit_inner`
returns `conflict(version)` when the overwrite's slot exists) therefore leaves the writer's files at their final
paths. `NONE` has no such state: its two writers delete each other's files at commit instead (and so mix them).
I did not change the code.

Suggested fix (for the Opus-reviewed fix PR): on any `Err` from `commit_keyed` before the entry is
published, call `self.delete_new_files(io, &files).await` as the listing-failure branch already does. Care: a
`Keyed::Replayed` result and an error after a lost response must not delete files that a committed entry lists.

## Method

* `race_writer.rs` (in this directory; build it as an example of `krishiv-session`, feature `cloud`): one process
  runs `SELECT <run> AS run, id + slow(id) AS id FROM range(20000)` and `df.write().mode(m).parquet(path)`.
  `slow` is a UDF that sleeps 3 s once, so the write is in flight while the other writer runs. Each run
  writes about 11 part files.
* `race.py` starts the writers as **separate processes** (same host), 20 iterations per scenario x protocol x store,
  each in its own directory, then records the writers' output, Krishiv's read, the listing and the log versions.
* `spark_read.sh` reads every directory with `apache/spark:4.2.0` (`spark.read.parquet`, `local[2]`).
  Spark ignores `_krishiv_log/` and `_SUCCESS` (names starting with `_`) and reads every part file.
* `analyze.py` applies one rule to Krishiv's and Spark's read alike (below) and prints the table.
* Seeded scenarios first write run 0 (500 rows) into the directory; "fresh" ones start on an empty path.

A read **passes** when the rows are explained by the writers that returned ok: no duplicates (rows == distinct ids),
every run complete (20,000 rows; run 0 has 500), a successful overwrite's rows present and nothing from before it, at
most one overwrite's rows, a successful append's rows present (unless an overwrite ordered after it replaced them),
and no rows of a writer that failed (unless its run id is also a successful writer's, as in a retry).

## Scenarios

| id | writers (run id; mode) | start |
|---|---|---|
| S1 / S1s | run 1 overwrite, run 2 overwrite (different data), fresh / seeded | together |
| S2 / S2s | run 1 overwrite (slow, 3 s) and **the same job again** (run 1 overwrite) as a retry, fresh / seeded | retry 1 s later |
| S3 | run 1 overwrite (slow) vs run 2 append, seeded | append 0.5 s later |
| S3b | run 2 append (slow) vs run 1 overwrite, seeded | overwrite 0.5 s later |

## Results (20 runs per cell; full table with orphan counts: `results/analysis.md`)

Pass counts out of 20. "Spark" is Spark 4.2.0 reading the same directory. For S3 the objects were copied from
MinIO to local disk first (`race.py` mirror), because the stock Spark image has no `s3a` jars; Spark lists and
reads the same object names either way.

| scenario | store | AUTO Krishiv | AUTO Spark | LOG Krishiv | LOG Spark | NONE (control) Krishiv = Spark |
|---|---|---|---|---|---|---|
| S1 two overwrites, fresh | local | 20 | **0** | 20 | **0** | 0 |
| S1 two overwrites, fresh | S3 | 20 | **0** | 20 | **0** | 0 |
| S1s two overwrites, seeded | local | 20 | **1** | 20 | **0** | 0 |
| S1s two overwrites, seeded | S3 | 20 | **0** | 20 | **0** | 0 |
| S2 retry, fresh | local | 20 | **0** | 20 | **0** | 0 |
| S2 retry, fresh | S3 | 20 | **0** | 20 | **0** | 0 |
| S2s retry, seeded | local | 20 | **0** | 20 | **0** | 0 |
| S2s retry, seeded | S3 | 20 | **0** | 20 | **0** | 0 |
| S3 overwrite vs append | local | 20 | **0** | 20 | **0** | 20 |
| S3 overwrite vs append | S3 | 20 | **0** | 20 | **0** | 20 |
| S3b append vs overwrite | local | 20 | 20 | 20 | 20 | 0 |
| S3b append vs overwrite | S3 | 20 | 20 | 20 | 20 | 0 |

What each outcome looked like:

* **Krishiv, `AUTO`/`LOG`:** S1, S2, S3: the overwrite that committed second fails with `KRISHIV_CONCURRENT_COMMIT`
  and the directory reads as the other run alone (S3: the seed plus the append; the overwrite is refused, not
  merged). S3b: the overwrite finishes first and the slow append then commits on top (run 1 plus run 2); no
  conflict, no loss. The one S1s `AUTO` run where both writers returned ok was a run where the second writer
  started after the first had committed: the later overwrite won, as it should.
* **Spark, `AUTO`/`LOG`:** every conflicted directory holds the loser's 11 to 12 files next to the winner's
  (227 orphan files in 20 S1 directories). S1: both runs' rows. **S2: 40,000 rows, 20,000 distinct.** S3: the
  seed, the failed overwrite's rows and the append's rows. S3b has no loser, so Spark agrees with Krishiv.
* **`NONE`:** S2 gives 21,666 or 21,667 rows for 20,000 distinct ids in Krishiv and Spark alike (the retry deleted
  the part of the first run that existed when it began; the rest stayed). S1 and S3b give run 1 and run 2
  mixed or one of them truncated (3,333 to 11,666 rows) in some runs and both complete in the others.
  (The 20/20 in S3 is a cell where the checker's rule happens to allow the outcome: seed gone, both runs complete.)

## What this does and does not show

* It tests two processes on one host. Different hosts add clock skew and listing lag on S3; the put-if-absent
  probe passed on MinIO, and the commit log needs only that. Real AWS S3 was not tested.
* S3 numbers use MinIO (`cgr.dev/chainguard/minio`, container `s14-race1-minio`, mine) and Spark reading a mirror.
* One data size (about 11 files per run, 20,000 rows), a debug build, one Spark version (4.2.0).
* `krishiv.sql.files.commitProtocol=NONE` was run only as the control. Time of check to time of use between a
  Krishiv reader and a writer was not tested (readers saw consistent snapshots in every run here).
* The conflict check is correct on every run: no run ended with two overwrites' rows both committed.

## Reproduce

```text
# build (own target dir; jobs=3)
cp research/qa/2026-12-12-overwrite-race/race_writer.rs crates/krishiv-session/examples/
CARGO_TARGET_DIR=$HOME/krishiv-data/target/sonnet-14/main cargo build -p krishiv-session --features cloud --example race_writer -j3
B=$CARGO_TARGET_DIR/debug/examples/race_writer
# local, all scenarios x AUTO/LOG/NONE x 20
python3 research/qa/2026-12-12-overwrite-race/race.py --bin $B --out /tmp/race --store local --iters 20
# S3: a MinIO with a bucket, then
KR_S3_ENDPOINT=http://127.0.0.1:19110 KR_S3_KEY=... KR_S3_SECRET=... KR_S3_BUCKET=... \
  python3 research/qa/2026-12-12-overwrite-race/race.py --bin $B --out /tmp/race --store s3 --iters 20
# what Spark reads, then the table
research/qa/2026-12-12-overwrite-race/spark_read.sh /tmp/race/dirs /tmp/race/spark-4.2.0.jsonl
(cd /tmp/race && python3 <repo>/research/qa/2026-12-12-overwrite-race/analyze.py local.jsonl s3.jsonl spark-4.2.0.jsonl dirs)
```

The one-off check that the next overwrite sweeps orphans: copy a conflicted directory, run
`race_writer write <copy> 3 1000 0 overwrite AUTO`; the part files went from 23 to 11 and Krishiv read run 3 only.

## Next

* Bug to file: "a lost overwrite race leaves its files in the directory; Spark/other readers see duplicates"
  with the S2 repro above. Fix as sketched, plus a docs line in `known-differences.md`.
* The race cases become engine integration tests in the fix PR (in-process `Session`s, local filesystem; the
  S3 form behind the existing MinIO test gate): S1, S2, S3, S3b with `AUTO`, asserting the directory holds no file
  outside the log after the loser returns.
