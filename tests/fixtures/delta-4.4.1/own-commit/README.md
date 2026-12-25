# What delta-spark does with a commit (B8)

Written by Spark 4.2.0 + delta-spark 4.4.1 for Krishiv's own Delta commit path. Never edit the JSON files by hand;
regenerate them.

## Conflict matrix

`CONFLICT-dv-false.json` and `CONFLICT-dv-true.json` come from `tests/scripts/gen_delta_conflict_matrix.scala` (its
header has the Docker command). In each case a loser statement has read the table and written its files; just before it
commits, a winner statement commits. `dv` is whether the table has deletion vectors on.

- `base`: the actions of versions 0 to 2, one list per commit file. The table is `(id BIGINT, p INT, v STRING)`,
  partitioned by `p`, with files of ids {1, 2} and {3, 4} in `p = 0` and {11, 12} and {13, 14} in `p = 1`.
- `winners`: the actions of version 3, by `<winner>/<at>`. `at` is the file or partition the winner touches relative to
  the loser's.
- `cases`: one per loser, winner and `at`. `loser_result` has `ok`, or the error class, SQLSTATE and message;
  `winner_ran_in_commit` proves the order. `commits` and `rows` are the table afterwards.

Without deletion vectors there are 200 cases, with them 44 (`DELETE`, `UPDATE`, `MERGE` and `OPTIMIZE` only). The paths,
times and sizes are those of the run and differ in the next one.
`crates/krishiv-connectors-delta/src/commit/tests/matrix.rs` commits every case but the `OPTIMIZE` losers through
Krishiv.

## Commit content

`OWN-COMMIT-<part>.json` come from `tests/scripts/gen_delta_own_commit.py`, one file per part. A case has its `steps`
(statement, session settings, success or error), the `log` (`log_actions` of `gen_delta_fixtures.py`: every commit
without the values that differ per run) and the number of `rows` read back.

- `OWN-COMMIT-cdf.json`: the actions and `cdc` files of commits on tables with the change data feed on.
- `OWN-COMMIT-checkpoint.json`: the content of a classic checkpoint and of `_last_checkpoint`.
- `OWN-COMMIT-last_checkpoint.json`: how a read goes on when `_last_checkpoint` was edited.
