# What delta-spark does with a commit (B8, part 2)

Spark 4.2.0 with delta-spark 4.4.1, from `tests/scripts/gen_delta_own_commit.py`, one `OWN-COMMIT-<part>.json` per part.

- `OWN-COMMIT-cdf.json`: the actions and `cdc` files of commits on tables with the change data feed on.
- `OWN-COMMIT-checkpoint.json`: the content of a classic checkpoint and of `_last_checkpoint`.
- `OWN-COMMIT-last_checkpoint.json`: how a read goes on when `_last_checkpoint` was edited.
