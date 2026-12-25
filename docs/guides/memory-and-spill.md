---
description: "What Krishiv does when a query needs more memory than its limit, how to see how much it spilled, and which settings to change."
---

# Memory limits and spilling

A query reserves memory before it uses it. When the limit is reached, joins, aggregates and sorts move part of their
state to disk (they *spill*) and go on; the result is the same, the query is slower.

## Set the limit

`krishiv.memory.limit` is the memory all queries of the process share. Unset, it is derived from the container's or
the machine's memory, so a container needs no more than its own memory limit. `krishiv.session.memoryLimit` bounds
the queries of one session inside it. Both are described in the [configuration reference](../reference/config/index.md).

## See what spilled

`EXPLAIN ANALYZE` shows it per operator: `spilled` and `spill files` on each one, and for a hash join

| Counter | Meaning |
|---|---|
| `spilled_partitions` | Partitions of the join's build side written to disk. |
| `probe_spilled_rows` | Rows of the other side written because their build partition was on disk. |
| `grace_partitions` | Spilled partitions joined after being read back. |
| `repartitions` | Times one of them still did not fit and was split again. |

See [EXPLAIN ANALYZE](../reference/explain-analyze.md) for the rest.

## How a hash join spills

The build side is split into partitions by the hash of the join key. When memory runs short, the largest partitions
go to disk. Once the build side is read, the join keeps the partitions that fit in about half the limit, as long as a
quarter of it, or enough to read back the largest spilled partition if that is more, stays free. Rows of the other
side that belong to a kept partition are joined as they arrive; only the rest are written and read again.

So the cost grows with what does not fit: a build side slightly over the limit writes a part of both inputs, one many
times the limit writes nearly all of them. With a limit of a few megabytes, nothing is kept.

## What to change

- **More memory.** A little more helps a join that nearly fits.
- **A fast spill disk.** `krishiv.spill.dir` should be on a local SSD, not on a network volume or a tmpfs (a tmpfs
  holds the spilled data in memory).
- **The spill size.** A query that would put more than `krishiv.spill.maxBytes` on disk, counted over all queries of
  the process, fails with `KRISHIV_SPILL_CAP_EXCEEDED`.
- **Compression.** `krishiv.spill.compression` is `lz4`. On a slow disk `zstd` writes less, for more CPU.
- **Table statistics.** They let the planner put the smaller side of a join on the build side. `EXPLAIN ANALYZE`
  hints when an operator spilled much or statistics are missing.
