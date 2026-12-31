# Experiments on the prototype

One command each. The pass lines below were written on 2026-12-30, before the first run on larger data. All processes
run on one machine over loopback, so no result here is a claim about speed over a network, and the log of the leader is
the stand-in `FileStore`, so none is about a metadata store.

```text
KRISHIV_PROTO_DATA=<folder with TPC-H Parquet> crates/krishiv-proto/experiment.sh scale|x4|x8|x12b|x14|e14|e14-codecs [OUT]
```

`OUT/<name>.json` has the outcome, one line per check and all measured times; `run.txt` the commit, the settings and the
load of the machine; `log.txt` the output. Outcomes: `passed`; `failed` (a check, a panic, a time-out); `invalid` (every
check passed but a fault did not happen, so the run proves nothing). A run on a busy machine counts for rows only.

Settings: `KRISHIV_PROTO_SLOTS`, `_MEMORY`, `_PARTITIONS`, `_MAX_PARTITION_BYTES` (128 MiB in the script),
`KRISHIV_PROTO_TEST_REPEATS` (3), `KRISHIV_PROTO_TEST_WAIT` (900 s until a missing event is a hang) and
`KRISHIV_PROTO_TEST_SLOW` (X4's slow worker, `4:0:100`: tasks take 4 times as long, each message is served 100 ms late).

| Name | What runs, on four workers | Passes when |
|---|---|---|
| `scale` | Q1, Q3, Q18; Q18 with a worker that dies holding outputs; Q18 with a leader that dies after two outputs | the rows equal those of one process in every run |
| `x4` | Q1, Q3, Q18 in four arms that take turns: healthy or one slow worker, with and without the leader's answers (exclude, duplicate, rerun) | rows as above; the leader finds the slow worker in every repetition; per query the median with a slow worker and answers is at most 1.2 times the healthy median. Invalid if no query is over 1.2 without answers |
| `x8` | Q3, Q18 with blocking and with pipelined exchanges, each also with a worker that dies in the last stage of a group | rows as above; a group ran, and each death was seen. It has no time limit: the times are the result, from which the cut-over between the modes is taken |
| `x12b` | Q3 written to files; the leader is killed after two outputs, after the intent, before the commit, after it, and after its record; all five again while four clients keep running Q6 | the write is in the history exactly once with the right rows, its client hears that version, no file is left that no commit names, and the standby goes on within 10 s of the kill |
| `x14` | Q1, Q3, Q18 without a pause while standby, leader and workers go from version 1 to 2 one by one, then the switch to writing version 2 | no wrong row, no hang; an answer is lost only with the named error, and at most one per change of the leader. Invalid if fewer than 14 queries ended |
| `e14` | Q3, Q5, Q18, Q21 without a codec, with LZ4 and with zstd 1, over each network of `KRISHIV_PROTO_TEST_NETWORKS`; arms take turns | rows as above; with a codec the frames got smaller; through the store (`KRISHIV_PROTO_TEST_STORE`) every output was read from its object. It has no time limit: the times are the result, judged by the rule in krishiv-internal `research/dist-exp/e14-shuffle-codec` |
| `e14-codecs` | the codecs on frames made from `lineitem` and `orders` by column type, for 32 and 200 partitions, on one thread | every frame comes back as it was. The sizes and speeds are the result |

The two `e14` lines were written on 2026-12-31, before their first run. `KRISHIV_PROTO_TEST_NETWORKS` is a list of `free` (no
limit), a number (each worker's link in Gbit/s, each way) and `store`; default `free,10,25,1.25,store`. The store is
`ENDPOINT/BUCKET/PREFIX` with its keys in the `AWS_` variables.

What the runs do not show: X12b with the real metadata store, in containers and on real disks; X4 with a slow disk or
network of the system (the delay is made in the worker); X14 between two real builds (one binary speaks both versions).
