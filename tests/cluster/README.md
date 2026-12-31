# Containers with limits and faults

`cluster.py` starts a few containers on a network of their own, with CPU, memory, file and disk limits, and breaks them on request.
It needs Docker and Python 3.11, no `sudo`, and knows nothing about Krishiv: the program under test is mounted into the containers.

```text
python3 selftest.py [DATA_FOLDER]   # every limit and fault really takes effect; about 2 minutes, default folder ~/.cache/krishiv-e2
python3 cluster.py list             # runs that have containers
python3 cluster.py clean RUN        # removes one run, for example after its script was killed
```

| Fault | Call | What to know |
|---|---|---|
| Host dies | `kill` | SIGKILL and silence: peers see no closed connection. `restart` brings it back with the same address, rules, clock and `/data`. |
| Process dies | `crash` | The host lives, so its kernel closes the connections and refuses new ones. |
| Long stall | `pause`, `unpause` | Connections stay open. |
| Slow or lossy network, partition | `net`, `partition` | netem on what a node sends, to all or to one peer (at most 15). Changing one rule leaves the others alone, without a gap. Changing the rule of the same target loses the packets the old one was delaying. A partition cuts the two directions about 0.1 s apart. |
| Disk full | `tmpfs={"/spill": "64m"}`, `fill`, `unfill` | A tmpfs with a size limit; its size is added to the memory limit. It is empty after a restart. |
| Slow disk | `disk_read`, `disk_write` | The speed of the disk under `/data`, read at each start: set it and `restart`. Reads from the page cache and writes that nobody syncs are not slowed down. |
| OOM kill | `memory`, then `wait(...).oom` | Swap is off. Set Krishiv's own limit higher than `memory`, else it spills and nothing happens. |
| Wrong clock | `clock=-30`, `set_clock` | libfaketime; the monotonic clock stays right. Only for dynamically linked programs: a static one is refused. Every reading of the clock reads a file, so do not time anything on such a node. |

## Not possible without more rights

- **A full disk that keeps its files over a restart.** `/data` keeps them but shares the machine's disk, so it is never filled. It would need a
  small file system in a file, mounted by root (`mount -o loop`), or a disk quota.
- **Changing the disk speed of a running node.** Docker sets it only at the start; root could write the cgroup's `io.max`.
- **A slow disk on tmpfs, btrfs or a network file system.** They have no block device to limit, and `cluster.py` says so.

All containers share one kernel, one disk and one page cache: this tests behaviour, it never measures separate hosts.
Run one cluster at a time, or give each its own `subnet`.
