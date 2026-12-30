---
description: "Run a connector of your own as a job's container task, and keep it from loading a row twice."
---
# Bring your own connector image

To load from a source the platform has no connector for, you can build an image with your own program and run it as a
job's `container` task. It is not an ingest: rows land where your program writes them, and
the platform does not track its position in the source.

A job with a `container` task cannot be saved yet, so you cannot use this page's steps today (see [Jobs](../../console/jobs.md)).

## The task

A `container` task names an image by digest, and the program and its arguments, which run without a shell:

```json
{
  "kind": "container",
  "image": "registry.example/loader@sha256:<digest>",
  "command": ["/opt/loader/load", "--table", "sales.raw.orders"]
}
```

## What an admin sets up

- The image is listed in `[jobs] container_images` in `platformd.toml`, exactly as the task names it. The list is empty
  by default, which runs no image. See [Install](../install.md).
- Sandboxes are configured, and the image is already in the container engine that runs them. See
  [Sandboxes](../sandboxes/index.md) for what an image needs there.

## What the program gets

- A token of the run's run-as identity in the workspace, with that identity's rights, and the platform's addresses and
  trust roots. List only images you trust with these.
- The workspace's network access. With the `docker` backend, the internet is reached only as HTTP and HTTPS through a
  proxy: a database driver or SSH cannot connect out. See [Network access](../sandboxes/network.md).
- 1 CPU, 2 GiB of memory and 10 GiB of disk.

## Success and retries

Exit with code 0 only when the rows are committed. Another exit code, the task's timeout, a lost sandbox or a refused
one fails the attempt. A retry starts the program again from the beginning, and so does a new run of the job.

## Do not load a row twice

A program that stops after it wrote rows, and before it noted how far it got, loads those rows again. To prevent this,
write the position **with** the rows, in the same commit:

1. Keep two things from the source with each row in the target table: its row id, and its position, for example the
   change time.
2. At the start, read the highest position in the table and ask the source for rows from that position on, that position
   included. Write them with `MERGE` on the source's row id, so that a row already there is updated and not added again.
3. Write rows in the order of that position, so that a commit never leaves a gap behind the highest one.

Let only one run load at a time: set the schedule to **Skip this run** or **Queue it**, and do not use **Run now** while a
run is going.

The platform cannot promise exactly-once loading for your image: it does not see what your program reads or writes.
