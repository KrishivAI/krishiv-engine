---
description: "How Python UDFs run in a single-node Krishiv server: sandboxed worker processes, what they can and cannot do, and the settings that control them."
---

# Python UDFs in the server: the sandbox

There are two ways to run a Python UDF in Krishiv, and they are protected differently.

- **In your own process** (`@udf`, `pandas_udf` and `arrow_udf` in the Python package). The function runs in the
  process that calls it, with that process's permissions. It is not sandboxed. Use it for your own code.
- **In a single-node server** (`krishiv server`, Spark Connect clients). The function a client sends runs in a
  worker process that the server starts for it. The worker is sandboxed, so client code cannot reach the server's
  memory, its network or its files outside the allowed paths.

This page covers the second case.

## What runs in a worker

Each worker belongs to one client session and one principal. The server never runs client Python itself. A worker
starts only when a UDF needs one, is reused for the next call of the same session, and stops after
`krishiv.python.worker.idleTimeout` without use or when the session ends.

The server runs scalar Python UDFs (`udf`, `pandas_udf`, `arrow_udf`, also the iterator forms), grouped-aggregate
`pandas_udf`s and `arrow_udf`s, the `mapInPandas` and `applyInPandas` families and Python table functions (UDTFs) in
workers.

## Requirements

- Linux. The sandbox uses Landlock and seccomp, which are Linux features. On a kernel without them, a server with
  `krishiv.udf.sandbox=on` refuses the UDF instead of running it unprotected.
- Each worker interpreter (`krishiv.python.worker.executables`) needs Python 3.11 or later, `pyspark-client`
  (or `pyspark`) of the same version as your client, `pyarrow` 18.0.0 or later (also with a PySpark 3.5 or 4.0
  client, whose own minimum is lower) and `pandas`. The worker does not need the `krishiv` package.

The default interpreter is the `python3` on the server's `PATH`, which on most systems has none of these packages.
Make an environment for the workers and name it when you start the server:

```bash
python3 -m venv /opt/krishiv-udf
/opt/krishiv-udf/bin/pip install 'pyspark-client==4.2.0' 'pyarrow>=18' 'pandas<3'
krishiv server --conf krishiv.python.worker.executables=/opt/krishiv-udf/bin/python
```

When no listed interpreter can run UDFs, the server prints `Python UDFs are refused` with the reason at start-up, and
each UDF call fails with `KRISHIV_PYTHON_WORKER_UNAVAILABLE`. Queries without Python UDFs are not affected.

## What the sandbox allows and blocks

| Blocked | Allowed |
|---|---|
| Network sockets. A worker has no network access. | Reading and writing in the worker's own private directory. |
| Running other programs (`exec`), except the worker's own interpreter. | Reading the Python libraries and files the worker needs to run. |
| Reading or writing files outside the allowed paths. | Threads. |
| Debugging or inspecting other processes (`ptrace`), and signalling them. | Memory, CPU and file-size limits, enforced per worker. |
| Mounting filesystems, namespaces, kernel modules and similar system calls. | |
| System V shared memory, semaphores and message queues, and POSIX message queues. Each call raises `PermissionError`. | |
| Forking. Blocked by default; see `krishiv.python.worker.sandbox.allowFork` below. | |

A UDF that breaks a limit gets an error, and the worker is replaced. The server keeps running.

## Errors you may see

| Error | Meaning |
|---|---|
| `PYTHON_EXCEPTION` | Your function raised an exception. The message includes the Python traceback. The worker is reused. |
| `KRISHIV_PYTHON_WORKER_EXITED` | The worker stopped unexpectedly, through a crash, a signal, a memory limit or a protocol error. The message gives the exit code or signal and the last lines of the worker's stderr. |
| `KRISHIV_PYTHON_WORKER_UNAVAILABLE` | No interpreter in `krishiv.python.worker.executables` has `pyspark` and `pyarrow` on Python 3.11 or later. See [Requirements](#requirements). Up to 0.3.2 this was a redacted `INTERNAL_ERROR`. |
| `KRISHIV_UDF_SANDBOX_UNAVAILABLE` | The sandbox is on, but this system cannot enforce it, or a worker could not start inside it. The server log names the step that failed. Up to 0.3.0 a worker could fail this way at random under the default `krishiv.python.worker.memoryLimit`; on those releases, set it to `8g`. |
| `PYTHON_VERSION_MISMATCH` | The client's PySpark version does not match the worker's. |

## Settings

| Setting | Default | What it does |
|---|---|---|
| `krishiv.udf.sandbox` | `on` | Set to `off` to run workers without the OS sandbox. Use this only on a trusted machine. |
| `krishiv.python.worker.executables` | `python3` | Interpreters the workers may run. Absolute paths, or names found on the server's `PATH` at start-up. |
| `krishiv.python.worker.idleTimeout` | `1min` | How long an idle worker is kept for the next call of its session. |
| `krishiv.python.worker.maxPerSession` | `8` | Most workers one session runs at once. More calls wait. |
| `krishiv.python.worker.maxTotal` | `64` | Most workers the server runs over all sessions. |
| `krishiv.python.worker.maxPerTenant` | `32` | Most workers, and most running calls, of one tenant over all its sessions. More calls wait; one tenant cannot take every worker or call thread. Sessions without a tenant count per principal; with authentication off (one local principal) there is no cap, only `maxTotal` and `maxPerSession`. |
| `krishiv.python.worker.memoryLimit` | `1GB` | Address-space limit per worker (`2GB` for a free-threaded interpreter when unset). A UDF that allocates past it gets a `MemoryError`, or its worker ends. |
| `krishiv.python.worker.tenantMemoryLimit` | unset | Address-space limit per worker of a tenant, when lower than `memoryLimit`. |
| `krishiv.python.worker.sandbox.allowFork` | `false` | Lets a UDF fork (`multiprocessing`, `os.fork`). The other limits still apply to the forked processes. |

All of these are set at start-up. Restart the server after a change.

A worker starts with `OPENBLAS_NUM_THREADS`, `OMP_NUM_THREADS` and `MKL_NUM_THREADS` set to `1`: NumPy and similar
libraries would otherwise start one thread per core, which does not fit the memory limit on a machine with many
cores. The server already runs several workers at once. A UDF that wants more threads can raise the number with
[`threadpoolctl`](https://github.com/joblib/threadpoolctl), if the worker's interpreter has it. `OMP_NUM_THREADS`
also bounds any other OpenMP user in the worker, so a UDF that relied on such a library's own parallelism now runs
on one thread.

Up to 0.3.2 these variables are not set. If every UDF fails with `KRISHIV_PYTHON_WORKER_EXITED` and OpenBLAS
`blas_thread_init` errors, start the server with `--conf krishiv.python.worker.memoryLimit=2GB`.

## Persisting a function

A client can keep a registered Python UDF with the `krishiv.v1.PersistPythonFunction` command (`drop` removes it).
The server advertises the `persistpythonfunction` capability whether or not it has a function catalog; without one
(`python-function-catalog` build feature of `krishiv` and `krishiv.connect.pythonFunctions.catalog`) the command is refused with
`KRISHIV_UNSUPPORTED_FEATURE`. Stored functions are per tenant (an untenanted principal is its own key); replacing
or dropping another principal's function needs `Manage` on the cluster.
