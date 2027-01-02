---
description: "Sandboxes in the Krishiv Data Platform: what they are, the profiles, the isolation classes, the backends, and how to turn them on."
---

# Sandboxes and backends

> **Draft.** `platformd` can run the sandbox manager and serves the routes below. Nothing asks for a sandbox yet:
> the notebook kernels and job tasks that will are not on `main`.

A sandbox is where the platform runs code that a person or a service principal wrote. A workspace never makes one
directly: the feature that needs one does, and the platform ends it.

## Profiles

| Profile | For | Ends |
|---|---|---|
| `session` | A notebook's kernel. | After the idle limit (1 hour by default, `sandbox.idle_limits`), or when stopped. |
| `task` | One attempt of a job task. | When its command ends. |

## Files of a task

What asks for a `task` sandbox can hand it files and name files to keep. No job task type does either yet.

| | Most | |
|---|---|---|
| Files in | 32 files, 32 MiB together | In the sandbox's home before the command starts. A path has at most 512 bytes, and each name in it 255. |
| Files kept | 8 files, 32 MiB each, 64 MiB together | Read once the command has ended by itself, whatever its exit code, and stored beside the task's log, for as long as the log. |

A file to keep that is missing, too large or cannot be stored is left out, and the task's result stays the same. Storing
them all may take 30 seconds; one that is not confirmed by then does not count as kept, even if it arrives later. So is
one that is a link, or lies in a folder that is a link: write the file itself. A task that a person or the platform
stopped has nothing kept. The code in the sandbox can put anything in a file that is kept, also its own token, as it
can in its log.

## Output of a task

No job task type runs in a sandbox yet. What a task's command prints, on standard output and standard error, goes into
the log of its attempt while it runs, usually about 10 seconds later, and longer when the backend or the store is
slow. Once the command has ended, also when it failed or was stopped, the rest is stored for at most 30 seconds; what
is not stored by then is lost. Each line of the log is a JSON object:

| Field | |
|---|---|
| `time` | When the line was printed, or when it was stored if the backend does not say. |
| `source` | `task` for what the task printed, `platform` for what the platform says about it. |
| `message` | The line. Bytes that are not UTF-8 are replaced. A long line is cut into several: at 64 KiB, with Docker at 16 KiB. |
| `place` | On some lines: how far the output is stored. For the platform itself. |

- The log of a task that succeeded is closed after at most 30 seconds, also when its sandbox still exists. Output
  stored later comes after the closing line.
- Lines that start with `krishiv-sandboxd:` are notes of the sandbox's agent.
- A task that prints faster than its output is stored can lose the oldest lines. The log says so where they are missing.
  It says so too when the machine's disk was full and lines could not be written there.
- When the platform stops a task and cannot confirm that its code ended, it destroys the sandbox at once. What the task
  printed since the last look, usually about 10 seconds, is then not in the log.
- A log holds 1 GiB; its last line then says that later lines are not stored.
- Output that cannot be stored never changes the task's result.
- **The output is stored as it is printed.** A secret that the code prints can be read by everybody who may read the run.

## Isolation classes

From weakest to strongest: `none`, `process`, `gvisor`, `microvm`, `vm`. A backend declares the class it gives.
A workspace's `sandbox.min_isolation` setting can raise the least class its sandboxes may have; a sandbox that no
backend can give that class is refused, not run with a weaker one.

## Backends

| Backend | State | What it separates |
|---|---|---|
| `local-process` | `platformd` runs it, for an install of one person. | Nothing is promised: class `none`. User code runs as `platformd`'s own user. |
| `docker` | `platformd` runs it. | One container and one network per sandbox; gVisor where the engine has it. Linux engines with root only; not Docker Desktop. |

Kubernetes backends are not built.

## `local-process`

Use it only when one person uses the install: nothing keeps one person's sandbox from another's. The kernel's
Landlock and a system call filter are applied as far as the kernel has them, which is not a promise. A sandbox can
see the names and command lines of the person's other programs, and two processes started by separate commands in
one sandbox cannot signal each other.

Set these on `platformd`. Once `…_AGENT` is set, the next five are required too.

| Variable | Value |
|---|---|
| `KRISHIV_SANDBOXES_LOCAL_AGENT` | The path of `krishiv-sandboxd`. Unset: no sandbox manager runs. |
| `KRISHIV_SANDBOXES_LOCAL_HELPER` | The path of `krishiv-sandbox-files`. |
| `KRISHIV_SANDBOXES_LOCAL_LOG_WRITER` | The path of `krishiv-logwriter`. |
| `KRISHIV_SANDBOXES_LOCAL_ROOT` | The directory of the sandboxes: an absolute, short path, used by one `platformd` at a time. |
| `KRISHIV_SANDBOXES_SINGLE_PERSON` | `true`. Anything else stops `platformd` from starting with these sandboxes. |
| `KRISHIV_SANDBOXES_LOCAL_CONNECT_PORT` | The loopback port of Spark Connect. |
| `KRISHIV_SANDBOXES_LOCAL_FLIGHT_SQL_PORT` | Optional. The loopback port of Flight SQL. |
| `KRISHIV_SANDBOXES_LOCAL_CGROUP` | Optional. A cgroup v2 directory delegated to `platformd`. |
| `KRISHIV_SANDBOXES_LOCAL_RUNTIMES` | Optional. More paths user code may read and run, separated by `:`, such as a Python outside `/usr`. |

The manager starts after `init` has recorded the install, without a restart.

**Limits.** With `…_CGROUP`, CPU, memory and process limits are enforced. Without it they are not, and code that
hides from the platform can be left running after its sandbox counts as destroyed. Nothing limits disk use.

**Restarts.** A sandbox keeps running while `platformd` is down, and a new `platformd` on the same root takes it
up again.

## `docker`

`platformd` talks to a Docker Engine through its socket. A rootless engine is refused. An install has one kind of
sandbox: setting both `…_DOCKER_SOCKET` and `…_LOCAL_AGENT` stops `platformd` from starting.

Images are named as `name@sha256:` and 64 hex digits. Once `…_SOCKET` is set, the variables marked required are
required.

| Variable | Value |
|---|---|
| `KRISHIV_SANDBOXES_DOCKER_SOCKET` | The engine's socket. Unset: no `docker` sandboxes. |
| `KRISHIV_SANDBOXES_DOCKER_AGENT` | Required. The path of `krishiv-sandboxd` in the sandbox images. |
| `KRISHIV_SANDBOXES_DOCKER_HELPER` | Required. The path of `krishiv-sandbox-files` in the sandbox images. |
| `KRISHIV_SANDBOXES_DOCKER_PROBE_IMAGE` | Required. An image with the agent in it, already on the engine. gVisor and the firewall are checked with it. |
| `KRISHIV_SANDBOXES_DOCKER_PROXY_IMAGE` | Required. The egress proxy's image, already on the engine. |
| `KRISHIV_SANDBOXES_DOCKER_PROXY_PROGRAM` | Required. The path of the proxy's program in its image. |
| `KRISHIV_SANDBOXES_DOCKER_CONNECT` | Required. Where the proxy reaches Spark Connect, as `host:port`. |
| `KRISHIV_SANDBOXES_DOCKER_FLIGHT_SQL` | Optional. Where the proxy reaches Flight SQL, as `host:port`. |
| `KRISHIV_SANDBOXES_DOCKER_IMAGE` | Optional. The image for a workspace that has set none. |
| `KRISHIV_SANDBOXES_DOCKER_PROXY_CLOSED` | Optional. More ranges (`address/prefix`) closed to every sandbox, separated by commas. |
| `KRISHIV_SANDBOXES_SINGLE_PERSON` | Optional. `true` when one person uses the install. Unset: several. |
| `KRISHIV_SANDBOXES_WALL_EXTRA_PORTS` | Optional. More ports of this machine that no sandbox may reach, separated by commas. |

An install of several people gets a sandbox only where the engine has gVisor and limits the disk (XFS with project
quotas). There, the ports of `platformd`'s listeners and databases must be closed to sandboxes by the machine's
firewall, and none of its listeners may be given port 0.

## See and stop sandboxes

| Route | |
|---|---|
| `GET /api/v1/w/{ws}/sandboxes` | Newest first. Filters: `profile`, `owner`, `state`. |
| `GET /api/v1/w/{ws}/sandboxes/{sandbox}` | One sandbox. |
| `POST /api/v1/w/{ws}/sandboxes/{sandbox}:stop` | Ends its code and deletes its files. |

A person sees and stops the sandboxes whose code runs with their own rights. Who manages the workspace sees and
stops all of them. To anybody else a sandbox does not exist.
