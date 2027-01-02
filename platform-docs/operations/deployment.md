---
description: "The Docker Compose form of an install: what runs on the host, what it listens on, where the data is and how to choose."
---

# Deployment

0.1 has one form: Docker Compose on one host. `install.sh` sets it up. There is no supported Kubernetes
form in 0.1 ([a preview for testing](kubernetes.md) is in the repository), and the installer refuses `--form binary`.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/deployment-dark.svg">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/deployment-light.svg" alt="On one host, Docker Compose runs platformd, postgres and minio, and install.sh runs migrate once before it starts platformd. Computes are processes inside platformd. A browser on the host reaches platformd on port 8470 and minio on port 8473. platformd, postgres and minio each keep their data in a Docker volume of their own.">
</picture>

## Is it enough for you?

| You want to | Compose form of 0.1 |
|---|---|
| Try the platform on one machine | Yes |
| Keep data that you cannot lose | No: the database is one `postgres` container on this host, and the installer does not set up an external one |
| Connect PySpark or another Spark Connect client | No: the computes' ports are not published |
| Run code that you do not trust | No: computes run as the same user, in the same container, as `platformd` |
| Run on several hosts | No |

[What an install starts](../reference/install.md#what-this-form-does-not-do) says more about each limit.

## What listens on the host

Each port is published on `127.0.0.1` only.

| Port | Service | For |
|---|---|---|
| 8470 | `platformd` | The console, the REST API and MCP |
| 8471 | `platformd` | `/livez`, `/readyz` and `/metrics` |
| 8473 | `minio` | Browsers send and read the files of volumes here, with a signed URL for one file that lasts minutes |

To reach the platform from another machine, read [Behind a reverse proxy](../reference/reverse-proxy.md) first.

## Where the data is

| Docker volume | What it holds |
|---|---|
| `krishiv_krishiv-platformd` | Tables and sample data, under `lake/`; the computes' files and logs; the platform's keys, under `authority/` |
| `krishiv_krishiv-postgres` | The platform's database |
| `krishiv_krishiv-minio` | The files of volumes |

The passwords are in `secrets/` in the install folder, not in a volume. A copy of that folder holds them.

## Install, run again and replace

```sh
sh install.sh [--dir DIR] [--reuse | --replace]
```

Download `install.sh` from the [releases page](https://github.com/KrishivAI/krishiv-platform/releases) and read it
before you run it. It needs Docker 24 or later with Docker Compose 2, `curl`, `sha256sum` or `shasum`, 4 GB of memory and 10 GB of free disk,
and the ports above free. It names what is missing before it writes anything. When `cosign` is installed it also checks the release's
signature. The [Quickstart](../quickstart.md) takes you through the first sign-in.

- `--dir DIR` chooses the install folder; without it, `~/krishiv`.
- `--reuse` starts an install that is already there, as it is.
- `--replace` **deletes the install and all of its data**, then installs again. It asks you to type `yes` at the
  terminal first.

Without `--reuse` or `--replace`, a run over an existing install changes nothing: it reports a ready install of
the same version, and refuses anything else. 0.1 has no upgrade: `--reuse` refuses an install of another version.

| Exit code | Meaning |
|---|---|
| 0 | Done, or already installed and ready |
| 1 | A step failed |
| 2 | Something is missing on the host; the line that starts with `missing:` says what |
| 3 | An install is already there, or `--reuse` or `--replace` could not be used |
| 64 | Wrong arguments |

## Program secrets

> **Draft.** No route accepts these secrets yet, so an install has no reason to make one today.

A program of the install that asks `platformd` for a certificate proves who it is with a bootstrap secret.
`platformd admin init --program-secret <program>:<role>:<path>` makes a secret and writes it to `<path>`, with mode
`0440`. Repeat the flag for more than one. `platformd` keeps only the SHA-256 of each secret.

| Program | Roles |
|---|---|
| `krishiv-dataplane` | `default`, `external`, `files`, `platform-mcp`, `relay` |
| `krishiv-router` | `default` |
| `krishiv-collector` | `default` |

The role `external` is for tests of connections. No program of this release uses it yet.

For example, `platformd admin init --no-link --program-secret krishiv-router:default:/etc/krishiv/router.secret`.

A second run refuses a pair that already has a secret. Add `--rotate` to write a new one; the old one is still
accepted for 24 hours. Add `--rotate --now` to stop accepting the old one at once, for example after a leak.

The secrets are stored before the files are written. If a file cannot be written, the command still writes the
others and shows the link, then exits with 1 and names each failed path. Those secrets are already stored, so run
the command again with `--rotate` for those pairs.

`platformd admin program-secret list` shows each pair that has a secret, and until when (in unix seconds) its earlier
secrets are accepted. `platformd admin program-secret remove <program>:<role>` drops the current and earlier secrets
of one pair. It does not delete the file.
