---
description: "The krishiv command-line binary: what each command does on the current release, and where each guide is."
---

# The `krishiv` command line

There is one `krishiv` binary. It runs the engine on a single machine, serves it to other programs, and checks
projects before they run. The commands it has depend on the release you installed. This page lists what the binary
does and links to each guide. The full list of flags is in the [reference](reference.md).

Install it with the [install script](install.md), or see [Install](../get-started/install.md) for the other forms.

| Command | What it does | Guide |
|---|---|---|
| `krishiv sql` | Runs SQL from `-e`, `-f` or standard input, on local files, and prints the result | [Run SQL from the command line](../guides/run-sql-from-the-command-line.md) |
| `krishiv server` | Serves Spark Connect and the admin API on one host, with the web UI when started with `ui` | [Deployment](../guides/deploy.md) |
| `krishiv health` | Asks a running server whether it answers, and exits 0 when it does | [Deployment](../guides/deploy.md) |
| `krishiv doctor` | Checks a server configuration before start: settings, authentication, TLS files, ports, directories | [Deployment](../guides/deploy.md) |
| `krishiv ui` | Opens stored query profiles in the web UI, with no server and no engine | [Deployment](../guides/deploy.md) |
| `krishiv check-compat` | Lists Spark functions in `.py`, `.sql` and `.ipynb` files that Krishiv does not fully support | [Compatibility](../concepts/compatibility.md) |
| `krishiv debug-bundle` | Collects a redacted diagnostic archive for a bug report | [Compatibility](../concepts/compatibility.md) |
| `krishiv mcp` | Serves read-only tools over the Model Context Protocol on standard input and output | [Deployment](../guides/deploy.md) |

Not every command is in every build: `mcp` and `ui` are present only in builds made with those features. Run `krishiv --help` to see the commands of the binary you have, and
`krishiv <command> --help` for one command's flags.

## Exit codes

A command exits 0 when it succeeds. `krishiv sql` exits 1 when a query fails. `krishiv debug-bundle` records a
failed statement in the bundle and still exits 0; it exits non-zero only on an I/O or setup failure. `krishiv doctor`
and `krishiv health` exit 1 when a check fails.
