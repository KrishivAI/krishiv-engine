---
description: "Keep a workspace's work as code: the krishiv.yaml file, targets, plans and deployments, and exporting a saved query, dashboard or alert made in the console."
---

# Projects as code

> **Draft.** A project cannot be deployed yet. The platform stores bundles and reads projects, targets and
> deployments, but it has no route that applies a plan, and it refuses a plan that declares any resource. The export
> routes below are not served yet either.

A project is a folder, usually in git, with a `krishiv.yaml` and the SQL files it names. It says what the project
owns and which workspaces it goes to. The `krishiv` command line reads it.

## `krishiv.yaml`

```yaml
format: 1
project: sales

targets:
  dev:
    platform: https://krishiv.example.com
    workspace: analytics
    default: true
    isolate: per-user
  prod:
    platform: https://krishiv.example.com
    workspace: analytics

resources:
  compute/etl-small: { size: small, idle_stop: 20m }
  job/daily_revenue:
    compute: etl-small
    trigger: { cron: "0 2 * * *", tz: Europe/Stockholm }
    tasks:
      rollup: { sql: sql/rollup.sql }
```

| Key | What it is |
|---|---|
| `format` | The version of this file's format: `1` |
| `project` | The project's name, which the platform keys deployments by within a workspace |
| `params` | Typed values (`string`, `integer` or `email`), used as `${name}` in any field except a file path |
| `targets` | Where the project goes, by name |
| `resources` | What the project owns, by address: `schema/`, `table/`, `compute/`, `job/`, `secret/`, `saved_query/`, `dashboard/` and `alert/` |

## Targets

A target names a platform and a workspace on it. `-t <name>` chooses one; without it, the command takes the target
marked `default: true`.

| Key | What it does |
|---|---|
| `platform`, `workspace` | The platform's address and the workspace there. You use the profile signed in to that address |
| `default` | The target used when `-t` is absent; at most one target has it |
| `isolate: per-user` | Each person gets their own copy: names end in the person's suffix |
| `run_as` | The identity jobs run as; without it, the person who deploys |
| `patch` | Overrides by `address.field.path`, for this target only |
| `params` | Values of the project's parameters for this target |

## Plans and deployments

`krishiv plan -t <target>` uploads the project's files as a bundle and asks the platform what a deploy would change.
The platform checks every resource and your rights, and lists every problem at once. A plan with a problem is not
stored.

| Limit | Value |
|---|---|
| A bundle | 1 MiB |
| Resources in one plan | 200 |
| A stored plan | 24 hours |

The routes are under `/api/v1/w/{ws}/projects` in the repository's `openapi.json` (see the
[API overview](../reference/api/index.md)).

## Bring in work made in the console

A saved query, a dashboard or an alert that somebody made in the console can be written as YAML:

```bash
krishiv export dashboard/revenue -t prod   # print it
krishiv import dashboard/revenue -t prod   # add it to krishiv.yaml
```

- Run both in the project's folder: they use the targets in its `krishiv.yaml`.
- The address is `saved_query/<name>`, `dashboard/<name>` or `alert/<name>`. The name is at most 64 lower-case
  letters, digits and `_`, a letter first.
- `import` changes only your `krishiv.yaml`. The object in the workspace stays as it is, and the project does not
  manage it: a deploy to that workspace is refused while an object of that name exists there.
- `import` needs a target that everyone shares, not one with `isolate: per-user`.
- A text that holds `${` cannot be exported: a project reads it as a parameter.

The routes behind it are `GET /api/v1/w/{ws}/saved-queries/{id}/export`, and the same under `dashboards` and
`alerts`. They take the object's id, not its name. The list route of each kind returns the ids, and those of
saved queries and dashboards take a `name` filter.
