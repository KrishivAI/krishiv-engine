---
description: "The parts of the Krishiv Data Platform: control plane, computes, storage and PostgreSQL, what each does and where it runs."
---

# Architecture

The platform separates three things: the **control plane** that decides, the **computes** that do the work, and the
**storage** that keeps the data.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/architecture-dark.svg">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/architecture-light.svg" alt="Browsers, API clients and agents call platformd. It keeps its state in PostgreSQL, runs statements on computes and signs URLs for the object store. Computes read tables in the storage root.">
</picture>

## The parts

**Control plane.** One program, `platformd`. It serves the console, the REST API and MCP for agents, all at one
address. It signs people in, decides each request against the [grants](../reference/identity/access.md), holds the
catalog, and starts, watches and stops computes.

**Computes.** A compute is one or more Krishiv engines with a size that you choose. It runs SQL and Spark Connect
sessions. A workspace can have several, so that a heavy job and a dashboard do not share one engine. Stop a compute and
the tables stay: they are in storage.

**Storage.** There are two places, for two kinds of data:

| Place | What it holds |
|---|---|
| Storage root | The managed tables, in the Apache Iceberg format: data files and metadata files. A folder on the machine |
| Object storage | The files of volumes. Any store with the S3 protocol; the one-machine install brings one |

**PostgreSQL.** The control plane's own database: people, teams, grants, the catalog's names and current versions,
query history and audit records. Your table rows are not in it.

> **Draft.** *The router.* Drivers such as PySpark will reach every compute through one address. The router reads only
> the server name at the start of a TLS connection and passes the bytes on. It does not decrypt them and holds no key
> or token. The code is merged; no release starts it yet.

## How data moves

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/data-flow-dark.svg">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/data-flow-light.svg" alt="Top: a file goes from the browser straight to the object store with a URL that platformd signed. Bottom: a query goes through platformd to a compute, which reads the table's files and sends rows back.">
</picture>

**A file into a volume.** The browser asks `platformd`, which checks the grant and answers with a signed URL. The URL
is for one object and works for 15 minutes at most. The bytes then go straight to the object store, never through
`platformd`.

**A query on a table.**

1. You send the statement to `platformd`, from the console, the API or an MCP client.
2. `platformd` sends it to the compute over TLS, on your behalf.
3. The compute asks the catalog for each table in the statement. The catalog checks *your* grants, not the compute's,
   and answers with the table's current files.
4. The compute reads the files and returns the rows by way of `platformd`.

## What runs where

| Part | On one machine (Docker Compose) |
|---|---|
| `platformd` | A container. Console and API on `127.0.0.1:8470` |
| Computes | Processes inside the `platformd` container, up to ten |
| Storage root | A Docker volume |
| Object storage | A container, on `127.0.0.1:8473` |
| PostgreSQL | A container |

This form is for one machine and for trials. [What an install starts](../reference/install.md) says what it does not
separate or limit.

> **Draft.** *Kubernetes.* An operator can run computes as pods. A compute there has no catalogs and no address for
> clients yet, so it is not a form to install.

## Next

- [Workspaces and tenancy](workspaces-and-tenancy.md)
- [Security](../security/index.md)
- [Iceberg REST catalog](../reference/iceberg-rest/index.md)
