---
description: "What the Krishiv Platform 0.1 is, what one install runs, and what 0.1 does not do yet."
---

# Overview

Krishiv Platform is a self-hosted lakehouse for the Krishiv Engine. One `platformd` install gives you a console, an API
and a catalog for tables stored as Apache Iceberg tables, and computes that run Krishiv Engine servers. The engine is
open source under Apache-2.0; the platform is open source under AGPLv3.

This is version 0.1, released with the Krishiv Engine 0.3.2. Pages that describe something 0.1 does
not serve yet say **Not in 0.1** at the top.

## What 0.1 gives you

- **A console** at `http://localhost:8470`, with sign-in by password and passkey, a SQL editor, query history, and
  computes you can create, start, stop and delete.
- **Computes.** A compute is a Krishiv Engine server that runs inside the platform's container. The setup makes one
  compute, `default`. Computes start when a query needs them and stop after an idle time.
- **Tokens.** Personal tokens that you make in the console, list and revoke.
- **Scripts.** A script can run the same SQL through the HTTP API with a personal token. See
  [Tokens](reference/identity/tokens.md).
- **An API** described in OpenAPI, and an Iceberg REST catalog. See [API overview](reference/api/index.md).

## What one install runs

`platformd`, a PostgreSQL database and a MinIO object store, in Docker Compose, from one folder on your machine. The
details are in [What an install starts](reference/install.md). Tables are not in MinIO in 0.1.

## What 0.1 does not do

These are listed in the platform's own docs and release notes. Check them before you plan around the platform:

- **No MCP endpoint and no agents.** See [Agents](agents/index.md) for what is planned.
- **Drivers cannot reach a compute.** Spark Connect clients such as PySpark cannot connect from outside the container
  in 0.1. Run SQL from the console, or from a script through the HTTP API with a personal token.
- **One person per install.** 0.1 has no invitations and no way to remove people.
- **No single sign-on, no workspace create page, no catalog pages** in the console.
- **Limits are not enforced.** Compute sizes do not cap CPU or memory, and computes are not separated from the
  platform's user.
- **Not for production data you cannot lose.** The installer uses a Postgres container for trials. Read the
  [install reference](reference/install.md) first.

## Where to start

- [Quickstart](quickstart.md): install, sign in, make a token and run your first query.
- [Tokens and drivers](reference/identity/tokens.md): which token to use for which tool.
- [Install reference](reference/install.md): what the install starts and what it does not separate or limit.
