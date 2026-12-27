---
description: "From nothing to a first query on one machine: install, first sign-in, first compute, sample data, SQL, and PySpark."
---

# Quickstart

This page takes you from an empty machine to a query in the SQL editor. Everything runs on that machine.

You need:

- Linux on x86-64 or ARM, with Docker 24 or later and Docker Compose 2
- 4 GB of memory and 10 GB of disk for Docker
- `curl`, and a browser that supports passkeys

## 1. Install

Download `install.sh` from the [releases page](https://github.com/KrishivAI/krishiv-platform/releases), read it, and
run it. It needs no `sudo`.

```sh
sh install.sh
```

The files go to `~/krishiv` and the data to Docker volumes.
[What an install starts](reference/install.md) lists the containers and what this form does not do.

## 2. Sign in for the first time

Make the setup link and open it:

```sh
~/krishiv/krishiv setup --open
```

On a machine without a browser, or one you share, use `setup --print`: it prints the link and opens nothing. The link
works once, for one hour, and only on the machine itself.

On the page **Set up Krishiv**:

1. Fill in the organization's name, your name, your email address and a password of 8 characters or more. Select
   **Continue**.
2. Add a passkey. Each later sign-in asks for it.

You are now the first administrator, in a workspace named `default`. The console is at `http://localhost:8470`. Use
`localhost`, not `127.0.0.1`: the passkey is tied to that name.

## 3. Your first compute

A compute is a Krishiv engine that runs your statements. Setup made one, also named `default`, and started it. Open
**Computes** to see its state.

## 4. Load the sample data

On **Home**, select **Load sample data**. It loads tables derived from TPC-H at a small scale, about 30 MB, into
`samples.tpch`. The files are already on the machine, so nothing is downloaded.
When the sample data is already loaded, **Home** says so and shows no button.

## 5. Run a query

When the load is done, **Home** links to the SQL editor with a sample query. You can also open **SQL** and type it:

```sql
SELECT l_returnflag, l_linestatus, count(*) AS line_items, round(sum(l_extendedprice), 2) AS revenue
FROM samples.tpch.lineitem
GROUP BY 1, 2
ORDER BY 1, 2
```

Select **Run**, or press Ctrl+Enter. The statement is now in **Queries** too, with who ran it and on which compute.

Statements only read for now. One that writes, a `SET` or a temporary view is refused with
`KRISHIV_STATEMENT_READ_ONLY`.

## 6. Connect PySpark

> **Draft.** On a one-machine install, a driver cannot reach a compute yet: the computes have no address outside their
> container. This section describes the connection for a compute that has an address.

A compute speaks Spark Connect, so PySpark connects to it as a remote session.

1. Open **Profile**, then **Tokens**, and make a token. Copy it: it is shown once.
2. Put it in the environment variable `KRISHIV_TOKEN`.
3. Open the compute and its **Connect** panel, and copy the snippet. It has this form:

```python
import os
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote(
    "sc://<compute address>/;use_ssl=true;token=" + os.environ["KRISHIV_TOKEN"]
).getOrCreate()
```

[Tokens and drivers](reference/identity/tokens.md) covers the kinds of token and how to revoke one.

## Stop and start

```sh
~/krishiv/krishiv status
~/krishiv/krishiv stop
~/krishiv/krishiv start
```

Stopping keeps your data. It ends every compute and its running queries.

## Next

- [Architecture](concepts/architecture.md): what the parts are and where each runs.
- [Load data](console/load-data.md): put a file into a table, in the console or over the API.
- [Workspaces and tenancy](concepts/workspaces-and-tenancy.md): how to divide work between teams.
- [Connect an agent](agents/connect-an-agent.md): the same data, over MCP.
- [Security](security/index.md): read it before you open the install to other machines.
