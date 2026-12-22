---
description: "Install Krishiv Platform 0.1 on one machine, sign in with a passkey, make a token and run the first query."
---

# Quickstart

This takes about ten minutes on a machine with Docker. Every step is the one the 0.1 install and the console
do; nothing here needs a feature after 0.1.

## Before you start

- Docker 24 or later with Docker Compose 2, `curl`, 10 GB of free disk and 4 GB of memory.
- Linux on x86-64 or ARM, and a browser that supports passkeys, on the same machine (setup and every sign-in use
  `http://localhost:8470`, not `127.0.0.1`).

## 1. Install

Download `install.sh` from the [release page](https://github.com/KrishivAI/krishiv-platform/releases/tag/v0.1.0), read
it, and run it. It needs no `sudo`. Its files go to `~/krishiv`, and the data to Docker volumes:

```sh
sh install.sh
```

The installer checks the compose file it downloads by SHA-256, and by signature when `cosign` is installed.

## 2. Make the first administrator

```sh
~/krishiv/krishiv setup --open
```

This opens the setup page in your browser. Make the first administrator with a password and a passkey. The setup link
works once. On a machine that other people use, run `~/krishiv/krishiv setup --print` instead, which prints the link
and does not open it.

Setup creates the organization, the workspace `default`, and the compute `default`.

## 3. Sign in

Sign in at `http://localhost:8470` with the passkey (and the password, as set up). Every sign-in needs the passkey on
this browser. If you lose it, see [A lost passkey](reference/install.md#a-lost-passkey): the recovery adds a new
account for the same person and does not remove the old one.

## 4. Make a token

Open **My tokens** in the console and create a personal token. The token is shown once. Krishiv keeps only its hash, so
copy it now. Use a `read` scope for queries that only read. Tokens and their lifetimes are in
[Tokens and drivers](reference/identity/tokens.md).

## 5. Run the first query in the console

1. Open the **SQL editor** in the workspace `default`.
2. Load the sample data with the console's button, when it is offered.
3. Run a `SELECT` over one of the sample tables the editor lists. The result appears in the page, and the query
   appears in **query history** with its details.

The compute starts when the query needs it. If it is stopped, the console starts it first.

## What you cannot do yet

- **PySpark and other Spark Connect clients cannot connect to a compute from outside the container in 0.1.** Run SQL
  from the console, or from a script through the HTTP API with a personal token. See [Tokens and drivers](reference/identity/tokens.md).

## Next

- [Overview](overview.md): what 0.1 gives you and what it does not do.
- [What an install starts](reference/install.md): the containers, the secrets and the limits.
