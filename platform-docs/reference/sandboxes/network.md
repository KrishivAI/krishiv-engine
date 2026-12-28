---
description: "What code in a Krishiv Data Platform sandbox can reach on the network, under each backend, and the workspace settings that restrict it."
---

# Network access from sandboxes

> **Draft.** Only notebook (`session`) and job (`task`) sandboxes are designed here so far; apps and code
> sandboxes for agents are not built.

**Under `local-process`, no network rule is enforced.** A sandbox reaches whatever `platformd`'s machine reaches,
its local listeners included, whatever the workspace's settings say. This is one reason it is for an install of
one person only.

## The workspace settings

| Key | Value | Default |
|---|---|---|
| `kernel_internet` | Whether sandboxes reach the internet. | `true` |
| `kernel_internet.hosts` | Up to 200 hosts, `name` or `name:port`, reached while `kernel_internet` is `false`. | empty |

Each is read and written with `GET` and `PUT /api/v1/w/{ws}/settings/{key}` by an organization or workspace admin.

## What a backend that enforces them gives

The `docker` backend enforces the settings (it cannot be selected in `platformd` yet):

| Destination | |
|---|---|
| The workspace's Spark Connect and Flight SQL endpoints | Open. |
| The internet, with `kernel_internet` on | HTTP and HTTPS through the egress proxy only: no database driver, no SSH. |
| The listed hosts, with `kernel_internet` off | Through the egress proxy. |
| Private, shared, loopback, link-local (cloud metadata) and multicast addresses | Closed. |
| Ports of the Docker host | Docker leaves them open to containers; only the host's firewall closes them. The backend checks, and makes no sandbox while one it was told to keep closed can be reached. It never changes the firewall. |
