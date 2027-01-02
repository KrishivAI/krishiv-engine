---
description: "What the Krishiv Platform sends over the network: nothing by itself, and which setting makes it connect to what."
---

# What the platform sends

The Krishiv Platform sends nothing to Krishiv AI or to anyone else by itself. It has no telemetry, no usage
statistics, no licence check and no update check, so there is no switch to turn them off. It connects only to the
addresses that the install, an admin or a user of the platform gave it.

## Where it connects

| Goes to | What sends it there |
|---|---|
| Database | The addresses in the files that `KRISHIV_DATABASE_APP_URL_FILE` and the other `KRISHIV_DATABASE_*_URL_FILE` settings name. The platform keeps its own data there. |
| Object store | `KRISHIV_OBJECT_STORE_URL`. The files of volumes. A browser reaches the store at `KRISHIV_OBJECT_STORE_PUBLIC_URL`, if that is set. |
| Computes | A compute that someone starts. The platform sends it statements and reads their results. A compute is a process beside the platform, or a Pod if the platform runs computes on Kubernetes. |
| Identity provider | An admin adds an OpenID Connect provider ([Single sign-on](reference/identity/index.md#single-sign-on)). The platform asks it for its keys and exchanges sign-in codes. |
| An organization's mail server | An admin sets one ([Invitations by email](console/admin.md#invitations-by-email)). The platform hands it invitations, the sign-in resets that an admin asks to email, and the admin's test email: a name, an address and a one-use link. |
| Token issuer | An admin adds a [trust rule](reference/identity/tokens.md#exchanging-a-workloads-token) to a service principal. When a workload exchanges a token of that issuer, the platform asks the issuer for its keys. A Kubernetes rule with pasted keys sends nothing. |
| Kubernetes API | `KRISHIV_COMPUTES_KUBERNETES_NAMESPACE`. The API server of the cluster the platform runs in. |
| The platform's own programs | The programs of one install call each other, on other machines if the install puts them there: a router and the collector beside a compute call `platformd` over TLS, and the sandbox manager calls its agents. |
| A customer's PostgreSQL server | *(design)* A PostgreSQL server that someone registers. This version has no way to register one, so it connects to none. |
| Webhooks | *(design)* An address that someone adds for events. This version refuses to add one, so it sends none. |
| Hosts a sandbox may reach | *(design)* The host names an admin allows for sandboxes. This version starts no sandboxes. |

A name in an address is looked up with the machine's own name server.

A compute runs the SQL and the Python that people give it. It connects to what that code reads and writes, for
example a bucket that a query names.

The console loads its scripts, styles and fonts from `platformd` itself, not from another site.

## What the installer downloads

`install.sh` downloads the release's files and Docker downloads the container images from GitHub. The installed
platform does not look for newer ones. When `cosign` is installed, the installer also runs it to verify the
files' signatures, and `cosign` can contact the Sigstore services for that.

## How this is checked

Two checks in the platform's repository hold this page to the code:

- `cargo xtask outbound-calls` fails when a source file uses a known way to open a connection and is not listed with a
  row of the table, or when the row it is listed with is gone. It reads names, not addresses: it does not see a second
  destination in a listed file, or a connection that a dependency opens by itself.
- The test `a_default_platformd_connects_to_its_database_only` starts `platformd` with its default settings, sets up
  an admin and records every address the program connects to. Any address other than the database's fails it.
  It runs every night on Linux and covers what those settings start, from the start of the program until 20 seconds
  after the setup. It does not cover features that an admin turns on later: the table lists those.
