---
description: "How the platform protects an install: sign-in, tokens, isolation, storage keys, TLS and audit, what to harden, and how to report a problem."
---

# Security

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/trust-boundaries-dark.svg">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/trust-boundaries-light.svg" alt="Five boundaries: callers to platformd, platformd to PostgreSQL, platformd to computes, computes to the catalog, and browsers to the object store.">
</picture>

## Sign-in

A password alone never signs a person in: there is always a second step, such as a passkey. People can also sign in
with the organization's OIDC provider. Only an organization administrator adds people, and the last administrator
cannot be deactivated. Deactivating a person ends their sessions.
[Signing in and principals](../reference/identity/index.md) has the details.

> **Draft.** An invitation code cannot be used yet. A person you add gets in by signing in with the organization's OIDC
> provider.

## Tokens

Scripts and drivers use a token, never a password. A token is shown once and only its hash is kept. It has a scope and
an end date at most 365 days away, and you can revoke it. Give each program its own, with the smallest scope that
works. See [Tokens and drivers](../reference/identity/tokens.md).

An MCP client works as the person who signed in to it, with that person's grants.

> **Draft.** An agent will be a principal of its own, with an owner and a switch that suspends it. An administrator can
> make one now, but it cannot sign in yet. See [Agents](../agents/index.md).

## Isolation

- **Every request is decided.** `platformd` first establishes who calls, then checks what they may do. The console, the
  API and MCP go through the same decision.
- **The database is a second check.** `platformd` uses database roles with only the rights they need. It does not start
  with a role that could pass over the row-level policies.
- **A compute acts for a person.** For each table, the catalog checks the grants of the person who runs the statement.
- **On one machine, computes share the platform's container.** They run as the same system user as `platformd`. Read
  [what this form does not do](../reference/install.md#what-this-form-does-not-do) before you rely on it.

## Storage keys

The object store's key stays with `platformd`. A browser gets a signed URL for one object, valid for 15 minutes at most.
A compute gets no key for the object store. On one machine it reads tables in its workspace's folder.

## TLS

`platformd` and its computes speak TLS, each with a certificate from an authority that the install makes for itself.

`platformd` serves the console and the API as plain HTTP, on the machine only. To open it to other machines, put your
own reverse proxy with TLS in front: see [Behind a reverse proxy](../reference/reverse-proxy.md).

## Audit

The platform records actions with who did them, on what and with which result. Refused requests are recorded too.
Administrators read all records, others their own, under **Audit** or over the API at `/api/v1/w/{workspace}/audit`.
When someone reads another person's record, that leaves a record as well.

## Hardening list

- [ ] Keep the install folder closed: `~/krishiv/secrets` holds the passwords of the database and the object store. A
      backup of it needs the same care.
- [ ] Remember that whoever can run Docker on the machine can make a new administrator.
- [ ] Put TLS in front before anyone connects from another machine, and set `KRISHIV_PUBLIC_TRUSTED_PROXIES` and
      `KRISHIV_PUBLIC_TRUSTED_NETWORKS` as [the proxy page](../reference/reverse-proxy.md) says. Without them the
      sign-in limits cannot tell callers apart.
- [ ] Do not open the ports of PostgreSQL, the computes or the health and metrics listener (`8471`) to other machines.
- [ ] Use a managed PostgreSQL, with its own updates and backups, for data that you cannot lose. The installer does not
      set this up yet.
- [ ] Give each script its own token, with a short life. Revoke those that nobody uses.
- [ ] Verify what you install: `install.sh` checks the Compose file's SHA-256, and its signature when `cosign` is
      installed.
- [ ] Read **Audit** from time to time, above all the refused requests.

## Report a problem

Do not open a public issue for a security problem. Use **Report a vulnerability** on the repository's
[Security tab](https://github.com/KrishivAI/krishiv-platform/security), or write to `security@krishiv.ai`. You get an
answer within 3 working days and an assessment within 10.
