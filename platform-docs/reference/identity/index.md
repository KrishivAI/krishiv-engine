---
description: "Signing in to the Krishiv Platform: the setup link, passwords and second steps, single sign-on, the CLI, and the people, teams and service principals of an organization."
---

# Signing in and principals

> **In 0.1** an install has one person: the admin made with the setup link. That person signs in with a password and a
> passkey, and can use sessions, personal tokens and the CLI sign-in.
>
> **Not in 0.1:** more people, teams, service principals, workspace members, invitations, single sign-on, one-time
> codes (TOTP) and recovery codes for sign-in. The parts of this page about them describe what is planned.

## Principals

A principal is anything that holds grants. There are three kinds in an organization:

| Kind | What it is | Signs in |
|---|---|---|
| Person | A human. Keyed by sign-in provider and subject, never by email address. | Yes |
| Service principal | A program: a scheduler, a pipeline, a BI server. It authenticates with service tokens. | With a token |
| Team | A group of people and service principals at the organization level. It holds grants for its members. | Never |

In the API, `kind` is `person`, `team` or `service_principal`. A fourth value, `agent`, is planned: an
[agent](../../agents/index.md): a program that works through the platform MCP and has a person or team as its owner.

Only an admin adds a person to a workspace. There is no self-join, and a person who is not an admin cannot invite
anyone. A person's `state` is `pending` (added, has not signed in yet), `active` or `deactivated`. There is no
suspended state. Deactivating a person refuses every verb at once and ends their sessions. The last organization
admin cannot be deactivated or lose the role (`409 last_admin`).

**Not in 0.1; planned:**

| Routes | What they do |
|---|---|
| `/api/v1/org/people`, `/api/v1/org/people/{person}` | List, add (as `pending`, with an invitation shown once), read and rename people. |
| `POST /api/v1/org/people/{person}:deactivate`, `:reactivate`, `:reset-credentials` | Deactivate, reactivate, or make a person enrol again. |
| `POST /api/v1/org/people/{person}/sessions:revoke-all` | Sign a person out everywhere. |
| `/api/v1/org/teams`, `/api/v1/org/teams/{team}/members` | Teams and their members. |
| `/api/v1/org/service-principals`, `.../{service_principal}/tokens` | Service principals and their tokens. |
| `/api/v1/w/{ws}/members` | The members of a workspace. |

## The first sign-in: the setup link

`krishiv admin init` (the same as `platformd init`) prints a link that can be used once and is valid for 1 hour. The person who opens
it creates the organization, its first workspace `default`, and their own account. They become organization
admin and admin of `default`. The answer is `POST /api/v1/auth/setup` with `code`, `name`, `email` and
`password`.

Each run of `init` voids the links it made before. A second run never makes a second organization. When the
organization exists, `krishiv admin init --recover` prints a recovery link instead. It adds one more organization
admin to the existing organization. Only someone who can run `platformd` with its configuration and database
credential can make either link.

`krishiv setup --open` makes the link and opens it in this machine's browser. `krishiv setup --print` prints it in
your terminal instead.

**On a machine that other people use, run `krishiv setup --print`.** With `--open` the link is an argument of the
browser's process, and other accounts on the machine can read that (`ps` shows it). Whoever uses the link first
becomes the first administrator. Paste the printed link into a browser window that is already open. If someone
else may have seen a link that is not used yet, run `krishiv setup --print` again: the earlier link stops working.

## Passwords and the second step

A password is never enough on its own. After it, the person must give a passkey. One-time codes (TOTP) are planned.
A new person has an enrolment window: they can sign in with the password alone, and that session can only
enrol a second step. If the passkey is lost, get back in with the recovery link that
`krishiv admin init --recover` prints.

Passwords are 8 characters or longer and at most 1,024 bytes. An unknown name and a wrong password
get the same answer after the same time. Tries are limited for each email address and for each caller's address. Behind
a reverse proxy all callers share one address until you [tell `platformd` about the proxy](../reverse-proxy.md), and
then one caller's requests can lock sign-in for everyone while they last and for up to 10 minutes after.

The organization's `sign_in.methods` setting chooses what is allowed: `password_and_second_step`,
`passkey_only` or `oidc_only`.

| Routes | What they do |
|---|---|
| `POST /api/v1/auth/password`, `/auth/passkey:begin`, `/auth/passkey:finish` | Sign in. The answer's `state` is `signed_in`, `second_step` or `enrol`. |
| `GET /api/v1/auth/methods` | The sign-in methods the organization allows. |
| `POST /api/v1/me/credentials/passkey:begin`, `.../passkey:finish` | Add a passkey. |
| `POST /api/v1/auth/sign-out` | Sign out. |

## Single sign-on

**Not in 0.1.** An admin cannot add a sign-in provider yet. This section describes what is planned.

An organization admin adds an OpenID Connect provider (Google, Microsoft Entra ID, Okta, Keycloak or another)
with its issuer, client id and a reference to the client secret: `/api/v1/org/oidc-providers`, and
`POST .../{provider}:test` to try it. Krishiv is a client of your provider. Every provider is set up the same
way, with no provider-specific presets.

A person signs in with single sign-on only after an admin has added them. The first sign-in binds the
provider's subject to the pending person only when all of these hold:

1. The provider says the address is verified (`email_verified: true`), or the admin marked the provider as
   owning the address's domain (`owns_email_domains`). Mark a provider only if it controls who gets addresses
   in that domain. Never mark one that anyone can register with.
2. The address in the token is the pending person's address.
3. The pending person has no subject yet.

After that, only the subject counts. Changing the address at the provider changes nothing. A subject with no
pending person creates nothing. An address is used by at most one person in an organization who is not
deactivated.

The flow starts at `POST /api/v1/auth/oidc/{provider}:begin`, which sets the `__Host-krishiv_oidc` cookie for
10 minutes. Its body is optional: send none (no content, no `Content-Type` and no `Transfer-Encoding`; an empty
chunked body is read as JSON and refused), or `{"next": "/path"}` to come back to a page of the console after the
provider. It ends at `GET /api/v1/auth/oidc/{provider}/callback`.

At the provider, register the redirect address
`<console origin>/api/v1/auth/oidc/{provider}/callback`, scheme and port included: the provider compares it
exactly. The console origin is `KRISHIV_CONSOLE_URL` as the server reads it, with any trailing `/` removed, so
`https://console.example.com/` registers as `https://console.example.com/api/v1/auth/oidc/{provider}/callback`
(never `//api`); you need not edit the variable.
The console must be served over `https` (or at `localhost`): on a plain `http` address a browser drops
the `__Host-krishiv_oidc` cookie, and the callback sends the person back to the sign-in page to start again.

## The CLI

`krishiv login` signs in with a browser on a desktop, and with a device code on a server. A device code is
approved from a signed-in console session at `/api/v1/me/device-requests/{user_code}`. See
[Tokens and drivers](tokens.md).
