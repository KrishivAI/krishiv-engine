---
description: "Signing in to the Krishiv Data Platform: the setup link, passwords and second steps, single sign-on, the CLI, and the people, teams and service principals of an organization."
---

# Signing in and principals

## Principals

A principal is anything that holds grants. There are four kinds in an organization
([how a request is decided](../../concepts/access.md#how-a-request-is-decided) for each of them):

| Kind | What it is | Signs in |
|---|---|---|
| Person | A human. Keyed by sign-in provider and subject, never by email address. | Yes |
| Service principal | A program: a scheduler, a pipeline, a BI server. It authenticates with service tokens. | With a token |
| Team | A group of people and service principals at the organization level. It holds grants for its members. | Never |
| Agent | A program that works through the platform MCP and has a person or team as its [owner](../../agents/index.md). | Not yet |

In the API, `kind` is `person`, `service_principal`, `team` or `agent`.

Only an admin adds a person to a workspace. There is no self-join, and a person who is not an admin cannot invite
anyone. A person's `state` is `pending` (added, has not signed in yet), `active` or `deactivated`. There is no
suspended state. Deactivating a person refuses every verb at once and ends their sessions. The last organization
admin cannot be deactivated or lose the role (`409 last_admin`).

| Routes | What they do |
|---|---|
| `/api/v1/org/people`, `/api/v1/org/people/{person}` | List, add (as `pending`, with an invitation shown once), read and rename people. |
| `POST /api/v1/org/people/{person}:deactivate`, `:reactivate` | Deactivate or reactivate a person. An organization admin with no credential that `sign_in.methods` accepts is not reactivated (`409 KRISHIV_ADMINS_WOULD_LOSE_ACCESS`). |
| `GET /api/v1/org/people/{person}/owned` | What a person owns, to choose who takes it over when you deactivate them. |
| `POST /api/v1/org/people/{person}:reinvite` | A new invitation for a person who has not signed in yet. |
| `POST /api/v1/org/people/{person}:reset-credentials` | Make a person enrol again: their credentials and sessions end, and the answer shows a new invitation once. |
| `POST /api/v1/org/people/{person}/sessions:revoke-all` | Sign a person out everywhere. |
| `/api/v1/org/teams`, `/api/v1/org/teams/{team}/members` | Teams and their members. |
| `/api/v1/org/service-principals`, `.../{service_principal}/tokens` | Service principals and their tokens. |
| `/api/v1/org/agents`, `/api/v1/w/{ws}/agents` | [Agents](../../agents/index.md), and their admission to a workspace. |
| `/api/v1/w/{ws}/members` | The members of a workspace. |

## The first sign-in: the setup link

`krishiv admin init` (the same as `platformd init`) prints a link that can be used once and is valid for 1 hour. The
person who opens it creates the organization, its first workspace `default`, and their own account. They become
organization admin and admin of `default`. The answer is `POST /api/v1/auth/setup` with `code`, `name`, `email` and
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

A password is never enough on its own. After it, the person must give a passkey. A new person has 24 hours to add
one: they can sign in with the password alone, and that session lasts 15 minutes and can only add a passkey. With the
first passkey they also get ten recovery codes.

> **Draft.** No sign-in page takes a recovery code yet, and one-time codes from an authenticator app (TOTP) are not
> served yet. So add a second passkey on another device. If the only administrator loses their passkey, whoever runs the
> server makes a [recovery link](#the-first-sign-in-the-setup-link), which adds another administrator with another
> email address.

Passwords are 8 characters or longer and at most 1,024 bytes. An unknown name and a wrong password get the same answer
after the same time. Tries are limited for each email address and for each caller's address. Behind a reverse proxy
all callers share one address until you [tell `platformd` about the proxy](../reverse-proxy.md), and then one caller's
requests can lock sign-in for everyone while they last and for up to 10 minutes after.

The organization's `sign_in.methods` setting chooses what is allowed: `password_and_second_step`,
`passkey_only` or `oidc_only`.

Under `password_and_second_step`, `sign_in.second_steps` lists the second steps members may use: `passkey`,
`totp` (an authenticator app) and `recovery` (recovery codes). All three are allowed by default. The list must
hold `passkey` or `totp`, so the second step cannot be turned off. A method left out is not offered, accepted or
enrolled; its stored credentials stay and work again when you allow it. A change that would leave an organization
admin with no way to sign in is refused (`409 KRISHIV_ADMINS_WOULD_LOSE_ACCESS`). Organization
admins change the list in the console, on the organization's Sign-in page. After the password, the console offers
only the passkey or authenticator app that the person has set up and may use. It can still offer the recovery-code
form when recovery codes are left out; the server refuses the code.

| Routes | What they do |
|---|---|
| `POST /api/v1/auth/password`, `/auth/passkey:begin`, `/auth/passkey:finish` | Sign in. The answer's `state` is `signed_in`, `second_step` or `enrol`. |
| `GET /api/v1/auth/methods` | The sign-in methods the organization allows. |
| `/api/v1/me/credentials`, `.../passkey:begin`, `.../passkey:finish`, `.../{credential}` | List your credentials, add a passkey, rename or remove one. |
| `POST /api/v1/me/credentials/password:change` | Change your password. |
| `POST /api/v1/me/credentials/recovery:regenerate` | Ten new recovery codes; the old ones stop working. `409` without a passkey. |
| `GET /api/v1/auth/keys` | The public keys that the platform's own tokens are signed with, as a JWKS. A token names its key in `kid`; read the set again when it names one you do not have. |
| `POST /api/v1/auth/sign-out` | Sign out. |

## Single sign-on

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

`platformd serve` reaches a provider over `https` only, and only at a public address unless you name its host.
Three optional variables set this up:

| Variable | Meaning |
|---|---|
| `KRISHIV_EGRESS_PRIVATE_HOSTS` | Host names, separated by commas, that may be at a private address: a provider on your company network. |
| `KRISHIV_EGRESS_CELL_RANGES` | CIDR ranges, separated by commas, that are refused for every host, also a named one. Set it to the networks Krishiv itself runs on. |
| `KRISHIV_PLATFORM_OIDC_SECRETS_DIR` | The directory a `file:NAME` client secret is read from, as `<directory>/<organization id>/<NAME>`. `serve` does not start when it is set and is not a directory. |

The provider's certificate must come from a public certificate authority. A certificate signed by your company's
own authority is refused and sign-in fails, also for a host in `KRISHIV_EGRESS_PRIVATE_HOSTS`. There is no setting
to add an authority.

## The CLI

`krishiv login` signs in with a browser on a desktop, and with a device code on a server. A device code is
approved from a signed-in console session at `/api/v1/me/device-requests/{user_code}`. See
[Tokens and drivers](tokens.md).

## MCP clients

An MCP client can register itself and ask for your consent to work in one workspace as you. See
[Signing in from an MCP client](tokens.md#signing-in-from-an-mcp-client).
