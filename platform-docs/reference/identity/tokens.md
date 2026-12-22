---
description: "Tokens of the Krishiv Platform: which kind for what, how long each lives, how revocation works and its bounds, and how BI tools and drivers connect."
---

# Tokens and drivers

**In 0.1** you can make personal tokens and CLI tokens (`krishiv login`). Service principal tokens and compute tokens
are not in 0.1.

## Which token for what

| Credential | Held by | Lives | Ends when |
|---|---|---|---|
| Console session (cookie `krishiv_session`) | The browser | 12 hours idle, 7 days at most | You sign out or sign out everywhere, or you are deactivated |
| Personal token | Your scripts | Set when you make it | You delete it, or you are deactivated |
| Service token | A service principal's program | Set when it is made; without end only if an admin allows it | It is deleted, or the service principal is deactivated |
| CLI token | The CLI, or a BI tool or driver after a device sign-in | 30 days idle, 90 days at most | `krishiv logout`, sign out everywhere, deleting it, or deactivation |
| Compute token | A driver connected to a compute | 15 minutes, not renewed | It expires |

A personal, service or CLI token is shown once when it is made. Krishiv keeps only its hash. Its lifetime is at
most the organization's `token.max_days` setting (default and ceiling 365). A token made without a lifetime gets
that longest one. Only a service token can be without end.

A token's `scope` limits what it may do. It never gives more than its holder has:

| Scope | Allows |
|---|---|
| `read` (the default) | Reads, and statements in a read-only session |
| `run` | `read`, and starting job runs |
| `write` | Everything the holder may do |

A token can also be limited to some workspaces (`workspaces`).

Credentials are made and removed only from a console session, with one exception: a token with scope `write`
can end itself (`DELETE /api/v1/me/tokens/current`, below). A token cannot make another token, enrol a
credential or approve a device sign-in.

| Routes | What they do |
|---|---|
| `GET`, `POST /api/v1/me/tokens`; `DELETE /api/v1/me/tokens/{token}` | Your personal and CLI tokens. |
| `DELETE /api/v1/me/tokens/current` | Ends the token the request presents (the CLI's sign-out). Needs scope `write`: a `read` or `run` token gets `403` `KRISHIV_TOKEN_SCOPE` (delete it from the console's My tokens page). A console session gets `400` `KRISHIV_NOT_A_TOKEN`. |
| `GET /api/v1/me/sessions`; `DELETE .../{session}`; `POST /api/v1/me/sessions:revoke-all` | Your sessions; sign out everywhere. |
| `/api/v1/org/service-principals/{service_principal}/tokens` | Not in 0.1. A service principal's tokens (organization admins). |
| `POST /api/v1/w/{ws}/computes/{compute}/tokens` | Not in 0.1. A compute token. Needs `RUN` on that compute. |

## Revocation and its bounds

- **Sessions and personal, service and CLI tokens** are looked up on every request. Deleting one takes effect at
  once.
- **Signed tokens** (the compute token and the platform's other short tokens) cannot be recalled. They are short
  instead: the next renewal is refused. When a membership ends, a grant is revoked, a person leaves a team or a
  role changes, Krishiv stops what that person is running.
- **Sign out everywhere** deletes your sessions and CLI tokens. Your personal tokens stay valid: delete them one by one.

### If the platform's signing key is stolen

`platformd` signs the internal tokens of its computes with one key. It is in the file `platform-signer.json`, in the
folder that `KRISHIV_AUTHORITY_DIR` names, and only `platformd`'s own user can read it. Whoever has a copy can make
tokens that the install accepts as a compute's. The key is not replaced on a schedule yet, so retire a stolen one by
hand:

1. Stop `platformd`.
2. Move `platform-signer.json` out of the folder. Leave `keys.json` where it is: `platformd` does not start
   without it.
3. Start `platformd`, with its compute settings (`KRISHIV_COMPUTES_LOCAL_ENGINE` and the rest) as they were. It
   makes a new key and retires the old one when its compute loop starts. Until then the old key still works.
4. Look for two log lines with the event `platform_signer`: `made key <id>` and `retired key <id>`. Within 5
   minutes `platformd` refuses every token of the old key, usually at once, and a retired key cannot come back into use.
5. Stop and start each compute that was running, so that it takes the new key and a new token at once. One that you
   leave running gets them within minutes, and its reads of the catalog can fail until then.
6. Delete the file you moved.

If someone could read `platform-signer.json`, they could read `keys.json` beside it too. That file holds the install's
own certificate authority, which this release cannot replace. Treat the install as compromised then: find out how
the folder was read, and set up a new install.

### `RUN` on a compute

**Known limit.** The compute token names the workspace, not a compute, and the engine does not yet ask the
platform about `RUN` when a session opens. Until it does, `RUN` on a compute is **not enforced** for a driver
that connects directly to a compute of the workspace: a revoked `RUN` does not stop it, on that compute or on
another one, and neither does `RUN` that was never granted. Such a driver gets in as that person, with that
person's own data grants. What bounds it today: the platform refuses to renew a compute token for a compute
where you have no `RUN`, so a driver loses access when its token runs out (15 minutes), unless it can renew
through another compute where you have `RUN`. These checks hold already: the workspace boundary, every data
grant, and every path that goes through the platform (the console's SQL editor, the statement API and jobs),
where the platform checks `RUN` itself.

Planned: once the engine makes the check, a compute asks the platform whether you have `RUN` on it every time
a session opens. An allowed answer is kept for 30 seconds for each person and compute, and a refusal is not
kept. A revoked `RUN`, or a deactivated person, can then open new sessions at that compute for up to 30 seconds.
Revoking `RUN` does not end a session that is already open.

## Connecting BI tools and drivers

**Not in 0.1.** Drivers cannot reach a compute from outside the container yet. The sign-in flow below already works.

A BI tool or driver signs in in one of two ways. It can use the device flow, which gives it a CLI token. Or it
can use a personal token that you paste in. It exchanges that token for a 15-minute compute token at
`POST /api/v1/w/{ws}/computes/{compute}/tokens`, which checks `RUN` on that compute, and renews it the same way.
A service principal's driver uses a service token.

The device flow:

1. The tool calls `POST /api/v1/auth/device` and shows you a user code and the console's device page,
   `verification_uri` (at the console address the install is configured with). `verification_uri_complete` is the
   same page with the code filled in.
2. You approve it, signed in to the console, at `/api/v1/me/device-requests/{user_code}:approve` (or `:deny`). The
   page with the code filled in still waits for you to approve.
3. The tool polls `POST /api/v1/auth/token` with `grant_type` `device_code` and receives its token.

Until then a poll that the grant refuses answers `400` with `code` `invalid_request` and one of these
`error.class` values (RFC 8628 section 3.5):

| Class | Meaning | The tool |
| --- | --- | --- |
| `KRISHIV_AUTHORIZATION_PENDING` | Not approved or denied yet. | Polls again after `interval` seconds. |
| `KRISHIV_SLOW_DOWN` | Polled sooner than `interval` after the last poll. | Adds 5 seconds to its interval, then polls again. |
| `KRISHIV_ACCESS_DENIED` | You denied the request; or, after you approved it, you signed out everywhere, changed your password, or your account is no longer active. | Stops. |
| `KRISHIV_EXPIRED_TOKEN` | The codes ended unused. | Stops; a new sign-in starts over. |
| `KRISHIV_INVALID_GRANT` | No such device code, or one already redeemed. | Stops. |
| `KRISHIV_UNSUPPORTED_GRANT_TYPE` | A `grant_type` this install does not redeem. | Stops. |

A poll can also be refused by the per-peer-address limit of the sign-in routes (50 a route in 10 minutes from one
address): `429` with `code` `rate_limited`,
`details.reason` `peer_address` and a `Retry-After` header (seconds). Polls that find a live request at its interval
are not counted against it; a `slow_down`, a terminal answer and a malformed request are. On a `429` the tool
waits the `Retry-After` seconds (at least its `interval`), then polls again with the same device code, which stays
valid until it expires.

To sign out, the tool calls `DELETE /api/v1/me/tokens/current` with its token, which ends it at once.

Connection strings for each driver will be added when drivers can connect.
