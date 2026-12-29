---
description: "Tokens of the Krishiv Data Platform: which kind for what, how long each lives, how revocation works and its bounds, and how BI tools and drivers connect."
---

# Tokens and drivers

> **Draft.** Compute tokens are issued, but on a one-machine install a driver
> [cannot reach a compute yet](../../quickstart.md). No compute takes a statement token yet, and sandbox tokens are not
> issued. What is only design is marked *(design)*.

## Which token for what

| Credential | Held by | Lives | Ends when |
|---|---|---|---|
| Console session (cookie `krishiv_session`) | The browser | 12 hours idle by default (organization setting `session.idle_minutes`), 7 days at most | You sign out or sign out everywhere, or you are deactivated |
| Personal token | Your scripts | Set when you make it | You delete it, or you are deactivated |
| Service token | A service principal's program | Set when it is made; without end only if an admin allows it | It is deleted, or the service principal is deactivated |
| CLI token | The CLI, or a BI tool or driver after a device sign-in | 30 days idle, 90 days at most | `krishiv logout`, sign out everywhere, deleting it, or deactivation |
| Exchange token (`kxat_`) | A CI job or workload, as a service principal, after a token exchange | The trust rule's `token_minutes` (default 15), ending no later than the rule | It expires, its trust rule is deleted, or the service principal is deactivated |
| Compute token | A driver connected to a compute | 15 minutes. It is not renewed: the driver asks for a new one | It expires |
| Statement token | A page that runs statements on one compute | 10 minutes, not renewed | It expires |
| Sandbox token *(design)* | A notebook's kernel, or a job's run, as its person or service principal | 15 minutes; the platform gives the sandbox a new one while the work may go on | It expires |

A personal, service or CLI token is shown once when it is made. Krishiv keeps only its hash. Its lifetime is at
most the organization's `token.max_days` setting (default and ceiling 365). A token made without a lifetime gets
that longest one. Only a service token can be without end.

A token's `scope` limits what it may do. It never gives more than its holder has:

| Scope | Allows |
|---|---|
| `read` (the default) | Reads (the API's `GET` routes), and running and cancelling the holder's statements in a [session that only reads](access.md#what-a-statement-may-do). Cancelling an open statement that may write needs `write` |
| `run` | `read`, and starting and cancelling job runs (not repairing them) |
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
| `GET /api/v1/me/notices`; `POST .../{notice}:dismiss` | Your notices, newest first, and dismissing one: see [Notices](#notices). |
| `/api/v1/org/service-principals/{service_principal}/tokens` | A service principal's tokens (organization admins). |
| `POST /api/v1/w/{ws}/computes/{compute}/tokens` | A compute token. Needs `RUN` on that compute, and a console session or a token with scope `write`: a compute token has no scope, so a `read` or `run` token cannot get one. `503` when the server has no signing key, which it makes when computes are set up. |
| `POST /api/v1/w/{ws}/computes/{compute}/statement-tokens` | A statement token, on the same terms. **Draft:** it answers `409` `KRISHIV_STATEMENTS_UNAVAILABLE` until the compute takes statements from a page. |

## Notices

A notice tells one person of one thing that happened to them. The person gets it in the same change that caused it,
and only that person can list or dismiss it.

| `kind` | When |
|---|---|
| `credential.enrolled` | A passkey or an authenticator app was added to your account. If you did not add it, delete it and change your password. |
| `share.received` | Somebody granted you, or a team you are in, a verb on an object of a workspace you are a member of. |
| `access_request.received` | Somebody asks for access to an object you, or your team, own. |
| `access_request.approved`, `access_request.declined` | Your request for access was decided. |

`subject_kind` and `subject_id` name the credential, the object or the request; `workspace` is absent for a notice of
your account. An object without an active owner has nobody to tell of a request: the people who manage access to the
object find it in the list of requests. A notice is removed 30 days after you dismiss it, or 90 days after it was
written if you never do.

## Exchanging a workload's token

A CI job (GitHub Actions, GitLab CI) or a Kubernetes workload signs in as a service principal without a stored
secret: it trades the token its platform gives it for a short Krishiv token. The service principal's trust rules
(`/api/v1/org/service-principals/{service_principal}/trust-rules`) say which issuer and which claims are accepted.
In the console, an organization admin makes them on the service principal's page, under **Sign in without a secret**. After
the rule is made, **Set up** shows the audience and an example for the job. Through the API, from a console session,
someone with `MANAGE` on the service principal can also make a rule for GitHub Actions or GitLab CI on github.com or
gitlab.com, if the rule has an end.

A GitLab rule on a branch, tag or environment accepts only a protected one, unless the rule says otherwise. If you
accept one that is not protected, anyone who can push a branch or tag of that name in the project, or run a job in that
environment, can sign in as the service principal.

`POST /api/v1/auth/token` (form or JSON) with:

| Field | Value |
|---|---|
| `grant_type` | `urn:ietf:params:oauth:grant-type:token-exchange` |
| `subject_token` | The job's token, a signed JWT |
| `subject_token_type` | `urn:ietf:params:oauth:token-type:jwt` or `urn:ietf:params:oauth:token-type:id_token` |
| `client_id` | The service principal's id |
| `audience` | `<console origin>/org/<organization id>` |
| `scope` | Optional: `read`, `run` or `write`, no wider than the rule's; the rule's scope when left out |
| `requested_token_type` | Optional: only `urn:ietf:params:oauth:token-type:access_token` |
| `actor_token` | Not accepted: the exchange makes no delegated token |

The subject token is checked against the rules for its issuer, each whole and in the order they were made: its
signature (the issuer's published keys, or the keys pasted into a Kubernetes rule), its audience, its times and
every claim the rule names. The first rule that matches gives the token. The answer is `access_token` (a `kxat_`
token), `token_type` `Bearer`, `expires_in`, `issued_token_type` (the access token type) and `scope`. The token has
the rule's workspaces and lives the rule's `token_minutes`, ending no later than the rule.

| Answer | When |
|---|---|
| `400` `invalid_request`, `KRISHIV_INVALID_SUBJECT_TOKEN` | Any refusal: an unknown organization or service principal, a deactivated one, no rule for the issuer, no rule that matches. The answer does not say which; the organization's audit log does. |
| `400` `invalid_request`, `KRISHIV_INVALID_SCOPE` | `scope` is not `read`, `run` or `write`, or is wider than the matching rule's. |
| `429` | More than 300 accepted exchanges in 10 minutes for one service principal, or too many requests from one address. |
| `503` | The issuer did not answer with its keys and no rule matched otherwise. An issuer that did not answer is asked again after 15 seconds. |

Every accepted exchange, and every refusal for an organization and service principal that exist, is recorded as
`token.exchange`, with the rule, the issuer and the claims that matched with
their values, each cut at 200 characters.

## Revocation and its bounds

- **Sessions and personal, service and CLI tokens** are looked up on every request. Deleting one takes effect at
  once.
- **Signed tokens** (the compute token and the platform's other short tokens) cannot be recalled. They are short
  instead: the next renewal is refused. When a membership ends, a grant is revoked, a person leaves a team or a
  role changes, Krishiv stops what that person is running.
- **Sign out everywhere** deletes your sessions and CLI tokens. Your personal tokens stay: delete those one by one.

### If the platform's signing key is stolen

`platformd` signs two sorts of token with one key: the internal tokens of its computes, and the compute tokens that
name a person. It is in the file `platform-signer.json`, in the
folder that `KRISHIV_AUTHORITY_DIR` names, and only `platformd`'s own user can read it. Whoever has a copy can make
tokens that the install accepts as a compute's. They can also act as any person, with that person's data grants, at
every engine that trusts the platform's key set (`GET /api/v1/auth/keys`).

The key is replaced every 90 days by itself. The next key is published an hour before it signs, and the old one is
accepted for 30 minutes after, so no token is refused. That is too slow for a stolen key, and the file may hold the next
key as well. Retire both by hand, which leaves them no such time:

1. Stop `platformd`.
2. Move `platform-signer.json` out of the folder. Leave `keys.json` where it is: `platformd` does not start
   without it.
3. Start `platformd`, with its compute settings (`KRISHIV_COMPUTES_LOCAL_ENGINE` and the rest) as they were. It
   makes a new key and retires every old one when its compute loop starts. Until then they still work.
4. Look for two log lines with the event `platform_signer`: `made key <id>` and `retired key <id>`. Within 5
   minutes `platformd` refuses every token of the old key, usually at once, and a retired key cannot come back into use.
5. Stop and start each compute that was running, so that it takes the new key and a new token at once. One that you
   leave running gets them within minutes, and its reads of the catalog can fail until then.
6. If an engine or a service of your own checks the platform's tokens, make it read `GET /api/v1/auth/keys` again, or
   restart it. Until it has read the new set, it still accepts tokens of the old key.
7. Delete the file you moved.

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

A statement token names its compute, and is good for that one only. No compute takes one yet, so the console runs
statements through the statement API.

*(design)* Once the engine makes the check, a compute asks the platform whether you have `RUN` on it every time
a session opens. An allowed answer is kept for 30 seconds for each person and compute, and a refusal is not
kept. A revoked `RUN`, or a deactivated person, can then open new sessions at that compute for up to 30 seconds.
Revoking `RUN` does not end a session that is already open.

## Connecting BI tools and drivers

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

Connection strings for each driver are added to this page with the compute endpoints.

## Signing in from an MCP client

An MCP client signs in through your browser and then works as you in one workspace
([Connect an agent](../../agents/connect-an-agent.md)). The steps, which the client takes by itself except for your
answer:

1. The client registers itself at `POST /api/v1/auth/clients` (RFC 7591) with a name and 1 to 8 redirect addresses.
   Each must be an `http` address on your own machine (`127.0.0.1`, `[::1]` or `localhost`). The client gets an id and
   no secret. One that nobody allows within a day is removed.
2. The client opens your browser at `GET /api/v1/auth/authorize` with `response_type=code`, its `client_id`, its
   `redirect_uri` (with any port), a PKCE challenge (`code_challenge_method=S256`), a `state`, and as `resource` the
   address of one workspace, `<console origin>/w/{ws}/mcp`, where `{ws}` is the workspace's name or id. The address
   with a compute, `<console origin>/w/{ws}/mcp/c/{compute}`, stands for the same workspace. The browser goes on to the
   console's `/authorize` page, which names the client, the workspace and the address you are sent back to, and asks
   you to allow or deny. You sign in first if you have not. No other site can show that page in a frame.
3. `GET /api/v1/me/client-consent`, with the same query, answers which client asks for which workspace. The name is
   what the client calls itself; nobody checked it. A workspace you are no member of is `404`,
   and so is one that does not exist.
4. `POST /api/v1/me/client-consent` sends your answer, `{"request": {...}, "allow": true}` or `false`, and answers the
   address the browser goes to, with a code or with `error=access_denied`. It takes a full console session: a token is
   `403` with the class `KRISHIV_SESSION_REQUIRED`.
5. `POST /api/v1/auth/mcp-token` trades the code for a token, in OAuth's own form (RFC 6749): an
   `application/x-www-form-urlencoded` body with `grant_type=authorization_code`, `client_id`, `resource`, `code`,
   `redirect_uri` and `code_verifier`. A parameter it does not know is ignored.

```json
{"access_token": "eyJ...", "token_type": "Bearer", "expires_in": 900, "refresh_token": "..."}
```

The access token is good for 15 minutes, for the MCP address of that one workspace and for nothing else. With
`grant_type=refresh_token`, `client_id`, `resource` and `refresh_token` the client gets the next pair; a sign-in lasts
30 days at most. Each code and each refresh token works once. A second use means that somebody else holds it, so it
ends the sign-in and every token of it at once. Each issue is in the workspace's audit log as `mcp_token.issue`, and
so is a second use, as `denied` with the reason `reused`. Once you leave the workspace, the client gets no further
token.

`POST /api/v1/auth/mcp-token` answers a refusal as RFC 6749 section 5.2 does, `{"error": "...", "error_description":
"..."}`:

| `error` | Meaning |
| --- | --- |
| `invalid_request` | A parameter is missing or malformed, or the body is not a form. |
| `invalid_client` | The client is not registered. |
| `invalid_grant` | The code or refresh token is wrong, used or past its time, or it is for another workspace, or you may no longer use the workspace. |
| `invalid_target` | `resource` does not have the form of a workspace's MCP address at this install. |
| `unsupported_grant_type` | Another `grant_type`. |
| `temporarily_unavailable` | `503`: the install cannot sign tokens yet. Nothing was used up; try again. An install that runs no compute of its own never can in this release. Or `429`: too many refused requests came from your address; wait the `Retry-After` seconds. |

The classes of the other routes:

| Class | Meaning |
| --- | --- |
| `KRISHIV_UNKNOWN_CLIENT` | The client is not registered, or was removed. It registers again. |
| `KRISHIV_INVALID_REDIRECT_URI` | A redirect address is not on your own machine, or is not one the client registered. |
| `KRISHIV_INVALID_CLIENT_REQUEST` | Another fault in the request, on the two routes under `/me`. |

`GET /api/v1/auth/authorize` answers the first two itself, as `400`, and never sends the browser to an address it
cannot tie to the client. It sends every later fault to the client's address as `error` (RFC 6749 section 4.1.2.1).
