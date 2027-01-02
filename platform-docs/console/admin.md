---
description: "The console's Admin area for organization admins: people, teams, service principals, sign-in rules, workspaces, settings and feature flags."
---

# Administration

The **Admin** area is where an organization admin manages people, sign-in and workspaces. Open it from the workspace
switcher or your profile menu; nobody else sees it. Roles inside one workspace are set on that workspace's **Access**
page, see [Access model](../reference/identity/access.md).

If someone else changed the same thing while you were editing, the console does not overwrite their change. Check the
new value and save again.

## Overview

**Needs attention** lists what an admin should act on: a part of the platform that is not healthy, an organization
with only one admin, people who have no way to sign in, and invitations that have ended or end within two days. Each
line links to the page where you put it right: **System** for a part of the platform, **People** for the rest.
The rest of the page counts people, teams, service principals, tokens and workspaces, and shows how people sign in.
Tokens include command-line sign-ins. Workspaces, admins and identity providers are listed up to 20 each.

Have at least two admins, so that one can help the other back in.

## People

### Add people

1. Choose **Add people**.
2. Enter one person per line, up to 100 at a time: `Name <email>`, `name, email`, or only the email address.
3. Optionally choose teams, a workspace and a role there: Viewer, Operator, Admin, or Member with no role.
4. Send each person their invitation link. It is shown only once, works once and lasts 7 days.

If a link is lost or has ended, choose **Resend**. The new link replaces the old one.

### Invitations by email

The platform can also email these links through your organization's own mail server.
The console has no page for the mail server yet. It is set with
[`PUT /api/v1/org/mail`](../reference/api/index.md), which takes an admin's browser session and no token:

- **Host and port** of the server, port 25, 465, 587 or 2525. An IPv6 address goes in brackets: `[2001:db8::1]`. A server on
  your company network must be one of the hosts the operator allows, see
  [`KRISHIV_EGRESS_PRIVATE_HOSTS`](../reference/settings.md).
- **Encryption**: `tls` or `starttls`. The server's certificate is checked. `none` is only for a server that the
  operator allows, that has a private address and that asks for no password.
- **User name and password**, if the server asks for them. The password is stored encrypted and never shown again. If
  you change the host, the port or the user name, enter it again.
- **From address and name** of the emails.

`POST /api/v1/org/mail:test` sends a test email to your own address.

The answer to an invitation says whether the email was sent. *Sent* means that your mail server accepted it, not that
it arrived. If it was not sent, the answer says why, and the person is still invited: send them the link yourself. After
`timeout` the email can still arrive; it has the same link. An organization sends at most 50 emails a day, unless the operator [sets another number](../reference/install.md).

**A reset link is emailed only when you ask for it.** Whoever reads the mailbox can take over the account, and the
platform does not check that a stored address still belongs to the person. So the console gives you the link and
sends no email. To email it, name the person's address in the request, once you know it is theirs:
`POST /api/v1/org/people/{person}:reset-credentials` or `:reset-second-step` with `{"email_to": "ana@example.com"}`.
Any address other than the one stored for the person is refused and nothing is reset. Capital letters count before the
`@`, because `Ana@` and `ana@` can be two mailboxes.

A reset link that is still open stops working when the person changes their password or signs in through your identity
provider. Someone who signed in through the provider and wants a password again needs a new link from you.

**Resend** follows the same rule for a person who was suspended before, because they may have used the account. You get
the link and no email is sent. Anyone else who has not accepted their invitation gets the new link by email, if your
organization has a mail server. Of the people invited before the upgrade to this release, those who were
renamed or had begun to set up their sign-in count as suspended before.

### Suspend and restore

**Suspend** signs the person out everywhere at once and stops their tokens and those of their agents. Their jobs keep
running and stay theirs. You can also give what they own to someone else, who must be active and a member of the same
workspaces.

**Restore** lets them sign in again. You cannot suspend yourself or the last admin.

### Help someone who cannot sign in

Open the person's page:

- **Sign out everywhere** ends their browser sessions and command-line sign-ins, for example after a lost laptop.
- **Reset sign-in** deletes their password, passkeys, authenticator app and recovery codes, ends every session and
  token, and gives you a link, shown only once, with which they set up their sign-in again. It is not available for
  yourself, or for a person who signs in only through an identity provider.

The same page changes their name, their teams and their roles in workspaces, and shows what they own.

## Teams

Give a role or access to a team instead of to each person, and joining the team is enough to get it. Create a team,
then add people to it. You set the team's role in a workspace on that workspace's **Access** page.

Deleting a team also deletes the roles and access given to it. This cannot be undone.

## Service principals

A service principal is an identity for a program, such as a scheduler or a deployment pipeline, so that it does not
depend on one person's account. Create it, give it a role or access as you would a person, then create a token for it
on its page. The token is shown only once and can never do more than the service principal may.

Deleting a service principal stops its tokens at once and removes its roles and access. This cannot be undone.

For AI agents, use an agent instead, see [Agents](../agents/index.md).

## Sign-in

### Single sign-on

Connect your identity provider under **Single sign-on**. You need its issuer address, a client id, and a reference to the
place where the client secret is stored; the console never asks for the secret itself.
[Single sign-on](../reference/identity/index.md#single-sign-on) has the details.

- The issuer and the client id cannot be changed later. To change them, add a new provider.
- Turn on "This provider owns its email domains" only for a provider that is your own company's tenant.
- **Test** checks that the platform can read the provider's configuration and keys. Do this before you rely on it.
- Turning a provider off stops new sign-ins with it. Sessions that are already open stay open.
- Deleting a provider does not delete people's accounts.

### How people sign in

| Choice | Before you can choose it |
|---|---|
| Password and a second step | Nothing |
| Passkey only | Every organization admin has a passkey |
| Single sign-on only | Every organization admin has signed in with a provider |

The platform refuses a change that would leave no admin able to sign in.

### Sessions and tokens

Choose after how long without activity a session ends, 12 hours by default. A session ends after 7 days at the
latest, even in use, so a longer time than that has no effect. You can also choose the longest a token may work: 30, 90
or 365 days. The API takes any number of days from 1 to 365.

## Workspaces

The list shows each workspace, its state and when it was created. Open one from here, or rename it. The name is part
of the workspace's address in the console, so links that people saved stop working after a rename. The
[naming rules](../reference/tenancy/index.md#naming-rules) apply.

Workspaces are created and deleted through the API, see
[Creating, deleting and restoring a workspace](../reference/tenancy/index.md#creating-deleting-and-restoring-a-workspace).

## Settings and feature flags

**Settings** holds the organization's name. **Feature flags** turns a feature on or off for the whole organization or
for one workspace. A value set for a workspace comes first, then the organization's, then the default.

## Audit

**Audit** shows who changed what in the organization. What happened inside a workspace is in that workspace's own
**Audit** page. Reading another person's records is itself recorded.

On a self-hosted installation, administrators of the organization that runs it also see an **Installation** tab. It
lists the records that belong to no organization: failed sign-ins from before the organization was set up, and the
events of the installation's signing key. Administrators of other organizations cannot read them.

## Next

- [The console](index.md)
- [Signing in and principals](../reference/identity/index.md)
- [Security](../security/index.md)
