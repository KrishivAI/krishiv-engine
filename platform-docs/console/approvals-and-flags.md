---
description: "The console's Approvals and Feature flags pages: decide on what an agent asks to change, and turn features on or off for the organization or one workspace."
---

# Approvals and feature flags

**Approvals** is a page of each workspace. It lists what agents ask to change, for a person to decide.
**Feature flags** is an **Admin** page. It turns features on or off for the organization or one workspace.

## Approvals

An agent that wants to change something files a proposal, and nothing happens until a person approves it.
[Approvals for agents](../agents/approvals.md) says what an agent can propose, who may approve and what each state
means.

The page has three lists: **Waiting**, **Decided** and **Expired**. You see the proposals that you filed or could
approve, so a list can be empty for you and not for someone else. **Read older proposals** loads more.

### Decide on a proposal

Open the proposal and read **What would run** first. It shows the exact arguments of the call. Approve what is there,
not the agent's description of it: the agent's own words are further down, under **What was asked**.

- **Approve** asks you to confirm. The change then runs once, now, as you and with your rights. The audit log names
  you and the agent.
- **Reject** closes the proposal. The agent has to ask again if it still wants the change.

To decide, you need `MANAGE` on the workspace, and to approve you also need the rights that the change itself needs.
An agent or service principal cannot decide.

Characters that you could not see, or that change the order of the text around them, are written out as `\u` codes.
If the console cannot show the arguments whole and exact, it does not offer **Approve**. You can still reject the
proposal.

### After you decide

| The proposal says | What happened |
|---|---|
| Done | The change ran |
| Failed | You approved it, but the change did not go through. The page names the error |
| Being made | The change is still running. The page shows the result when it is there |
| Rejected | Someone rejected it |
| Withdrawn | The agent took it back |
| Expired | Nobody decided in time |

If someone else decided first, the console says so and shows the state as it is now. If the console got no answer to
your decision, look at the state before you try again: the change may have run.

## Feature flags

Only organization admins can open **Feature flags**. A flag appears there when an update of the platform brings one.
This version has no flags yet, so the list says "No feature flags".

A flag is on or off, or has one of a fixed list of values. It applies to everyone in a workspace: there are no flags
for one person or for a share of the people. A flag never gives anyone access to anything. For that, see the
[access model](../reference/identity/access.md).

### Which value applies

The first of these that is set:

1. The workspace's own value.
2. The organization's value.
3. The default that the organization set for the flag.
4. The default that came with the platform.

A value can have an end, which you enter in your own time zone. After it, the next value in the list applies.

### Change a flag

Open the flag to change its values, its default or its description. A description has up to 500 characters; leave it
empty to go back to the one that came with the platform. If someone else changed the flag after you opened it, the
console says so and does not overwrite their change.

- **Archive** puts every workspace on the default that came with the platform and keeps the values that you set.
- **Restore** makes those values apply again.

When an update stops using a flag, the flag is listed as **No longer used**. It has no effect, and you can remove it.
What was changed before stays in the audit log.

The flag's page also says whether the console and the server use the flag, or the server only.

The same is in the API at `/api/v1/org/flags`. `GET /api/v1/w/{ws}/flags` gives the values that apply in one
workspace. See the [API overview](../reference/api/index.md).
