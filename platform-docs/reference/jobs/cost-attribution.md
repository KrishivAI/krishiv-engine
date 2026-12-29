---
description: "How a job gets an owner team and cost tags: who may set them, which tag keys count, what each run keeps, and how a workspace makes the team required."
---

# Owner team and cost tags

A job can say who pays for it: an owner team, and cost tags such as `project` or `cost_center`. Each run keeps the
values its job had when the run was made.

The usage tables do not use a job's owner team or cost tags yet. Setting them now records them on every new run.

## Declare the tag keys

A cost tag is set only under a key that the organization declared.

| Route | Who | What |
|---|---|---|
| `GET /api/v1/org/cost-tags` | Anyone in the organization | The declared keys. |
| `PUT /api/v1/org/cost-tags` | Organization admins | Replaces the whole list. |

```json
{ "keys": [{ "key": "project", "description": "The project that pays" }] }
```

- At most 10 keys. A key starts with a lower-case letter, then has up to 31 lower-case letters, digits or `_`. A
  description has at most 200 characters.
- `query_tag` is always declared, so it cannot be in `keys`. `source` cannot be declared: the platform writes it.
- Send the list's version as `If-Match`, or two admins who write at the same time overwrite each other.
- A key taken off the list stays on the jobs that have it, where it can be read and removed. It cannot be set again,
  and it stops counting.

## Set them on a job

`POST /api/v1/w/{ws}/jobs` and `PATCH` of a job take both fields. The answer has `owner_team`, with the team's name, and
`cost_tags`.

```json
{ "owner_team_id": "team_…", "cost_tags": { "project": "Apollo" } }
```

**The team.** You can name a team that you are in; another team is refused with `403`. A workspace admin can name any
team of the organization. A new job without `owner_team_id`, or with `null`, gets the workspace's default team if there
is one.

**The tags.** A value has 1 to 128 characters, without control or text-direction characters. Values are compared
exactly, so `Apollo` and `apollo` are two values. A key that is not declared is refused with `400`, which names the
field, for example `cost_tags.team`.

In a `PATCH`:

- `cost_tags` changes only the keys that you send. `null` as a key's value removes that key. `null` for the whole field
  is refused with `400`.
- `owner_team_id: null` takes the team away. Where a team is required, the job gets the default team instead.
- The job's definition does not change, so there is no new job version. The job's `version`, which `If-Match` uses,
  goes up.
- Runs already made keep their values, and so does a repair of one.

The audit log shows a change of either field.

## Workspace settings

Read and write both with `GET` and `PUT /api/v1/w/{ws}/settings/{key}`
([workspace routes](../tenancy/index.md)). Organization admins and workspace admins write them.

| Key | Value | Default |
|---|---|---|
| `owner_team.default` | The id of a team of the organization, or `null`. The writer need not be in it. | `null` |
| `owner_team.required` | `true` or `false` | `false` |

With `owner_team.required` on, a new job needs a team, from the request or from the default. Without one it is refused
with `400 KRISHIV_OWNER_TEAM_REQUIRED`. Jobs that had no team before still run and can be changed.

## Delete a team

A team that a job names, or that is a workspace's default, cannot be deleted. The answer is
`409 KRISHIV_PRINCIPAL_IN_USE`, with how many jobs and workspaces use it. Give those jobs another team and change
those defaults first.

The jobs and the default of a deleted workspace do not count. Both are cleared with the team: if you restore the
workspace later, it has no default owner team, and the jobs that named the team have no owner team.
