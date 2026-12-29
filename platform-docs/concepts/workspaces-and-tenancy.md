---
description: "Organization, workspace and project: what each one holds, what separates them, and when to add a workspace."
---

# Workspaces and tenancy

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/tenancy-dark.svg">
  <img src="https://raw.githubusercontent.com/KrishivAI/krishiv-engine/platform-docs-next/platform-docs/assets/diagrams/tenancy-light.svg" alt="An install holds one organization. It owns people, teams, service principals, sign-in providers and workspaces. Each workspace owns its catalogs, computes, members and grants.">
</picture>

## The levels

**Organization.** The company or group that runs the install. It holds the people, teams, service principals, sign-in
providers and the audit records. The open edition has exactly one, made at setup.

**Workspace.** Where work happens. A workspace holds its own catalogs, computes, members and grants. Setup makes one,
`default`; an organization administrator can add more. A person can be a member of several.

**Catalog, schema, table.** Inside a workspace, data has a three-part name, such as `samples.tpch.lineitem`. Volumes
and views sit in a schema too.

> **Draft.** *Project.* A folder of work inside a workspace: notebooks, queries and jobs that belong together, with
> their own access. The API has no projects yet.

## What separates them

| Between | What holds them apart |
|---|---|
| Two organizations | No grant crosses. PostgreSQL's row-level policies keep one organization's records from the other, and each has its own folder in storage |
| Two workspaces | Every record belongs to one workspace, and access needs a membership or grant there. Each has its own folder in storage |

A workspace separates teams that trust the same administrators. It is not a wall between parties who do not trust each
other: workspaces can share machines, and an organization administrator can reach all of them. For that, use separate
installs.

## When to add a workspace

Only an install with the enterprise features holds more than one workspace. Without them an install has one, and
creating or restoring a second answers `409`. Workspaces that already exist stay readable.

Add one when a group needs its own members, catalogs and computes: production apart from development, or finance apart
from marketing. Stay with one when only some tables differ in who may read them. A grant on a schema or a table does
that, and people can still join the data in one query.

## Next

- [Organizations and workspaces](../reference/tenancy/index.md): naming rules, deleting and restoring.
- [Access](access.md): grants, roles and how a request is decided.
- [Access model](../reference/identity/access.md): every verb and route.
- [Security](../security/index.md)
