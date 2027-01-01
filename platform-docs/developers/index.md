---
description: "Which tool to use to build on Krishiv Data Platform: the HTTP API, the Python and TypeScript SDKs, an orchestrator, projects as code, OpenTofu or Terraform, webhooks or the platform MCP."
---

# Developers

> **Draft.** The Python and TypeScript SDKs are in development and not released: they are in no package registry,
> and their names can still change. Both work from a checkout of the platform's repository.

Everything here goes through one HTTP API, with the same tokens, the same rights and the same errors. Choose by
what you are building.

## Which tool for what

| You want to | Use |
|---|---|
| Write a script or a service in Python | [Python SDK](python.md) |
| Write a service or a tool in TypeScript or JavaScript | [TypeScript SDK](typescript.md) |
| Call Krishiv from another language | The [HTTP API](../reference/api/index.md) |
| Start a job from Airflow, Dagster or Prefect | [Run jobs from an orchestrator](orchestrators.md) |
| Keep queries, dashboards and alerts in git | [Projects as code](projects.md) |
| Manage workspaces, teams and computes as code | [OpenTofu and Terraform](terraform.md) |
| Receive a workspace's events in your own service | [Webhooks](webhooks.md) |
| Build a `platformd` binary with extensions of your own | [Extending the platformd binary](extensions.md) |
| Let an assistant or an agent work with Krishiv | The [platform MCP](../agents/connect-an-agent.md) |
| Connect a dbt project to a compute | [dbt](dbt.md) |
| Query data from a BI tool or a driver | [Connecting BI tools and drivers](../reference/identity/tokens.md#connecting-bi-tools-and-drivers) |

The SDKs manage the platform: workspaces, computes, jobs, members and the rest of the API.

## What the two SDKs do

| | Python | TypeScript |
|---|---|---|
| Name an operation by | its id, such as `list_computes` | its method and path |
| Repeat key on every `POST` | yes | yes |
| Errors as one type | `ApiError` | `ApiError` |
| Read every page of a list | `client.paginate` | `paginate` |
| Wait for long work | `client.wait` | not yet: [ask for it yourself](typescript.md#wait-for-long-work) |
| Warn about a deprecated operation | once for each operation | once for each operation |
| Follow a redirect | never, so a token stays with your installation | never |

Neither SDK signs you in: you give it a token.

## Get a token

Make a token in the console, and choose its kind and scope:

- For a script that you run yourself, a personal token.
- For a program that runs on its own, a service token of a service principal.
- For a CI job, a [token exchange](../reference/identity/tokens.md#exchanging-a-workloads-token), which stores no
  secret.

A token with the scope `read` can only read, which is the default. The samples that change something need `write`.
A token never gives more than its holder has. See [Tokens and drivers](../reference/identity/tokens.md).

> A token is shown once. Keep it in a secret store or an environment variable, never in your code.

## Stay compatible

Version 1 of the API changes only by adding. Ignore fields you do not know, and expect new values in fields such as
`state`. See [Deprecations and compatibility](../reference/api/compatibility.md).
