---
description: "Docs of the Krishiv Data Platform: what each feature does, written as the feature merges."
---

# Krishiv Data Platform

These pages ship with the features they describe. A page about a part that the `platformd` binary does not
serve yet starts with a **Draft** note. A Draft page may describe code that is merged but not served, code still
in review, or the design; its note says which, and values that are only design are marked *(design)*.

- [Quickstart](quickstart.md): install, first sign-in, first compute, sample data, a query and PySpark.
- [Architecture](concepts/architecture.md): control plane, computes, storage and PostgreSQL, and what runs where.
- [Workspaces and tenancy](concepts/workspaces-and-tenancy.md): organization, workspace and project, and what separates them.
- [Access](concepts/access.md): who can hold access, grants and roles, and how each request is decided.
- [Security](security/index.md): sign-in, tokens, isolation, storage keys, TLS, audit and a hardening list.
- [SQL editor and queries](console/sql.md): the editor and its files, choosing a compute, reading results and the query history.
- [Catalog and files](console/catalog.md): browse tables, give access, branches, bringing back what was dropped, and files in volumes.
- [Governed tags](console/governance.md): labels with fixed values, putting them on data, and access through a tag.
- [Load data](console/load-data.md): make a table from a file, or add its rows to a table you have.
- [Dashboards and alerts](console/dashboards-and-alerts.md): build a dashboard, run its panels, and try an alert by hand.
- [Jobs](console/jobs.md): create a job, put it on a schedule, follow its runs, and repair a run that failed.
- [Computes and cost](console/computes-and-cost.md): create, start and stop a compute, limit sizes, see who used what, and set a budget.
- [Approvals and feature flags](console/approvals-and-flags.md): deciding on what an agent asks to change, and turning features on or off.
- [Agents](agents/index.md): agents as principals, their owner, credentials and suspend switch.
- [Connect an agent](agents/connect-an-agent.md): the platform MCP's address, signing in and the setup for each client.
- [Tools](agents/tools.md): the MCP tool vocabulary, tool classes and the caps of `run_query`.
- [Limits](agents/limits.md): what an agent may use and what a refusal says.
- [Approvals](agents/approvals.md): proposals, who approves them and their states.
- [Run jobs from an orchestrator](developers/orchestrators.md): start, follow and cancel a job from Airflow, Dagster or Prefect.
- [Projects as code](developers/projects.md): krishiv.yaml, targets, plans and deployments, and exporting from the console.
- [Grafana](operations/grafana.md): what works today over Flight SQL; not a supported client.
- [API overview](reference/api/index.md): the API's roots, errors, paging, idempotency, operations and versions.
- [Deprecations and compatibility](reference/api/compatibility.md): what a client can rely on between releases.
- [Iceberg REST catalog](reference/iceberg-rest/index.md): the Iceberg REST routes and what they answer.
- [Signing in and principals](reference/identity/index.md): the setup link, passwords, single sign-on, people, teams and service principals.
- [Tokens and drivers](reference/identity/tokens.md): which token for what, revocation and its bounds, BI tools and drivers.
- [Access model](reference/identity/access.md): verbs, grants, roles, and finding out why you cannot do something.
- [SQL tasks](reference/jobs/sql-tasks.md): how a job's SQL statements run, what a retry repeats, and outcomes that are not known.
- [What an install starts](reference/install.md): the containers, where computes run and what is not separated.
- [Behind a reverse proxy](reference/reverse-proxy.md): the settings that give `platformd` the caller's address, and why sign-in needs them.
- [Organizations and workspaces](reference/tenancy/index.md): what each owns, naming rules, deleting and restoring.
- [`system.ai.agent_activity`](reference/system/agent-activity.md): one row per platform MCP tool call.
- [`system.lineage.tables`](reference/system/lineage-tables.md): one row per run, table read and table written.

The Krishiv engine has its own docs. Platform pages link to the engine's SQL reference and never copy it.
