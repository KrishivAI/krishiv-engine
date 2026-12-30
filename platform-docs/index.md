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
- [Compute](concepts/compute.md): kinds, sizes, starting and idle stop, limits, Auto and what separates computes.
- [Security](security/index.md): sign-in, tokens, isolation, storage keys, TLS, audit and a hardening list.
- [The console](console/index.md): Home, the menu, search and shortcuts, your profile and personal access tokens.
- [SQL editor and queries](console/sql.md): the editor and its files, choosing a compute, reading results and the query history.
- [Notebooks](console/notebooks.md): cells, compute, the Python kernel, saving, versions and Git.
- [Catalog and files](console/catalog.md): browse tables, give access, branches, bringing back what was dropped, and files in volumes.
- [Metric views](console/metric-views.md): measures defined once, who may use them, and what does not work yet.
- [Governed tags](console/governance.md): labels with fixed values, putting them on data, and access through a tag.
- [Load data](console/load-data.md): make a table from a file or add its rows to one, connections to PostgreSQL databases outside the platform, and access to files in your own buckets.
- [Dashboards and alerts](console/dashboards-and-alerts.md): build a dashboard, run its panels, and try an alert by hand.
- [Jobs](console/jobs.md): create a job, put it on a schedule, follow its runs, and repair a run that failed.
- [Monitoring](console/monitoring.md): whether a workspace is healthy, and why its queries failed, week by week.
- [Computes and cost](console/computes-and-cost.md): create, start and stop a compute, limit sizes, see who used what, and set a budget.
- [Approvals and feature flags](console/approvals-and-flags.md): deciding on what an agent asks to change, and turning features on or off.
- [Administration](console/admin.md): people, teams, service principals, sign-in rules and workspaces for organization admins.
- [Agents](agents/index.md): agents as principals, their owner, credentials and suspend switch.
- [Connect an agent](agents/connect-an-agent.md): the platform MCP's address, signing in and the setup for each client.
- [Tools](agents/tools.md): the MCP tool vocabulary, tool classes and the caps of `run_query`.
- [Limits](agents/limits.md): what an agent may use and what a refusal says.
- [Approvals](agents/approvals.md): proposals, who approves them and their states.
- [Developers](developers/index.md): which tool to build with: the API, an SDK, an orchestrator, projects or the MCP.
- [Python SDK](developers/python.md): install, sign in, a worked example, errors and paging.
- [TypeScript SDK](developers/typescript.md): build, sign in, a worked example, errors and paging.
- [Run jobs from an orchestrator](developers/orchestrators.md): start, follow and cancel a job from Airflow, Dagster or Prefect.
- [Projects as code](developers/projects.md): krishiv.yaml, targets, plans and deployments, and exporting from the console.
- [OpenTofu and Terraform](developers/terraform.md): provider set-up, first resources and import.
- [Webhooks](developers/webhooks.md): receive a workspace's events over HTTPS and check their signature.
- [Extending the platformd binary](developers/extensions.md): build a binary with a workspace lifecycle of your own.
- [Operations](operations/index.md): checking, stopping and starting an install, and the pages for each task.
- [Deployment](operations/deployment.md): the Compose form, its ports and data, and whether it fits your use.
- [Upgrading from 0.1](operations/upgrade.md): before, the steps, the check and going back, for a one-machine install.
- [Restore a backup](operations/backup-and-restore.md): try a backup, put it in place, compare the tables with their files, end the hold or go back.
- [Monitoring](operations/monitoring.md): health checks, a Prometheus scrape, the first alerts, and one id from a request to its query.
- [Troubleshooting](operations/troubleshooting.md): an install that is not ready, sign-in, computes and uploads.
- [Kubernetes](operations/kubernetes.md): a preview of the Helm charts, and what they cannot do yet.
- [Grafana](operations/grafana.md): what works today over Flight SQL; not a supported client.
- [API overview](reference/api/index.md): the API's roots, errors, paging, idempotency, operations and versions.
- [Deprecations and compatibility](reference/api/compatibility.md): what a client can rely on between releases.
- [Iceberg REST catalog](reference/iceberg-rest/index.md): the Iceberg REST routes and what they answer.
- [Signing in and principals](reference/identity/index.md): the setup link, passwords, single sign-on, people, teams and service principals.
- [Tokens and drivers](reference/identity/tokens.md): which token for what, revocation and its bounds, BI tools and drivers.
- [Access model](reference/identity/access.md): verbs, grants, roles, and finding out why you cannot do something.
- [SQL tasks](reference/jobs/sql-tasks.md): how a job's SQL statements run, what a retry repeats, and outcomes that are not known.
- [Owner team and cost tags](reference/jobs/cost-attribution.md): who pays for a job, who may set it, and what each run keeps.
- [What an install starts](reference/install.md): the containers, where computes run and what is not separated.
- [What the platform sends](privacy.md): where the platform connects, which setting sends it there, and what checks it.
- [Settings](reference/settings.md): the environment variables `platformd` reads, with their defaults.
- [Behind a reverse proxy](reference/reverse-proxy.md): the settings that give `platformd` the caller's address, and why sign-in needs them.
- [Network allowlist](reference/network-allowlist.md): which public connections a workspace lets in (stored, not yet enforced).
- [Organizations and workspaces](reference/tenancy/index.md): what each owns, naming rules, deleting and restoring.
- [`system.ai.agent_activity`](reference/system/agent-activity.md): one row per platform MCP tool call.
- [`system.lineage.tables`](reference/system/lineage-tables.md): one row per run, table read and table written.

Krishiv Data Engine has its own docs. Platform pages link to the engine's SQL reference and never copy it.
