---
description: "Docs of the Krishiv Data Platform 0.1: install it, run SQL, and look up the API, identity and operations."
---

# Krishiv Data Platform

Start with the [overview](overview.md) and the [quickstart](quickstart.md): one install, your first sign-in and your first
query. The pages below are the reference.

These pages are for version 0.1. A page about a part that 0.1 does not serve starts with a **Not in 0.1** note and
describes what is planned.

- [Agents](agents/index.md): agents as principals, their owner, credentials and suspend switch.
- [Connect an agent](agents/connect-an-agent.md): the platform MCP's address, signing in and the setup for each client.
- [Tools](agents/tools.md): the MCP tool vocabulary, tool classes and the caps of `run_query`.
- [Limits](agents/limits.md): what an agent may use and what a refusal says.
- [Approvals](agents/approvals.md): proposals, who approves them and their states.
- [API overview](reference/api/index.md): the API's roots, errors, paging, idempotency, operations and versions.
- [Deprecations and compatibility](reference/api/compatibility.md): what a client can rely on between releases.
- [Iceberg REST catalog](reference/iceberg-rest/index.md): the Iceberg REST routes and what they answer.
- [Signing in and principals](reference/identity/index.md): the setup link, passwords, single sign-on, people, teams and service principals.
- [Tokens and drivers](reference/identity/tokens.md): which token for what, revocation and its bounds, BI tools and drivers.
- [Access model](reference/identity/access.md): verbs, grants, roles, and finding out why you cannot do something.
- [What an install starts](reference/install.md): the containers, where computes run and what is not separated.
- [Behind a reverse proxy](reference/reverse-proxy.md): the settings that give `platformd` the caller's address, and why sign-in needs them.
- [Organizations and workspaces](reference/tenancy/index.md): what each owns, naming rules, deleting and restoring.
- [`system.ai.agent_activity`](reference/system/agent-activity.md): one row per platform MCP tool call.
- [Platform metrics](reference/platform-metrics.md): the metrics `platformd` serves for Prometheus.

The Krishiv engine has its own docs. Platform pages link to the engine's SQL reference and never copy it.
