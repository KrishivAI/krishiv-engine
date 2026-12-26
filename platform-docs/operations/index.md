---
description: "Running a Krishiv Data Platform install: the form it comes in, checking and stopping it, and the pages for each task."
---

# Operations

This section is for the person who runs an install. 0.1 installs on one host with Docker Compose, and
[Deployment](deployment.md) shows what that puts on the host.

## Check, stop and start

The installer puts a command named `krishiv` in the install folder, `~/krishiv` unless you chose another.

```sh
~/krishiv/krishiv status --json   # one line of JSON; exits 0 when ready, 1 when not
~/krishiv/krishiv stop            # stops the containers and keeps the data
~/krishiv/krishiv start           # starts them again and waits until they are healthy
```

When the platform is not ready, the line's `reasons` says why. `platformd` also answers `/livez`, `/readyz` and
`/metrics` on `127.0.0.1:8471`, on the host only.

A stop or a restart of the `platformd` container ends every compute and the queries it is running.

## Where to look

| Task | Page |
|---|---|
| What the containers are, and what they do not separate or limit | [What an install starts](../reference/install.md) |
| Put a reverse proxy in front | [Behind a reverse proxy](../reference/reverse-proxy.md) |
| Replace a lost passkey | [A lost passkey](../reference/install.md#a-lost-passkey) |
| Change a setting | [Settings](../reference/settings.md) |
| Watch an install and get alerts | [Monitoring](monitoring.md) |
| Find out why something does not work | [Troubleshooting](troubleshooting.md) |
| Try the Helm charts, a preview | [Kubernetes](kubernetes.md) |
| Metrics that `platformd` exports | [Platform metrics](../reference/platform-metrics.md) |
| Move an install from 0.1 | [Upgrading from 0.1](upgrade.md) |
| How long records are kept | [Retention and deletion](retention-and-deletion.md) |
| Go through the security settings | [Security](../security/index.md) |
| Read the engine from Grafana | [Grafana](grafana.md) |
