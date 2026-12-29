---
description: "Manage workspaces, teams, service principals and computes with OpenTofu or Terraform: provider set-up, first resources and import."
---

# OpenTofu and Terraform

> **Draft.** The provider is not released and is in no registry, so you build it from source. The steps below were
> checked with OpenTofu 1.13 up to `plan` and `import`; `apply` has not been run against an installation.

The provider, [`KrishivAI/krishiv`](https://github.com/KrishivAI/terraform-provider-krishiv), manages four resources
through the platform's API: `krishiv_workspace`, `krishiv_team`, `krishiv_service_principal` and `krishiv_compute`.
Jobs are not among them yet. A team that the provider makes has no members: add them in the console or through the
API.

## Set up

Build the provider with Go 1.26 or later:

```sh
git clone https://github.com/KrishivAI/terraform-provider-krishiv
cd terraform-provider-krishiv
go build -o ~/krishiv-provider/terraform-provider-krishiv .
```

Tell the command line to use that file in place of a registry. Put this in `~/.tofurc` (`~/.terraformrc` for
Terraform), with the full path of the folder:

```hcl
provider_installation {
  dev_overrides {
    "KrishivAI/krishiv" = "<full path>/krishiv-provider"
  }
  direct {}
}
```

With this override you do not run `tofu init` for the provider, and every command warns that an override is in effect.

The provider signs in with an API token. Making these resources needs an organization administrator's
[token](../reference/identity/tokens.md) with the scope `write`. Keep it out of your configuration files:

```sh
export KRISHIV_ENDPOINT=https://krishiv.example.com
export KRISHIV_TOKEN=...
```

The `provider` block also takes `endpoint` and `token`.

## First resources

`main.tf`:

```terraform
terraform {
  required_providers {
    krishiv = {
      source = "KrishivAI/krishiv"
    }
  }
}

# Reads KRISHIV_ENDPOINT and KRISHIV_TOKEN.
provider "krishiv" {}

# An install without the enterprise features holds one workspace, so use the one it has.
variable "workspace_id" {
  type = string
}

resource "krishiv_team" "data" {
  name = "data"
}

resource "krishiv_service_principal" "ci" {
  name = "ci"
}

resource "krishiv_compute" "main" {
  workspace_id = var.workspace_id
  name         = "main"
  size         = "small"
  idle_timeout = 900
}
```

```sh
export TF_VAR_workspace_id=...   # from GET /api/v1/org/workspaces
tofu plan
tofu apply
```

With the enterprise features an install holds more than one workspace, and `krishiv_workspace` makes them. Without
them, making a second one fails with `409`.

The size names are your installation's: `GET /api/v1/w/{ws}/compute-sizes` lists them. A new compute starts stopped.

`tofu destroy` deletes what the configuration made. A deleted workspace can be restored until it is purged.

## Import

To manage something that exists already, write its `resource` block and import it. A compute is imported by its
workspace's id and its own name; the other three by id:

```sh
tofu import krishiv_workspace.analytics <workspace id>
tofu import krishiv_team.data <team id>
tofu import krishiv_service_principal.ci <service principal id>
tofu import krishiv_compute.main <workspace id>/main
```

The ids are in the answers of `GET /api/v1/org/workspaces`, `/api/v1/org/teams` and
`/api/v1/org/service-principals`.

## Limits

- The API does not return a compute's `url` and `flight_sql_url`, so a change to them made outside your
  configuration is not seen.
- The provider cannot set a compute to always on. Leaving `idle_timeout` out takes the default when the compute is
  made and keeps the current value afterwards.

The arguments of each resource are in the provider's
[resource pages](https://github.com/KrishivAI/terraform-provider-krishiv/tree/main/docs/resources).
