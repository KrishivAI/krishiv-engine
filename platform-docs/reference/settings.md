---
description: "The environment variables platformd reads: what each one does, its default, and what it depends on."
---

# Settings

`platformd` reads its settings from environment variables when it starts. A setting that is wrong, or that is missing
and required, stops the start, and the log names it. To leave an optional setting out, remove it: some settings refuse
an empty value.

In the Docker Compose form, add a setting to the `environment` of the `platformd` service in `compose.yml`, then
restart:

```sh
./krishiv stop
./krishiv start
```

When `install.sh` writes the install again, it replaces `compose.yml`. Add your settings again after that.

## Database

Each variable is the path of a file that holds one `postgres://` address. The installer makes these files.

| Variable | Needed by |
|---|---|
| `KRISHIV_DATABASE_APP_URL_FILE` | the server |
| `KRISHIV_DATABASE_XORG_URL_FILE` | the server, first sign-in and recovery (`init`) |
| `KRISHIV_DATABASE_POSITION_URL_FILE` | the server |
| `KRISHIV_DATABASE_HOUSEKEEPING_URL_FILE` | the server |
| `KRISHIV_DATABASE_OWNER_URL_FILE` | the migration (`migrate`) only |

## Addresses

| Variable | Default | Meaning |
|---|---|---|
| `KRISHIV_LISTEN_PUBLIC` | none, required | Where the console and the API listen: an IP address and a port |
| `KRISHIV_LISTEN_OPS` | none, required | Where health and metrics listen: an IP address and a port |
| `KRISHIV_CONSOLE_URL` | `http://localhost:8470` | The address people open in the browser: scheme, lower-case host and, if it is not the scheme's own, a port. No path |
| `KRISHIV_LISTEN_COMPUTE_INTERNAL` | not set | Where compute members reach `platformd`; a loopback address |
| `KRISHIV_LISTEN_PROGRAMS` | not set | A Unix socket for programs on this machine, in a directory that is closed to other users |

`platformd` speaks plain HTTP, so it listens on loopback addresses only. In the Compose form the container listens on
all its addresses and Docker offers the ports on `127.0.0.1`. To let other machines in, put a reverse proxy in front:
[Behind a reverse proxy](reverse-proxy.md) has its settings.

## Storage

| Variable | Default | Meaning |
|---|---|---|
| `KRISHIV_STORAGE_ROOT` | not set: no managed tables | Where managed tables are kept, for example `file:///var/lib/krishiv/` |
| `KRISHIV_SAMPLES_DIR` | not set | The sample data; needs `KRISHIV_STORAGE_ROOT` |
| `KRISHIV_AUTHORITY_DIR` | not set | The platform's own keys. Required when computes are set up |

`platformd` makes the keys in `KRISHIV_AUTHORITY_DIR` once, after the first sign-in is set up, and records them in the
database. From then on the directory and the database belong together: if the keys are missing, cannot be read or are
not the recorded ones, `platformd` does not start, and it never makes new ones in their place.

### Object store

`KRISHIV_OBJECT_STORE_URL`, `KRISHIV_OBJECT_STORE_BUCKET` and `KRISHIV_OBJECT_STORE_CREDENTIALS_FILE` go together: set
all three or none.

| Variable | Default | Meaning |
|---|---|---|
| `KRISHIV_OBJECT_STORE_URL` | not set | The store's address, `http(s)://host[:port]` |
| `KRISHIV_OBJECT_STORE_PUBLIC_URL` | not set | The store's address as browsers reach it. Needed when they cannot use `KRISHIV_OBJECT_STORE_URL`, for example because it is a container's name; uploads to and downloads from volumes then answer `409` without it |
| `KRISHIV_OBJECT_STORE_BUCKET` | not set | The bucket: 3 to 63 lower-case letters, digits, `-` or `.` |
| `KRISHIV_OBJECT_STORE_MAKE_BUCKET` | `false` | Make the bucket if it is missing |
| `KRISHIV_OBJECT_STORE_CREDENTIALS_FILE` | not set | The file with the store's key |
| `KRISHIV_OBJECT_STORE_REGION` | `us-east-1` | The store's region |
| `KRISHIV_OBJECT_STORE_KEY_MODE` | `static` | `static`, or `sts` for short-lived keys |
| `KRISHIV_OBJECT_STORE_STS_DIALECT` | `aws` | `aws` or `minio` |
| `KRISHIV_OBJECT_STORE_STS_URL` | not set | The STS address. Required with `aws`; with `minio`, the store's own address unless set |
| `KRISHIV_OBJECT_STORE_STS_ROLE_ARN` | not set | The role to take, `arn:aws:iam::<account>:role/<name>`. Required with `aws`; `minio` needs none |

The three `KRISHIV_OBJECT_STORE_STS_` settings are refused unless the key mode is `sts`.
[Storage keys from AWS STS](install.md#storage-keys-from-aws-sts) lists the rights that the role needs.

## Computes on this machine

`KRISHIV_COMPUTES_LOCAL_ENGINE` turns these on.

| Variable | Default | Meaning |
|---|---|---|
| `KRISHIV_COMPUTES_LOCAL_ENGINE` | not set: off | The engine's program |
| `KRISHIV_COMPUTES_LOCAL_ENGINE_VERSION` | required | The engine's version |
| `KRISHIV_COMPUTES_LOCAL_ENGINE_MEMBER_ID` | required | `true` or `false`: whether this engine takes a member id |
| `KRISHIV_COMPUTES_LOCAL_ROOT` | required | The directory that holds one directory per member |
| `KRISHIV_COMPUTES_LOCAL_PORTS` | required | The ports for members, `first-last`; each member takes two |
| `KRISHIV_COMPUTES_LOCAL_HOST` | `127.0.0.1` | The address that members listen on |
| `KRISHIV_COMPUTES_LOCAL_ADVERTISED_HOST` | `localhost` | The host name given to clients; `none` gives them no address |
| `KRISHIV_COMPUTES_LOCAL_CGROUP` | not set: limits are not enforced | The cgroup under which members run |
| `KRISHIV_COMPUTES_LOCAL_LOG_WRITER` | not set: output goes to files in the member's directory | The program that takes a member's output |
| `KRISHIV_COMPUTES_LOCAL_ENGINE_CATALOGS` | `false` | Give members the workspace's catalogs |
| `KRISHIV_COMPUTES_LOCAL_ENGINE_STATEMENTS` | `false` | Needs `..._ENGINE_CATALOGS=true`. Leave it off where jobs read or write workspace catalogs |
| `KRISHIV_COMPUTES_LOCAL_ENGINE_PIPELINES` | `false` | Needs `..._ENGINE_CATALOGS=true` and an engine of 0.4.0 or later: members check pipelines whose state is in the workspace's own folder |
| `KRISHIV_COMPUTES_LOCAL_ENGINE_METRIC_VIEWS` | `false` | Needs `..._ENGINE_CATALOGS=true` and an engine of 0.4.0 or later: members keep [metric views](../console/metric-views.md) in the workspace's catalogs |

The Compose form sets ports 8480 to 8499, which is room for ten members.

## Computes on Kubernetes

`KRISHIV_COMPUTES_KUBERNETES_NAMESPACE` turns these on, for a `platformd` that runs in the cluster. They are not
ready for use: [Kubernetes](../operations/kubernetes.md) says what is missing.

| Variable | Default | Meaning |
|---|---|---|
| `KRISHIV_COMPUTES_KUBERNETES_NAMESPACE` | not set: off | Where members run |
| `KRISHIV_COMPUTES_KUBERNETES_IMAGE` | required | The engine's image, pinned by digest |
| `KRISHIV_COMPUTES_KUBERNETES_ENGINE_VERSION` | required | The engine's version |
| `KRISHIV_COMPUTES_KUBERNETES_ENGINE_MEMBER_ID` | required | `true` or `false`, as above |
| `KRISHIV_COMPUTES_KUBERNETES_EPHEMERAL_BYTES` | 20 GiB | A member's temporary disk space, in bytes |
| `KRISHIV_COMPUTES_KUBERNETES_QUEUE` | not set | A Kueue local queue |

## Single sign-on

| Variable | Meaning |
|---|---|
| `KRISHIV_PLATFORM_OIDC_SECRET_<org>_<NAME>` | The client secret that `env:NAME` refers to. `<org>` is the organization's id as 32 upper-case hex digits, without hyphens |
| `KRISHIV_PLATFORM_OIDC_SECRETS_DIR` | The directory with the client secrets that `file:NAME` refers to, at `<organization id>/<NAME>`. It must exist when this is set |
| `KRISHIV_EGRESS_PRIVATE_HOSTS` | Host names, separated by commas, that may be at a private address: an identity provider or a mail server on your company network. Its certificate must still come from a public authority. An organization admin can choose any of these hosts as mail server, on port 25, 465, 587 or 2525, and there without encryption |
| `KRISHIV_EGRESS_CELL_RANGES` | CIDR ranges, separated by commas, that `platformd` refuses to call for every host. Set it to the networks Krishiv itself runs on |

[Single sign-on](identity/index.md#single-sign-on) explains when you need them.

## The settings file

`KRISHIV_PLATFORMD_CONFIG` is the path of `platformd.toml`. Its sections `[admission]`, `[jobs]`, `[limits]` and
`[mail]` are described in [What an install starts](install.md#computes), and `[compute]` here.

### Cost rates

The `[compute]` section says what an hour of each compute size costs. With it, usage, job runs and budgets show a cost
beside the hours. Without it they show hours only.

```toml
[compute]
currency = "EUR"

[compute.cost_per_hour]
XS = 30
S = 60
M = 120
L = 240
XL = 480
```

| Key | Meaning |
|---|---|
| `currency` | Three capital letters, such as `EUR`. Needed when there are rates |
| `cost_per_hour.<size>` | The cost of one hour of one compute of that size, in the smallest unit of the currency (cents for `EUR`): a whole number from 0 to 1,000,000,000. `0` means free |

A size may be left out. The cost of anything that ran on it is then unknown, never zero, and the answers name the size.
A budget in cost needs a rate for every size.

`platformd` reads the file when it starts, and costs are worked out when they are read. A new rate therefore also
changes what past hours cost.

## Development

`KRISHIV_CONSOLE_DIR` serves the console from a directory in place of the built-in one.

The log is JSON at level INFO. No setting changes that.
