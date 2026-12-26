---
description: "What to do when an install is not ready, nobody can sign in, computes do not start or uploads are refused."
---

# Troubleshooting

Start with the status, in the install folder (`~/krishiv` unless you chose another):

```sh
cd ~/krishiv
./krishiv status --json
```

It prints one line of JSON and exits with 0 when the install is ready, 1 when it is not. Then read the log:

```sh
docker compose -p krishiv ps
docker compose -p krishiv logs --since 30m platformd
```

## The install is not ready

`reasons` in the status line says why:

| Reason | What it means | What to do |
|---|---|---|
| `platformd_unreachable` | Nothing usable answers at `127.0.0.1:8471` | `./krishiv start`. If the container stops again, its last log lines name the cause, often a wrong [setting](../reference/settings.md) |
| `not_ready` | `platformd` runs but cannot serve yet | Look for `readyz_failed` in the log: the database does not answer, or it does not fit this release |
| `public_port_not_loopback` | Port 8470 is open to other machines | In `compose.yml`, offer it on `127.0.0.1` again, and use a [reverse proxy](../reference/reverse-proxy.md) for other machines |

`setup` in the same line is `pending` until the first person has signed in, and then `done`. It is `unknown` when
`platformd` or its database does not answer.

## `install.sh` stopped

The last line says what failed. The exit code says which kind of failure it is:
[Install, run again and replace](deployment.md#install-run-again-and-replace) lists them.
**`--replace` deletes the install and all of its data**, so do not use it as a repair.

## You cannot sign in

| What you see | What to do |
|---|---|
| The setup page does not open; `krishiv setup --open` says `no browser found` | Run `./krishiv setup --print` and open the link yourself |
| `setup already done` | Someone has used the setup link. Sign in with that account |
| The passkey does not work on `127.0.0.1` | Open `http://localhost:8470`. A passkey belongs to the host name |
| The passkey is lost | [Make another admin](../reference/install.md#a-lost-passkey) |
| Too many attempts, for everyone at once | Behind a proxy without its settings, all people share one limit of 50 requests in 10 minutes. [Set the trusted proxy](../reference/reverse-proxy.md) |

## Every request gets `400` behind a proxy

`platformd` refuses a request that did not come through the proxy you named. The usual causes:

- The request went to port 8470 directly.
- The Docker network got another gateway after `docker compose down`. Find the new one and change
  `KRISHIV_PUBLIC_TRUSTED_NETWORKS`, as in
  [The Docker Compose install](../reference/reverse-proxy.md#the-docker-compose-install).

## A setting is gone

When `install.sh` writes the install again, it replaces `compose.yml`. Add your settings again, then run
`./krishiv stop` and `./krishiv start`.

## A compute does not start, or stops

| What you see | Cause | What to do |
|---|---|---|
| It waits for a long time | Only some computes start at once; the others wait their turn | Wait, or change the [limits](../reference/install.md#computes) |
| No further compute starts | At most ten can run at a time | Stop one |
| All computes stopped together | `platformd` was stopped or restarted: computes run inside its container | Start them again |
| A compute ends during a large query | The machine ran out of memory. Computes together can use more than it has | Run fewer or smaller computes |
| No compute starts, and `krishiv_platform_install_authority_renewal_failures_total` grows | The platform's certificates were not renewed | See the `result` label in [Platform metrics](../reference/platform-metrics.md). `clock` means that the machine's clock is wrong |

## Files of a volume cannot be uploaded or downloaded

| Answer | What to do |
|---|---|
| `409`, the public address is not set | Browsers cannot reach the store at the address `platformd` has for it. Set `KRISHIV_OBJECT_STORE_PUBLIC_URL` to one they can reach, for example behind the proxy |
| The browser reports a CORS error | Set `MINIO_API_CORS_ALLOW_ORIGIN` of the `minio` service to the console's address |
| `503 KRISHIV_STORAGE_KEYS_NOT_READY` | The store's STS did not give a key. Check the role and its rights in [Storage keys from AWS STS](../reference/install.md#storage-keys-from-aws-sts) |
| `409 KRISHIV_STORAGE_KEYS_UNAVAILABLE` | This needs short-lived keys: `KRISHIV_OBJECT_STORE_KEY_MODE=sts` |

## Report a problem

Open an issue at [KrishivAI/krishiv-platform](https://github.com/KrishivAI/krishiv-platform/issues) with the status
line, the version and the log lines around the failure. Read the lines first and remove names, addresses and anything
secret. Report a security problem as [Security](../security/index.md) says, not in an issue.
