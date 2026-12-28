---
description: "Running the Krishiv Data Platform behind a reverse proxy: the settings that tell platformd the caller's address, and why sign-in needs them."
---

# Behind a reverse proxy

`platformd` speaks plain HTTP and, by default, listens for this machine only. To reach it from other machines, put a
reverse proxy that does TLS in front of it, and **tell `platformd` about the proxy**.

## Why sign-in needs this

Sign-in is limited for each caller's address: 50 requests to each sign-in route in 10 minutes, successful
or not. Behind a proxy, every connection comes from the proxy, so without the settings below all callers share one
address and one limit. Anyone who can reach the sign-in page can then use it up, and nobody can sign in that way while
they keep sending and for up to 10 minutes after. Ordinary use by many people can do the same. It lets nobody in: tries
are also limited for each email address. The audit log records the proxy's address for everyone too.

Docker's published port has the same effect. In the Docker Compose install, callers on this machine usually arrive
from the Compose network's gateway address. The install publishes its ports on `127.0.0.1` only, so without a proxy
just the accounts of that machine share the limit. The settings cannot separate them, because Docker adds no header.

## Settings

Set these in `platformd`'s environment and restart it.

| Variable | Value |
|---|---|
| `KRISHIV_PUBLIC_TRUSTED_PROXIES` | How many of your proxies a request passes through. Unset or `0`: none, and a forwarded header is ignored. |
| `KRISHIV_PUBLIC_TRUSTED_NETWORKS` | The networks that the last proxy connects to `platformd` from, separated by commas: `10.0.0.0/8, 2001:db8::/32`. A single address is allowed. Required when the count is above `0`. |
| `KRISHIV_PUBLIC_FORWARDED_HEADER` | The header in which each proxy adds the address it was called from. Default `x-forwarded-for`. |
| `KRISHIV_CONSOLE_URL` | The address people open in the browser, for example `https://console.example.com`. |

`platformd` does not start when the networks or the header are set without a count, or a count without networks.

- **Each proxy must add the caller's address to the end of the header.** In nginx:
  `proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;`.
- **The count must be exact.** If it is too high, a caller can write the header itself and choose the address it
  is counted under, and a request without the header is refused. If it is too low, callers share a proxy's
  address again.
- **Name only networks where your proxy is.** Anything that connects from a trusted network can write the header
  itself, and so choose the address it is counted under.
- **Every request must then come through the proxy.** One from another network, or without the header, gets `400`
  `invalid_request`. That includes `http://localhost:8470` on the machine itself.

## The Docker Compose install

A proxy on the same machine forwards to `127.0.0.1:8470`. `platformd` runs in a container and sees the Compose
network's gateway as the caller, so trust that one address. Find it with:

```text
docker network inspect krishiv_default --format '{{range .IPAM.Config}}{{.Gateway}} {{end}}'
```

Add the settings to `platformd`'s `environment` in the `compose.yml` of the install folder, with your own gateway and
address:

```yaml
      KRISHIV_PUBLIC_TRUSTED_PROXIES: "1"
      KRISHIV_PUBLIC_TRUSTED_NETWORKS: "172.18.0.1"
      KRISHIV_CONSOLE_URL: "https://console.example.com"
```

Uploads to volumes and downloads from them go from the browser straight to the object store, so it needs an address of
its own behind the proxy. Until it has one, `platformd` refuses them with `409` and says that the public address is not
set; everything else works. Forward that address to `127.0.0.1:8473` with the `Host` header unchanged (the signature of
each URL covers it), and change these two values, which `compose.yml` already has:

```yaml
      # platformd
      KRISHIV_OBJECT_STORE_PUBLIC_URL: "https://files.example.com"
      # minio: the same address as KRISHIV_CONSOLE_URL, never "*"
      MINIO_API_CORS_ALLOW_ORIGIN: "https://console.example.com"
```

Then run `krishiv stop` and `krishiv start`. Three things to know:

- **Do not trust the whole network.** Its other addresses are the install's own containers, and a statement that runs
  in one of them could then choose the address it is counted under. With only the gateway trusted they are refused.
  Other accounts on the machine still can: they reach port 8470 through the same gateway.
- `docker compose down` removes the network, and the next start can give it another gateway. Every request then gets
  `400` until you change the setting. `krishiv stop` and `krishiv start` keep the network.
- Running `install.sh` again replaces `compose.yml`. Add the settings again afterwards.
