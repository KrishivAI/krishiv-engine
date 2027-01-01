---
description: "Connect dbt to a Krishiv Data Platform compute with the dbt-krishiv adapter: the profile, the address, the certificate and the token."
---

# Use dbt with a compute

> **Draft.** dbt cannot build models in the platform's catalogs yet: `dbt run`, `seed` and `snapshot` are refused there.
> This page sets up the connection. The adapter is alpha and not on a package index. The setup has not been tested
> from end to end against a platform compute.

dbt runs on your machine or in your CI, and reaches a compute over Flight SQL with the
[dbt-krishiv adapter](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/guides/dbt.md).

## Install the adapter

From a checkout of the [engine repository](https://github.com/KrishivAI/krishiv-engine), on Python 3.11 to 3.13:

```bash
pip install ./integrations/dbt-krishiv
```

## Find the address

Read the compute with `GET /api/v1/w/{ws}/computes/{compute}`. Its `endpoints` say where dbt connects:

- `flight_sql` is `host:port`. With the connection router on it is a host name only, and `port` is 443. If `flight_sql` is `null`, this compute has no address for dbt, and `endpoints_note` says why.
- `tls_root` says which certificate authority verifies the server: `public`, `platform` or `admin`.

A compute must be running to take a connection.

Under `platform`, the machine that runs dbt does not trust the server yet. Download the install's roots with any token
that may use the workspace:

```bash
curl --fail -H "Authorization: Bearer $KRISHIV_TOKEN" \
  -o krishiv-roots.pem "https://<your platform>/api/v1/w/<ws>/trust-roots.pem"
```

dbt reads the file from `SSL_CERT_FILE` ([Test the connection](#test-the-connection)). For an `admin` root, use the
certificate that the server's administrator gives you.

## Get a token

The compute takes a compute token. Ask for one with a token of scope `write`, and `RUN` on the compute:

```bash
export DBT_ENV_SECRET_KRISHIV_TOKEN="$(curl --fail -X POST -H "Authorization: Bearer $KRISHIV_TOKEN" \
  "https://<your platform>/api/v1/w/<ws>/computes/<compute>/tokens" | jq -r .token)"
```

A service principal's job can use a [token exchange](../reference/identity/tokens.md#exchanging-a-workloads-token), which
stores no secret, for the first token.

A compute token lasts **15 minutes** and dbt does not renew it. Get one just before each run. A run that opens a
connection after the token ends can fail.

## The profile

```yaml
# profiles.yml
shop:
  target: dev
  outputs:
    dev:
      type: krishiv
      host: "<the host of flight_sql>"
      port: 443                      # the port in flight_sql, or 443 with the router
      tls: true
      token: "{{ env_var('DBT_ENV_SECRET_KRISHIV_TOKEN') }}"
      catalog: "<catalog>"
      schema: "<schema>"
      threads: 4
```

The token stays in the environment variable. dbt hides variables that start with `DBT_ENV_SECRET` in its logs.

## Test the connection

With a `public` root, run `dbt debug`. With a `platform` root, name the file for that command; with an `admin` root, name
the administrator's file instead:

```bash
SSL_CERT_FILE="$PWD/krishiv-roots.pem" dbt debug
```

On Linux, `SSL_CERT_FILE` replaces the system's roots for the whole process. Set it on each dbt command and do not export
it: `curl` reads it too, and the token request can then fail.

## What does not work yet

| What | Why |
|---|---|
| `dbt run`, `seed` and `snapshot` in a platform catalog | The engine refuses the commands that make schemas and tables there. |
| Python models | The adapter reaches Spark Connect on the profile's host and port; a compute has a separate Spark Connect address. |
| A run longer than the token | The token is not renewed. |
| A dbt task in a Krishiv job | Not built yet. Run dbt from your own scheduler. |

[Who can open a session](../reference/identity/tokens.md#run-on-a-compute) has a known limit on `RUN` for drivers that
connect directly to a compute.
