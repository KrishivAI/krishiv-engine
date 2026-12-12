# dbt-krishiv

A [dbt](https://docs.getdbt.com) adapter for `krishiv server`. It connects with Arrow Flight SQL (ADBC) and uses the macros of
dbt-spark. It needs dbt Core 1.12.

**In development.** It is not on a package index; it has unit tests, and no test runs it against a server yet.

```yaml
# profiles.yml
shop:
  target: dev
  outputs:
    dev:
      type: krishiv
      host: localhost
      port: 15002
      schema: shop
      tls: false
      token: "{{ env_var('KRISHIV_TOKEN') }}"
      query_timeout: 600
      threads: 4
```

`token` and `query_timeout` (seconds) can be left out. With a `token`, set `tls: true` unless the server is on this machine:
without it the token is sent in the clear.

```sh
uv run pytest
```

dbt is a trademark of dbt Labs, Inc. Krishiv is not affiliated with or endorsed by dbt Labs.
