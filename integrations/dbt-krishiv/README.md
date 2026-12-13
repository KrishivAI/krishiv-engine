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

ANSI mode is off in every session, as dbt-spark sets it. What the server must be set to, and what does not work yet:
[Use dbt with Krishiv](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/guides/dbt.md).

## Python models

```sh
pip install 'dbt-krishiv[python]'
```

The model's code runs in dbt's own process; its DataFrames run on the server, over Spark Connect on the same host and port.

- A model returns a Spark, pandas or pandas-on-Spark DataFrame. It is written as `file_format` (`delta` if not set) with
  `partition_by`; a Delta table is replaced in place.
- Packages in `dbt.config(packages=[...])` are not installed: install them where dbt runs.
- `query_timeout`, or the model's own `timeout`, is for the whole model. It stops the model's statements on the server, as
  Ctrl-C does; it cannot stop plain Python code.

## Tests

```sh
uv run pytest
```

dbt is a trademark of dbt Labs, Inc. Krishiv is not affiliated with or endorsed by dbt Labs.
