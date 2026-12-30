# dbt-krishiv

A [dbt](https://docs.getdbt.com) adapter for `krishiv server`. It connects with Arrow Flight SQL (ADBC) and uses the macros of
dbt-spark. It needs dbt Core 1.12.

**Alpha.** It is tested with its unit tests and, against a server, with dbt-spark's functional tests.

## Install

```sh
pip install dbt-krishiv
```

Until the first release on a package index, install from a checkout of the repository:
`pip install ./integrations/dbt-krishiv`. It needs Python 3.11 to 3.13.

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
      token: "{{ env_var('KRISHIV_SERVER_TOKEN') }}"
      query_timeout: 600
      threads: 4
```

`token` and `query_timeout` (seconds) can be left out. So can `catalog` (the catalog of `schema`) and `task`. With a `token`, set `tls: true`:
without it the profile is refused, unless `host` is `localhost` or a loopback address.

ANSI mode is off in every session, as dbt-spark sets it. What the server must be set to, and what does not work yet:
[Use dbt with Krishiv](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/guides/dbt.md).

## Query tags

Each statement carries the query tags `dbt-run:<invocation id>` and, for a model, seed, snapshot or test,
`dbt-model:<unique_id>`; with `task` set in the profile also `dbt-task:<task>`. They are in `system.queries`, and a runner
can cancel a run's statements by its tag. A job runner can pass the task's name as `task: "{{ env_var('...', '') }}"`.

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
uv run pytest                                                                        # unit tests, no server
cargo build -p krishiv-cli --features server,delta,flight-sql && suite/run.sh --server-bin ../../target/debug/krishiv
```

`suite/run.sh` fetches dbt-spark's functional tests at a pinned commit and runs them with this adapter.
`suite/expectations.toml` lists the tests that fail today, each with the statement it waits for, and the tests that do not
apply. A listed test that starts to pass fails the run until it is taken off the list.

dbt is a trademark of dbt Labs, Inc. Krishiv is not affiliated with or endorsed by dbt Labs.
