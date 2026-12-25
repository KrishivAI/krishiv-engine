---
description: "Who may read or change what in server mode (token roles and an external policy service), and GRANT in a library session."
---

# Access control

In server mode, who can read or change what is decided by an **access-policy provider**
(`krishiv.access.provider`, startup only). `krishiv server` accepts these:

| Setting | Decides |
|---|---|
| unset, or `roles` | everything, by the role matrix |
| `external` | data objects, by your policy service (`krishiv.access.external.endpoint`); the role matrix still decides the server's own objects, so a `viewer` may write if the service allows it |
| `roles+external` | both must allow |

`external` and `roles+external` need authentication. The policy service answers allow, deny, or allow with a
[row filter and column masks](#row-filters-and-column-masks).

**While the policy service does not answer, everything it decides is denied**, and a client gets the same
`KRISHIV_INSUFFICIENT_PERMISSIONS` as for a missing privilege. `krishiv server` tells the two apart on standard error:
`krishiv server: a call to the access policy service failed (...)` when a call fails (at most once in 10 seconds), and
`krishiv server: the access policy service answers again` after it. With `KRISHIV_LOG=json`, each failed check is also
a `krishiv::access` log record.

**`krishiv server` does not apply object grants.** A provider list that names `grants` is refused at startup, and
`GRANT`, `REVOKE`, `SHOW GRANTS` and role statements are refused. `GRANT` works only in a
[library session](#grants-in-a-library-session).

Without authentication a session has no access policy at all: it allows everything. Configure authentication before you
rely on any provider.

On a server with authentication, path confinement (`krishiv.io.local.allowedRoots`,
`krishiv.io.objectStore.allowedPrefixes`) applies first under every provider; a server without authentication does not
confine paths. `catalog` is refused for now.

## The role matrix

| A caller with the role | May |
|---|---|
| `viewer` | see metadata; read `system.queries`, `system.sessions`, `system.streams` and `system.ingest_streams` (own rows), `system.capabilities` and `system.metrics`. It cannot read your tables. |
| `operator` | also read every table, view, function and path, use connections and the [secret scopes](../guides/secret-scopes.md) opened to it (`minRole`), see others' queries and stop them |
| `admin` | also write, create and drop, use every secret scope, change cluster-wide settings, and run client code such as Python UDFs |

A principal with no role is denied everything. The matrix has no per-table rules: for allow or deny per object on a
server, use the `external` provider. For authentication and token roles see
[Securing a single-node server](single-node-server-security.md).

### Views over a table you may not read

A permanent view is an object of its own: anyone who may see metadata sees its name, its column names and its text, also when the text
names a table of a [declared catalog](../connectors/iceberg-rest-catalog.md) that this user may not read. Its rows stay protected: reading
the view asks that catalog for the user who runs the query, also with `SQL SECURITY DEFINER`. Keep names and constants that should stay
private out of view text, or use the `external` provider to decide who sees which view.

## Row filters and column masks

A policy service can let a principal read a table only in part. It answers a table read with
`DECISION_ALLOW_WITH` and, for that item, a row filter, column masks or both. A view read answered so is refused, and so
is a policy sent with `DECISION_ALLOW`
([`access.proto`](https://github.com/KrishivAI/krishiv-engine/blob/main/proto/krishiv/access/v1/access.proto)):

| Field | Is |
|---|---|
| `row_filter` | a boolean Spark SQL expression over the table's columns, such as `region = 'EU'`; empty for no filter |
| `column_masks` | for each masked column, the Spark SQL expression read in its place, such as `concat('***', right(card, 4))` |

Every read of the table then sees only the admitted rows and the masked values: SQL, DataFrames, joins, views and
cached tables. No SQL statement declares a filter or a mask; they come only from the service.

The service combines its own rules first and sends one answer per table. Under `roles+external` both must still allow.

**What an expression may use.** The table's own columns, literals and built-in deterministic functions, `current_user()`
included. Subqueries, aggregates, window functions and user-defined functions are refused, and so are
`current_catalog()`, `current_schema()`, `current_database()`, `current_path()` and `current_timezone()`, which the
reader sets with `USE`, `SET PATH` and `SET TIME ZONE`. A mask keeps its column's type. The
expressions need a Spark 4.2 or later profile.

A name in an expression that is no column of the table, for example because the column was renamed, denies the read. A
session variable or a function parameter of the reader never answers it. String literals compare as `UTF8_BINARY`, also
when the table is read through a view with another `DEFAULT COLLATION`. The expressions run with the reader's session
settings, such as the time zone and the ANSI mode, so write them so that these do not change the answer: compare with
typed literals, not with `current_date()`, and avoid arithmetic that can overflow. With ANSI mode off an overflow wraps
around instead of failing, so a filter such as `a * 2 < 100` can admit a row it should hide.

**What is refused**, with `KRISHIV_INSUFFICIENT_PERMISSIONS` and no text of the policy:

- reading the table when the policy cannot be applied as written: it does not parse, names a column the table does not
  have, changes a column's type, or uses something from the list above;
- any write by a statement that reads a filtered or masked table: `INSERT`, `CREATE TABLE AS SELECT`, `MERGE`, a
  DataFrame write, a checkpoint. This is no copy protection: a reader can still keep the values they may see, for
  example in a session variable, and write those;
- a read of a `SQL SECURITY DEFINER` view when its definer, or the owner of a view or SQL function it uses, may read one
  of its tables only filtered or masked;
- the table's Delta change data feed (`table_changes`, or a read with `readChangeFeed` or `readChangeData`): its
  rows are past versions of rows, which the filter does not reach;
- a query in which the filter or a mask raises an error, such as a failed cast. The error can hold a value of a hidden
  row, so it goes to the audit log (`krishiv::audit`) only. An error of your own expression is shown as usual. Write
  policies with `try_cast` and `try_divide` so one bad row does not refuse every read.

Time travel (`VERSION AS OF`, `@v1`) and materialized views are not supported for any reader yet, so they give no way
around a filter. Counts, minimums and maximums of a filtered table are computed from the rows the filter admits, never
answered from the table's file statistics.

**What you see of such a query.** `EXPLAIN` prints `SecurityBarrier [<table>]` and nothing below it, and
`system.queries` and the query profile hold no operators or byte counts for it.

## Read-only sessions

A Spark Connect or Flight SQL client can ask for less than its role allows: send the gRPC header
`x-krishiv-read-only: true` on every request and the server gives that caller a session that only reads. Writes,
`CREATE`, `DROP`, setting a config key, temporary views, caching, client code such as Python UDFs and reads by path are
refused with `KRISHIV_MCP_STATEMENT_NOT_ALLOWED`. The one change the session may make is its own current catalog and
schema: `USE`, `spark.catalog.setCurrentCatalog` and `spark.catalog.setCurrentDatabase` (over Flight SQL, the session
options `catalog` and `schema`). A catalog or schema the caller may not see answers as a missing one. The value must be
exactly `true`; any other value, or the header twice, is refused, never read as writable. A read-only and a writable
session never share a session id.

Every response to such a request, a refusal included, carries the header `x-krishiv-read-only: applied`. A server that
does not support read-only sessions ignores the request header and runs the statement with the caller's full role, so a
client that needs read-only must check for `applied` on each response and discard the answer when it is missing.

Registering a function (`CREATE FUNCTION`, a Python UDF) is refused in a read-only session; built-in functions can
still be called. Flight SQL's `GetSqlInfo` reports `FLIGHT_SQL_SERVER_READ_ONLY = true` to such a caller, so a driver
can tell before it sends a write.

## A compute the platform runs

When the Krishiv platform runs this server as one of its computes, it sets `krishiv.platform.accessCheck.url` (with
`krishiv.platform.accessCheck.tokenFile`, the compute's member token, and `krishiv.compute.id`). The server then asks
the platform before it opens any new Spark Connect, Flight SQL or statement-API session, a `CloneSession` copy or a
console editor session, whatever credential the caller presented: the session opens only when the platform answers that the caller holds `RUN` on this compute.
Requests on a session that is already open are not asked again; the server asks about the session itself in the
background ([below](#while-a-session-is-open)).

| What the client sees | Why |
| --- | --- |
| `PERMISSION_DENIED`, `KRISHIV_COMPUTE_RUN_REQUIRED` (42501) | The platform refused: the caller has no `RUN` on the compute, or its token is no longer live. The reason is in the server's `krishiv::audit` log, not in the error. |
| `UNAVAILABLE`, `KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE` (08004) | The platform did not answer within 2 seconds, or answered something the server cannot read. Retry. |

The SQL statement API answers the first with HTTP `403` and the second with `503`, each with the same error class in
its body.

An allowed answer is kept for 30 seconds per caller, so a client that opens several sessions in a row, or a caller
whose allowed answer is still kept while the platform is briefly away, is not refused. For a new session, a refusal is
never kept. A server its owner registered with the platform, rather than one the platform runs, has no such setting
and asks nothing.

The admin listener asks the same question. A role that a platform token carries holds on every compute of the install, so
on its own it does not open this compute's console or show other people's queries:

- the console and every other route that needs `MONITOR`, `OPERATE` or `MANAGE` answer `403` to a caller without `RUN` on
  this compute, and `503` when the platform does not answer;
- `krishiv.admin.v1` treats an operator or administrator without `RUN` as a caller without a role: they see and cancel
  only their own sessions and queries. When the platform does not answer, their calls get `503` rather than a list that
  silently leaves out other people's work;
- `/metrics` needs the viewer role only: it holds totals, never query text or user names;
- a client certificate keeps the role this compute's configuration gives it, and is not asked about. Every other
  credential is, a static token's operator included.

An allowed answer is kept for 30 seconds here too, so the console can stay open that long after `RUN` is revoked, and an
event stream that is already open goes on until it ends. The admin listener keeps a refusal for 5 seconds, so a new
grant opens the console within that time; it never delays a new session.

The platform is told only the caller's name and tenant, not how this server proved them. On a compute the platform
runs, do not configure impersonation (`krishiv.auth.principals.<name>.privileges = impersonate`), local users or
`Basic` sign-in until a later release sends the sign-in method along: the platform would answer for an end user it
did not authenticate.

The platform renews the member token and the platform's CA file (`krishiv.platform.accessCheck.caFile`) in place: the
token file is read for every check, and the CA file is read again when it changes (a file that is missing or no longer
reads keeps the last good roots, with a warning in the log). A `401` or `403` from the platform is logged as this
compute's member token refused, apart from a platform that did not answer; clients see
`KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE` in both cases.

### While a session is open

With `krishiv.platform.accessCheck.grants` set to `true` (it is off by default; turn it on only when the platform
supports it) the server asks the platform for a grant with each session: a secret that proves for at most 15 minutes
that this person has this session open. Without the setting nothing in this section applies. The server renews it every 3 minutes and reports it closed when the session
ends, whichever way it ends. The grant stays in the server's memory: it is in no log, error, configuration or
query, and Python UDFs cannot reach it.

| What happens at the platform | What happens to the open session |
| --- | --- |
| The person may no longer run on the compute | It ends at the next renewal, within about 3 minutes. The next request gets `INVALID_HANDLE.SESSION_CLOSED`. |
| The platform does not answer | It goes on. What needs a live grant is refused until the platform is back. |
| The platform does not answer for 24 hours | A session opened with a program certificate ends. Any other goes on, and the platform is asked as for a new session once it is back. |
| The platform no longer knows the session | The server asks as for a new session, and ends the session when the platform still does not know it at the fourth answer. |

Every end is one `session_grant` event in the `krishiv::audit` log, with the reason and without the grant.

### Program certificates

A program of the platform connects with a certificate from `krishiv.auth.clientCa` that has exactly one URI name,
`spiffe://<install>/<program>/<role>`. Two startup lists of `<program>/<role>` say what each may do:

- `krishiv.auth.program.trustedRoles`: the program is an ordinary service principal, named by the full URI.
- `krishiv.auth.program.confirmedRoles`: the program has no rights of its own. The platform confirms the user it names.

A confirmed program sends three gRPC headers with every request: `x-krishiv-act-as-user` (the person),
`x-krishiv-act-as-actor` (the agent) and `x-krishiv-token-id` (the id of the person's token). It is refused if one is
missing, and it can only open sessions: the web console and the admin API refuse it.

The session has the role `viewer`. Under the `roles` provider a viewer sees metadata and reads no table, so such a
session reads data only where an `external` provider allows it. The policy service is sent the program as
`delegated_by`, and not the agent.

The platform is asked when a session opens, not on each request. A session therefore stays usable after the person's
token expires or is revoked, for as long as the program keeps sending the same token id.

Both lists are empty by default, and then certificates work as described above. Once either is set, a certificate whose
role is in neither list, or that has no such name or more than one, is refused.

## Services that act for users

A service principal, such as a gateway, can open sessions for its own users. The operator allows it by name:

| Setting (`krishiv.auth.principals.<name>.…`) | Meaning |
|---|---|
| `privileges` | `impersonate` lets the service act for others |
| `impersonates` | whom: names, `*` patterns, and `group:<group>` for the members of a group; empty is nobody |
| `impersonationRole` | the highest role of a session it opens for someone else: `viewer`, `operator` or `admin`, in lower case; not set, the service's own role |
| `impersonationDataOnly` | `true` (in any case) limits those sessions to data; default `false` |

The user's role comes from the groups the service names, through `krishiv.auth.impersonation.roles.<role>`, and is
never above `impersonationRole`. With an `impersonationRole` above the service's own role, only groups that
`impersonates` lists as `group:<group>` give the user a role; a user in none of them is a `viewer`. Without an
`impersonationRole` above its own role, every group the service names counts, also one that `impersonates` does not
list, and the role is never above the service's own. A service that is a `viewer` itself can open `operator` sessions
only with such an `impersonationRole`, and only for the groups you name:

```text
krishiv.auth.principals.portal.privileges = impersonate
krishiv.auth.principals.portal.impersonates = group:analysts
krishiv.auth.principals.portal.impersonationRole = operator
krishiv.auth.principals.portal.impersonationDataOnly = true
krishiv.auth.impersonation.roles.operator = analysts
```

A data-only session reads and writes what its role and grants allow. Whatever its role, it refuses client code (Python
UDFs, artifacts) and the privileges `MONITOR`, `OPERATE` and `MANAGE`, with `KRISHIV_IMPERSONATION_DATA_ONLY`.
`cache()`, `persist()` and `checkpoint()` need `OPERATE`, so they are refused too. A data-only session also changes no
grants or roles: `GRANT`, `REVOKE`, `CREATE ROLE` and `DROP ROLE` fail with the same error, even for an admin or an
owner. In a read-only or no-paths session, what that mode refuses as well keeps the mode's own error.

Neither setting changes what the service may do as itself. The server reads both at start, and does not start when one
has an unknown value or is set without `privileges = impersonate`.

## Platform tags

A service that acts for end users can say which of its spaces a query belongs to. It sends the header
`x-krishiv-platform-tag: space_id=<id>` beside `x-krishiv-act-as-user`, on Spark Connect and on Flight SQL. The id is
percent-encoded UTF-8 of at most 256 bytes. The query's row in `system.queries`, its events and its usage record then
hold it as `platform_tags`, so that usage can be added up per space.

A principal may do so only when its settings name the key, next to the right to act for others:

```properties
krishiv.auth.principals.portal.privileges = impersonate
krishiv.auth.principals.portal.impersonates = group:analysts
krishiv.auth.principals.portal.platformTags = space_id
```

`space_id` is the only key. The header is refused with `KRISHIV_AUTH_IMPERSONATION_DENIED` when the principal lacks the
setting, when no `x-krishiv-act-as-user` stands beside it, and when it is malformed, repeated or names another key. Each
refusal leaves an audit record with the key and without the value. The statement API refuses the header.

- The tag belongs to one request, not to the session: send it with each one.
- Statements that a query runs inside itself, such as those of `EXECUTE IMMEDIATE`, have the query's tag.
- A Flight SQL ticket keeps the tag of the `GetFlightInfo` that made it. A `DoGet` with another tag is refused; one
  without a tag is accepted.
- Reattaching to a Spark Connect operation keeps the operation's tag, and is refused with another one.
- An answer from the result cache is booked under the tag of the request that got it.
- `platform_tags` grants nothing: no access rule, resource group or cache key reads it. Clients cannot set tags whose
  names start with `krishiv.platform.` themselves.

## No-paths sessions

A caller that needs to write, but must not reach a file or run code, sends the gRPC header `x-krishiv-no-paths: true` on
every request. The server then gives it a session that runs `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`,
`CREATE TABLE`, `CREATE TABLE AS` and `DROP TABLE` under the caller's own grants, so nothing is widened, and that refuses:

- every read or write by path (`parquet.`/p``, a glob, `file:` paths, `LOCATION`, `INSERT OVERWRITE DIRECTORY`, DataFrame
  `load` and `save`, `ADD FILE`), also a path inside the directory of the table the statement writes;
- a write to an external table, whose files are at a path outside the warehouse (reading it follows the grants);
- client code (Python UDFs, artifacts);
- the privileges `MONITOR` and `OPERATE`, whatever the caller's role: `system.queries`, `system.sessions` and
  `system.operators` hold the caller's own rows only;
- every change of the session itself, such as `SET`, temporary views and variables, `CACHE TABLE`; the one exception is
  `USE`, which moves only the session's own current catalog and namespace.

A refusal is `KRISHIV_SESSION_MODE_NOT_ALLOWED` and names the mode: "This session runs in no-paths mode, which does not
allow a read or write by path". A statement the caller's grants refuse is still `KRISHIV_INSUFFICIENT_PERMISSIONS`. The value
must be exactly `true`, as for read-only. If a request sends both headers, the session is read-only. Every response to a
request whose header was applied carries `x-krishiv-no-paths: applied`; a server that does not support the header
ignores it, so a client must check for `applied` and discard the answer when it is missing.

## App sessions

An app on the platform signs in with its own client and acts for the person who uses it. Its token names the person as
the subject and the app in `azp`, as `app:<name>`. The session has the person's grants and row filters, and these limits
on top of them, whatever the person's role, an administrator's too. An app session can read, insert, and, in tables whose
format supports it, update, delete and merge rows. It cannot:

- create, change or drop a catalog object (`CREATE`, `ALTER`, `DROP`, `TRUNCATE TABLE`, `ANALYZE TABLE`, `saveAsTable` in
  every mode, a global temporary view, a stored Python function);
- grant or revoke;
- change a table's schema by writing to it (`mergeSchema`, `overwriteSchema`, `MERGE WITH SCHEMA EVOLUTION`,
  `spark.databricks.delta.schema.autoMerge.enabled`, which counts as off when it is a server default);
- write to files by path, also through a temporary view over files;
- use the administration API or the console's routes.

Settings, variables and temporary views of the session itself are allowed. A refusal is
`KRISHIV_SESSION_MODE_NOT_ALLOWED` and names the mode, `app`; the administration API and the console answer with
`KRISHIV_INSUFFICIENT_PERMISSIONS`. `system.queries`, `system.sessions` and the query events show the app in
`acting_app`, next to the person. An app cannot act for another user through the impersonation headers.

A token can name the surfaces it is for in its `scope` claim: `connect`, `flight_sql`, `endpoints` or `gateway`; a token
with none of these words is not restricted. `krishiv.auth.oidc.scopeCheck` says what happens when a token is used on
another surface: `off`, `log` (the default: the request runs and an audit record says that `enforce` would refuse it) or
`enforce` (the request is refused).

A client whose id starts with `app:` is always treated as an app.

## Query tags

A Flight SQL client can tag its statements with the `krishiv-operation-tags` call header, a
comma-separated list. A tag follows the Spark Connect operation-tag rules; an invalid one is refused
with `KRISHIV_INVALID_OPERATION_TAG`. Tags show in `system.queries`, resource-group selectors match
them, and cancel by tag stops the statements that carry one. A query takes its tags from its `DoGet`,
so send the header on every call of a statement. dbt-krishiv sets it for every statement it runs.

## Grants in a library session

A Rust program that embeds the `krishiv-session` crate can enforce grants itself. Give the session builder the same
`GrantsPolicy` as both `access_policy` and `grants`; a builder with grants but no access policy is refused. The
statements below need such a session. There is no Python or server setting for it.

### Grant and revoke

<!-- no-run: needs krishiv.access.provider configured -->
```sql
GRANT SELECT ON TABLE sales.orders TO user:ana;
GRANT MODIFY ON sales.orders TO user:bob;
GRANT CREATE ON SCHEMA sales TO user:ana;
GRANT SELECT ON FUNCTION sales.mask TO user:ana;
GRANT ALL PRIVILEGES ON PATH 's3://bucket/landing/' TO user:ana;
REVOKE SELECT ON TABLE sales.orders FROM user:ana;
```

A principal is `user:<name>`, `group:<name>` or `role:<name>`. Roles group privileges:

<!-- no-run: needs krishiv.access.provider configured -->
```sql
CREATE ROLE analysts;
GRANT SELECT ON TABLE sales.orders TO role:analysts;
GRANT ROLE analysts TO user:ana;
```

`WITH GRANT OPTION` lets the grantee pass a privilege on; `REVOKE GRANT OPTION FOR` takes that right away and keeps
the privilege. Revoking it on a table clears the flag on the table's columns too. The grant option alone does not let a principal
issue `GRANT`: the policy that decides the session's system objects must also allow the statement.

`SHOW GRANTS` (a Krishiv extension, 7 columns) lists grants; `SHOW GRANTS ON TABLE t` narrows it to one object. Without the `Monitor` privilege both return only the caller's own
effective grants, so an empty result is not an audit that nobody else has access. A listing of tables, views or functions shows only the ones the caller may see.

A `GRANT`, `REVOKE` or role statement that changes something writes one `krishiv::audit` log record: who ran it, the
object or role, the privileges, the grantees and the policy epoch after the change. A statement that changes nothing
writes none.

### Views and functions

A view runs with its **invoker's** rights by default. `SQL SECURITY DEFINER` makes it run with its definer's rights, so
a view can expose some columns or rows of a table its readers cannot read:

<!-- no-run: needs krishiv.access.provider configured -->
```sql
CREATE OR REPLACE VIEW sales.my_orders SQL SECURITY DEFINER AS
SELECT id, total FROM sales.orders WHERE owner = 'ana';
GRANT SELECT ON VIEW sales.my_orders TO user:ana;
```

The definer is whoever last created or altered the view: `ALTER VIEW ... AS` makes the alterer the definer, even when
another principal owns the view. Grant and revoke on that principal.

Dropping a view (`DROP VIEW`) needs the `DROP` privilege on it, as `DROP FUNCTION` does on a function.
