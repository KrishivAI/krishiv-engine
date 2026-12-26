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

`external` and `roles+external` need authentication. The policy service can only allow or deny.

**While the policy service does not answer, everything it decides is denied**, and a client gets the same
`KRISHIV_INSUFFICIENT_PERMISSIONS` as for a missing privilege. `krishiv server` tells the two apart on standard error:
`krishiv server: a call to the access policy service failed (...)` when a call fails (at most once in 10 seconds), and
`krishiv server: the access policy service answers again` after it. With `KRISHIV_LOG=json`, each failed check is also
a `krishiv::access` log record.

**`krishiv server` does not apply object grants.** A provider list that names `grants` is refused at startup, and
`GRANT`, `REVOKE`, `SHOW GRANTS` and role statements are refused. `GRANT` works only in a
[library session](#grants-in-a-library-session).

**Row filters and column masks are planned and cannot be used yet.** No SQL statement or policy-service field declares
one, and a provider decision that carries one is refused with `KRISHIV_UNSUPPORTED_FEATURE`.

Without authentication a session has no access policy at all: it allows everything. Configure authentication before you
rely on any provider.

On a server with authentication, path confinement (`krishiv.io.local.allowedRoots`,
`krishiv.io.objectStore.allowedPrefixes`) applies first under every provider; a server without authentication does not
confine paths. `catalog` is refused for now.

## The role matrix

| A caller with the role | May |
|---|---|
| `viewer` | see metadata; read `system.queries`, `system.sessions` and `system.streams` (own rows), `system.capabilities` and `system.metrics`. It cannot read your tables. |
| `operator` | also read every table, view, function and path, use secrets and connections, see others' queries and stop them |
| `admin` | also write, create and drop, change cluster-wide settings, and run client code such as Python UDFs |

A principal with no role is denied everything. The matrix has no per-table rules: for allow or deny per object on a
server, use the `external` provider. For authentication and token roles see
[Securing a single-node server](single-node-server-security.md).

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
Requests on a session that is already open are not asked again.

| What the client sees | Why |
| --- | --- |
| `PERMISSION_DENIED`, `KRISHIV_COMPUTE_RUN_REQUIRED` (42501) | The platform refused: the caller has no `RUN` on the compute, or its token is no longer live. The reason is in the server's `krishiv::audit` log, not in the error. |
| `UNAVAILABLE`, `KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE` (08004) | The platform did not answer within 2 seconds, or answered something the server cannot read. Retry. |

The SQL statement API answers the first with HTTP `403` and the second with `503`, each with the same error class in
its body.

An allowed answer is kept for 30 seconds per caller, so a client that opens several sessions in a row, or a caller
whose allowed answer is still kept while the platform is briefly away, is not refused. A refusal is never kept. A
server its owner registered with the platform, rather than one the platform runs, has no such setting and asks nothing.

The platform is told only the caller's name and tenant, not how this server proved them. On a compute the platform
runs, do not configure impersonation (`krishiv.auth.principals.<name>.privileges = impersonate`), local users or
`Basic` sign-in until a later release sends the sign-in method along: the platform would answer for an end user it
did not authenticate.

The platform renews the member token and the platform's CA file (`krishiv.platform.accessCheck.caFile`) in place: the
token file is read for every check, and the CA file is read again when it changes (a file that is missing or no longer
reads keeps the last good roots, with a warning in the log). A `401` or `403` from the platform is logged as this
compute's member token refused, apart from a platform that did not answer; clients see
`KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE` in both cases.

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
`impersonates` lists as `group:<group>` give the user a role; a user in none of them is a `viewer`. A service can
therefore be a `viewer` itself and still open `operator` sessions for the groups you name:

```text
krishiv.auth.principals.portal.privileges = impersonate
krishiv.auth.principals.portal.impersonates = group:analysts
krishiv.auth.principals.portal.impersonationRole = operator
krishiv.auth.principals.portal.impersonationDataOnly = true
krishiv.auth.impersonation.roles.operator = analysts
```

A data-only session reads and writes what its role and grants allow. Whatever its role, it refuses client code (Python
UDFs, artifacts) and the privileges `MONITOR`, `OPERATE` and `MANAGE`, with `KRISHIV_IMPERSONATION_DATA_ONLY`.
`cache()`, `persist()` and `checkpoint()` need `OPERATE`, so they are refused too. In a read-only or no-paths session,
what that mode refuses as well keeps the mode's own error.

Neither setting changes what the service may do as itself. The server reads both at start, and does not start when one
has an unknown value or is set without `privileges = impersonate`.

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
