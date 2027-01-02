---
description: "PostgreSQL catalog: query the tables of a PostgreSQL database in place under catalog.schema.table, with a password that a credential service grants for each database session."
---

# PostgreSQL catalog

**Source: yes, from 0.4, in the release binaries and the image. Sink: no.** `krishiv.catalog.<name>.type = postgres` makes the tables and views
of a PostgreSQL database readable under `catalog.schema.table`. It is made for a service that keeps the database's address and password, such as
the Krishiv platform: the declaration names that service, never the database. To read a database whose address and password you have yourself, use
[`format("jdbc")`](jdbc.md).

```text
krishiv.catalog.shop.type      = postgres
krishiv.catalog.shop.uri       = https://platform.example.com/internal/compute/v1/foreign/
krishiv.catalog.shop.warehouse = main/shop
krishiv.catalog.shop.auth      = token
krishiv.catalog.shop.token     = env:SHOP_TOKEN
krishiv.catalog.shop.option.actAsUser = true
```

```sql
SELECT o.id, c.name FROM shop.public.orders o JOIN shop.public.customers c ON o.customer = c.id;
SHOW TABLES IN shop.public;
```

The keys are those of an [Iceberg REST catalog](iceberg-rest-catalog.md): `uri` and `warehouse` make the address the engine asks, and `auth`,
`token` and `option.actAsUser` say who asks. A server without authentication (`krishiv.auth.*`) does not start with `option.actAsUser = true` on a
catalog of this type, because nobody has checked the name it would send.

**Where it is built.** The CLI release binaries and the container image enable `catalog-postgres`. The Python wheels, `cargo install krishiv-cli` and
the npm addon do not. A build without it refuses to start on a declaration of this type and names the type.

## How a statement reads

1. The engine asks the service for the table, as the person who runs the statement. The service answers with the address, a user, a password and the
   limits, or that the person may not read the table.
2. The engine connects, asks for the columns, and closes the session.
3. Each scan asks again and opens its own session, so a `SELECT` from one table makes two sessions, one after the other.
   When a column's type changed between the two, the statement fails and says so; run it again.

A plan holds the table's name and no password. A kept plan asks again when it runs. The end of each session is told to the service.

`SHOW SCHEMAS` and `SHOW TABLES` ask the service only; `DESCRIBE` opens a session. Lists hold what the person may see. A table that does not exist
and one the person may not see give the same error, `TABLE_OR_VIEW_NOT_FOUND`.

Names are taken as written first, then without regard to case when only one name fits.

## Safety

- **Sign-in** is SCRAM-SHA-256 over TLS, and the server's certificate is checked against the roots the machine trusts. A server without TLS, or one
  that asks for another sign-in, gets no password. A certificate of a private authority must be in the machine's roots (or `SSL_CERT_FILE`).
- **The password** is in no plan, `EXPLAIN`, log, error, event or query history.
- **Every read** runs in a read-only transaction, with the service's time limit and its limit on the rows PostgreSQL expects.
- **Errors** give a fixed sentence and the SQLSTATE, never the server's text, address or role.
- **Addresses.** The database's address must pass the engine's egress rule. A server refuses private addresses by default; list the database's network in
  `krishiv.io.egress.allowedCidrs`.

## Limits

- Read only: `INSERT`, DDL and time travel are refused.
- No filter is sent to PostgreSQL yet, and a table is read through one session. The limit on rows is therefore about the whole table, not the rows a `WHERE` keeps.
- When all sessions the service allows are in use, a statement waits up to 30 seconds and then fails. A statement that needs more sessions at once than
  the service allows, such as some joins, fails the same way.
- Distributed plans do not read these tables.
- Types and values are those of [`format("jdbc")`](jdbc.md).
