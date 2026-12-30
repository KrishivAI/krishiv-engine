---
description: "Change data capture from PostgreSQL, MySQL and SQL Server: what the connectors do, what they need from the server, and their limits."
---

# Change data capture

**Source: PostgreSQL, not reachable yet. Sink: no.** The `krishiv-connectors-cdc` crate holds a native PostgreSQL source (cargo feature
`postgres-cdc`), but `readStream` does not know it and no artifact links it. This page says how the source behaves, for those who review it or
build on the crate. Delta's change data feed is a different thing: Krishiv reads it from a Delta table (see [Delta](delta.md)).

**What to do until then.** Land the changes as files and read them in batch, or apply them with `MERGE INTO` on a [Delta table](delta.md).

## What it reads

The source reads PostgreSQL's logical replication stream (`pgoutput`). It first copies a table from a snapshot, then goes on with the changes from
exactly that position. One pipeline has one replication slot, and all its tables share it.

Each row has the table's columns and three more:

| Column | Type | Holds |
|---|---|---|
| `_change_type` | string | `insert`, `delete`, `update_preimage` or `update_postimage` |
| `_sequence` | struct of `commit_lsn` bigint, `change_lsn` bigint, `commit_ts` timestamp | the order of the changes; compare the fields in this order |
| `_unchanged` | array of string | the columns whose value the server did not send |

**A column named in `_unchanged` reads NULL, but its value is not NULL.** PostgreSQL leaves out a large (TOASTed) value that an update did not
touch, and the non-key columns of an old row when only the key is logged. Keep the value you have for such a column.

An update has an `update_preimage` row only with `REPLICA IDENTITY FULL`, or when the key changed.

The supported column types are `boolean`, `smallint`, `integer`, `bigint`, `real`, `double precision`, `text`, `varchar` and `char`. A table with
a column of another type is refused, with the name of the column.

## What the server needs

- `wal_level = logical`, and a free replication slot. The first copy of a table needs one more, temporary slot while it runs.
- A role with the `REPLICATION` attribute that may read the tables. It signs in with SCRAM-SHA-256; other methods are refused.
- A primary key or a `REPLICA IDENTITY` on every table. Without one the server refuses updates and deletes of a published table.

## The slot and the publication

A slot makes the server keep its log until somebody reads it, so the source creates one only when the start of the pipeline permits it:

| Permission | What may be created |
|---|---|
| existing only | Nothing. A missing slot or publication is an error. |
| create, confirmed | Both, for the first time. If one exists already, the start fails and leaves nothing behind. |
| resume creation | What an earlier start did not finish. What exists is checked, then used. |

The slot is named `krishiv_<pipeline id>`. Creating it waits until every transaction that is writing at that moment has ended, so one long
transaction holds up the start.

There are two kinds of publication:

- **Managed** (no `publication` option). It has the name of the slot, the pipeline's role owns it, and the source adds and drops its tables. The
  role must own those tables too, because PostgreSQL asks that of whoever adds a table to a publication.
- **Provided** (`publication` names it). The source never changes it. If a table is missing, the error has the `ALTER PUBLICATION` statement to run.

When a table leaves the pipeline, the source first records that the slot does not wait for it any more, and then takes it out of a managed
publication. A provided publication keeps the table, and the source reports that; remove it there with
`ALTER PUBLICATION <name> DROP TABLE ONLY <table>`, or the server goes on sending its changes. A table that comes back later is copied again.
The target table and its rows stay as they are.

## The log on the server's disk

While a pipeline is stopped or slow, its slot keeps the server's log, and the disk can fill. The source warns when:

- the slot keeps more than `slotLogWarningBytes`;
- more than half of the server's own limit, `max_slot_wal_keep_size`, is used;
- the server no longer guarantees the log of the slot.

**The source never drops a slot to free disk space,** because that loses the changes in it. Set `max_slot_wal_keep_size` on the server to protect its
disk: past that limit the server gives up the slot, and the tables need a new copy. To remove the slot of a pipeline that will not run again, stop
the pipeline and run `SELECT pg_drop_replication_slot('krishiv_<pipeline id>')`.

## Limits

- **Truncate.** A `TRUNCATE` stops the table; it needs a new copy. A truncate of a single partition is **not seen**: a managed publication
  publishes partitions as their parent table (`publish_via_partition_root`), and the server sends nothing for it.
- **Partitions.** `ATTACH`, `DETACH` and `DROP` of a partition bring or remove rows without any change in the stream. The target keeps the old
  rows, or misses the new ones, until the table is copied again. The source can compare the table's partitions with those it copied, and names each
  one that is gone or was attached with rows. A partition made with `CREATE TABLE ... PARTITION OF`, or attached while empty, needs nothing. If
  the user of the connection may not read an attached partition itself, or it is large, it counts as attached with rows. Rows loaded in a
  savepoint of the transaction that attaches the partition are not noticed.
- **Changed columns.** An added column ends the query; the next start reads it, as a nullable column. A column that is dropped or renamed stops
  its table with an error that names it, because the stream does not tell a rename from a dropped and an added column. Say which it was in
  `columnMapping`: `{"old_name": "new_name"}` for a rename, `{"old_name": null}` to go on with NULL. A column with another type stops its table
  until it is copied again. The other tables go on. A column dropped and added again with the same name and type goes unseen.
- **Large transactions.** One transaction has to fit in `spoolBytes` on local disk; the error names the option.

## Options

Names are case-insensitive. Sizes are whole numbers of bytes, without a unit. All tables of a pipeline give the same values, except `table`,
`tableSchema` and `columnMapping`.

| Option | Default | Meaning |
|---|---|---|
| `host` | required | The server's host name or address |
| `port` | `5432` | The server's port |
| `user` | required | The role to sign in with |
| `password` | required | Its password; never shown in errors |
| `database` | required | The database with the tables |
| `pipelineId` | required | 26 lower-case letters and digits; the slot is named after it |
| `publication` | managed | A publication that you manage yourself |
| `table` | required | The table's name, without quotes and in its exact case |
| `tableSchema` | `public` | The table's schema |
| `columnMapping` | none | JSON object: for a column that is gone, its new name, or `null` to fill it with NULL |
| `slotLogWarningBytes` | no warning | Warn when the slot keeps more log than this |
| `spoolBytes` | `8589934592` (8 GiB) | Stop reading while the files that tables still need have this size |
| `segmentLogBytes` | `67108864` (64 MiB) | The most log read into one segment, unless one transaction is larger |
| `batchBytes` | `16777216` (16 MiB) | Write rows to a file when those in memory have this size |
| `segmentLingerMs` | `1000` | The longest wait for a segment to fill, in milliseconds |

## MySQL

**Source: MySQL 8.0 and later, not reachable yet, and without a first copy.** The crate's cargo feature `mysql-cdc` reads the binary log. It has
been tested against a simulated server only, not yet against a real one. MariaDB is refused.

One reader follows the log for all watched tables of a server. Rows have the same three added columns as PostgreSQL's; `_unchanged` is always
empty, because the log must hold full rows. An update that changes the key, and every update of a table without a key, arrives as a `delete` and
an `insert`. `commit_ts` is the time of the event; never order by it.

### What the MySQL server needs

- `log_bin` on, `binlog_format = ROW`, `binlog_row_image = FULL`, `binlog_row_metadata = FULL`, and no `PARTIAL_JSON` in
  `binlog_row_value_options`. A start with another value fails, with the statement to run. Krishiv never changes a setting.
- A user with `REPLICATION SLAVE` and `REPLICATION CLIENT`, and `SELECT` on the tables. It signs in with `caching_sha2_password` or
  `mysql_native_password`. The first needs TLS unless the server has the password in its cache.
- InnoDB tables.
- A log kept long enough. MySQL deletes old files by `binlog_expire_logs_seconds`, whether or not Krishiv has read them. On Amazon RDS, set
  `binlog retention hours`; without it the files go at once.

### What stops a MySQL table

A stop is an error that names the table and the position. The other tables go on, unless the list says otherwise.

| Event | Stops |
|---|---|
| `TRUNCATE`, `DROP`, `RENAME`, or dropping, truncating or exchanging a partition | the table |
| A column dropped or renamed, unless `columnMapping` says where its values are; a changed type | the table |
| `DROP DATABASE` | the watched tables in it |
| A statement in the log that Krishiv does not know, or `LOAD DATA` logged as a statement | every watched table |
| A prepared XA transaction, a partial JSON update, or a rollback after logged rows | the tables it touches |
| A log file deleted before it was read | the tables that still need it |
| Another server, missing GTID sets, a wrong checksum or an unreadable event | the reader, so every table |

Changes made with `sql_log_bin = 0` are not in the log and cannot be seen. Rows that a foreign key's `CASCADE` or `SET NULL` changes are not in
the log on every version; such a child table is refused unless you accept that.

### MySQL types

`TIME`, `GEOMETRY` and `VECTOR` columns, and date and time columns in the format from before MySQL 5.6.4, are refused with the name of the column.
So are text columns in a character set other than `utf8mb4`, `utf8mb3`, `ascii`, `latin1` and `binary`. `BIGINT UNSIGNED` is `decimal(20,0)`.
`TINYINT(1)` is a `tinyint`: the log does not tell it from other `TINYINT` columns. A zero date (`0000-00-00`) is an error.

## SQL Server

**Source: SQL Server's change data capture, not reachable yet.** The crate's cargo feature `sqlserver-cdc` reads the change tables that the
server's own capture job fills. It has been tested with scripted answers only, not yet against a real server.

Each table is read on its own, with queries. Nothing is kept on local disk: after a failure the same changes are read from the server again,
for as long as the server keeps them. Krishiv changes nothing on the server.

Rows have three added columns, as with PostgreSQL, but the order has other types:

| Column | Type | Holds |
|---|---|---|
| `_change_type` | string | `insert`, `delete` or `update_postimage` |
| `_sequence` | struct of `commit_lsn` binary, `change_lsn` binary, `commit_ts` timestamp | the order of the changes; compare the first two fields |
| `_unchanged` | array of string | in a `delete`, the large columns whose value the server did not send |

`change_lsn` is empty for the rows of the first copy. `commit_ts` comes from the server's local time and can be an hour off when the clocks
change; never order by it.

An update that changes the key, and every update of a table without a key, arrives as a `delete` and an `insert`. In a `delete`, a large column
without a value is always named in `_unchanged`: the server does not say whether the value was NULL. The row after an update has every captured
column, so a NULL there is the value.

A column of the table may not be called `_change_type`, `_sequence`, `_change_lsn`, `_commit_ts` or `_unchanged`, in any case.

### What SQL Server needs

- Change data capture on the database (`sys.sp_cdc_enable_db`) and on each table (`sys.sp_cdc_enable_table`). If one is missing, the error has
  the statement to run.
- A change table with the column `__$command_id`. If it is missing, install the server's last cumulative update.
- A running capture job, so SQL Server Agent must run. Without it no changes arrive.
- A SQL login that may `SELECT` from the table and is in the role of the capture instance, if it has one. The connection always uses TLS and
  checks the certificate. With `VIEW SERVER STATE`, a restored database is recognised; without it there is a warning.
- Changes kept long enough. The server deletes them after 3 days by default, whether or not Krishiv has read them. Keep them for 7 days or more.
- For the first copy: `ALLOW_SNAPSHOT_ISOLATION ON` for the database, and a primary key or unique index in the capture instance. A table without
  one can only be read from now on.

The first copy takes no locks. A change made just as it starts can be in the copy and in the stream after it, so apply the rows by key.

### What stops a SQL Server table

| Event | What happens |
|---|---|
| Changes deleted before they were read | The table stops; it needs a new copy |
| The database was restored, or is another one | The table stops |
| A column dropped or renamed, unless `columnMapping` says where its values are; a changed type | The table stops |
| A second capture instance with new columns | The query ends; the next start reads them |

A column added to the table is not in its capture instance, so it is not read. Krishiv warns, with the statement that makes a second capture
instance, and moves to that instance by itself.

There are also warnings when a read is more than half of the retention behind, when the last captured commit is older than 15 minutes, and when
partitions can be switched: rows moved by `SWITCH PARTITION` are not in the change table and cannot be seen.

### SQL Server types

| SQL Server | Krishiv |
|---|---|
| `bit` | `boolean` |
| `tinyint`, `smallint` | `smallint` |
| `int`, `bigint` | `int`, `bigint` |
| `real`, `float` | `float`, `double` |
| `decimal`, `numeric` | `decimal` with the same precision and scale |
| `money`, `smallmoney` | `decimal(19,4)`, `decimal(10,4)` |
| `date` | `date` |
| `datetime`, `smalldatetime`, `datetime2` | `timestamp_ntz` |
| `datetimeoffset` | `timestamp`; the offset itself is not kept |
| `char`, `varchar`, `nchar`, `nvarchar`, `text`, `ntext`, `xml` | `string` |
| `uniqueidentifier` | `string`, in capitals |
| `binary`, `varbinary`, `image`, `rowversion` | `binary` |

A captured column of another type, such as `time`, `sql_variant`, `geometry` or `hierarchyid`, is refused with its name. Computed columns are
left out.
