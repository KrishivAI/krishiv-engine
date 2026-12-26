---
description: "The Hive metastore catalog: what it reads, how to declare it, and which builds have it."
---

# Hive metastore

**Source: yes, in a declared catalog. Sink: Iceberg tables only, with `option.write = true`.** Iceberg, Delta and unpartitioned Parquet tables are read; Delta and
Parquet tables are read-only, and `CREATE`, `ALTER` and `DROP` are refused. The metastore client is a Thrift
binary client with a deadline and byte budget per call and no framed transport; [Kerberos](#kerberos) needs a build of your own; a table Spark wrote takes its schema from
`spark.sql.sources.schema`, any other from the metastore's columns.

**Where it is built.** The Python wheels, the CLI release binaries and the container image enable `catalog-hive` (the `hive` feature of the `krishiv` facade, part
of `full`). `cargo install krishiv-cli` and the npm addon do not; see [Packaging](../reference/packaging.md). A build without it refuses to start on
a declaration of this type and names the type.

```text
krishiv.catalog.hms.type                = hive
krishiv.catalog.hms.uri                 = thrift://metastore.example.com:9083   (the port is required)
krishiv.catalog.hms.option.requestTimeout = 30s                                 (default: krishiv.catalog.requestTimeout)
```

`uri` takes several metastores over one database as Spark's `hive.metastore.uris` does: `thrift://a:9083,thrift://b:9083`, with no spaces. Each new
connection tries them in a random order, as Spark's Hive client does, and passes over one that does not answer; each gets an equal share of the time
left of `requestTimeout`. Every entry must be `thrift://host:port`, or startup fails. `auth` must be `none`; a Kerberos login has [its own options](#kerberos). `option.write = true` makes Iceberg tables writable: an append, an overwrite or a delete commits by moving the table's `metadata_location` in the metastore (a conditional update, so a concurrent commit is a conflict, never overwritten). It also allows the statements under [Schemas and tables](#schemas-and-tables). Delta and Parquet tables stay read-only. The other common keys are
in [Iceberg REST catalog](iceberg-rest-catalog.md#iceberg-rest-catalog).

What a query reads, by what the metastore says of the table:

| Table | Read |
|---|---|
| `table_type=ICEBERG` | through the Iceberg connector from its `metadata_location`, at the current snapshot; the columns are the metadata file's current schema (names as written, Iceberg types), as Spark reads them, not the metastore's lower-cased copy |
| Spark `delta` table | through the Delta connector at the table's `path`; the columns come from the transaction log (Spark registers a Delta table without them) |
| Parquet (Spark `parquet`, or the Hive Parquet input format) and ORC (Spark `orc`, or the Hive ORC input format), partitioned or not | through the file scan, columns matched by name ignoring case; an ORC file whose columns are all named `_col0`, `_col1`, ... is matched by position, as Spark does |
| Hive text tables: `STORED AS TEXTFILE` (`LazySimpleSerDe`) and `OpenCSVSerde`, partitioned or not | as Spark reads them through Hive: columns by position, a value that does not parse is NULL, every `OpenCSVSerde` column is a string. `skip.header.line.count` is ignored, as in Spark: a header line is a row |
| Spark `csv` tables, other text serdes, a text table with a `CHAR` or `VARCHAR` inside an array, map or struct, a partition in another format than its table, ACID tables (`transactional=true`), materialized views, anything else | refused, naming the table |

## Views

A view of the metastore, made by Spark or by Hive, is read by running its stored text (the expanded one) with the reader's rights: the reader needs
access to the view and to the tables under it. A name without a database is looked up in the database the view was made in, or, for a view that stores
none, where the reader is; `db.t` is always a table of the same metastore. Columns are found by name, and follow the view's own schema mode
(`BINDING`, `COMPENSATION`, `TYPE EVOLUTION`, `EVOLUTION`).

Spark stores with a view the settings it was made under and applies them to the view's text. Krishiv applies those that say how the text is parsed:
`spark.sql.timestampType`, `spark.sql.legacy.ctePrecedencePolicy`, `spark.sql.ansi.doubleQuotedIdentifiers` and
`spark.sql.ansi.enforceReservedKeywords`; one the view does not store has Spark's default, whatever the session's is. The text also runs in the view's
ANSI mode, whatever the session's is. For a view that stores none, as those of Spark 3 made with the default, ANSI mode is off, unless Spark 4 made the
view and the session's Spark version is 4.0 or later. A view of another mode than the session's is refused when its text holds `sum`, `avg` or another
aggregate whose result depends on the mode, a `RANGE` window frame with a value, or an `AS OF` join: set `spark.sql.ansi.enabled` to the view's mode to read it.

The time zone, `spark.sql.mapKeyDedupPolicy` and `spark.sql.legacy.timeParserPolicy` are the session's, so a view made under another value of
`spark.sql.session.timeZone` or of these two is refused, naming the setting: set it to the view's value to read the view. Other stored settings are ignored.

Views are read only: creating, changing and dropping one is refused, and so is `SHOW VIEWS`. An evolved schema is not written back to the
metastore. Views made by Presto, Trino or Athena are refused, naming the view.

## Partitions and text tables

The partitions of a table and their values come from the metastore only: a directory that is not registered as a partition is not read, and
subdirectories and files whose names start with `_` or `.` are left out. A partition may lie outside the table's directory; the catalog's location rules
apply to each one. A read lists every partition of the table, then skips those the filter drops. A table with more than
`krishiv.catalog.maxPartitions` partitions (100,000 by default) is refused, naming the table and the setting; it is never read in part.

The delimiters, NULL text and other serde properties of a text table can be set in four places. As in Spark, the partition's own parameters win over
its serde's properties, those over the table's `TBLPROPERTIES`, and those over the properties of the table's serde. The columns are always the
table's, whatever a partition records.

An Iceberg table's metadata file and a Delta table's log are read when a query loads the table; a catalog lookup outside a query shows the
metastore's columns. One metastore answer per table is kept for 30 seconds; `REFRESH TABLE` drops it. Time travel is refused. Without `option.write = true` every write and DDL statement is refused with
`UNSUPPORTED_FEATURE.CATALOG_OPERATION`.

## Kerberos

For a metastore with `hive.metastore.sasl.enabled = true`. **No released build has it:** build with the feature `hive-kerberos` of the `krishiv` crate, or
`catalog-hive-kerberos` of `krishiv-cli`. Any other build refuses a declaration with these options. It needs no Kerberos library and does not read `krb5.conf`.

```text
krishiv.catalog.hms.option.kerberos.principal        = krishiv@EXAMPLE.COM
krishiv.catalog.hms.option.kerberos.keytab           = /etc/krishiv/krishiv.keytab
krishiv.catalog.hms.option.kerberos.servicePrincipal = hive/_HOST@EXAMPLE.COM         (hive.metastore.kerberos.principal)
krishiv.catalog.hms.option.kerberos.kdc              = kdc1.example.com,kdc2.example.com:88   (port 88 by default)
krishiv.catalog.hms.option.kerberos.protection       = privacy                        (default authentication)
```

- `_HOST` is the host of the metastore's `uri`, in lower case and as you declared it. It is not looked up in DNS.
- `protection` is the least you accept, as Hive's `hadoop.rpc.protection`: `authentication` protects the login only, `integrity` also signs every
  message, `privacy` also encrypts it. A metastore that offers less is refused. With `authentication`, anyone on the network can read and change the calls.
- Only AES keys with SHA-1 (`aes256-cts-hmac-sha1-96`, `aes128-cts-hmac-sha1-96`) are used. The client and the metastore must be in one realm. KDCs are
  reached over TCP only.
- The keytab is read at each login, so replacing the file is enough. Every query uses this one principal; the session's user is not passed on.

## Schemas and tables

With `option.write = true`:

| Statement | What it does |
|---|---|
| `CREATE SCHEMA`, `DROP SCHEMA` | A schema that still has tables is never dropped, with or without `CASCADE` (as Iceberg's Spark catalog) |
| `CREATE TABLE ... USING iceberg` | Makes an empty Iceberg table, with `PARTITIONED BY`, `TBLPROPERTIES`, `COMMENT` and `LOCATION`. Without `LOCATION` it goes in the schema's location, or under `warehouse` when the schema has none. `USING parquet`, `orc` or `avro` also makes an Iceberg table and sets its `write.format.default`; any other format is refused |
| `ALTER TABLE ... RENAME TO schema.table` | Renames an Iceberg table, also into another schema of the catalog. The files stay where they are |
| `DROP TABLE` | Removes an Iceberg table from the catalog. The files are kept; `PURGE` is refused |

When two writers create the same table at once, one succeeds and the other gets `TABLE_OR_VIEW_ALREADY_EXISTS`. Other `ALTER TABLE` changes and
`CREATE TABLE AS SELECT` are refused, and so is creating, renaming or dropping a table that is not an Iceberg table.

**What to do instead** where a table is refused: for an ordinary Parquet table, read its files directly (`spark.read.parquet("s3://warehouse/db/table/")`,
see [Reading and writing files](../io/index.md)); read a Delta table with `spark.read.format("delta")`, because a plain Parquet read ignores the
transaction log and can return obsolete rows, or serve the tables through an [Iceberg REST catalog](iceberg-rest-catalog.md).
