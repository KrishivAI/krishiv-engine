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
| Parquet (Spark `parquet`, or the Hive Parquet input format) | unpartitioned only |
| CSV, partitioned Parquet, ORC, views, anything else | refused, naming the table |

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
