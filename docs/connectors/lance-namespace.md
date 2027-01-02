---
description: "The Lance Namespace catalog: declaring a server or a directory of Lance tables, what SQL can do with it, and what is refused."
---

# Lance Namespace

**Source: no. Sink: no.** A declared `lance` catalog lists the tables of a [Lance Namespace](https://lance.org/format/namespace/) and says where they
are. Reading through a Lance Namespace catalog is not supported yet, so a query on one of its tables is refused by name. Only a `krishiv server` built from source with the
`catalog-lance` feature serves the catalog; no release artifact enables it, and a server or session without it refuses to start naming the type.

`uri` decides which form it is. An `http://` or `https://` address is a server that speaks the Lance REST Namespace protocol:

```text
krishiv.catalog.lake.type           = lance
krishiv.catalog.lake.uri            = https://lance.example.com
krishiv.catalog.lake.auth           = token
krishiv.catalog.lake.token          = env:LANCE_TOKEN
krishiv.catalog.lake.option.apiKey  = true       (send the token as `x-api-key`; default false: `Authorization: Bearer`)
krishiv.catalog.lake.option.write   = true       (default false: read-only)
```

Any other `uri` is a directory with one `<table>.lance` folder per table: a local path, `file:`, or an object store address such as `s3://bucket/lake`:

```text
krishiv.catalog.lake.type           = lance
krishiv.catalog.lake.uri            = s3://bucket/lake
```

A directory has no namespaces, so its tables are in one fixed namespace, `default`: `SHOW TABLES IN lake.default`. A server opens a directory only
below `krishiv.io.local.allowedRoots` or `krishiv.io.objectStore.allowedPrefixes`, and refuses to start on any other. Table names are case sensitive in both forms.

`warehouse` and `storage = vended` are refused, a directory takes no `auth`, and `option.apiKey` needs `auth = token`. The other common keys are in
[Iceberg REST catalog](iceberg-rest-catalog.md#iceberg-rest-catalog).

## Statements

| Statement | Server | Directory |
|---|---|---|
| `SHOW SCHEMAS`, `SHOW TABLES` | yes | yes (`default` only) |
| `SELECT` | refused: not read through this catalog yet | refused: not read through this catalog yet |
| `CREATE SCHEMA`, `DROP SCHEMA` | with `option.write`; `LOCATION` is refused | refused |
| `CREATE TABLE … USING lance LOCATION '…'` without columns | with `option.write`: registers the existing table | refused |
| `CREATE TABLE` with columns or without a location | refused | refused |
| `DROP TABLE` | with `option.write`: takes the table out of the catalog, **keeps its files** | the same |
| `DROP TABLE … PURGE` | with `option.write`: **deletes the table's data** | the same |

`USING lance` is required to register a table: the catalog holds Lance tables only.

A table taken out of a directory keeps its folder with a marker file in it, so its name cannot be used again until the folder is deleted. A directory
that holds a `__manifest` table (a newer directory layout, with namespaces) is refused, because reading it as plain folders could show the wrong tables.
