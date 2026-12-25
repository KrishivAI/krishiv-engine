---
description: "The AWS Glue Data Catalog: what it reads, how to declare it, and which builds have it."
---

# AWS Glue

**Source: yes, in a declared catalog. Sink: Iceberg tables only, with `option.write = true`.** Iceberg, Delta and unpartitioned Parquet tables are read; Delta and
Parquet tables are read-only, and `CREATE`, `ALTER` and `DROP` are refused. The client speaks
the Glue JSON API signed with Signature Version 4, with no AWS SDK.

**Where it is built.** The Python wheels, the CLI release binaries and the container image enable `catalog-glue` (the `glue` feature of the `krishiv` facade, part
of `full`). `cargo install krishiv-cli` and the npm addon do not; see [Packaging](../reference/packaging.md). A build without it refuses to start on
a declaration of this type and names the type.

```text
krishiv.catalog.lake.type                    = glue
krishiv.catalog.lake.option.region           = eu-west-1                 (required)
krishiv.catalog.lake.option.accessKeyId      = AKIA...                   (optional; or env:NAME | file:/path)
krishiv.catalog.lake.option.secretAccessKey  = env:GLUE_SECRET           (with accessKeyId; env:NAME | file:/path)
krishiv.catalog.lake.option.sessionToken     = file:/run/glue-token      (temporary credentials)
krishiv.catalog.lake.option.catalogId        = 123456789012              (default: the keys' account)
krishiv.catalog.lake.option.endpoint         = https://vpce-....glue.eu-west-1.vpce.amazonaws.com
```

Without `accessKeyId`, `secretAccessKey` and `sessionToken`, requests are signed with the AWS credentials of the process, the first of these that is
configured, renewed before they expire:

1. the environment variables `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (and `AWS_SESSION_TOKEN`);
2. a web identity token (`AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`, as IAM roles for service accounts on EKS set them);
3. a container role (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` on ECS, `AWS_CONTAINER_CREDENTIALS_FULL_URI` with
   `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` for EKS Pod Identity);
4. the EC2 instance role.

Profiles (`AWS_PROFILE`, `~/.aws`) and SSO are not read. Only some of the three options, or only half of a pair of environment variables, refuses
startup. A process with no credentials at all starts, and its first query of the catalog fails with an error that says what to set. A server's process credentials sign for every user of the catalog, so give them only what those users may see.

`auth` must be `none`. `option.write = true` makes Iceberg tables writable: an append, an overwrite or a delete commits by moving the table's `metadata_location` in the Glue table (a conditional update, so a concurrent commit is a conflict, never overwritten). It also allows the schema and table statements described for the [Hive metastore](hive-metastore.md#schemas-and-tables). Glue has no rename call, so a rename writes the entry under the new name and then deletes the old one: both names exist for a moment, and a commit made to the old name in between makes the rename fail with nothing lost. Delta and Parquet tables stay read-only. An `http://` endpoint sends the signed requests and the session token in clear:
`krishiv server` refuses it at startup unless the catalog sets `allowInsecure = true`.

Tables read as on the [Hive metastore](hive-metastore.md): Iceberg (`table_type=ICEBERG`) from its `metadata_location` with the metadata file's
columns (the columns Glue keeps of earlier schemas, `iceberg.field.current = false`, are not the table's), Delta with its log's columns, and Parquet,
ORC and Hive text tables, partitioned or not, by the [same rules](hive-metastore.md). [Views](hive-metastore.md#views) are read as those of a Hive metastore. Spark `csv` tables, a table whose schema Spark keeps in its table properties and anything else are refused, naming the table.
