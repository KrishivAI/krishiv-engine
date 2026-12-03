---
description: "Quick answers: reading from S3 and CSV files, Delta and Apache Iceberg, the Apache Spark version, streaming, the session time zone, ANSI mode and upgrade notes."
---

# Common questions

Each answer is short and links to the page that has the detail.

## How do I read data from S3?

Use an `s3://` (or `s3a://`) path: `spark.read.parquet("s3://my-bucket/events/")`. Google Cloud Storage and Azure Blob Storage
work the same way. Credentials and endpoint settings are in [Data sources](../guides/data-sources.md).

## How do I read a CSV file?

`spark.read.csv("trips.csv", header=True, inferSchema=True)`. `spark.read.json` and `spark.read.parquet` work the same
way, and `df.write` has matching writers. See [Data sources](../guides/data-sources.md).

## Is Delta Lake supported?

Yes. Krishiv reads and writes Delta tables, including `INSERT`, `DELETE`, `UPDATE` and `MERGE`, without a JVM. See the
guide to [Apache Iceberg and Delta tables, and catalogs](../guides/lakehouse-tables.md) and
[Changing rows in a Delta table](../guides/delta-dml.md).

## Is Apache Iceberg supported?

Yes. Krishiv reads Iceberg tables and can use an Iceberg REST catalog you declare. What each format supports is a table in
[Iceberg and Delta tables, and catalogs](../guides/lakehouse-tables.md).

## Which Apache Spark version does Krishiv match?

Each session follows one Spark release, from 3.5 to 4.3. On `krishiv server` the default (`--spark-profile auto`) picks
the release the connecting PySpark client declares; embedded sessions choose one with `SessionBuilder::profile`. The
[Spark version row of Compatibility](../concepts/compatibility.md) has the details, and every deliberate difference is in
[Known differences](../concepts/known-differences.md). See also [Session settings](../guides/session-settings.md).

## Does Krishiv support streaming?

No. Structured Streaming APIs are not available, and `CREATE STREAMING TABLE` is refused with `UNSUPPORTED_FEATURE`, as in
Spark. The [Compatibility](../concepts/compatibility.md) page lists what is not yet covered.

## How do I set the session time zone?

Set `krishiv.sql.session.timeZone` (or its Spark alias `spark.sql.session.timeZone`) to a region ID such as
`America/Los_Angeles` or an offset: `spark.conf.set("spark.sql.session.timeZone", "UTC")`. When unset, the local time zone
applies. All settings are in the [configuration reference](../reference/config/index.md).

## Is ANSI mode on?

Yes for Spark 4.x behaviour: `krishiv.sql.ansi.enabled` (alias `spark.sql.ansi.enabled`) defaults to `true`, so invalid
casts and arithmetic overflow raise errors instead of returning NULL. A session with Spark 3.5 behaviour (a PySpark 3.5
client under `--spark-profile auto`) starts with it off. Set it to `false` or `true` to change it. See the
[configuration reference](../reference/config/index.md) and [Known differences](../concepts/known-differences.md).

## What do I check when I upgrade?

Read the [release notes](../releases/index.md) for each version between yours and the new one, and the
[API stability](../concepts/stability.md) page: APIs are not stable yet. Coming from 0.2:
[Upgrading from 0.2](../guides/upgrading-from-0.2.md).

## Next steps

[Quickstart](quickstart.md) · [Guides](../guides/index.md) · [Reference](../reference/index.md)
