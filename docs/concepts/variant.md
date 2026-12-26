---
description: "How Krishiv writes and reads shredded VARIANT columns in Parquet, what it matches in Spark, and how it is measured."
---

# VARIANT and shredding

A `VARIANT` column holds semi-structured values (JSON-like objects, arrays and scalars) in one binary encoding.
Spark 4.1 and later shred `VARIANT` columns in Parquet by default (`spark.sql.variant.writeShredding.enabled`): the fields that most rows share are stored
as typed Parquet columns (`typed_value`), and whatever does not fit stays in a binary `value` column. A path read such as
`variant_get(v, '$.repo.id', 'bigint')` then reads one typed column instead of rebuilding every value.

## What Krishiv does

- **Write.** The first 4,096 rows of a file (or fewer, when 64 MiB of rows come first) choose the file's shredding
  schema, as Spark's `InferVariantShreddingSchema` does. Under the 4.1 and 4.2 profiles the schema is the merge of the sampled rows' own schemas; from 4.3 (`krishiv.io.parquet.variant.shredding.fieldStatistics`) fields are chosen
  by how many sampled rows hold them. Width and depth are capped (`spark.sql.variant.shredding.maxSchemaWidth`
  300, `maxSchemaDepth` 50). Every other value goes to the residual `value`, so every row reads back unchanged.
  `spark.sql.variant.writeShredding.enabled` is off under the 4.0 profile.
- **Read.** With `spark.sql.variant.pushVariantIntoScan` on (the default; off under profiles before 4.1; Krishiv's own key is `krishiv.sql.variant.pushIntoScan`, [configuration reference](../reference/config/index.md)), a query that only
- **Pruning.** A filter on a requested field skips row groups whose statistics rule it out. This needs a shredded leaf of the requested type (or a narrower integer for `bigint`) and an all-null `value` column in that row group. Filters that cast the extracted value (`v:a::int`) do not prune yet. In a plan cut into fragments, a dynamic partition pruning filter built in another fragment does not prune under a filter that may raise, so such a query [can fail where Spark returns rows](known-differences.md#dynamic-partition-pruning-in-cut-plans).
  extracts paths (`variant_get`, `try_variant_get`, `v:a.b::int`) is rewritten by the optimizer into a read of those paths, so a shredded file is read as typed columns. A bare use of `v` beside an
  extraction reads the whole value.
- **Interop.** Files Spark 4.2 and 4.3 write, Krishiv reads, and the reverse; the nightly read-back job
  (`tests/scripts/variant_shredding_readback.sh`) has Spark read the files Krishiv writes.

Settings are listed in the [configuration reference](../reference/config/index.md); where behaviour differs from Spark
see [known differences](known-differences.md#parquet-variant-annotation-settings).

## Measuring it: the GH Archive suite

`bench/` holds the `gharchive` suite: one hour of [GH Archive](https://www.gharchive.org) public GitHub events, whose
`payload` differs by event type, converted to a VARIANT table by Spark 4.3 (default shredding) and by Krishiv, and six
queries (`bench/queries/gharchive/`): grouped path reads, filters on typed leaves, and a whole-value `CAST(v AS STRING)`. The
source hour is pinned by URL and SHA-256; a seeded synthetic hour of the same shape runs without network access. See
`bench/README.md`, "VARIANT shredding (gharchive)".
