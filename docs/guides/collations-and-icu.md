---
description: "String collations in Krishiv: what ICU adds, which builds include it, and what it changes for sorting, comparison, upper and lower."
---

# Collations and ICU

A collation decides how strings compare and sort: whether `a` and `A` are equal, whether `é` sorts with `e`, and how
letters outside ASCII are ordered. Krishiv follows Spark's collation names and the `COLLATE` function. See the
[`collate` function reference](../reference/sql/functions/collate.md) for the syntax.

## ICU support

Krishiv uses the ICU Unicode library for collation sort keys and case mapping when the `collations-icu` feature is
on. Which builds have it, from 0.3.0 on:

| Build | ICU collations |
|---|---|
| The `krishiv` crate with its default features | yes |
| The `krishiv` command-line binary: the release downloads, `cargo install krishiv-cli` and the Docker image | yes |
| The Python wheels (`pip install krishiv`, `pip install krishiv-compat`) | no |

`UTF8_BINARY`, `UTF8_LCASE` and their `_RTRIM` forms do not need ICU. In a build without it, a comparison, a sort
or grouping key, or `upper` / `lower` under an ICU collation (`UNICODE`, `UNICODE_CI`, a language such as `de`)
raises `KRISHIV_UNSUPPORTED_FEATURE`:

<!-- no-run: needs a build with ICU collations (the binary or the Docker image) -->
```sql
SELECT 'a' COLLATE UNICODE_CI = 'A';
-- a wheel: KRISHIV_UNSUPPORTED_FEATURE
-- the command-line binary: true
```

The message names the operation, not ICU. From Python, send the query to a `krishiv server` started from the binary
or the Docker image over Spark Connect to use an ICU collation.

With ICU on:

- Sort keys follow the Unicode collation rules for each strength: case-sensitive or not, and accent-sensitive or not.
- `upper` and `lower` follow the collation's case rules.
- `replace` and `translate` search by the collation: `translate('AaB' COLLATE UNICODE_CI, 'ab', '12')` is `112`.
  A letter pair that a language sorts as one letter (Czech `ch`) is found only as a pair.
- `initcap`, `contains`, `startswith`, `endswith`, `instr`, `locate`, `split_part`, `substring_index` and the `trim`
  functions with characters are refused under an ICU collation. So are `replace` and `translate` under Thai (`th`)
  and under the accent-insensitive collations of six languages (see [known differences](../concepts/known-differences.md)).

## Things to know

- `decode(expr, search, result, ...)` compares `expr` with each `search` by collation and takes the collation of its
  results.
- A lookup in a map with a collated key whose lookup key has another collation (`map(collate('k', 'UTF8_LCASE'), v)['K']`,
  the lookup key a plain string) is refused. A lookup key of the same collation
  (`map(collate('k', 'UTF8_LCASE'), v)[collate('K', 'UTF8_LCASE')]`) works.
- A cast to `STRING` ends the collation: the collation is not carried over to the result.
- A `map` of two or more entries whose keys or values have different collations (a plain string counts as
  `UTF8_BINARY`), and `map_from_arrays` over a collated string, are refused (`KRISHIV_UNSUPPORTED_FEATURE`) where Spark types the map and fails a later comparison with a string of
  another collation (`DATATYPE_MISMATCH`). Entries with conflicting explicit collations
  (`collate('a', 'UTF8_LCASE')` next to `collate('b', 'UNICODE')`) fail as Spark does, `COLLATION_MISMATCH.EXPLICIT`.
- As in Spark, a cast to a collated string (`CAST(x AS STRING COLLATE c)`) is weaker than `COLLATE`: it has implicit
  strength, like a column, or default strength when `x` holds no string.
