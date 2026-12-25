---
description: "Compare and aggregate embedding vectors in SQL with the vector_* functions: similarity, distance, norms, normalisation and nearest-neighbour queries."
---

# Vector search with SQL

Krishiv has the Spark 4.2 `vector_*` functions. They work on a vector stored as an `ARRAY<FLOAT>` column, which is
how an embedding is usually kept in a table, and they give the same answers as Spark 4.2.0 down to the last bit. This page shows the functions, a nearest-neighbour query and
what to expect from the results.

## The functions

| Function | Returns |
|---|---|
| `vector_inner_product(a, b)` | the dot product of two vectors |
| `vector_l2_distance(a, b)` | the Euclidean distance between two vectors |
| `vector_cosine_similarity(a, b)` | the cosine of the angle between two vectors, from -1 to 1 |
| `vector_norm(v [, degree])` | the L1 (`1.0`), L2 (`2.0`, the default) or infinity (`float('inf')`) norm |
| `vector_normalize(v [, degree])` | the vector divided by its norm, so its norm is 1 |
| `vector_sum(v)` | an aggregate: the element-wise sum of the vectors of a group |
| `vector_avg(v)` | an aggregate: the element-wise mean of the vectors of a group |

Each reference page has the exact syntax and examples: [`vector_cosine_similarity`](../reference/sql/functions/vector_cosine_similarity.md),
[`vector_l2_distance`](../reference/sql/functions/vector_l2_distance.md), [`vector_inner_product`](../reference/sql/functions/vector_inner_product.md),
[`vector_norm`](../reference/sql/functions/vector_norm.md), [`vector_normalize`](../reference/sql/functions/vector_normalize.md),
[`vector_sum`](../reference/sql/functions/vector_sum.md) and [`vector_avg`](../reference/sql/functions/vector_avg.md).

```sql
SELECT vector_cosine_similarity(array(1.0F, 2.0F, 3.0F), array(4.0F, 5.0F, 6.0F));  -- 0.9746319
SELECT vector_l2_distance(array(1.0F, 2.0F, 3.0F), array(4.0F, 5.0F, 6.0F));        -- 5.196152
SELECT vector_norm(array(3.0F, 4.0F), 2.0F);                                         -- 5.0
SELECT vector_normalize(array(3.0F, 4.0F), 2.0F);                                    -- [0.6, 0.8]
```

The arguments are `ARRAY<FLOAT>`. Write a literal with the `F` suffix as above, or `CAST(... AS FLOAT)`. The two
vectors of a pair must have the same number of elements, or the call fails.

## Find the nearest rows

Order by a distance and take the first rows. A table with an `embedding ARRAY<FLOAT>` column:

<!-- no-run: placeholder query: needs the reader's own table and embeddings -->
```sql
SELECT id, title,
       vector_cosine_similarity(embedding, array(0.12F, -0.40F, 0.33F /* ... one value per dimension */)) AS score
FROM docs
ORDER BY score DESC
LIMIT 10;
```

Krishiv runs an `ORDER BY ... LIMIT` as a top-k, which keeps only the best rows instead of sorting the whole table.
For the Euclidean distance, order by `vector_l2_distance(...)` ascending.

The query vector, written as `array(...)` of literals, is folded to one literal before the scan, so the vector is not
rebuilt for each row. From Python, pass the same literal:

<!-- no-run: continues the docs table of block 2 -->
```python
query = [0.12, -0.40, 0.33]  # your embedding
literal = "array(" + ", ".join(f"{x}F" for x in query) + ")"
df = spark.sql(
    f"SELECT id, vector_cosine_similarity(embedding, {literal}) AS score FROM docs ORDER BY score DESC LIMIT 10"
)
```

This is an exact search: every row is compared. To read a part of an Iceberg or Delta table instead, build an
[AI index](ai-indexes.md) and search with `vector_search`; this query form does not use one. For a table of a few
million vectors an exact scan is often fast enough, and it returns the true nearest rows. Narrow the scan with a
`WHERE` on another column (a language, a tenant, a date) when you can; the filter runs before the distance.

### `VECTOR_SEARCH`

A build with the `lance` feature also has the table function of lance-spark, so a query written for it runs unchanged.
No released package turns the feature on yet.

<!-- no-run: needs a build with the `lance` feature and the reader's own table -->
```sql
SELECT id, title, _distance
FROM VECTOR_SEARCH('docs', array(0.12, -0.40, 0.33), 'embedding', num_results => 10)
ORDER BY _distance;
```

It returns the columns of the table and `_distance`, a `FLOAT`. The search is exact here too, on a table of any format.
A call whose first argument is `TABLE docs` is Krishiv's own [`vector_search`](ai-indexes.md) instead.

| Argument | Meaning |
|---|---|
| `table` | The table's name, as a string. Required. |
| `query_vector` | `array(...)` of number literals. Required. |
| `vector_column` | The column to compare, `vector` by default. Rows where it is `NULL` are skipped. |
| `num_results` | How many rows, 10 by default. |
| `distance_type` | `'l2'` (default; the squared Euclidean distance), `'cosine'` (1 - cosine similarity) or `'dot'` (1 - inner product). |
| `filter` | A condition, as a string, on the rows found. |
| `bypass_vector_index` | Accepted. Either value gives the exact search. |

The first three can be given by position, the rest by name only.

- `filter`, and a `WHERE` around the call, run after the nearest rows are picked, as in lance-spark, so fewer than
  `num_results` rows can come back. To filter first, use the `ORDER BY ... LIMIT` form above.
- lance-spark ignores an argument it does not know (`metric => 'cosine'` gives the `l2` rows). Krishiv refuses it with
  `UNRECOGNIZED_PARAMETER_NAME`. It also refuses the options of an index search: `nprobes`, `refine_factor`, `ef`,
  `prefilter` and `fast_search`.

### `SEARCH` and `HYBRID_SEARCH`

The same build has lance-spark's full-text search. It finds the rows that hold a word of the query, best first, and adds
`_score`, a `FLOAT`:

<!-- no-run: needs a build with the `lance` feature and the reader's own table -->
```sql
SELECT id, title, _score
FROM SEARCH(table => 'docs', query => 'lazy dog', search_columns => array('title', 'body'), num_results => 10)
ORDER BY _score DESC;
```

`HYBRID_SEARCH` runs a vector search and a text search and merges the two lists by rank:

<!-- no-run: needs a build with the `lance` feature and the reader's own table -->
```sql
SELECT id, title, _relevance_score
FROM HYBRID_SEARCH(
  table => 'docs', query_vector => array(0.12, -0.40, 0.33), vector_column => 'embedding',
  query => 'lazy dog', search_columns => array('body'), num_results => 10)
ORDER BY _relevance_score DESC;
```

Arguments are given by name only.

| Argument | Meaning |
|---|---|
| `table` | The table's name, as a string. Required. |
| `query` | The words to find, as a string that is not empty. Required. A row needs only one of them. |
| `search_columns` | `array('title', 'body')`: the string columns to search. Required. A row's score is that of its best column. |
| `num_results` | How many rows, 10 by default. |
| `query_vector`, `vector_column` | `HYBRID_SEARCH` only, as in `VECTOR_SEARCH`. The distance is the squared Euclidean one. |
| `rrf_k` | `HYBRID_SEARCH` only: a number above 0, 60 by default. A larger value makes the first ranks count for less. |

- The score is BM25 (`k1` 1.2, `b` 0.75), as lance-spark computes it for a table without an index. A word is a run of
  letters and digits. Case matters, and quotes, `+` and `-` are not operators.
- `HYBRID_SEARCH` takes the `num_results` best rows of each search and adds `1 / (rank + rrf_k)` over the lists that hold
  a row, the first rank being 0. It returns `_distance`, `_score` and `_relevance_score`; `_distance` or `_score` is
  `NULL` when that search did not find the row.
- Both read the whole table more than once: no full-text index is used. A `WHERE` around the call runs after the rows are
  picked.
- An argument lance-spark does not know is refused here too, with `UNRECOGNIZED_PARAMETER_NAME`.

### Full-text predicates

In a session with a declared catalog, here `lance`, three predicates of lance-spark keep the rows of a `WHERE` that match
a text:

<!-- no-run: needs a build with the `lance` feature and the reader's own table -->
```sql
SELECT id, title, _score
FROM docs
WHERE lance.lance_match(body, 'lazy dog') AND id > 100
ORDER BY _score DESC;
```

| Predicate | Keeps a row when |
|---|---|
| `lance_match(column, query [, options])` | the column holds one of the words, or all of them with `'operator=AND'` |
| `lance_match_phrase(column, query [, slop])` | the column holds the words in order, with at most `slop` other words between them (0 by default) |
| `lance_multi_match(query [, options], column, column, ...)` | one of the columns matches; with `'operator=AND'` a single column must hold all the words |

- The predicate is one condition of the `WHERE` of a query over one table, joined to the others by `AND`, once per
  `WHERE`. Under `OR` or `NOT`, in a join or in the select list it is refused.
- `_score` is the BM25 score over the whole table. A query that names it can select, filter and sort by it; `*` does not
  show it, and `docs._score` does not find it. The score of a phrase is the sum over its words.
- `options` is a string of `key=value` pairs separated by commas. `operator` is `AND` or `OR` (the default), and
  `lance_match` also has `boost`, a factor of the score.
- Words are compared exactly. `fuzziness` above 0, `prefix_length` and `max_expansions` are refused. lance-spark turns
  fuzzy matching on when it is given options without `fuzziness`; Krishiv does not.

### Tables with a vector index

A table whose source has a vector index can answer such a query with a few candidate rows. Krishiv still computes the
distances and the order itself. `EXPLAIN` then shows `vector top-k` on the scan line. The query vector must be a constant.
With an `OFFSET`, also select every column you order by; otherwise the index is not used and all rows are sorted.

- **By default** the source may only return candidates that contain every one of the nearest rows, so the result is the
  same as without the index.
- **With the hint `APPROX_NEAREST`** the source may also use an approximate index, which can miss some of the nearest
  rows. Name the table, and optionally the share of the true nearest rows you want, above 0 and at most 1. The source
  decides how to use that number; it is not a guarantee.

<!-- no-run: placeholder query: needs a table with a vector index -->
```sql
SELECT /*+ APPROX_NEAREST(docs, 0.95) */ id
FROM docs
ORDER BY vector_l2_distance(embedding, array(0.12F, -0.40F, 0.33F /* ... */)) NULLS LAST
LIMIT 10;
```

Krishiv warns when the result is approximate, and also when the hint has no effect because no index can serve the
query. Spark does not know this hint and runs the exact search.

## Average and sum vectors

`vector_avg` and `vector_sum` are aggregates, so they work with `GROUP BY`. A centroid per label:

<!-- no-run: continues the docs table of block 2 -->
```sql
SELECT label, vector_avg(embedding) AS centroid
FROM docs
GROUP BY label;
```

All the vectors of a group must have the same number of elements.

## What to expect from the results

- **Same bits as Spark.** The sums run in blocks of 8 elements, as Spark 4.2.0 runs them, because a plain left-to-right
  sum differs in the last digits from 8 dimensions up. A query gives the same floats on Krishiv and on Spark 4.2.
- **NULL.** A NULL *element* inside a vector does not hide a dimension mismatch: two vectors of different sizes still fail.
- **A zero vector.** `vector_cosine_similarity` and `vector_normalize` give NULL when the square root of the product of the
  two squared norms is smaller than the smallest normal `FLOAT` (about 1.2e-38), instead of dividing by nearly zero. That
  product is computed in single precision, so vectors with very small elements (such as `1e-12`) can give NULL although
  each norm alone is above the limit.
- **NaN.** `vector_norm(v, float('inf'))` skips a NaN element, as Spark does.
- **Single precision.** A scalar result, and each element of a vector result (`vector_normalize`, `vector_sum`, `vector_avg`), is a
  `FLOAT`. Cast to `DOUBLE` before you compare it with a threshold computed in
  double precision.

## Spark versions

The functions exist from Spark 4.2. Each reference page says which Spark profiles have it.

## Related

- [Vector search and AI indexes](ai-indexes.md): the `vector_search` function and `CREATE AI INDEX`.
- [`ORDER BY ... LIMIT`](../reference/sql/statements.md) and the other statements.
- [Migrate a PySpark job](pyspark-migration.md) for the rest of what carries over from Spark.
