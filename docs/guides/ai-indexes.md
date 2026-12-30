---
description: "Search the nearest rows of an Iceberg or Delta table with vector_search, and build an AI index that lets the search read a part of the table."
---

# Vector search and AI indexes

`vector_search` returns the rows of a table whose vectors are nearest to a query vector. It works on any table. On an
Iceberg or Delta table you can also build an AI index, so that the search reads a part of the vectors instead of all of them.
Both are Krishiv's own, not Spark's, and work under every Spark profile.

<!-- no-run: needs docs as an Iceberg or Delta table -->
```sql
CREATE AI INDEX docs_ix ON docs (embedding) OPTIONS (metric 'cosine');

SELECT id, title, score
FROM vector_search(TABLE(docs), 'embedding', array(0.12, -0.40, 0.33 /* ... */), top_k => 5)
ORDER BY score DESC;
```

## `vector_search`

| Argument | Meaning |
|---|---|
| `input` | `TABLE(docs)`, or a query: `TABLE(SELECT * FROM docs WHERE lang = 'en')`. Required. |
| `column` | The name of an `ARRAY<FLOAT>` column of `input`, as a string. Required. |
| `query` | The query vector: a constant array of finite numbers, not empty. Required. |
| `top_k` | How many rows, 1 to 10,000; 10 by default. |
| `exact` | `true` compares every row and never uses an index to choose rows; `false` by default. |

Arguments can be given by position or by name. The result has the columns of `input` and then `score`, a `DOUBLE`, with the
best row first. Use an `ORDER BY` around the call when the order of the final result matters.

| `metric` of the index | `score` | Best |
|---|---|---|
| `cosine` (also without an index) | `vector_cosine_similarity` | highest |
| `inner_product` | `vector_inner_product` | highest |
| `l2` | `vector_l2_distance` | lowest |

- **Filter first.** A condition inside `TABLE(SELECT ... WHERE ...)` runs before the rows are picked, so the search still
  returns `top_k` rows when that many match. A `WHERE` around the call runs on the rows found and can leave fewer.
- **Rows without a score are not returned:** a NULL vector, a NULL or NaN score, and a zero vector with `cosine`. An
  `ORDER BY vector_cosine_similarity(...) LIMIT 10` can return them.
- **Another vector length.** A row of `input` whose vector has another number of elements than the query fails the search,
  as it fails the `vector_*` functions.
- **A column named `score`.** The result then has two columns of that name. Rename yours inside `TABLE(SELECT ...)` to refer
  to one of them.

## Build an index over a vector column

`CREATE AI INDEX` groups the vectors of one `ARRAY<FLOAT>` column of an Iceberg or Delta table into lists of similar
vectors (an IVF-flat index) and stores them beside the table.

<!-- no-run: needs docs as an Iceberg or Delta table -->
```sql
CREATE AI INDEX docs_ix ON docs (embedding) KEY (id) OPTIONS (metric 'cosine');
REFRESH AI INDEX docs_ix ON docs;
SHOW AI INDEXES ON docs;
DROP AI INDEX docs_ix ON docs;
```

| Option | Values | Default |
|---|---|---|
| `index_type` | `auto`, `ivf_flat`, `ivf_pq`, `none` | `auto`: no lists under 100,000 vectors, `ivf_flat` from there |
| `metric` | `cosine`, `l2`, `inner_product` | `cosine` |
| `keyword` | `none`, `bm25` | `none` |
| `refresh` | `manual` | `manual` |

- **`ivf_pq` reads less per search.** It keeps a short code beside each vector (one byte for four numbers, 1/16 of the
  vector, when the length is a multiple of four). A search reads the codes of the nearest lists, takes the ten times `top_k`
  rows that look best, and scores those again from the table, so the returned scores are exact, but a row whose code is a poor
  match can be missed. `auto` never picks it. The index still stores the full vectors, so it is a little larger than
  `ivf_flat`, not smaller.
- **`keyword 'bm25'` indexes the words of a text column.** Name the `STRING` column last, after the vector column, as in
  `ON docs (embedding, body)`, or alone, as in `ON docs (body)`. An index over text only takes no `metric` and no `ivf`
  type. A word is a run of letters and digits, in lower case; there is no stemming and no list of words to leave out. A
  keyword search (below) reads this part instead of the table.
- **One index per table.** `KEY` is optional. When it is given, its columns must have no NULL and no duplicate, and both
  `CREATE` and `REFRESH` check that.
- **The table is not changed by a refresh.** `CREATE` and `DROP` write one table property, `krishiv.ai-index`. `REFRESH` builds
  the whole index again from the table's current version and commits nothing to the table.
- **Where the files are.** In a folder `__ai_index_<name>-<id>` next to the table's folder, not inside it, so that a table's
  own clean-up (`remove_orphan_files`, `VACUUM`) does not delete them. Tables named by path have no index.
- **Who can build one.** The index holds a copy of the vectors and words, so with [grants](access-control.md) only the table's owner or an
  administrator can create, refresh or drop it. For a table without a recorded owner that is an administrator.
- **Two refreshes at once.** One of them wins; the other fails with `KRISHIV_AI_INDEX.CONFLICT` and removes its files.
- **`CREATE` and `DROP` of one Iceberg index at once.** Iceberg cannot commit a property only while it still has its old
  value, so overlapping statements can remove or replace a newer index's property and leave a folder behind. Run them one
  at a time for a table.
- **Dropping the table** deletes the index of a managed table. An external table keeps its files and its index unless you
  use `DROP TABLE ... PURGE`.
- **When an index cannot be used,** the `reason` column of `SHOW AI INDEXES` says why.

If a `CREATE AI INDEX` is cancelled or the process stops while it runs, its folder can stay behind without an index. It is
safe to delete a `__ai_index_` folder that no table's `krishiv.ai-index` property names.

## What a search through an index returns

- **Approximate, on current rows.** The index only proposes rows. Krishiv reads each of them from the table again, with the
  filters of `input`, and computes its score there. Deleted rows are never returned and every score is exact, but a near row
  in a list that was not read can be missing.
- **Rows added since the last refresh are found.** Data files the index does not cover are compared row by row. A search
  gets slower as they grow; run `REFRESH AI INDEX` then. A Delta file whose deletion vector changed again after the build
  counts as not covered.
- **More lists, better results.** The first round reads about the square root of the number of lists.
  `SET krishiv.aiIndex.nprobe = 64` makes it 64: more of the true nearest rows are found, and more is read. The search
  reads further lists by itself when the first ones do not give `top_k` rows.
- **The exact search takes over** when a filter leaves so few rows that the index does not help, when `input` computes the
  column or joins tables, when the query vector has another length than the index, and when the index is missing, damaged
  or written by a newer version. An index that cannot be used does not fail the query by itself; a log line says why. The
  exact search still fails where a vector's length differs from the query's.
- **See what was used.** `EXPLAIN` shows `VectorSearch` with the index's name and `approximate`. The query profile counts the
  lists and rows read, and says whether the search ended as an exact one.

An index is not used on a cluster yet: a search that would use one fails there with `KRISHIV_AI_INDEX.NOT_IN_CLUSTER`. Add
`exact => true` to run it. Tables of an Iceberg REST catalog that hands out storage credentials have no index.

The time a search takes depends on the rows that a filter hides, because the search reads more lists to fill `top_k`. Do not
rely on it to keep the number of hidden rows secret.

## `ai_search`: rows by the words of a text

`ai_search` returns the rows whose text best matches the words of a query, best first. It needs no index and works on any
table, view or subquery.

```sql
SELECT id, score, matched_chunk
FROM ai_search(TABLE(docs), 'red apple', mode => 'keyword', columns => array('body'), top_k => 5);
```

| Argument | Meaning | Default |
|---|---|---|
| `input` | the table, as `TABLE(t)` or `TABLE(SELECT ...)` | required |
| `query` | the words to look for, a constant string of at most 1,024 different words | required |
| `top_k` | the most rows returned, 1 to 10,000 | 10 |
| `mode` | `'keyword'`; `'vector'` and `'hybrid'` are refused for now | required |
| `columns` | the text column, an array of one name | the table's only `STRING` column |
| `exact` | `true` reads every row and never uses an index | `false` |

- **The result** has the columns of `input`, then `score` (`DOUBLE`), `matched_column` and `matched_chunk` (the whole text of
  the column).
- **The score is BM25** with k1 = 1.2 and b = 0.75, or the values stored in the index when one is used. A row that has at least one of the words is a match; rare words count for more and
  long texts for less. Words are cut as in a keyword index: runs of letters and digits, in lower case.
- **Only the rows the caller can read count.** A row that a view, a filter inside `input` or a policy hides is not returned and changes
  neither the scores nor the order of the others. A column that a policy masks cannot be searched.
- **Without an index a search reads the text column twice,** once to count the words and once to score the rows. With an AI index
  that has `keyword 'bm25'` on the column it reads the entries of the query's words, and of the table only the rows it returns and the files
  added since the last refresh. The scores are the same.
- **Rows deleted or changed since the last refresh** are never returned with their old text, but the index still counts their old words, so
  the scores and the order of the others can differ a little from `exact => true` until `REFRESH AI INDEX`.
- **When the index cannot be used** (its files are missing or damaged, or `input` hides rows of the table) the search reads every row.

## Related

- [Vector search with SQL](vector-search.md): the `vector_*` functions and `ORDER BY ... LIMIT`.
- [AI index statements](../reference/sql/statements.md#vector-indexes).
