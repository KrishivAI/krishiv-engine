# Tables and statement results of lance-spark 0.9.0 on Spark 4.2.0

The oracle for the Lance connector's tests. Written by `tests/scripts/gen_lance_fixtures.py`; its header has the
Docker command. Never edit a file here by hand: run the script again.

| File | Script mode | What it records |
|---|---|---|
| `TYPES.json` | `types` | each Spark type created, written and read back, and the types refused |
| `WRITE.json` | `write` | save modes, options, CTAS and replace, the schema of written rows |
| `SAVES.json` | `saves` | columns of appends and overwrites, `NOT NULL`, vectors, missing paths |
| `REFS.json` | `refs` | versions, timestamps, tags and branches |
| `ALTER.json` | `alter` | column, primary key, property and name changes |
| `DML.json` | `dml` | DELETE, UPDATE and MERGE, with and without stable row ids, and metadata columns |
| `MAINTAIN.json` | `maintain` | OPTIMIZE, VACUUM and indexes |
| `STREAM.json` | `stream` | Structured Streaming reads and writes |
| `SEARCH.json` | `search` | full-text indexes, `SEARCH` and the text predicates |
| `VECTOR.json` | `vector` | `VECTOR_SEARCH`, `HYBRID_SEARCH` and the vector index methods refused |

Each file maps a case to its steps. A step has the statement, then `schema` and `rows` or `error`, and the table's
`state` where it names one. The script replaces text that changes from run to run by a mark such as `<volatile>`,
`<path>` or `<id>`; two runs then give the same JSON files. Table files differ between runs, because Lance names them
at random.

`tables/<name>/` are the tables the `types` mode left on disk, as written, for tests that read a Lance table made by
another writer. The step in `TYPES.json` that names `lance.db.<name>` tells what a table holds. Only the folder's name
was changed, from `<hash>_db$<name>`. `part` and `buck` were created and never filled: they have versions but no data
files. A table that `TYPES.json` names but that has no folder here was refused, by Spark's analysis or by Lance; its
step has the error. (Lance refused `name1` and `t17` but left a
folder without a version for each; those are not copied.)

The recorded messages contain `/out/wh`, so the script needs its output folder mounted at `/out`.

`refs/`: one table (`id INT`), made by these statements, copied as written:

| Version | Statement | Rows |
|---|---|---|
| 1 | `CREATE TABLE r (id INT) USING lance` | none |
| 2 | `INSERT INTO r SELECT * FROM VALUES (1)` | 1 |
| 3 | `INSERT INTO r VALUES (2)` | 1, 2 |
| 4 | `DELETE FROM r WHERE id = 1` | 2 |

Tags: `latest` (version 4), `123` (version 4), `copy` (version 2). Branches from version 4: `b1`, `b4`, `x/y`.
Lance stores the table's original folder (`file:///out/wh/...`) in each branch, so a branch of this copy finds no data.

## Comparing search results

`SEARCH.json` and `VECTOR.json` hold rows that Lance may return differently on another build. A test must not ask for
these exactly:

- **Ties at the cut.** In `VECTOR_SEARCH`, ids 2 and 4 both have distance 2, so with `num_results => 2` either is
  right; the file has id 2. In the dot search ids 37 and 39 tie. In `HYBRID_SEARCH` with `num_results => 1`, ids 1
  and 2 have the same score and the file has id 1. Compare the distances or scores, and check that each id is one of
  the tied ones.
- **Ties without `ORDER BY`.** Compare rows of the same score as a set, for example ids 3 and 5 in `HYBRID_SEARCH`.
- **Rounding.** The cosine distance `-1.1920928955078125e-07` is a rounded 0. Compare distances and scores with a
  tolerance.
- **Text of one build.** `size_bytes` in `SHOW INDEXES`, and source line numbers inside error causes.
