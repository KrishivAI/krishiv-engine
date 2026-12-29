# AI index fixtures

`v<n>/` holds a Delta table (`t/`) and an AI index on it as the engine wrote them in index format `n`.
`an_index_written_in_each_format_is_still_read` (`crates/krishiv-session/tests/delta_ai_index.rs`) reads each one,
so a format change must keep these readable (N reads N-1, ADR 0026). Do not rewrite an existing folder.

The writer's folder is replaced by a placeholder in the JSON files; the test puts its own folder back. No Parquet
file holds a folder: the index names a table's files relative to the table.

A new format gets a new row in the test's `FORMATS` and a new folder, written by running that test with
`KRISHIV_WRITE_FIXTURES=1` (it writes only the folders that are missing).

`v1-deletion-vectors/` is a second format 1 folder, on a table with a deletion vector (`t/`, the index
under `wh/`). `an_index_of_format_1_is_searched_and_refreshed` in
`crates/krishiv-session/tests/delta_vector_search.rs` reads it. Do not rewrite it either.
