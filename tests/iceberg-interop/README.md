# Iceberg interop: PyIceberg's SqlCatalog and Krishiv on one SQLite file

PyIceberg's `SqlCatalog` and Krishiv's declared `sql` catalog open the same `catalog.db` (IF-2a PR 1).

- `test_a_*`: PyIceberg writes a partitioned table, Krishiv reads it (rows checked against PyIceberg's own scan), sees a
  later PyIceberg commit, and time-travels to the first snapshot (expected to fail until the session accepts
  `VERSION AS OF` on declared tables).
- `test_b_*`: Krishiv writes, PyIceberg reads. Skipped until Krishiv writes through declared catalogs; the skip reason
  names the PR it waits for.

PyIceberg is pinned in `uv.lock`. CI runs the suite on the abi3 wheel leg of `ci.yml` (`wheels`); locally:

```sh
uv sync --frozen --project tests/iceberg-interop
uv pip install --python tests/iceberg-interop/.venv/bin/python dist/krishiv-*.whl
tests/iceberg-interop/.venv/bin/pytest tests/iceberg-interop
```
