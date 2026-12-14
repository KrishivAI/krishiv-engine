# SPDX-License-Identifier: Apache-2.0
"""``CALL rewrite_data_files`` goldens (EN-C7, EN-S6) from a real Spark 4.1.0 + iceberg-spark-runtime 1.12.0 run:
the sort strategy, ``sort_order`` (columns, directions, null order, ``zorder``), the table's declared write order,
``where``, delete-file rewrite and the errors of each. Same harness and record layout as
``gen_iceberg_procedure_goldens.py`` (its helpers run unchanged: this file executes that script up to its scenario
list), plus per step ``data_files``: each live data file of the table after the call, with its rows in file order,
so a test sees the sort a rewrite wrote.

    d=$(mktemp -d); mkdir -m 777 "$d/out" "$d/wh"
    docker run --rm -e TZ=UTC -v "$PWD/tests/scripts:/scripts:ro" -v "$d/out:/out" -v "$d/wh:/wh" \
        --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.spark:spark-avro_2.13:4.1.0 \
        --conf spark.jars.ivy=/tmp/ivy /scripts/gen_iceberg_rewrite_data_files_goldens.py /out
    # then: delete the *.crc files and replace tests/fixtures/iceberg-1.12.0/rewrite_data_files/ with $d/out
"""

import os

_base = os.path.join(os.path.dirname(os.path.abspath(__file__)), "gen_iceberg_procedure_goldens.py")
with open(_base) as _f:
    _src = _f.read()
exec(compile(_src.split("goldens: dict = {}")[0], _base, "exec"))

goldens: dict = {}
CALL = "CALL cat.system.rewrite_data_files"
ALL = "options => map('min-input-files','1','rewrite-all','true')"


def data_files(name: str, ids: Ids) -> dict:
    """The live data files after the step, each with its rows in file order (a one-row-group read)."""
    root = "file:" + table_dir(name) + "/"
    rows = spark.sql(f"SELECT file_path FROM cat.ns.{name}.files WHERE content = 0 ORDER BY file_path").collect()
    out = {}
    for (path,) in rows:
        got = [list(r) for r in spark.read.parquet(path).collect()]
        out[path.replace(root, "")] = ids.text(got)
    return {"data_files": out, "data_file_count": len(out)}


def sc(name, setup, calls):
    return scenario(name, setup, calls, extra=data_files)


def scrambled(name: str, with_p: bool = True):
    """Four appends whose rows are out of order in every column, so a sort has work to do."""

    def go(_ids: Ids) -> None:
        batches = [[7, 3, 9], [1, 8, 4], [6, 2, 5], [0, 11, 10]]
        for b in batches:
            vals = ", ".join(
                f"({i}, '{'a' if i % 2 else 'b'}', {i % 4 if i % 5 else 'NULL'})" if with_p else f"({i}, {i % 4})"
                for i in b
            )
            spark.sql(f"INSERT INTO cat.ns.{name} VALUES {vals}")
            time.sleep(0.02)

    return go


FLAT = "(id bigint, p string, v int) USING iceberg"
PARTV = "(id bigint, p string, v int) USING iceberg PARTITIONED BY (p)"

# --------------------------------------------------------------------- binpack control and no-op
t = "rdf_binpack"
goldens[t] = sc(
    t,
    [create(t, FLAT), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}')",  # four small files, default min-input-files 5: nothing to do
        f"{CALL}(table => 'ns.{t}', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'binpack', {ALL})",
    ],
)

# --------------------------------------------------------------------- sort strategy, sort_order
t = "rdf_sort_columns"
goldens[t] = sc(
    t,
    [create(t, FLAT), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id DESC', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'p ASC, id DESC', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'SORT', sort_order => 'id ASC NULLS LAST', {ALL})",
    ],
)

t = "rdf_sort_nulls"
goldens[t] = sc(
    t,
    [create(t, FLAT), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'v ASC NULLS FIRST, id', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'v ASC NULLS LAST, id', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'v DESC NULLS FIRST, id', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'v DESC, id', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'v, id', {ALL})",
    ],
)

t = "rdf_sort_zorder"
goldens[t] = sc(
    t,
    [create(t, FLAT), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'zorder(id, v)', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'zorder(v, id)', {ALL})",
    ],
)

t = "rdf_sort_partitioned"
goldens[t] = sc(
    t,
    [create(t, PARTV), scrambled(t)],
    [f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id DESC', {ALL})"],
)

# --------------------------------------------------------------------- the declared write order (EN-S6)
t = "rdf_sort_declared"
goldens[t] = sc(
    t,
    [create(t, FLAT), f"ALTER TABLE cat.ns.{t} WRITE ORDERED BY id DESC", scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', {ALL})",  # no sort_order: the table's order
        f"{CALL}(table => 'ns.{t}', {ALL})",  # binpack: rows keep their order
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id ASC', {ALL})",  # explicit wins
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', {ALL})",  # table's order again
    ],
)

t = "rdf_sort_declared_zorder"
goldens[t] = sc(
    t,
    [create(t, FLAT), f"ALTER TABLE cat.ns.{t} WRITE ORDERED BY id", scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'zorder(id, v)', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', {ALL})",
    ],
)

t = "rdf_declared_after_write"
goldens[t] = sc(
    t,
    [
        create(t, FLAT),
        f"ALTER TABLE cat.ns.{t} WRITE ORDERED BY v DESC NULLS LAST, id",
        scrambled(t),
    ],
    [f"{CALL}(table => 'ns.{t}', strategy => 'sort', {ALL})"],
)

# --------------------------------------------------------------------- where
t = "rdf_where"
goldens[t] = sc(
    t,
    [create(t, PARTV), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', where => \"p = 'a'\", {ALL})",
        f"{CALL}(table => 'ns.{t}', where => \"p = 'zzz'\", {ALL})",  # matches no file
        f"{CALL}(table => 'ns.{t}', where => 'id > 5', {ALL})",  # a non-partition column
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id DESC', where => \"p = 'b'\", {ALL})",
        f"{CALL}(table => 'ns.{t}', where => \"p = 'a' AND id < 100\", {ALL})",
        f"{CALL}(table => 'ns.{t}', where => 'true', {ALL})",
    ],
)

t = "rdf_where_flat"
goldens[t] = sc(
    t,
    [create(t, FLAT), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id', where => 'id >= 6', {ALL})",
        f"{CALL}(table => 'ns.{t}', where => 'v IS NULL', {ALL})",
    ],
)

# --------------------------------------------------------------------- delete files (EN-C7)
t = "rdf_deletes"
goldens[t] = sc(
    t,
    [
        create(t, PARTV, props="'format-version'='2', 'write.delete.mode'='merge-on-read'"),
        scrambled(t),
        f"DELETE FROM cat.ns.{t} WHERE id = 1",
        f"DELETE FROM cat.ns.{t} WHERE id = 6",
    ],
    [
        f"{CALL}(table => 'ns.{t}', options => map('min-input-files','100'))",  # nothing qualifies
        f"{CALL}(table => 'ns.{t}', options => map('min-input-files','100','delete-file-threshold','1'))",
        f"{CALL}(table => 'ns.{t}', {ALL})",
    ],
)

t = "rdf_deletes_rewrite_all"
goldens[t] = sc(
    t,
    [
        create(t, FLAT, props="'format-version'='2', 'write.delete.mode'='merge-on-read'"),
        scrambled(t),
        f"DELETE FROM cat.ns.{t} WHERE id IN (3, 8)",
    ],
    [f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id DESC', {ALL})"],
)

t = "rdf_deletes_v3"
goldens[t] = sc(
    t,
    [
        create(t, FLAT, props="'format-version'='3', 'write.delete.mode'='merge-on-read'"),
        scrambled(t),
        f"DELETE FROM cat.ns.{t} WHERE id IN (3, 8)",
    ],
    [f"{CALL}(table => 'ns.{t}', {ALL})"],
)

# --------------------------------------------------------------------- errors
t = "rdf_errors"
goldens[t] = sc(
    t,
    [create(t, PARTV), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', {ALL})",  # no sort_order, no declared order
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'nope', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id SIDEWAYS', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => '', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'zorder(id)', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'zorder(id, nope)', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'zigzag', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'binpack', sort_order => 'id', {ALL})",
        f"{CALL}(table => 'ns.{t}', where => 'nope = 1', {ALL})",
        f"{CALL}(table => 'ns.{t}', where => 'id >', {ALL})",
        f"{CALL}(table => 'ns.{t}', where => 'id = (SELECT 1)', {ALL})",
        f"{CALL}(table => 'ns.{t}', options => map('nope','1'))",
        f"{CALL}(table => 'ns.{t}', options => map('target-file-size-bytes','x'))",
        f"{CALL}(table => 'ns.nope')",
    ],
)

os.makedirs(OUT, exist_ok=True)
for name, rec in goldens.items():
    with open(f"{OUT}/{name}.json", "w") as f:
        json.dump(rec, f, indent=1, sort_keys=True, default=str)
        f.write("\n")
print("wrote", len(goldens), "scenarios:", " ".join(goldens), file=sys.stderr)
