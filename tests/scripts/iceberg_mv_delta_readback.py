# SPDX-License-Identifier: Apache-2.0
"""PyIceberg reads the MV table Krishiv's Iceberg MV sink wrote by row deltas (0.4 M3 item 3b, step 2).

Usage: iceberg_mv_delta_readback.py <out dir>

Reads ``<out>/KRISHIV-MV.json`` (step 1, the ignored Rust test ``krishiv_writes_an_mv_table_by_row_deltas``): the
metadata file, and per snapshot its operation, Iceberg summary and the rows Krishiv reads. PyIceberg then loads the
table from that metadata file and, for every snapshot, compares:

- the rows of its own scan (position deletes applied by PyIceberg) with Krishiv's, on ``id`` and ``x`` only: the
  string column is left out because Krishiv's data files carry an ``ARROW:schema`` naming ``string_view``, and
  PyIceberg 0.12 with pyarrow 26 then fails to apply position deletes (``array_take`` has no ``string_view`` kernel).
  That is a writer finding (``write.rs``), followed up apart; ``name`` is compared once it is fixed;
- the summary's ``total-records``, ``total-data-files``, ``total-delete-files`` and ``total-position-deletes`` with
  the live files PyIceberg's ``inspect.files`` lists at that snapshot (record counts summed per content kind).

Writes ``<out>/PYICEBERG-MV.json`` with what PyIceberg read, then exits 1 on the first difference. Run with
``uv run --no-project --with "pyiceberg[pyarrow]==0.12.*"`` (``tests/scripts/iceberg_mv_delta_readback.sh``).
"""

import json
import os
import sys

from pyiceberg.table import StaticTable  # ty: ignore[unresolved-import]  # the script's own uv env

# The columns compared (module docs: not ``name`` yet).
COLUMNS = ("id", "x")

# Iceberg's content ids of a data file and a position delete file.
DATA = 0
POSITION_DELETES = 1


def rows_of(table, snapshot_id: int) -> list:
    rows = table.scan(snapshot_id=snapshot_id, selected_fields=COLUMNS).to_arrow().to_pylist()
    out = [{c: r[c] for c in COLUMNS} for r in rows]
    out.sort(key=lambda r: json.dumps(r, sort_keys=True))
    return out


def totals_of(table, snapshot_id: int) -> dict:
    files = table.inspect.files(snapshot_id=snapshot_id).to_pylist()
    data = [f for f in files if f["content"] == DATA]
    positions = [f for f in files if f["content"] == POSITION_DELETES]
    deletes = [f for f in files if f["content"] != DATA]
    return {
        "total-records": str(sum(f["record_count"] for f in data)),
        "total-data-files": str(len(data)),
        "total-delete-files": str(len(deletes)),
        "total-position-deletes": str(sum(f["record_count"] for f in positions)),
    }


def main() -> None:
    out = sys.argv[1]
    with open(os.path.join(out, "KRISHIV-MV.json")) as f:
        krishiv = json.load(f)
    table = StaticTable.from_metadata(krishiv["metadata"])
    read = []
    failures = []
    if table.metadata.current_snapshot_id != krishiv["snapshots"][-1]["id"]:
        failures.append(f"current snapshot {table.metadata.current_snapshot_id} is not Krishiv's last")
    for snap in krishiv["snapshots"]:
        sid = snap["id"]
        rows = rows_of(table, sid)
        totals = totals_of(table, sid)
        operation = table.metadata.snapshot_by_id(sid).summary.operation.value
        read.append({"id": sid, "operation": operation, "rows": rows, "totals": totals})
        theirs = [{c: r[c] for c in COLUMNS} for r in snap["rows"]]
        theirs.sort(key=lambda r: json.dumps(r, sort_keys=True))
        if rows != theirs:
            failures.append(f"snapshot {sid}: PyIceberg rows {rows} != Krishiv's {theirs}")
        if operation != snap["operation"]:
            failures.append(f"snapshot {sid}: operation {operation} != Krishiv's {snap['operation']}")
        for key, value in totals.items():
            if snap["summary"].get(key) != value:
                failures.append(f"snapshot {sid}: {key} {snap['summary'].get(key)} != PyIceberg's files {value}")
    with open(os.path.join(out, "PYICEBERG-MV.json"), "w") as f:
        json.dump(read, f, indent=2, sort_keys=True)
    if failures:
        print("\n".join(failures), file=sys.stderr)
        sys.exit(1)
    print(f"PyIceberg read {len(read)} snapshots equal to Krishiv's rows and summary totals")


if __name__ == "__main__":
    main()
