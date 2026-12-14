# SPDX-License-Identifier: Apache-2.0
"""PyIceberg reads an Iceberg table another engine wrote (0.4 W3, IW-6 interop reader).

Usage: iceberg_pyiceberg_readback.py <metadata.json | table-dir> <out.json>

Loads the table from its metadata file (a Hadoop-layout table directory is resolved to its newest
``metadata/v<N>.metadata.json``), and records: format version, schema (id, name, type, required), partition spec,
snapshots (id, parent, operation, summary), current snapshot id, refs, and the rows of the current snapshot sorted by
their JSON text. Run with ``uv run --with "pyiceberg[pyarrow]==0.12.*"`` (version pinned by the interop job). The
interop driver compares this file with the record of the writing engine and of Spark; nothing is hand-written.
"""

import glob
import json
import os
import re
import sys

from pyiceberg.table import StaticTable  # ty: ignore[unresolved-import]  # the script's own uv env


def newest_metadata(path: str) -> str:
    if os.path.isfile(path):
        return path
    files = glob.glob(os.path.join(path, "metadata", "v*.metadata.json"))
    if not files:
        files = glob.glob(os.path.join(path, "metadata", "*.metadata.json"))
    if not files:
        raise SystemExit(f"no metadata file under {path}")

    def version(p: str) -> int:
        m = re.search(r"v?(\d+)[-.]", os.path.basename(p))
        return int(m.group(1)) if m else -1

    return max(files, key=version)


def jsonable(v):
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, (list, tuple)):
        return [jsonable(x) for x in v]
    if isinstance(v, dict):
        return {str(k): jsonable(x) for k, x in v.items()}
    return str(v)


def main() -> None:
    src, out = sys.argv[1], sys.argv[2]
    table = StaticTable.from_metadata(newest_metadata(src))
    md = table.metadata
    rows = [jsonable(r) for r in table.scan().to_arrow().to_pylist()]
    rows.sort(key=lambda r: json.dumps(r, sort_keys=True))
    record = {
        "format_version": md.format_version,
        "schema": [
            {"id": f.field_id, "name": f.name, "type": str(f.field_type), "required": f.required}
            for f in table.schema().fields
        ],
        "spec": [
            {"source_id": f.source_id, "field_id": f.field_id, "name": f.name, "transform": str(f.transform)}
            for f in table.spec().fields
        ],
        "current_snapshot_id": md.current_snapshot_id,
        "snapshots": [
            {
                "snapshot_id": s.snapshot_id,
                "parent_id": s.parent_snapshot_id,
                "operation": s.summary.operation.value if s.summary else None,
                "summary": jsonable(dict(s.summary.additional_properties)) if s.summary else {},
            }
            for s in md.snapshots
        ],
        "refs": {k: {"snapshot_id": v.snapshot_id, "type": str(v.snapshot_ref_type)} for k, v in md.refs.items()},
        "rows": rows,
    }
    with open(out, "w") as f:
        json.dump(record, f, indent=2, sort_keys=True)
        f.write("\n")


if __name__ == "__main__":
    main()
