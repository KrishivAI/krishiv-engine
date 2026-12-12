# SPDX-License-Identifier: Apache-2.0
"""Iceberg interop matrix driver (0.4 W3, IW-6): writer x reader over table shapes, one JSON record per cell.

Skeleton: the cells and the compare step are real; each engine adapter is a command template read from
``<cfg.json>`` (``{"writers": {name: "cmd {shape} {table} {out}"}, "readers": {name: "cmd {table} {out}"}}``), so
the Krishiv, Spark 4.2 and PyIceberg adapters plug in without changing the matrix. A reader command writes the JSON
record of ``iceberg_pyiceberg_readback.py`` (format_version, schema, spec, snapshots, rows). Nothing is a
hand-written expectation: a cell passes when the reader's rows and schema equal the writer's own readback.

Usage: iceberg_interop_matrix.py <cfg.json> <workdir> <out.json>
"""

import itertools
import json
import os
import shlex
import subprocess
import sys

SHAPES = ["unpartitioned", "partitioned", "v2_mor", "v3_dv", "evolved_schema"]
# Catalog layouts the nightly job adds as the fixtures land: Hadoop layout first, then REST, Polaris, Lakekeeper.
LAYOUTS = ["hadoop"]


def run(template: str, **kw: str) -> bool:
    return (
        subprocess.run(
            template.format(**{k: shlex.quote(v) for k, v in kw.items()}), shell=True, check=False
        ).returncode
        == 0
    )


def load(path: str) -> dict | None:
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def compare(written: dict | None, read: dict | None) -> list[str]:
    if written is None or read is None:
        return ["missing record"]
    diffs = []
    for key in ("format_version", "schema", "rows"):
        if written.get(key) != read.get(key):
            diffs.append(key)
    return diffs


def main() -> None:
    cfg_path, work, out = sys.argv[1:4]
    with open(cfg_path) as f:
        cfg = json.load(f)
    cells = []
    for layout, shape, w in itertools.product(LAYOUTS, SHAPES, cfg["writers"]):
        table = os.path.join(work, layout, shape, w)
        os.makedirs(table, exist_ok=True)
        written = os.path.join(table, "written.json")
        wrote = run(cfg["writers"][w], shape=shape, table=table, out=written)  # once per table, then every reader
        for r in cfg["readers"]:
            read = os.path.join(table, f"read-{r}.json")
            cell = {"layout": layout, "shape": shape, "writer": w, "reader": r}
            if not wrote:
                cell["result"] = "writer-failed"
            elif not run(cfg["readers"][r], table=table, out=read):
                cell["result"] = "reader-failed"
            else:
                diffs = compare(load(written), load(read))
                cell["result"] = "pass" if not diffs else "diff"
                cell["diffs"] = diffs
            cells.append(cell)
    with open(out, "w") as f:
        json.dump(cells, f, indent=2)
        f.write("\n")
    failed = [c for c in cells if c["result"] != "pass"]
    print(f"{len(cells) - len(failed)}/{len(cells)} cells pass")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
