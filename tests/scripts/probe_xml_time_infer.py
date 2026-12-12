# SPDX-License-Identifier: Apache-2.0
"""Records the schema `schema_of_xml` infers for time-like text, with `spark.sql.timeType.enabled` on and off.

Run with `spark-submit probe_xml_time_infer.py OUT.json`; the fixtures are
`tests/fixtures/spark-<version>/xml-time-infer.json`.
"""

import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession

TEXTS = [
    "14:30:45",
    "14:30",
    "14:30:45.123456789",
    " 14:30:45 ",
    "T14:30:45",
    "25:00:00",
    "2:30 PM",
    "14:30:45Z",
]
DOCUMENTS = [(f"<r><t>{text}</t></r>", {}) for text in TEXTS]
DOCUMENTS += [
    (f"<r><t>14:30:45</t><t>{second}</t></r>", {})
    for second in ["01:02:03", "2026-01-01", "2026-01-01 10:00:00", "5", "", "x"]
]
DOCUMENTS += [
    ("<r a='14:30:45'><t>1</t></r>", {}),
    ("<r><t>14-30-45</t></r>", {"timeFormat": "HH-mm-ss"}),
    ("<r><t>14:30:45</t></r>", {"timeFormat": "HH-mm-ss"}),
    ("<r><t> 14:30:45 </t></r>", {"ignoreSurroundingSpaces": "false"}),
    ("<r><t>14:30:45</t></r>", {"inferSchema": "false"}),
]


def literal(text: str) -> str:
    """`text` as a SQL string literal."""
    escaped = text.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def main() -> None:
    """Writes the fixture to the path given as the first argument."""
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    settings: dict[str, list[dict[str, object]]] = {}
    for name, enabled in [("time", "true"), ("default", "false")]:
        spark.conf.set("spark.sql.timeType.enabled", enabled)
        cases: list[dict[str, object]] = []
        for document, options in DOCUMENTS:
            pairs = ", ".join(f"{literal(k)}, {literal(v)}" for k, v in options.items())
            tail = f", map({pairs})" if pairs else ""
            sql = f"SELECT schema_of_xml({literal(document)}{tail})"
            schema = spark.sql(sql).collect()[0][0]
            cases.append({"xml": document, "options": options, "schema": schema})
        settings[name] = cases
    result = {"spark": spark.version, "schema_of_xml": settings}
    Path(sys.argv[1]).write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    spark.stop()


if __name__ == "__main__":
    main()
