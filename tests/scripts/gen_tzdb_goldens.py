#!/usr/bin/env python3
"""Generate the time zone offset fixture (audit F-02, ADR 0009).

Runs a REAL Spark (never from memory) in a throw-away container and records, for every zone id its JVM
knows, the UTC offset in seconds that `from_utc_timestamp` gives at the 15th of each month of 2026 and
2027, 12:00 UTC. The offsets come from the JVM's time zone data, which differs between the Spark images.
Usage (from repo root), once per Spark version:

    docker run --rm -v "$PWD/tests/scripts:/work:ro" apache/spark:4.2.0 \
        /opt/spark/bin/spark-submit --master 'local[2]' /work/gen_tzdb_goldens.py \
        > tests/fixtures/spark-4.2.0/tzdb-offsets.json

The fixture goes to stdout (the container user cannot write the mount); Spark logs go to stderr.
`crates/krishiv-testkit/tests/tzdb_offsets.rs` reads it.
"""

import calendar
import json
import sys

from pyspark.sql import SparkSession

INSTANTS = [calendar.timegm((year, month, 15, 12, 0, 0)) for year in (2026, 2027) for month in range(1, 13)]


def main() -> None:
    spark = SparkSession.builder.appName("tzdb-goldens").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    jvm = spark.sparkContext._jvm  # noqa: SLF001
    zones = sorted(str(z) for z in jvm.java.time.ZoneId.getAvailableZoneIds().toArray())
    rows = [(zone, at) for zone in zones for at in INSTANTS]
    spark.createDataFrame(rows, "zone string, at bigint").createOrReplaceTempView("t")
    out = spark.sql(
        "SELECT zone, at, unix_seconds(from_utc_timestamp(timestamp_seconds(at), zone)) - at AS offset FROM t"
    ).collect()
    offsets: dict[str, dict[int, int]] = {}
    for row in out:
        offsets.setdefault(row["zone"], {})[row["at"]] = row["offset"]
    fixture = {
        "spark_version": spark.version,
        "java_version": str(jvm.java.lang.System.getProperty("java.version")),
        "instants": INSTANTS,
        "zones": {zone: [offsets[zone][at] for at in INSTANTS] for zone in zones},
    }
    lines = ["{"]
    lines += [f'  "{key}": {json.dumps(fixture[key])},' for key in ("spark_version", "java_version", "instants")]
    lines.append('  "zones": {')
    lines += [
        f'    {json.dumps(zone)}: {json.dumps(fixture["zones"][zone])}{"," if zone != zones[-1] else ""}'
        for zone in zones
    ]
    lines += ["  }", "}"]
    sys.stdout.write("\n".join(lines) + "\n")
    spark.stop()


if __name__ == "__main__":
    main()
