# SPDX-License-Identifier: Apache-2.0
"""Generate tests/fixtures/spark-<ver>/xml-source.json: Spark's XML data source (IE-3c).

Each read case is an input document plus options; the record is the schema (simpleString), nullability and
rows Spark returned, or the error class. Each write case is a small DataFrame plus options; the record is the text
of the part file Spark wrote (the header comment line aside). Run on a real Spark (4.2.1 or 4.3.0):
(`tests/fixtures/spark-4.2.0/xml-source.json` was made by 4.2.1, as its `spark_version` says, not by a 4.2.0 run.)

    $SPARK_HOME/bin/spark-submit tests/scripts/gen_xml_goldens.py OUT.json

No local paths are written; the session time zone is UTC.
"""

import glob
import json
import os
import shutil
import sys
import tempfile

from pyspark.sql import SparkSession

DOC = """<?xml version="1.0"?>
<books>
  <book id="1" lang="en"><title>A</title><price>10.5</price><tags><t>x</t><t>y</t></tags></book>
  <book id="2"><title>B</title><price>7</price></book>
  <book id="3" lang="fr"><title>C &amp; D</title><price>n/a</price><!-- c --></book>
</books>
"""
CDATA = "<r><row><v><![CDATA[a < b]]></v></row><row><v>plain</v></row></r>"
NS = '<r xmlns:p="urn:p"><row><p:v>1</p:v><w>2</w></row></r>'
DATES = "<r><row><d>2020-01-02</d><t>2020-01-02T03:04:05.678Z</t></row></r>"
VALTAG = '<r><row id="1">text<c>2</c></row><row id="2">only</row></r>'
BAD = "<r><row><n>1</n></row><row><n>oops</n></row><row><n>3</n></row></r>"
NULLV = "<r><row><a>NA</a><b>1</b></row><row><a>x</a><b></b></row></r>"

READS = [
    ("infer_default", DOC, {"rowTag": "book"}, None),
    ("no_infer", DOC, {"rowTag": "book", "inferSchema": "false"}, None),
    ("attr_prefix", DOC, {"rowTag": "book", "attributePrefix": "@"}, None),
    ("attr_prefix_empty", DOC, {"rowTag": "book", "attributePrefix": ""}, None),
    ("cdata", CDATA, {"rowTag": "row"}, None),
    ("namespaces_kept", NS, {"rowTag": "row"}, None),
    ("namespaces_ignored", NS, {"rowTag": "row", "ignoreNamespace": "true"}, None),
    ("dates_inferred", DATES, {"rowTag": "row"}, None),
    (
        "dates_formats",
        DATES,
        {"rowTag": "row", "dateFormat": "yyyy-MM-dd", "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSX"},
        None,
    ),
    ("value_tag_default", VALTAG, {"rowTag": "row"}, None),
    ("value_tag_custom", VALTAG, {"rowTag": "row", "valueTag": "VT"}, None),
    ("null_value", NULLV, {"rowTag": "row", "nullValue": "NA"}, None),
    (
        "schema_permissive",
        BAD,
        {"rowTag": "row", "mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        "n INT, _corrupt_record STRING",
    ),
    ("schema_dropmalformed", BAD, {"rowTag": "row", "mode": "DROPMALFORMED"}, "n INT"),
    ("schema_failfast", BAD, {"rowTag": "row", "mode": "FAILFAST"}, "n INT"),
    ("infer_permissive_corrupt", BAD, {"rowTag": "row"}, None),
    (
        "whitespace_trimmed",
        "<r><row><a>  s  </a></row></r>",
        {"rowTag": "row", "ignoreSurroundingSpaces": "true"},
        None,
    ),
    ("whitespace_kept", "<r><row><a>  s  </a></row></r>", {"rowTag": "row", "ignoreSurroundingSpaces": "false"}, None),
    ("rowtag_missing", DOC, {}, None),
    ("rowtag_absent_in_doc", DOC, {"rowTag": "nothing"}, None),
    ("xsd_option", DOC, {"rowTag": "book", "rowValidationXSDPath": "/nonexistent.xsd"}, None),
    (
        "entity_expansion",
        '<!DOCTYPE r [<!ENTITY a "aaaa"><!ENTITY b "&a;&a;&a;&a;">]><r><row><v>&b;</v></row></r>',
        {"rowTag": "row"},
        None,
    ),
    ("external_dtd", '<!DOCTYPE r SYSTEM "file:///etc/passwd"><r><row><v>1</v></row></r>', {"rowTag": "row"}, None),
]

WRITES = [
    ("write_default", "select 1 id, 'a' s, cast(1.5 as double) d, true b, cast(null as string) n", {"rowTag": "row"}),
    ("write_root", "select 1 id, 'a' s", {"rowTag": "item", "rootTag": "items"}),
    ("write_nested", "select named_struct('x', 1, 'y', array(1,2)) st, map('k','v') m", {"rowTag": "row"}),
    ("write_attr_prefix", "select 1 `_id`, 'a' s", {"rowTag": "row", "attributePrefix": "_"}),
    ("write_value_tag", "select 'text' `_VALUE`, 3 `_n`", {"rowTag": "row"}),
    ("write_null_value", "select cast(null as string) a, 'b' b", {"rowTag": "row", "nullValue": "NULLED"}),
    ("write_dates", "select date'2020-01-02' d, timestamp'2020-01-02 03:04:05.678' t", {"rowTag": "row"}),
    (
        "write_date_formats",
        "select date'2020-01-02' d, timestamp'2020-01-02 03:04:05.678' t",
        {"rowTag": "row", "dateFormat": "dd/MM/yyyy", "timestampFormat": "yyyy/MM/dd HH:mm"},
    ),
    ("write_escape", "select 'a<b&c\"d' s", {"rowTag": "row"}),
    ("write_decl_off", "select 1 id", {"rowTag": "row", "declaration": ""}),
    ("write_no_rowtag", "select 1 id", {}),
]


def first_line_error(e):
    je = getattr(e, "java_exception", None)
    if je is not None:
        msg = str(je.getMessage())
        cls = je.getCondition() if hasattr(je, "getCondition") else None
    else:
        msg = str(e)
        cls = getattr(e, "getErrorClass", lambda: None)()
    # The message carries temp paths and host addresses, so only the class is a golden.
    return {"error_class": cls, "refused": bool(msg)}


def plain(v):
    """A value as text; structs and arrays recursively, so no Python repr leaks in."""
    if v is None:
        return None
    if hasattr(v, "asDict"):
        return {k: plain(x) for k, x in v.asDict().items()}
    if isinstance(v, (list, tuple)):
        return [plain(x) for x in v]
    if isinstance(v, dict):
        return {str(k): plain(x) for k, x in v.items()}
    return str(v)


def rows_of(df):
    return [[plain(v) for v in r] for r in df.collect()]


def run_read(spark, tmp, name, doc, opts, schema):
    p = os.path.join(tmp, name + ".xml")
    with open(p, "w") as f:
        f.write(doc)
    try:
        r = spark.read.options(**opts)
        if schema:
            r = r.schema(schema)
        df = r.xml(p)
        df.cache()
        return {
            "name": name,
            "kind": "read",
            "input": doc,
            "options": opts,
            "schema_ddl": schema,
            "columns": [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields],
            "rows": rows_of(df),
        }
    except Exception as e:
        return {
            "name": name,
            "kind": "read",
            "input": doc,
            "options": opts,
            "schema_ddl": schema,
            "error": first_line_error(e),
        }


def run_write(spark, tmp, name, query, opts):
    out = os.path.join(tmp, "w_" + name)
    try:
        spark.sql(query).coalesce(1).write.options(**opts).xml(out)
        part = sorted(glob.glob(os.path.join(out, "part-*")))[0]
        with open(part) as f:
            text = f.read()
        return {"name": name, "kind": "write", "query": query, "options": opts, "output": text}
    except Exception as e:
        return {"name": name, "kind": "write", "query": query, "options": opts, "error": first_line_error(e)}


def main():
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    tmp = tempfile.mkdtemp(prefix="xmlgold")
    cases = [run_read(spark, tmp, *c) for c in READS] + [run_write(spark, tmp, *c) for c in WRITES]
    shutil.rmtree(tmp, ignore_errors=True)
    out = {
        "format_version": 1,
        "generator": "tests/scripts/gen_xml_goldens.py",
        "spark_version": spark.version,
        "cases": cases,
    }
    with open(sys.argv[1], "w") as f:
        json.dump(out, f, indent=1, sort_keys=True)
        f.write("\n")
    spark.stop()


if __name__ == "__main__":
    main()
