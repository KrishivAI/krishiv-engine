# SPDX-License-Identifier: Apache-2.0
"""Generate tests/fixtures/spark-<ver>/xml-source.json: Spark's XML data source (IE-3c).

Each read case is an input document plus options; the record is the schema (simpleString), nullability and
rows Spark returned, or the error class. Each write case is a small DataFrame plus options; the record is the text
of the part file Spark wrote (the header comment line aside). Run on a real Spark (4.2.1 or 4.3.0):
(`tests/fixtures/spark-4.2.0/xml-source.json` was made by 4.2.1, as its `spark_version` says, not by a 4.2.0 run.)

    $SPARK_HOME/bin/spark-submit tests/scripts/gen_xml_goldens.py [--remote sc://localhost:15002] OUT.json

With `--remote` the cases run over Spark Connect, against a server that shares this host's file system.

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
NSMAP = '<r xmlns:p="urn:p"><row><m><p:k>1</p:k><j p:z="3">2</j></m></row></r>'
BAD = "<r><row><n>1</n></row><row><n>oops</n></row><row><n>3</n></row></r>"
NULLV = "<r><row><a>NA</a><b>1</b></row><row><a>x</a><b></b></row></r>"
WILD = (
    '<r><row><a>1</a><u>x &amp; &lt;y</u><n><b>2</b><v q="2">2</v><v>3</v></n><z/></row>'
    "<row><a>2</a></row><row><A>3</A><deep><p>  s  </p></deep></row></r>"
)
SPECIAL = "<r><row><d>NaN</d></row><row><d>Infinity</d></row><row><d>-Infinity</d></row><row><d>Inf</d></row></r>"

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
    # References and CDATA outside the document element, and bad markup in a tag that is not a row.
    *[
        (name, doc, {"rowTag": "row"}, "a INT, _corrupt_record STRING")
        for name, doc in [
            ("ref_after_root", "<r><row><a>1</a></row></r>&amp;"),
            ("cdata_after_root", "<r><row><a>1</a></row></r><![CDATA[x]]>"),
            ("ref_before_root", "&#32;<r><row><a>1</a></row></r>"),
            ("comment_after_root", "<r><row><a>1</a></row></r><!-- c -->"),
            ("unquoted_wrapper_attribute", "<r x=1><row><a>1</a></row></r>"),
            ("bare_attribute_between_rows", "<r><row><a>1</a></row><y b></y></r>"),
            ("repeated_attribute_between_rows", "<r><row><a>1</a></row><y b='1' b='2'/></r>"),
            ("undefined_entity_in_wrapper_attribute", "<r><row><a>1</a></row><y b='&zz;'/></r>"),
            ("unclosed_wrapper", "<r><row><a>1</a></row>"),
        ]
    ],
    ("ns_map_keys_ignored", NSMAP, {"rowTag": "row", "ignoreNamespace": "true"}, "m MAP<STRING,STRING>"),
    ("ns_map_keys_kept", NSMAP, {"rowTag": "row"}, "m MAP<STRING,STRING>"),
    ("corrupt_name_is_a_field", "<r><row><_corrupt_record>1</_corrupt_record></row></r>", {"rowTag": "row"}, None),
    ("exclude_attribute_infer", DOC, {"rowTag": "book", "excludeAttribute": "true"}, None),
    (
        "exclude_attribute_schema",
        VALTAG,
        {"rowTag": "row", "excludeAttribute": "true"},
        "_id INT, _VALUE STRING, c INT",
    ),
    ("exclude_attribute_map", NSMAP, {"rowTag": "row", "excludeAttribute": "true"}, "m MAP<STRING,STRING>"),
    *[
        (f"wildcard_{name}", WILD, {"rowTag": "row", **opts}, schema)
        for name, opts, schema in [
            ("string", {}, "a STRING, xs_any STRING"),
            ("array", {}, "a STRING, xs_any ARRAY<STRING>"),
            ("nested", {}, "a STRING, n STRUCT<b: STRING, xs_any: ARRAY<STRING>>"),
            ("named", {"wildcardColName": "w"}, "a STRING, w ARRAY<STRING>, xs_any STRING"),
            ("name_case", {}, "a STRING, XS_ANY STRING"),
            ("int", {}, "a STRING, xs_any INT"),
            ("spaces_kept", {"ignoreSurroundingSpaces": "false"}, "a STRING, xs_any ARRAY<STRING>"),
        ]
    ],
    ("special_values_ignored", SPECIAL, {"rowTag": "row", "nanValue": "Inf", "positiveInf": "Inf"}, "d DOUBLE"),
    (
        "treat_empty_ignored",
        "<r><row><a></a><b/></row></r>",
        {"rowTag": "row", "treatEmptyValuesAsNulls": "true"},
        "a STRING, b STRING",
    ),
    ("root_tag_ignored_on_read", "<r><row><a>1</a></row></r>", {"rowTag": "row", "rootTag": "r a"}, "a INT"),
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
    (
        "write_array_element_name",
        "select array(array(1,2), array(3)) aa, map('k', array(array(1))) m, array(1) a",
        {"rowTag": "row", "arrayElementName": "el"},
    ),
    (
        "write_special_values",
        "select cast('NaN' as double) a, cast('Infinity' as double) b, cast('-Infinity' as double) c",
        {"rowTag": "row", "nanValue": "n", "positiveInf": "p", "negativeInf": "m"},
    ),
    ("write_no_rowtag", "select 1 id", {}),
    *[
        (f"write_root_{name}", "select 1 id", {"rowTag": "row", "rootTag": root})
        for name, root in [
            ("empty_tail", "r a="),
            ("spaced", "r  a=1"),
            ("two_equals", "r a=1=2"),
            ("leading_space", " r"),
            ("trailing_space", "r a=1 "),
            ("quotes_stripped", """r a=x'y"z"""),
            ("repeated", "r a='1' a='2'"),
            ("empty_value", 'r a=""'),
            ("two_attributes", """books foo="x" bar='y'"""),
            ("name_with_space", "a<b"),
            ("name_digit", "1a"),
            ("name_prefixed", "p:r"),
            ("name_empty", ""),
        ]
    ],
    ("write_row_tag_invalid", "select 1 id", {"rowTag": "a b"}),
    ("write_column_name_invalid", "select 1 `a b`", {"rowTag": "row"}),
    ("write_control_character", "select concat('a', char(1)) s", {"rowTag": "row"}),
    (
        "write_carriage_return",
        "select concat('a', char(13), char(9), char(10), 'b') `_at`, concat('a', char(13), 'b') e",
        {"rowTag": "row"},
    ),
    ("write_ascii_references", "select 'é€' `_at`, 'é€😀' e", {"rowTag": "row", "encoding": "US-ASCII"}),
    ("write_ascii_name_replaced", "select 1 `é`", {"rowTag": "row", "encoding": "US-ASCII"}),
]


def error_of(e, tmp):
    """The class, SQLSTATE and message parameters; the message itself carries host addresses, so it is not kept."""
    je = getattr(e, "java_exception", None)
    if je is not None and hasattr(je, "getCondition"):
        cls, state, params = je.getCondition(), je.getSqlState(), dict(je.getMessageParameters())
    else:
        cls = getattr(e, "getCondition", getattr(e, "getErrorClass", lambda: None))()
        state = getattr(e, "getSqlState", lambda: None)()
        params = getattr(e, "getMessageParameters", lambda: None)()
    # A `path` parameter is a task file with a random name; any other may name the temporary directory.
    params = {str(k): str(v).replace(tmp, "<tmp>") for k, v in (params or {}).items() if str(k) != "path"}
    return {"error_class": cls, "sqlstate": state, "parameters": params, "refused": True}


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


def unordered(name):
    """A case of several rows whose order Spark does not promise; `xml_source_goldens.rs` agrees."""
    return name.startswith("wildcard_") or name == "special_values_ignored"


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
        rows = rows_of(df)
        if unordered(name):
            rows.sort(key=json.dumps)
        return {
            "name": name,
            "kind": "read",
            "input": doc,
            "options": opts,
            "schema_ddl": schema,
            "columns": [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields],
            "rows": rows,
        }
    except Exception as e:
        return {
            "name": name,
            "kind": "read",
            "input": doc,
            "options": opts,
            "schema_ddl": schema,
            "error": error_of(e, tmp),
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
        return {"name": name, "kind": "write", "query": query, "options": opts, "error": error_of(e, tmp)}


def main():
    args = sys.argv[1:]
    remote = None
    if args[0] == "--remote":
        remote, args = args[1], args[2:]
    builder = SparkSession.builder
    if remote:
        # A Spark Connect server on the same host: the input files are written where the client runs.
        builder = builder.remote(remote)
    else:
        builder = builder.master("local[2]").config("spark.ui.enabled", "false")
        builder = builder.config("spark.sql.catalogImplementation", "in-memory")
    spark = builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
    tmp = tempfile.mkdtemp(prefix="xmlgold")
    cases = [run_read(spark, tmp, *c) for c in READS] + [run_write(spark, tmp, *c) for c in WRITES]
    shutil.rmtree(tmp, ignore_errors=True)
    out = {
        "format_version": 1,
        "generator": "tests/scripts/gen_xml_goldens.py",
        "spark_version": spark.version,
        "cases": cases,
    }
    with open(args[0], "w") as f:
        json.dump(out, f, indent=1, sort_keys=True)
        f.write("\n")
    spark.stop()


if __name__ == "__main__":
    main()
