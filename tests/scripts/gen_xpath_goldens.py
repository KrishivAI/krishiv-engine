#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the `xpath*` golden fixtures from a REAL Spark run (task IE-2c).

Spark evaluates these nine functions with the JDK's `javax.xml.xpath` (XPath 1.0) over a DOM that is
not namespace aware. Each case is one `(function, xml, path)` row; the result is the value's string
form as Spark renders it (`CAST(... AS STRING)`, SQL NULL as JSON null; `xpath` as a JSON array), or
the root cause of the failure.

    JAVA_HOME=<jdk> uv run --no-project --python 3.12 --with 'pyspark==4.2.1' \\
      python tests/scripts/gen_xpath_goldens.py --out tests/fixtures/spark-4.2.1/xpath-goldens.jsonl
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

FORMAT_VERSION = 1
GENERATOR = "tests/scripts/gen_xpath_goldens.py"
FUNCTIONS = [
    "xpath",
    "xpath_boolean",
    "xpath_short",
    "xpath_int",
    "xpath_long",
    "xpath_float",
    "xpath_double",
    "xpath_number",
    "xpath_string",
]

BOOKS = (
    '<r><b id="1" lang="en"><t>A</t><p>10.5</p></b><b id="2"><t>B</t><p>-3</p></b>'
    '<b id="3" lang="fr"><t>C</t><p>x</p></b></r>'
)

# Paths run against BOOKS: axes, predicates, the XPath 1.0 core library, operators and coercions.
BOOK_PATHS = [
    "r", "/r", "r/b", "r/b/t", "r/b/t/text()", "r/b/@id", "r/b/@lang", "//t", "//t/text()", "//@*",
    "r/*", "r/b/node()", "r/b[1]/t", "r/b[last()]/t", "r/b[position()>1]/t/text()",
    "r/b[@lang]/t/text()", "r/b[@lang='fr']/t/text()", "r/b[p>0]/t/text()", "r/b[t='B']/@id",
    "r/b[2]/preceding-sibling::b/@id", "r/b[2]/following-sibling::b/@id", "//p/parent::b/@id",
    "//p/ancestor::*", "//t/ancestor-or-self::t/text()", "r/descendant::t/text()",
    "r/descendant-or-self::node()/@id", "r/b[1]/following::t/text()", "r/b[3]/preceding::t/text()",
    "r/self::r", "r/b/..", "r/b/.", "r/child::b/attribute::id", "r/namespace::*",
    "r/b[1]/t | r/b[2]/t", "r/b[2]/t/text() | r/b[1]/t/text()", "//comment()",
    "//processing-instruction()", "count(r/b)", "sum(r/b/p)", "sum(r/b/@id)", "number(r/b[1]/p)",
    "number(r/b[3]/p)", "number(r/none)", "string(r/b/t)", "string(r)", "string(r/none)",
    "boolean(r/none)", "boolean(r/b)", "not(r/b)", "true()", "false()", "name(r/*[1])",
    "local-name(r/b[1]/@id)", "namespace-uri(r)", "concat(r/b[1]/t, '-', r/b[2]/t)",
    "starts-with(r/b[1]/t, 'A')", "contains(string(r), 'B')", "substring-before('a=b', '=')",
    "substring-after('a=b', '=')", "substring('12345', 2, 3)", "substring('12345', 1.5, 2.6)",
    "substring('12345', 0 div 0, 3)", "substring('12345', -42, 1 div 0)", "string-length(r/b[1]/t)",
    "normalize-space('  a   b  ')", "translate('bar', 'abc', 'AB')", "floor(r/b[1]/p)",
    "ceiling(r/b[1]/p)", "round(r/b[1]/p)", "round(-2.5)", "round(-0.4)", "id('1')", "lang('en')",
    "position()", "last()", "1 + 2 * 3", "7 mod -2", "-7 mod 2", "5 div 2", "1 div 0", "-1 div 0",
    "0 div 0", "1 = 1.0", "'a' < 'b'", "r/b/p > 10", "r/b/p = 'x'", "r/b/p != 'x'",
    "r/b/t = r/b/t", "r/b/t != r/b/t", "r/none = r/none", "2 > 1 and 1 > 2 or true()", "$v",
    "document('x')", "current()", "key('a', 'b')", "ext:f()", "x:r", "r[", "r/b[", "///", "1 +",
    "count()", "count(1)", "sum('1')", "unknown-fn()", "substring('a')",
]  # fmt: skip

# Numbers as text: XPath 1.0 `number()` and `string()` formatting, then Java narrowing.
NUMBERS = [
    "0", "-0", "1", "-1", "1.5", "-1.5", " 7 ", "+1", "1e3", "0x1A", ".5", "5.", "NaN", "Infinity",
    "-Infinity", "", "abc", "1,5", "32767", "32768", "-32769", "2147483647", "2147483648",
    "9223372036854775807", "9223372036854775808", "123456789012345678901234567890",
    "0.1", "0.000001", "0.0000001", "1234567.1234567", "100000000000000000000",
    "1000000000000000000000",
]  # fmt: skip

# Documents: well-formedness, entities, CDATA, mixed content, namespaces, DTDs, Unicode.
DOCUMENTS = [
    "", " ", "plain", "<a>", "<a></b>", "<a/><b/>", "<a/>", "<a></a>", "<a> </a>",
    "<a>x<b>y</b>z</a>", "<a><![CDATA[<x>&]]></a>", "<a>1<![CDATA[2]]>3</a>",
    "<a>&lt;&amp;&gt;&quot;&apos;&#65;&#x1F600;</a>", "<a>&nbsp;</a>",
    "<a><!--c--><?pi d?>t</a>", "<?xml version=\"1.0\" encoding=\"UTF-8\"?><a>t</a>",
    "<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?><a>é</a>", " <?xml version=\"1.0\"?><a/>",
    "﻿<a>bom</a>", "<a>é日本𝄞</a>", "<a>\r\n x \r\n</a>", "<a b=\"1\r\n2\t3\">t</a>",
    "<x:a xmlns:x=\"u\"><x:b>t</x:b></x:a>", "<a xmlns=\"u\"><b>t</b></a>", "<x:a>t</x:a>",
    "<!DOCTYPE a [<!ENTITY e \"v\">]><a>&e;</a>",
    "<!DOCTYPE a [<!ATTLIST a d CDATA \"def\">]><a/>",
    "<!DOCTYPE a SYSTEM \"file:///nonexistent.dtd\"><a>t</a>",
    "<!DOCTYPE a [<!ENTITY e SYSTEM \"file:///etc/hostname\">]><a>&e;</a>",
    "<a b=\"1\" b=\"2\"/>", "<a>\u0001</a>", "<1a/>",
]  # fmt: skip
DOCUMENT_PATHS = [
    "a", "a/text()", "a/node()", "string(a)", "a/@*", "//b", "name(*)", "local-name(*)", "x:a",
    "*/*/text()", "count(//node())",
]  # fmt: skip


# DTD attribute types, IDs, entity line endings, namespace declarations, the XML declaration and which name
# tests compare the whole name: each document with the paths that tell them apart.
TYPES = (
    "<!DOCTYPE a [<!ATTLIST b t NMTOKENS #IMPLIED c CDATA #IMPLIED e (u|v) #IMPLIED f NMTOKEN ' d  e '>]>"
    '<a><b t="  x   y  " c="  x   y  " e=" u " /><b t="&#9;p &#32;&#32;q"/></a>'
)
FIRST_DECLARATION = (
    "<!DOCTYPE a [<!ATTLIST a p CDATA #IMPLIED q NMTOKENS #IMPLIED r CDATA ' f  g '>"
    "<!ATTLIST a p NMTOKENS ' d  e ' q CDATA ' d  e ' r NMTOKENS ' d  e '>]><a/>"
)
IDS = (
    "<!DOCTYPE a [<!ATTLIST b k ID #IMPLIED><!ATTLIST c k CDATA #IMPLIED><!ATTLIST c k ID #IMPLIED>"
    "<!ATTLIST d k ID 'dflt'>]>"
    '<a><b k=" x ">A</b><b k="x">B</b><b k="">C</b><b k="y z">D</b><c k="w">E</c><d>F</d>'
    "<r>x dflt x</r><r>w</r></a>"
)
NAMESPACED = '<r><p:x xmlns:p="u" p:k="1"><y/></p:x></r>'
FOLLOW_UPS = [
    (TYPES, ["a/b[1]/@t", "a/b[1]/@c", "a/b[1]/@e", "a/b[1]/@f", "a/b[2]/@t"]),
    (FIRST_DECLARATION, ["concat('[', a/@p, '][', a/@q, '][', a/@r, ']')"]),
    ("<!DOCTYPE a [<!ATTLIST a p BOGUS #IMPLIED>]><a/>", ["a"]),
    ("<!DOCTYPE a [<!ATTLIST a p cdata #IMPLIED>]><a/>", ["a"]),
    ("<!DOCTYPE a [<!ATTLIST a p (u|v #IMPLIED>]><a/>", ["a"]),
    ("<!DOCTYPE a [<!ATTLIST a p NOTATION u #IMPLIED>]><a/>", ["a"]),
    (IDS, [
        "id('x')", "count(id('x x'))", "count(id(''))", "count(id('y'))", "count(id('z'))",
        "name(id('dflt'))", "count(id('w'))", "id(a/r)", "id(a/r[1])", "name(id('x')/..)", "count(id(1))",
    ]),
    ("<a><b k='x'/></a>", ["count(id('x'))"]),
    ('<!DOCTYPE a [<!ENTITY e "p\r\nq\rr">]><a b="&e;">&e;</a>', ["a", "a/@b"]),
    ('<!DOCTYPE a [<!ENTITY e "p&#13;&#10;q">]><a b="&e;">&e;</a>', ["a", "a/@b"]),
    ('<a xmlns:xml="u"/>', ["count(a/namespace::*)"]),
    ('<a xmlns:xmlns="u"/>', ["count(a/namespace::*)"]),
    ('<a xmlns=""/>', ["count(a/namespace::*)", "count(a/@*)"]),
    ('<a xmlns="u"><b xmlns=""/></a>', ["count(a/b/namespace::*)"]),
    ('<a xmlns:p="u"><b xmlns:p=""/></a>', ["count(a/b/namespace::*)", "string(a/b/namespace::p)"]),
    ("<?xml version='1.1' encoding=\"a b\" standalone = 'no' ?><a>t</a>", ["a"]),
    ('<?xml version="2.0"?><a/>', ["a"]),
    ('<?xml version="1.0" standalone="maybe"?><a/>', ["a"]),
    ('<?xml version="1.0" standalone="yes" encoding="UTF-8"?><a/>', ["a"]),
    ('<?xml encoding="UTF-8" version="1.0"?><a/>', ["a"]),
    ('<?xml version="1.0"encoding="UTF-8"?><a/>', ["a"]),
    ('<?xml version="1.0" other="1"?><a/>', ["a"]),
    ("<?xml?><a/>", ["a"]),
    ('<?XML version="1.0"?><a/>', ["a"]),
    (NAMESPACED, [
        "count(//x)", "count(/descendant::x)", "count(/descendant-or-self::x)",
        "count(/descendant-or-self::node()/x)", "count(.//x)", "count(./descendant::x)",
        "count(self::node()/descendant::x)", "count(descendant-or-self::node()/x)",
        "count(descendant-or-self::node()/descendant-or-self::node()/x)", "count(descendant::x)",
        "count(descendant-or-self::x)", "count(/.//x)", "count(//r//x)", "count(r//x)", "count(//*/x)",
        "count(.//.//x)", "count(//descendant::x)", "count(/descendant-or-self::node()/descendant::x)",
        "count(//x/y)", "count(//x/..)", "sum(//x/@k)", "count(//x[@k])", "count(//x[y])",
        "count(//x[true()])", "count(//x[string-length('a')])", "count(//x[count(y)])", "count(//x[y[1]])",
        "count(//x[1])", "count(//x[1+0])", "count(//x[last()])", "count(//x[position()>0])",
        "count(//x[y][1])", "count(r[.//x])", "count((//x))", "count((//x)[1])",
    ]),
]  # fmt: skip


def cases() -> list[tuple[str | None, str]]:
    out: list[tuple[str | None, str]] = [(BOOKS, p) for p in BOOK_PATHS]
    for text in NUMBERS:
        xml = f"<a>{text}</a>"
        out += [(xml, "a"), (xml, "number(a)"), (xml, "string(number(a))")]
    out += [(d, p) for d in DOCUMENTS for p in DOCUMENT_PATHS]
    out += [(d, p) for d, paths in FOLLOW_UPS for p in paths]
    out += [(None, "a"), ("<a/>", ""), ("", ""), ("<a>", ""), ("", "r[")]
    return out


def sql_string(value: str) -> str:
    # The path argument must be a literal, so it is escaped into the SQL text.
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def root_cause(error: Exception) -> dict[str, str]:
    # A Spark failure carries `_origin`; an unconverted one is Py4J's with `java_exception`.
    cause = getattr(error, "_origin", None) or getattr(error, "java_exception", None)
    get_condition = getattr(error, "getCondition", None)
    condition = get_condition() if get_condition else None
    while cause is not None and cause.getCause() is not None:
        cause = cause.getCause()
    out: dict[str, str] = {}
    if condition:
        out["condition"] = condition
    if cause is not None:
        out["cause"] = str(cause.getClass().getName())
        out["message"] = str(cause.getMessage()).split("\n")[0]
    else:
        out["message"] = str(error).split("\n")[0]
    return out


def one(spark: SparkSession, column: str, view: str) -> dict[str, object]:
    try:
        return {"value": spark.sql(f"SELECT {column} FROM {view}").collect()[0][0]}
    except Exception as error:  # every failure is a recorded result
        return {"error": root_cause(error)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    schema = StructType([StructField("x", StringType())])
    lines = [json.dumps({"format_version": FORMAT_VERSION, "generator": GENERATOR, "spark": spark.version})]
    # One view per distinct document keeps the XML out of the SQL text (no literal escaping).
    seen: dict[str | None, str] = {}
    for xml, path in cases():
        if xml not in seen:
            seen[xml] = f"d{len(seen)}"
            spark.createDataFrame([(xml,)], schema).createOrReplaceTempView(seen[xml])
        calls = {f: f"{f}(x, {sql_string(path)})" for f in FUNCTIONS}
        columns = {f: c if f == "xpath" else f"CAST({c} AS STRING)" for f, c in calls.items()}
        # All nine in one query; when one fails, ask for each alone to learn which and why.
        try:
            row = spark.sql(f"SELECT {', '.join(columns.values())} FROM {seen[xml]}").collect()[0]
            results = {f: {"value": row[i]} for i, f in enumerate(FUNCTIONS)}
        except Exception:  # retried one by one below
            results = {f: one(spark, columns[f], seen[xml]) for f in FUNCTIONS}
        for function, result in results.items():
            lines.append(json.dumps({"function": function, "xml": xml, "path": path, **result}))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"{len(lines) - 1} cases -> {args.out}")
    spark.stop()


if __name__ == "__main__":
    main()
