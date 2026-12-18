#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the malformed-record fixture of `from_json`, `from_xml` and `from_csv` (QA3-8).

Each case is one SELECT. A REAL Spark run reads it in UTC with default settings and the fixture records the
output columns (name, `simpleString` type, nullability) and the rows as
`to_json(struct(*), map('ignoreNullFields', 'false'))`, or the error condition, SQLSTATE and message
parameters. The cases pin which
records are malformed (the corrupt-record column), the partial results of a malformed record, and the
`FAILFAST` errors.

Usage (from repo root; a throw-away container, removed afterwards):

    docker run -d --rm --name krishiv-corrupt-probe apache/spark:4.2.0 sleep infinity
    python3 tests/scripts/gen_from_corrupt_goldens.py --container krishiv-corrupt-probe
    docker stop krishiv-corrupt-probe
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from gen_function_matrix import container_image, spark_shell

FORMAT_VERSION = 2
GENERATOR = "tests/scripts/gen_from_corrupt_goldens.py"
CORRUPT = "_corrupt_record string"
FAILFAST = {"mode": "FAILFAST"}


def lit(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def call(function: str, doc: str, schema: str, options: dict[str, str] | None = None) -> str:
    args = [lit(doc), lit(schema)]
    if options:
        args.append("map(" + ", ".join(f"{lit(k)}, {lit(v)}" for k, v in options.items()) + ")")
    return f"select {function}({', '.join(args)}) as r"


def json_cases() -> list[str]:
    out: list[str] = []

    def fj(doc: str, schema: str, options: dict[str, str] | None = None) -> None:
        out.append(call("from_json", doc, schema, options))

    flat = "a int, b int, " + CORRUPT
    for doc in [
        '{"a":1,"b":2}', '{"a":1}', '{"a":1,"z":[1,{"y":2}]}', "{}", "", "   ", "null", "nope", "{", '{"a":1,',
        '{"a":1,"b":', '{"a":1,"b":2', '{"a":1,"b":}', '{"a":1,"b":2,"z":x}', "1", '"abc"', "true", "[]",
        '[{"a":1}]', '[{"a":1},{"a":2}]', '[{"a":1},2]', "[1]", '{"a":"1","b":2}', '{"a":1.5,"b":2}',
        '{"a":3000000000,"b":2}', '{"a":{"x":1},"b":2}', '{"a":[1],"b":2}', '{"a":true,"b":2}',
        '{"a":null,"b":2}', '{"a":"","b":2}', '{"a":"x","a":1}', '{"a":1,"a":"x"}', '{"a":1} xyz',
        '{"a":1}{"a":2}', '{"a":1,"_corrupt_record":"zz"}', '{"a":1,"z":"\\q"}', '{"A":1}', '  {"a":"x"}  ',
        '{"a":"é"}', '{"a":1,"a":null}', '{"a":"x","a":null}', '{"a":1,"a":2,"a":"x"}',
        '{"a":1,"b":2,"a":"x","a":3}',
    ]:  # fmt: skip
        fj(doc, flat)
    for type_, values in [
        ("boolean", ['"true"', "1", '""']),
        ("tinyint", ["127", "128", "200", "255", "256", "-128", "-129", '"1"', "1.0", "1e2"]),
        ("smallint", ["32767", "32768", "65535", "-32769"]),
        ("int", ["2147483648", "-0", "1e3"]),
        ("bigint", ["9223372036854775807", "9223372036854775808"]),
        ("double", ['"x"', '"NaN"', '"1.5"', "true", '""', "1e400"]),
        ("double", ['"+INF"', '"-Infinity"', '"+Infinity"', '"-INF"', '"nan"']),
        ("float", ['"Infinity"', '"inf"', '""', "1e39"]),
        ("decimal(5,2)", ['"1.5"', "12345.1", '"x"', "1.234"]),
        ("decimal(10,2)", ['"1,234.5"', '" 1.5"', '"1e2"', '""', '"-3.456"', '"+4"', '"+-4"', '"NaN"']),
        ("decimal(10,2)", ['"1.5 "', '"123456789012"', '"0x10"', '"1d"', '"1,23,4"', '",5"', '"5,"']),
        ("decimal(10,2)", ['"."', '".5"', '"5."', "1e20", '"1_0"']),
        ("date", ['"2024-13-01"', "1", '""', '"2024"', '"12"', "1.5"]),
        ("timestamp", ['"nope"', "12", "true", "1.5", "0", "-1", '""', '"12"', '"2024"']),
        ("timestamp", ["9223372036854", "9223372036855", "9223372036854775808"]),
        ("timestamp_ntz", ['"nope"', "1", '""', '"2024"']),
        ("binary", ['"%%%"', "1", '""']),
        ("string", ['{"x":1}', "[1]", "1", '""', "null", "true"]),
        ("interval day", ['"x"', "1"]),
        ("interval year", ['"x"']),
        ("interval day to second", ['"1 00:00:00"', '""']),
        ("interval", ['"x"', '"1 day"', '""', "1"]),
        ("void", ["1", '"x"', "[1]"]),
        ("struct<x:int,y:int>", ['{"x":1,"y":"q"}', "1", "[]", '[{"x":1}]', "null", '"s"', "{}", '""']),
        ("array<int>", ['[1,"x",3]', "1", '"s"', "{}", "[]", "null", "[1,null]", '""']),
        ("array<struct<x:int>>", ['[{"x":"q"},{"x":2}]', "[1]", '{"x":"q"}', '{"x":1}', '[{"x":1},2]', "[null]"]),
        ("map<string,int>", ['{"k":"x","j":1}', "1", "[]", "{}", "null", '""']),
        ("map<string,struct<x:int>>", ['{"k":{"x":"q"}}', '{"k":1}']),
        ("array<array<int>>", ['[[1],["x"]]', "[1]"]),
    ]:  # fmt: skip
        for value in values:
            fj(f'{{"a":{value},"b":2}}', f"a {type_}, b int, {CORRUPT}")
    targets = ["a int, b int", "array<int>", "array<struct<x:int>>", "map<string,int>", "struct<a:struct<x:int>,b:int>"]
    docs = [
        "null", "", "1", '"s"', "[1]", '[1,"x"]', '[{"x":1},2]', '[{"x":"q"},{"x":2}]', '{"x":"q"}', '{"x":1}',
        "[]", "{}", "[null]", '{"k":"x"}', '[{"x":1},', '{"a":1,"b":"x"}', '{"a":1,"b":2}',
        '{"a":{"x":"q"},"b":2}', '{"a":1,"b":2', "nope", '[{"x":1},null]', '{"a":[],"b":2}',
    ]  # fmt: skip
    for target in targets:
        for doc in docs:
            fj(doc, target)
    fj('{"a":"x","b":2}', f"b int, {CORRUPT}, a int")
    fj("{oops", "a int, bad string", {"columnNameOfCorruptRecord": "bad"})
    fj("{oops", f"a int, {CORRUPT}", {"columnNameOfCorruptRecord": "bad"})
    fj("{oops", "a int, _CORRUPT_RECORD string")
    fj('{"a":1,"_CORRUPT_RECORD":"zz"}', "a int, _CORRUPT_RECORD string")
    fj('{"a":1}', "a int, _corrupt_record int")
    fj("{x", "a int, _corrupt_record int")
    fj('{"a":1}', "a int, b int", {"columnNameOfCorruptRecord": "b"})
    fj("{x", "a int, _corrupt_record void")
    fj("{x", "a int, _corrupt_record string not null")
    fj("{x", f"a int not null, {CORRUPT}")
    fj("{}", "a int not null")
    fj("{x", f"{CORRUPT}, a int, {CORRUPT}")
    fj('{"_corrupt_record":"k","a":1}', f"{CORRUPT}, a int, {CORRUPT}")
    fj("{x", CORRUPT)
    fj('{"a":1}', CORRUPT)
    fj('{"s":{"x":"q"}}', f"s struct<x:int, _corrupt_record:string>, {CORRUPT}")
    fj('{"s":{"x":1,"_corrupt_record":"zz"}}', "s struct<x:int, _corrupt_record:string>")
    fj('{"s":{"x":1}}', "s struct<x:int, _corrupt_record:int>")
    fj('[{"a":"x"},{"a":2}]', "array<struct<a:int, _corrupt_record:string>>")
    fj('{"a":"x"}', "array<struct<a:int, _corrupt_record:string>>")
    fj('{"a":{"x":1,"y":2},"a":{"x":"q","y":3}}', f"a struct<x:int,y:int>, {CORRUPT}")
    fj('{"a":{"x":1,"y":2},"a":5}', f"a struct<x:int,y:int>, {CORRUPT}")
    fj('{"a":"NaN"}', f"a double, {CORRUPT}", {"allowNonNumericNumbers": "false"})
    fj('{"a":NaN}', f"a double, {CORRUPT}", {"allowNonNumericNumbers": "false"})
    fj('{"a":"12"}', f"a date, {CORRUPT}", {"enableDateTimeParsingFallback": "false"})
    fj('{"a":"12"}', f"a date, {CORRUPT}", {"dateFormat": "yyyy-MM-dd"})
    fj('{"a":1}', "a int", {"columnNameOfCorruptRecord": "nothere"})
    for doc in ["{x", '{"a":"x"}', "1", '{"a":1}']:
        fj(doc, flat, FAILFAST)
    for target in ["a int", "array<int>"]:
        for doc in ["", "  ", "null", "[1]", '{"a":1} x', '{"a":"x","a":1}']:
            fj(doc, target, FAILFAST)
    fj('{"x":1}', "array<struct<x:int>>", FAILFAST)
    fj('{"x":"q"}', "array<struct<x:int>>", FAILFAST)
    fj('{"s":1}', "s struct<x:int>", FAILFAST)
    out.append(
        f"select v, from_json(v, 'a int, {CORRUPT}') as r from values "
        "('{\"a\":1}'),('{bad'),(''),(null),('{\"a\":\"x\"}') t(v) order by v nulls first"
    )
    return out


def xml_cases() -> list[str]:
    out: list[str] = []

    def fx(doc: str, schema: str, options: dict[str, str] | None = None) -> None:
        out.append(call("from_xml", doc, schema, options))

    flat = "a int, b int, " + CORRUPT
    for doc in [
        "<r><a>1</a><b>2</b></r>", "<r><a>1</a></r>", "<r><a>1</a><z>2</z></r>", "<r/>", "", "  ", "nope",
        "<r><a>1</a>", "<r><a>1</b></r>", "<r><a>x</a><b>2</b></r>", "<r><a>1</a><b>y</b></r>",
        "<r><a>1</a></r>junk", "<r><a>1</a><b>", "<r><a></a><b>2</b></r>", "<r><a><c>1</c></a></r>",
        "<r><a>1</a><_corrupt_record>zz</_corrupt_record></r>", "  <r><a>x</a></r>  ",
        '<?xml version="1.0"?><r><a>x</a></r>', "<r>\n  <a>x</a>\n</r>", '<r a="x"><b>1</b></r>',
        "<!--c--><r><a>x</a></r>", "<r><a>x</a><a>1</a></r>", "<r><a>1</a><a>x</a><b>2</b></r>",
    ]:  # fmt: skip
        fx(doc, flat)
    three = "a int, b int, c int"
    for doc in [
        "<r><a>1</a><b>x</b><c>3</c></r>", "<r><a>x</a><b>2</b><c>3</c></r>", "<r><c>3</c><b>x</b><a>1</a></r>",
        "<r><a>x</a><b>y</b><c>3</c></r>", "<r><c>3</c><a>x</a></r>", "<r><a>1</a><b/><c>3</c></r>",
        "<r><a>1</a><b><z>1</z></b><c>3</c></r>", "<r><z>x</z><a>1</a></r>",
    ]:  # fmt: skip
        fx(doc, f"{three}, {CORRUPT}")
        fx(doc, three)
    for doc, schema in [
        ('<r x="q" y="2"><a>1</a></r>', "_x int, _y int, a int"),
        ('<r x="1" y="q"><a>1</a></r>', "_x int, _y int, a int"),
        ("<r>text<a>1</a></r>", "_VALUE int, a int"),
        ("<r><a>1</a>text<b>2</b></r>", "_VALUE int, a int, b int"),
        ("<r><s><x>q</x><y>2</y></s><b>3</b></r>", "s struct<x:int,y:int>, b int"),
        ("<r><s><x>1</x><y>q</y></s><b>3</b></r>", "s struct<x:int,y:int>, b int"),
        ("<r><b>3</b><s><x>1</x><y>q</y></s></r>", "s struct<x:int,y:int>, b int"),
        ("<r><a>1</a><a>x</a><a>3</a><b>2</b></r>", "a array<int>, b int"),
        ("<r><a>x</a><a>3</a></r>", "a array<int>"),
        ("<r><b>2</b><a>1</a><a>x</a></r>", "a array<int>, b int"),
        ("<r><a>1</a><b>2</b><a>x</a><c>3</c></r>", "a array<int>, b int, c int"),
        ("<r><a><x>1</x></a><a><x>q</x></a><a><x>3</x></a><b>2</b></r>", "a array<struct<x:int>>, b int"),
        ("<r><m><k>q</k></m><b>2</b></r>", "m map<string,int>, b int"),
        ("<r><m><j>1</j><k>q</k></m><b>2</b></r>", "m map<string,int>, b int"),
        ("<r><s>q</s><b>2</b></r>", "s struct<x:int>, b int"),
        ("<r><d>zz</d><b>2</b></r>", "d date, b int"),
        ("<r><d>zz</d><b>2</b></r>", "d timestamp, b int"),
        ("<r><d>zz</d><b>2</b></r>", "d decimal(5,2), b int"),
        ("<r><d>zz</d><b>2</b></r>", "d boolean, b int"),
        ("<r><d>zz</d><b>2</b></r>", "d double, b int"),
        ("<r><d>200</d><b>2</b></r>", "d tinyint, b int"),
        ('<r><a x="q">1</a><b>2</b></r>', "a struct<_VALUE:int,_x:int>, b int"),
        ("<r><a>x</a><b>", "a int, b int"),
        ("<r><a>x</a><b>1</c></r>", "a int, b int"),
    ]:
        fx(doc, f"{schema}, {CORRUPT}")
        fx(doc, schema)
    for doc, type_ in [
        ("<r><a>1<c/></a><b>2</b></r>", "int"),
        ("<r><a><c/>1</a><b>2</b></r>", "int"),
        ("<r><a><c/></a><b>2</b></r>", "int"),
        ("<r><a><c>true</c></a><b>2</b></r>", "boolean"),
        ("<r><a><c>1</c></a><b>2</b></r>", "timestamp"),
        ("<r><a><c>1</c></a><b>2</b></r>", "binary"),
        ("<r><a><c>1</c></a><b>2</b></r>", "string"),
        ("<r><a>1</a><a><c>1</c></a><b>2</b></r>", "array<int>"),
        ("<r><a><k><c>1</c></k></a><b>2</b></r>", "map<string,int>"),
        ('<r><a x="1"><c>1</c></a><b>2</b></r>', "struct<_VALUE:int, _x:int>"),
        ("<r><a>Eason</a><b>2</b></r>", "binary"),
    ]:
        fx(doc, f"a {type_}, b int, {CORRUPT}")
    for doc in ["", " ", "nope"]:
        fx(doc, "a int, b int")
    fx("<r><a>x</a></r>", "a int, bad string", {"columnNameOfCorruptRecord": "bad"})
    fx("<r><a>x</a></r>", f"a int, {CORRUPT}", {"columnNameOfCorruptRecord": "bad"})
    fx("<r><a>x</a></r>", "a int, _CORRUPT_RECORD string")
    fx("<r><a>1</a></r>", "a int, _corrupt_record int")
    fx("<r><a>1</a></r>", "a int, b int", {"columnNameOfCorruptRecord": "b"})
    fx("<r><s><x>1</x></s></r>", "s struct<x:int,_corrupt_record:int>")
    fx("<r><s><x>q</x></s></r>", f"s struct<x:int, _corrupt_record:string>, {CORRUPT}")
    fx("nope", CORRUPT)
    fx('<r _x="1" y="2"/>', f"_y int, {CORRUPT}")
    fx('<r y="2"/>', "_y string", {"columnNameOfCorruptRecord": "_y"})
    fx("<r><a>x</a></r>", f"{CORRUPT}, a int, {CORRUPT}")
    fx("<r><a>x</a></r>", flat, FAILFAST)
    fx("<r><a>x</a></r>", flat, {"mode": "nope"})
    for doc in ["", "  ", "<r><a>1</a><a>x</a></r>", '<r a="x"/>']:
        fx(doc, "a int", FAILFAST)
    out.append(
        f"select v, from_xml(v, 'a int, {CORRUPT}') as r from values "
        "('<r><a>1</a></r>'),('<r>'),(''),(null),('<r><a>x</a></r>') t(v) order by v nulls first"
    )
    return out


def csv_cases() -> list[str]:
    return [
        call("from_csv", "x", "a int, _corrupt_record int"),
        call("from_csv", "1", f"a int, {CORRUPT}"),
        call("from_csv", "x", f"a int not null, {CORRUPT}"),
    ]


SCRIPT = """
import scala.io.Source
import scala.jdk.CollectionConverters._
spark.conf.set("spark.sql.session.timeZone", "UTC")
println("@@VERSION " + spark.version)
val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
def obj(entries: (String, Any)*): java.util.Map[String, Any] = {
  val m = new java.util.LinkedHashMap[String, Any]()
  entries.foreach { case (k, v) => m.put(k, v) }
  m
}
def error(e: Throwable): java.util.Map[String, Any] = e match {
  case t: org.apache.spark.SparkThrowable if t.getCondition != null =>
    val params = new java.util.TreeMap[String, String](t.getMessageParameters)
    obj("error" -> t.getCondition, "sql_state" -> t.getSqlState, "message_parameters" -> params)
  case _ if e.getCause != null => error(e.getCause)
  case _ => obj("error" -> e.getClass.getName, "sql_state" -> null, "message_parameters" -> obj())
}
Source.fromFile("/tmp/krishiv_cases.jsonl", "UTF-8").getLines().foreach { q =>
  val r = try {
    val df = spark.sql(q)
    val columns = df.schema.fields.map(f => Seq(f.name, f.dataType.simpleString, f.nullable).asJava).toSeq.asJava
    val rows = df.selectExpr("to_json(struct(*), map('ignoreNullFields', 'false'))").collect().map(_.getString(0))
    obj("columns" -> columns, "rows" -> rows.toSeq.asJava)
  } catch { case e: Exception => error(e) }
  println("@@R " + mapper.writeValueAsString(r))
}
println("@@END")
System.exit(0)
"""


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--container", default="krishiv-corrupt-probe")
    ap.add_argument("--out", default="tests/fixtures/spark-4.2.0/from-corrupt-record.json")
    args = ap.parse_args()

    cases = json_cases() + xml_cases() + csv_cases()
    # One statement per line: a newline inside a literal is written as its SQL escape.
    lines = spark_shell(args.container, SCRIPT, "".join(q.replace("\n", "\\n") + "\n" for q in cases))
    version = next(line.split(" ", 1)[1] for line in lines if line.startswith("@@VERSION "))
    results = [line[4:] for line in lines if line.startswith("@@R ")]
    if len(results) != len(cases):
        raise SystemExit(f"spark-shell printed {len(results)} results for {len(cases)} cases")
    records = [{"sql": q.replace("\n", "\\n"), **json.loads(r)} for q, r in zip(cases, results, strict=True)]
    head = {
        "spark_version": version,
        "image": container_image(args.container),
        "generator": GENERATOR,
        "notes": "UTC, default settings; columns are (name, simpleString type, nullable); rows are "
        "to_json(struct(*), map('ignoreNullFields', 'false')).",
    }
    # One line per case keeps the fixture reviewable.
    out = [f'{{"format_version": {FORMAT_VERSION},']
    out += [f" {json.dumps(k)}: {json.dumps(v)}," for k, v in head.items()]
    out.append(' "cases": [')
    out.append(",\n".join(f"  {json.dumps(r, ensure_ascii=False)}" for r in records))
    out.append(" ]\n}")
    Path(args.out).write_text("\n".join(out) + "\n", encoding="utf-8")
    print(f"wrote {len(cases)} cases against Spark {version} -> {args.out}")


if __name__ == "__main__":
    main()
