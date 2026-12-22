#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the Spark fixture for `get_json_object`, `json_array_length` and `json_object_keys`.

Runs every case on a REAL Spark (never from memory): lenient lexing (single quotes, raw control characters),
`[*]` quoting and flattening, matched nulls, duplicate keys, the path grammar, number and string rendering and
malformed documents. Each case is one `SELECT` with the document (and path) as parameters. Usage (repo root):

    <pyspark 4.3.0 venv>/bin/python tests/scripts/gen_json_path_goldens.py \\
        > tests/fixtures/spark-4.3.0/json-path-goldens.json

`--remote sc://host:port` runs against a Spark Connect server instead of a local session. Consumed by
`crates/krishiv-kernels/tests/json_path_spark.rs`.
"""

import argparse
import json
import sys

from pyspark.sql import SparkSession

GET: list[tuple[str, str]] = []


def g(doc: str, *paths: str) -> None:
    for p in paths:
        GET.append((doc, p))


# CR-8 shapes: nulls and quoting under wildcards
g("[1,null,2]", "$[*]", "$", "$[1]", "$[*][*]")
g('["x"]', "$[*]", "$[0]", "$")
g("[null]", "$[*]", "$[0]", "$")
g("[]", "$[*]", "$", "$[*][*]", "$[0]")
g("[[1,null],[3]]", "$[*][*]", "$[*]", "$[0][*]", "$[*][0]", "$[1][*]", "$[1]")
g("[[],[1]]", "$[*][*]", "$[*][0]", "$[*]")
g('[["a"]]', "$[*][*]", "$[*]", "$[0][*]", "$[0][0]")
g('[[["a"],["b","c"]],[["d"]]]', "$[*][*]", "$[*][*][*]", "$[0][*][*]", "$[*][0][*]")
g('{"a":[{"b":1},{"b":null},{"b":"s"},{"c":2}]}', "$.a[*].b", "$.a[*]", "$.a[1].b", "$.a[*].c", "$.a[*].d", "$.a.b")
g('[{"a":[]},{"a":[1]}]', "$[*].a[*]", "$[*].a", "$[*].a[*][*]")
g('[{"a":[]},{"a":[]}]', "$[*].a[*]")
g('[{"a":[1,2]},{"a":[3]}]', "$[*].a[*]", "$[*].a", "$[*].a[0]")
g('[{"a":["x"]}]', "$[*].a[*]", "$[*].a", "$[*].a[0]")
g('{"a":"x","b":null,"c":[],"d":{}}', "$.a", "$.b", "$.c", "$.d", "$", "$.c[*]", "$.d.e")
g("null", "$", "$.a", "$[0]", "$[*]")
g('"s"', "$", "$.a", "$[0]")
g("  5  ", "$")
g("true", "$")
g("", "$")
g("   ", "$")
# duplicate keys
g('{"a":null,"a":2}', "$.a", "$")
g('{"a":1,"a":2}', "$.a")
g('{"a":{"c":1},"a":{"b":2}}', "$.a.b", "$.a.c")
g('{"a":[],"a":[1]}', "$.a[*]", "$.a[0]")
g('{"a":[[]],"a":[[1]]}', "$.a[*][*]")
# path grammar
doc = '{"a":{"b":1},"a b":2,"*":3,"":4,"x.y":5,"a[0]":6," a":7,"a ":8,"\'q\'":9}'
g(
    doc,
    "$.a.b",
    "$['a']",
    "$['a']['b']",
    '$["a"]',
    "$.a b",
    "$['a b']",
    "$. a",
    "$ .a",
    "$.a ",
    " $.a",
    "$.a .b",
    "$. a . b",
    "$.*",
    "$['*']",
    "$.a.*",
    "$.*.b",
    "$[*]",
    "$['x.y']",
    "$.x.y",
    "$['']",
    "$.''",
    "$['a[0]']",
    "$.a[0]",
    "$[ 'a' ]",
    "$['a' ]",
    "$[' a']",
    "$..a",
    "$.",
    "$",
    "",
    "a",
    "$a",
    "$[a]",
    "$[-1]",
    "$[",
    "$['a'",
    "$.a.b.",
    "$.*abc",
    "$.a.b[*]",
)
g(
    "[10,20,30]",
    "$[0]",
    "$[ 1 ]",
    "$[01]",
    "$[3]",
    "$[99999999999999999999]",
    "$[1.0]",
    "$.*",
    "$['*']",
    "$[*].a",
    "$.0",
    "$['0']",
    "$[*]",
    "$ [ * ]",
    "$[0][0]",
)
g('{"0":1}', "$.0", "$['0']", "$[0]")
# lenient lexing
g("{'a':1}", "$.a", "$")
g("{'a':'b\"c'}", "$.a", "$")
g('{"a":"b\'c"}', "$.a", "$")
g('{"a":"x\ny"}', "$.a", "$")
g('["x\ty"]', "$[*]", "$[0]")
g("{'a':\"it\\'s\"}", "$.a", "$")
g('{"a":"it\\\'s"}', "$.a", "$")
g("{'a':'\\\"'}", "$.a", "$")
g("{a:1}", "$.a")
g('{"a":01}', "$.a")
g('{"a":NaN}', "$.a", "$")
g('{"a":Infinity}', "$.a")
g('{"a":+1}', "$.a")
g('{"a":.5}', "$.a")
g('{"a":1.}', "$.a")
g('/*c*/{"a":1}', "$.a")
g('{"a":1,}', "$.a")
g("[1,]", "$[0]", "$")
g('{"a":1}garbage', "$.a", "$")
g('{"a":1} {"a":2}', "$.a", "$")
g('{"a":1', "$.a", "$")
g('{"a":[1,2', "$.a", "$.a[0]")
g("[1,2", "$[0]", "$[1]")
g('{"b":1,"a":2', "$.b")
g(
    '{"a":1.0e2,"b":100000000000000000000,"c":-0,"d":-0.0,"e":1E400,"f":0.1000,"g":12345678901234567.89}',
    "$",
    "$.a",
    "$.b",
    "$.c",
    "$.d",
    "$.e",
    "$.f",
    "$.g",
)
g('{"a":"\\u0041\\u00e9\\/\\u0001"}', "$.a", "$")
g('["é","\\ud83d\\ude00","😀"]', "$", "$[*]", "$[1]", "$[2]")
g('{"a":"\\ud800"}', "$.a", "$")
g('﻿{"a":1}', "$.a")
g('{"a":trvX}', "$.a")
g('{"a":truex}', "$.a")
g("[1 2]", "$[0]", "$")
g('{"a" 1}', "$.a")
g('{"a":1}}', "$.a")
g("}", "$")
g("5x", "$")
g('{"a":5x}', "$.a")

ARR = [
    "[1,2,3]",
    "['a']",
    '["a\nb"]',
    "[]",
    "[1,2",
    '{"a":1}',
    "1",
    "",
    "  ",
    "null",
    "[1,2]x",
    "[1,]",
    "[,1]",
    "[1 2]",
    "['a',\"b\"]",
    "[NaN]",
    "[01]",
    "[/*c*/1]",
    "[[1,2],[3]]",
    '"x"',
    "[1],[2]",
    "﻿[1]",
    "[{'a':'b'}]",
    "[1",
    "[",
]
KEYS = [
    "{'a':1}",
    '{"a":1,"b":{"c":2}}',
    "{}",
    '{"a":1,"a":2}',
    "{'a\nb':1}",
    '{"a":"x\ny"}',
    "{a:1}",
    "[1]",
    "1",
    "",
    "  ",
    "null",
    '{"a":1',
    '{"a":1}x',
    '{"a":1,}',
    '{"a"}',
    '{"a":NaN}',
    '﻿{"a":1}',
    '{"a":[1,2}',
    "{",
    '{"a":1} {',
]


# found by the follow-up runs
g("[1.5e300, -1E400, 100.00, 1e-7, 123456789.0, -0]", "$")
for text in ["-0", "1E400", "-1e400", "5 x", "5]", "5,", '"a"x', "true]", "nullx"]:
    g(text, "$")
g(r'{"a":"it\'s"}', "$.a")
g(r'{"a":"\u007f\u2028\u001f\b\u000b"}', "$", "$.a")
g('["😀"]', "$", "$[*]", "$[0]", "$[*][*]")
g('{"😀":1}', "$", "$.😀")
g('[["😀"]]', "$[*][*]", "$[0][*]")
g(r'{"\ud800":1,"b":2}', "$.b", "$")
g('{"c\'d":3,"é":4}', "$.c'd", "$.é")
g(r'{"a\\b":2}', r"$['a\\b']", r"$['a\b']", r"$.a\\b", r"$.a\b")
g('{"a b":{"c":4}}', "$[ 'a b'].c", "$['a b'] .c", "$ ['a b']")
g('{"a":[5]}', "$.a[ 0]", "$.a[0] ", "$.a [0]", "$.a[ *]", "$.a[*] ")
g('{"a":{"b":6}}', "$['a'] .*", "$['a'] ['b']", "$['a']\t['b']", "$['a']\n", "$. *", "$['  ']", "$ ", "$.a. b")
g('{"*":9}', "$. *", "$[ '*']", "$['*']", "$.*")
g('{"a":[[1,2],[]]}', "$.a[*][1]", "$.a[*][*]")
g('[[{"a":1}],[{"a":2},{"a":3}]]', "$[*][*].a", "$[*].a")
g('[[["x","y"]]]', "$[0][*]")
g('[["x","y"],"z"]', "$[0][*]")
g('[[["x"]],"z"]', "$[*][0]")
g("[[1,[2]],[3]]", "$[*][*]")
g('[[{"b":[1]}]]', "$[0][*].b[*]")
g('[{"a":1}]', "$[*]")
g('[{"a":1},{"a":2}]', "$[*]")
g("[[[1]]]", "$[*][*][*]")
g('{"a":[{"b":["x"]}]}', "$.a[*].b[*]")
g('{"a":[1,2]}x', "$.a[*]")
g('{"a":[1,2],"b":x}', "$.a[0]")
g("[1,[2,3]x", "$[0]")
g('{"a":1,"b"', "$.a")
g('{"a":[1,2],"a":[3]}', "$.a[*]")
g("[[],[]]", "$[*][*]", "$[*][0]")
g('{"a":[{"b":[]},{"b":[]}]}', "$.a[*].b[*]", "$.a[*].b[*][*]")
ARR += ['["it\\\'s"]', "[1,2] "]
KEYS += ['{"a":"it\\\'s"}', r'{"\ud800":1,"b":2}', '{"😀":1}', r'{"\u0041":1,"it\'s":2}']


def answer(spark: SparkSession, call: str, args: dict[str, str]) -> object:
    return spark.sql(f"SELECT {call}", args=args).collect()[0][0]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--remote", help="a Spark Connect URL (default: a local session)")
    remote = parser.parse_args().remote
    builder = SparkSession.builder
    if remote:
        spark = builder.remote(remote).getOrCreate()
    else:
        spark = builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    out = {
        "format_version": 1,
        "generator": "tests/scripts/gen_json_path_goldens.py",
        "spark_version": spark.version,
        "get_json_object": [
            [doc, path, answer(spark, "get_json_object(:doc, :path)", {"doc": doc, "path": path})] for doc, path in GET
        ],
        "json_array_length": [[doc, answer(spark, "json_array_length(:doc)", {"doc": doc})] for doc in ARR],
        "json_object_keys": [[doc, answer(spark, "json_object_keys(:doc)", {"doc": doc})] for doc in KEYS],
    }
    json.dump(out, sys.stdout, ensure_ascii=True, indent=1)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
