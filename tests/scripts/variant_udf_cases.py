# SPDX-License-Identifier: Apache-2.0
"""Python UDF cases with VARIANT arguments and results, run on Spark (goldens) and on Krishiv."""

from __future__ import annotations

from typing import Any

import pandas as pd  # ty: ignore[unresolved-import]  # comes with the Spark env
import pyarrow as pa
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.types import VariantType, VariantVal


def describe(value: Any) -> str:
    """The Python type and content of a value a UDF received."""
    if isinstance(value, VariantVal):
        return f"VariantVal({value.toJson()})"
    if isinstance(value, Row):
        inner = ", ".join(f"{k}={describe(v)}" for k, v in zip(value.__fields__, value, strict=True))
        return f"Row({inner})"
    if isinstance(value, list):
        return "[" + ", ".join(describe(v) for v in value) + "]"
    if isinstance(value, dict):
        return "{" + ", ".join(f"{k}: {describe(v)}" for k, v in value.items()) + "}"
    return f"{type(value).__name__}({value!r})"


def series_describe(column):  # no hints: pandas_udf reads them as its signature
    if isinstance(column, pd.DataFrame):
        return pd.Series([", ".join(f"{k}={describe(v)}" for k, v in row.items()) for _, row in column.iterrows()])
    return pd.Series([describe(v) for v in column], dtype=object)


INPUTS = {
    "scalar": "SELECT id, parse_json(j) AS v FROM VALUES "
    "(1, '{\"a\":1,\"b\":[true,null]}'), (2, 'null'), (3, CAST(NULL AS STRING)), (4, '\"x\"') t(id, j)",
    "array": "SELECT id, v FROM VALUES (1, array(parse_json('1'), parse_json('null'), NULL)), (2, NULL) t(id, v)",
    "struct": "SELECT 1 AS id, named_struct('v', parse_json('{\"k\":2}'), 'n', 5) AS v",
    "map": "SELECT 1 AS id, map('k', parse_json('[1.5]'), 'z', NULL) AS v",
    "deep": "SELECT 1 AS id, array(named_struct('m', map('k', parse_json('3')))) AS v",
}


def parse(s: Any) -> Any:
    return None if s is None else VariantVal.parseJson(s)


RETURNS = {
    "variant": ("variant", parse),
    "array": ("array<variant>", lambda s: [parse(s), None]),
    "struct": ("struct<v: variant, n: int>", lambda s: (parse(s), 1)),
    "map": ("map<string, variant>", lambda s: {"k": parse(s)}),
    "str_for_variant": ("variant", lambda s: s),
    "dict_for_variant": ("variant", lambda s: {"a": 1}),
}


def _rows(df: Any) -> list:
    return [list(r) for r in df.collect()]


def cases(spark: Any) -> dict:
    """Name to a thunk that returns the rows of one case."""
    out: dict = {}
    for name, sql in INPUTS.items():
        for use_arrow in (False, True):
            kind = "arrow_opt" if use_arrow else "pickled"

            def run_in(sql=sql, use_arrow=use_arrow):
                f = F.udf(describe, "string", useArrow=use_arrow)
                return _rows(spark.sql(sql).select("id", f("v")).orderBy("id"))

            out[f"in/{kind}/{name}"] = run_in

        def run_pandas(sql=sql):
            f = F.pandas_udf(series_describe, "string")
            return _rows(spark.sql(sql).select("id", f("v")).orderBy("id"))

        out[f"in/pandas/{name}"] = run_pandas

        def run_arrow(sql=sql):
            def to_text(a: pa.Array) -> pa.Array:
                return pa.array([f"{a.type}|{x!r}" for x in a.to_pylist()], pa.string())

            f = F.arrow_udf(to_text, "string")
            return _rows(spark.sql(sql).select("id", f("v")).orderBy("id"))

        out[f"in/arrow/{name}"] = run_arrow

    source = "SELECT id, j FROM VALUES (1, '{\"a\":[1,\"b\"]}'), (2, 'null'), (3, CAST(NULL AS STRING)) t(id, j)"
    for name, (ddl, make) in RETURNS.items():
        for use_arrow in (False, True):
            kind = "arrow_opt" if use_arrow else "pickled"

            def run_out(ddl=ddl, make=make, use_arrow=use_arrow):
                f = F.udf(make, ddl, useArrow=use_arrow)
                df = spark.sql(source).select("id", f("j").alias("r"))
                return [
                    [*list(r), df.schema["r"].dataType.simpleString()]
                    for r in df.selectExpr("id", "to_json(r)", "r IS NULL").orderBy("id").collect()
                ]

            out[f"out/{kind}/{name}"] = run_out

    def run_pandas_out():
        f = F.pandas_udf(lambda s: s, VariantType())
        df = spark.sql(INPUTS["scalar"]).select("id", f("v").alias("r"))
        return _rows(df.selectExpr("id", "to_json(r)", "r IS NULL").orderBy("id"))

    out["out/pandas/identity"] = run_pandas_out

    def run_arrow_out():
        f = F.arrow_udf(lambda a: a, VariantType())
        df = spark.sql(INPUTS["scalar"]).select("id", f("v").alias("r"))
        return _rows(df.selectExpr("id", "to_json(r)", "r IS NULL").orderBy("id"))

    out["out/arrow/identity"] = run_arrow_out

    def run_udtf():
        class Split:
            def eval(self, v):
                yield describe(v), v

        f = F.udtf(Split, returnType="d: string, r: variant")
        spark.udtf.register("variant_split", f)
        return _rows(
            spark.sql("SELECT id, d, to_json(r) FROM (" + INPUTS["scalar"] + "), LATERAL variant_split(v) ORDER BY id")
        )

    out["udtf/scalar"] = run_udtf
    return out
