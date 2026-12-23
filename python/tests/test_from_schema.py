# SPDX-License-Identifier: Apache-2.0
"""SC-06: `from_json`, `from_csv` and `from_xml` take a schema object or a JSON schema, as Spark does.

The fixture is a real Spark run of the same expressions (`tests/scripts/gen_from_schema_goldens.py`); the
results replayed here are Spark 4.2.0's (4.0 to 4.3 agree on every value).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from krishiv import SparkSession
from krishiv.errors import PySparkException
from krishiv.sql import functions as F
from krishiv.sql import types as T

FIXTURE = json.loads((Path(__file__).parent / "fixtures/from_schema.json").read_text())
CASES = {case["id"]: case for case in FIXTURE["cases"]}

# Spark raises a Java error with no condition for these.
NO_CONDITION = {"json_struct_failfast", "json_int_schema_arg"}


@pytest.fixture(scope="module")
def spark() -> Any:
    session = SparkSession.builder.getOrCreate()
    session.conf.set("spark.sql.session.timeZone", "UTC")
    return session


@pytest.mark.parametrize("name", list(CASES))
def test_case_matches_spark(spark: Any, name: str) -> None:
    case = CASES[name]
    want = case["spark"]["4.2.0"]

    def run() -> dict[str, Any]:
        df = spark.createDataFrame([(case["input"],)], "s string")
        if "sql" in case:
            df.createOrReplaceTempView("t")
            out = spark.sql(case["sql"])
        else:
            out = df.select(eval(case["expr"], {"F": F, "T": T}).alias("r"))
        field = out.schema["r"]
        row = out.select(F.to_json(F.struct("r"), {"ignoreNullFields": "false"})).first()[0]
        return {"type": field.dataType.simpleString(), "nullable": field.nullable, "row": row}

    if "error" not in want:
        assert run() == want
        return
    with pytest.raises((PySparkException, TypeError)) as failure:
        run()
    if name not in NO_CONDITION:
        error = failure.value
        assert isinstance(error, PySparkException)
        assert error.getCondition() == want["error"]
        assert error.getSqlState() == want["sqlState"]
