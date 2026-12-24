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

# Spark raises a Java error with no condition for these, so each names what Krishiv raises.
NO_CONDITION: dict[str, tuple[type[Exception], str | None]] = {
    "json_struct_failfast": (PySparkException, "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION"),
    "json_int_schema_arg": (PySparkException, "INVALID_SCHEMA.NON_STRING_LITERAL"),
}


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
    if name in NO_CONDITION:
        raised, condition = NO_CONDITION[name]
        with pytest.raises(raised) as failure:
            run()
        if condition is not None:
            assert isinstance(failure.value, PySparkException)
            assert failure.value.getCondition() == condition
        return
    with pytest.raises(PySparkException) as failure:
        run()
    assert failure.value.getCondition() == want["error"]
    assert failure.value.getSqlState() == want["sqlState"]
