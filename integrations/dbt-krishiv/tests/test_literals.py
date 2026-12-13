# SPDX-License-Identifier: Apache-2.0
import datetime as dt
import decimal

import pytest

from dbt.adapters.krishiv.literals import literal


@pytest.mark.parametrize(
    ("value", "sql"),
    [
        (None, "NULL"),
        (True, "TRUE"),
        (7, "7"),
        (1.5, "1.5D"),
        (1e-05, "1e-05D"),
        (float("nan"), "double('NaN')"),
        (float("-inf"), "double('-Infinity')"),
        (decimal.Decimal("1E+3"), "1000"),
        (decimal.Decimal("0.10"), "0.10"),
        (decimal.Decimal("-" + "9" * 38), "-" + "9" * 38),
        (decimal.Decimal("1E-38"), "0." + "0" * 37 + "1"),
        (decimal.Decimal("1E+50"), "'1E+50'"),
        (decimal.Decimal("-1E-39"), "'-1E-39'"),
        (b"\x00\xff", "X'00ff'"),
        (dt.date(2026, 3, 29), "'2026-03-29'"),
        (dt.datetime(2026, 3, 29, 1, 2, 3, 45), "'2026-03-29 01:02:03.000045'"),
        (dt.datetime(2026, 3, 29, 1, tzinfo=dt.UTC), "'2026-03-29 01:00:00+00:00'"),
        ("it's", r"'it\'s'"),
        ("a\\'; DROP TABLE t --", r"'a\\\'; DROP TABLE t --'"),
        ("ünï 🌾", "'ünï 🌾'"),
    ],
)
def test_a_value_renders_as_a_spark_literal(value, sql):
    assert literal(value) == sql


def test_a_decimal_that_is_no_number_is_refused():
    with pytest.raises(ValueError, match="DECIMAL has no NaN"):
        literal(decimal.Decimal("NaN"))
