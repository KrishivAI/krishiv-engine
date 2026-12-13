# SPDX-License-Identifier: Apache-2.0
"""Python values as Spark SQL literals. Flight SQL has no client-side binding, so the adapter renders them."""

import datetime as dt
import decimal
import math
from typing import Any

# The precision of Spark's widest DECIMAL.
MAX_DECIMAL_DIGITS = 38


def literal(value: Any) -> str:
    """``value`` as a literal that Spark's parser reads back unchanged."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        # A plain `1.5` is a DECIMAL in Spark; the suffix makes it a DOUBLE.
        if math.isfinite(value):
            return f"{value!r}D"
        name = "NaN" if math.isnan(value) else ("Infinity" if value > 0 else "-Infinity")
        return f"double('{name}')"
    if isinstance(value, decimal.Decimal):
        if not value.is_finite():
            raise ValueError(f"DECIMAL has no {value}")
        # `1E+3` would be a DOUBLE in Spark.
        plain = f"{value:f}"
        whole, _, fraction = plain.lstrip("-").partition(".")
        digits = max(len((whole + fraction).lstrip("0")), len(fraction))
        # Spark refuses such a literal. A seed casts each value, and the cast reads the text.
        return plain if digits <= MAX_DECIMAL_DIGITS else _quoted(str(value))
    if isinstance(value, (bytes, bytearray)):
        return f"X'{value.hex()}'"
    if isinstance(value, dt.datetime):
        return _quoted(value.isoformat(sep=" "))
    return _quoted(str(value))


def _quoted(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"
