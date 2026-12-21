# SPDX-License-Identifier: Apache-2.0
"""ORC files Spark does not write, written with pyorc (liborc) for the F7 goldens.

Run before ``gen_orc_spark.py`` (which reads them with Spark 4.2.0 and
records the outcome in ``spark.json``)::

    uv run --with pyorc==0.12.0 python gen_orc_pyorc.py OUT

Writes into OUT:

- ``subus_ts.orc``: TIMESTAMP values with nanosecond fractions that are not
  whole microseconds, on both sides of the epoch (Spark floors them).
- ``decimal_overflow.orc``: a ``decimal(5,2)`` column whose second value has
  seven digits, more than the type's precision (Spark refuses the read).

The timestamp file has writer zone America/Los_Angeles, the zone the Spark
run reads in (as for the Spark-written files); its seconds are epoch seconds.
"""

import os
import sys
from zoneinfo import ZoneInfo

import pyorc
from pyorc.converters import ORCConverter


class RawTimestamp(ORCConverter):
    """Takes ``(seconds, nanoseconds)`` as is: Python datetimes stop at microseconds."""

    @staticmethod
    def from_orc(seconds, nanoseconds, timezone):
        return (seconds, nanoseconds)

    @staticmethod
    def to_orc(obj, timezone):
        return obj


class RawDecimal(ORCConverter):
    """Takes the unscaled integer as is, so it can exceed the column's precision."""

    @staticmethod
    def from_orc(decimal):
        return decimal

    @staticmethod
    def to_orc(precision, scale, obj):
        return obj


# (seconds, nanoseconds) pairs; liborc stores seconds - 2015-01-01 and the
# nanoseconds apart, so a negative instant has seconds -2 and 123456789 ns
# for -1.876543211 s.
TIMESTAMPS = [
    (0, 999),  # 1970-01-01 00:00:00.000000999
    (1, 1_500),  # 00:00:01.0000015
    (-2, 123_456_789),  # 1969-12-31 23:59:58.123456789 (-1.876543211 s)
    (-1, 999_999_999),  # 23:59:59.999999999 (-1 ns)
    None,
]

DECIMALS = [12_345, 1_234_560, None]  # 123.45, then 12345.60 in decimal(5,2)


def main(out):
    with (
        open(os.path.join(out, "subus_ts.orc"), "wb") as fh,
        pyorc.Writer(
            fh,
            "struct<id:int,ts:timestamp>",
            converters={pyorc.TypeKind.TIMESTAMP: RawTimestamp},
            timezone=ZoneInfo("America/Los_Angeles"),
        ) as w,
    ):
        for i, ts in enumerate(TIMESTAMPS):
            w.write((i, ts))
    with (
        open(os.path.join(out, "decimal_overflow.orc"), "wb") as fh,
        pyorc.Writer(
            fh,
            "struct<id:int,d:decimal(5,2)>",
            converters={pyorc.TypeKind.DECIMAL: RawDecimal},
        ) as w,
    ):
        for i, d in enumerate(DECIMALS):
            w.write((i, d))


if __name__ == "__main__":
    main(sys.argv[1])
