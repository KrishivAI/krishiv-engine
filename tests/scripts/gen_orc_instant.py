# SPDX-License-Identifier: Apache-2.0
"""An ORC file with a TIMESTAMP WITH LOCAL TIME ZONE column, written by pyarrow.

Run with a Python that has pyarrow 26::

    python gen_orc_instant.py OUT

Writes ``OUT/instant.orc`` (uncompressed, one stripe, 5 rows: ``id`` int and
``at`` timestamp with local time zone, one NULL, one value before 1970 and one
before the ORC epoch of 2015) and prints the values as epoch microseconds.
The value before 1970 is a whole second on purpose: pyarrow 26 writes a
fraction of a second before 1970 as a negative nanosecond count, which is not
a valid ORC value and which the reader refuses.
The copy in ``tests/fixtures/orc/pyarrow-26/`` is read by
``crates/krishiv-io/src/orc/instant_tests.rs``.
"""

import datetime as dt
import json
import sys

import pyarrow as pa
import pyarrow.orc as orc

out = sys.argv[1]
utc = dt.timezone.utc
values = [
    dt.datetime(2015, 1, 1, tzinfo=utc),
    None,
    dt.datetime(1969, 12, 31, 23, 59, 59, tzinfo=utc),
    dt.datetime(2026, 12, 21, 12, 0, 0, 123456, tzinfo=utc),
    dt.datetime(1900, 1, 1, tzinfo=utc),
]
table = pa.table(
    {
        "id": pa.array(range(len(values)), pa.int32()),
        "at": pa.array(values, pa.timestamp("ns", tz="UTC")),
    }
)
orc.write_table(table, f"{out}/instant.orc", compression="uncompressed")
epoch = dt.datetime(1970, 1, 1, tzinfo=utc)
print(json.dumps([None if v is None else (v - epoch) // dt.timedelta(microseconds=1) for v in values]))
