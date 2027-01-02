# ORC files written by pyarrow

| File | SHA-256 | What it covers |
| --- | --- | --- |
| `instant.orc` | `14c231d54b7264c4fc4aea5612014f2d46a52092a44127e64d8dc3fc03ebf62f` | a `timestamp with local time zone` column (ORC `TIMESTAMP_INSTANT`), which Spark does not write: 5 rows, one NULL, one value before 1970, one before the ORC epoch |

Written by `tests/scripts/gen_orc_instant.py` with pyarrow 26.0.0 (ORC C++). Read by
`crates/krishiv-io/src/orc/instant_tests.rs`. The expected values are the ones the script prints.

The value before 1970 is a whole second: pyarrow 26 writes a fraction of a second before 1970 as a negative
nanosecond count (it truncates the seconds toward zero), which is not a valid ORC value. The reader refuses such a
file (`timestamp nanoseconds are not a fraction of one second`).
