# Crafted ORC files

Files made by hand to check that the reader refuses hostile input. Not written by an ORC writer.

| File | SHA-256 | What it covers |
| --- | --- | --- |
| `list-length-bomb.orc` | `1d83234fda86ec9d0ec0634dcb248c563438baebcf6e879b42446046e7a214f8` | `struct<l:array<bigint>>`, one row whose LENGTH says 134,217,850 elements, the child's DATA zlib-compressed RLE runs: 3,367 bytes that decode to a 1 GiB batch. The reader refuses the batch before allocating it |

Read by `crates/krishiv-io/src/orc/format_tests.rs`.
