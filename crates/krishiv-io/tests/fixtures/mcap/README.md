# MCAP conformance fixtures

The `.mcap` files and their `.json` expectations are copied unchanged from the MCAP project's conformance
suite, `tests/conformance/data/` in <https://github.com/foxglove/mcap> at commit
`182bd34237dc06f9571703cf5d6f2ee55b7ff15e`. They are MIT licensed, Copyright (c) Foxglove Technologies Inc.;
the licence is in `LICENSE` beside this file.

Each `.json` file lists the records its `.mcap` file holds, in file order. The tests in
`crates/krishiv-io/src/mcap/tests/conformance.rs` read every file and compare each table with them, and each
topic's messages under a `topics` filter. The same check runs over the whole upstream suite (416 files) with
`MCAP_CONFORMANCE_DIR=<checkout>/tests/conformance/data cargo test -p krishiv-io --lib upstream_conformance -- --ignored`;
the files there are Git LFS objects, so fetch them first.

## Typed samples

`sample-protobuf.mcap` (protobuf `krishiv.sample.Pose` messages on `/pose` and `/pose_backup`, and JSON messages on
`/diag`) and `sample-json.mcap` (JSON messages with a JSON Schema on `/status`) are written for this repository by
`make-samples.py` beside them, with the MCAP project's Python writer (`mcap` 1.2.2, MIT), `protobuf` 5.29.5, `lz4` 4.4.5 and
`zstandard` 0.26.0, the exact versions that reproduce them byte for byte. The script
says what each message holds; `crates/krishiv-io/src/mcap/tests/typed.rs` reads them.

## LZ4 linked blocks

`lz4-linked-blocks.lz4` is one LZ4 frame as liblz4 writes it by default: 64 KiB blocks, each linked to the history of
the blocks before it. `make-lz4-linked.py` beside it writes it with the `lz4` Python package 4.4.5 (liblz4 1.9.4) and
says what it holds; the test `lz4_linked_blocks_from_liblz4` in `crates/krishiv-io/src/mcap/codec.rs` reads it.
