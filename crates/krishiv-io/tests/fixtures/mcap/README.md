# MCAP conformance fixtures

The `.mcap` files and their `.json` expectations are copied unchanged from the MCAP project's conformance
suite, `tests/conformance/data/` in https://github.com/foxglove/mcap at commit
`182bd34237dc06f9571703cf5d6f2ee55b7ff15e`. They are MIT licensed, Copyright (c) Foxglove Technologies Inc.;
the licence is in `LICENSE` beside this file.

Each `.json` file lists the records its `.mcap` file holds, in file order. The tests in
`crates/krishiv-io/src/mcap/tests/conformance.rs` read every file and compare each table with them.
