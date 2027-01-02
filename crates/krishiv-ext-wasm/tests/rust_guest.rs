// SPDX-License-Identifier: Apache-2.0
//! A guest written in Rust with `krishiv-ext-guest`: its example `slug`, built by
//! `tests/scripts/build-rust-guest.sh`. The tests are ignored by default (they need the
//! wasm32-unknown-unknown target); ci.yml's `test-shard` builds the module and runs them.
#![expect(clippy::unwrap_used, reason = "tests")]

use std::error::Error;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch, StringViewArray};
use arrow_schema::DataType;
use futures::executor::block_on;
use krishiv_ext_wasm::{Limits, Registration, WasmHost};

/// One batch with the column `title`.
fn batch(titles: Vec<Option<&str>>) -> RecordBatch {
    let titles: ArrayRef = Arc::new(StringViewArray::from(titles));
    RecordBatch::try_from_iter_with_nullable([("title", titles, true)]).unwrap()
}

/// `slug` over `titles`, in a new instance of the module that
/// `tests/scripts/build-rust-guest.sh` built.
fn slug(titles: Vec<Option<&str>>) -> Result<ArrayRef, Box<dyn Error>> {
    let host = WasmHost::try_new(Limits::default())?;
    let path = std::env::var_os("KRISHIV_RUST_GUEST_WASM")
        .ok_or("set KRISHIV_RUST_GUEST_WASM to the output of tests/scripts/build-rust-guest.sh")?;
    let module = std::fs::read(path)?;
    let udf = Registration::new(&module);
    let function = block_on(host.load("slug", &udf))?;
    let result = block_on(host.call_once("slug", &function, batch(titles), DataType::Utf8View))?;
    Ok(result)
}

#[test]
#[ignore = "needs the module tests/scripts/build-rust-guest.sh builds"]
fn it_reads_strings_and_nulls_and_returns_strings() {
    let result = slug(vec![Some("Hello, World!"), None, Some("Ünïcode  42")]).unwrap();
    let result: Vec<_> = result.as_string_view().iter().collect();
    assert_eq!(result, [Some("hello-world"), None, Some("ünïcode-42")]);
}

#[test]
#[ignore = "needs the module tests/scripts/build-rust-guest.sh builds"]
fn many_rows_pass() {
    let title = "A Rather Long Title, With Words".repeat(4);
    let result = slug(vec![Some(&title); 50_000]).unwrap();
    assert_eq!(result.len(), 50_000);
}

#[test]
#[ignore = "needs the module tests/scripts/build-rust-guest.sh builds"]
fn an_error_carries_the_functions_message() {
    let e = slug(vec![Some("fine"), Some("?!")])
        .unwrap_err()
        .to_string();
    assert!(e.contains(r#"no letters or digits in "?!""#), "{e}");
}
