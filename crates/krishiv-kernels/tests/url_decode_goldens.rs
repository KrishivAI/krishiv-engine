// SPDX-License-Identifier: Apache-2.0
//! `url_decode` of malformed UTF-8 against Spark 4.2.0: `tests/fixtures/spark-4.2.0/url-decode-malformed.tsv`
//! holds every one-, two- and three-byte escape sequence over 19 representative bytes (ASCII, stray
//! continuations, `C0`/`C1`, `E0`, `ED`, `F0`, `F4`, `F5`, `FF`, ...) and one in twenty of the four-byte ones,
//! with the hex of the UTF-8 bytes Spark's `url_decode` returned. Java writes one U+FFFD per malformed
//! sequence, which is not Rust's count (`%ED%A0%80` is one, not three).
//!
//! Not run under Miri: it reads the fixture file, which Miri's isolation forbids.
#![cfg(not(miri))]

use std::fmt::Write as _;
use std::path::Path;

use arrow_array::StringArray;
use krishiv_kernels::string as s;

#[test]
fn url_decode_of_malformed_utf8_matches_spark() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/spark-4.2.0/url-decode-malformed.tsv");
    let text = std::fs::read_to_string(path).unwrap();
    let mut wrong = Vec::new();
    let mut total = 0_usize;
    for line in text.lines() {
        let (hex_in, want) = line.split_once('\t').unwrap();
        let escaped: String = hex_in
            .as_bytes()
            .chunks(2)
            .map(|c| format!("%{}", std::str::from_utf8(c).unwrap()))
            .collect();
        let got = s::url_decode(&StringArray::from(vec![Some(escaped.as_str())]), false).unwrap();
        let mut hex = String::new();
        for b in got.value(0).bytes() {
            write!(hex, "{b:02X}").unwrap();
        }
        total += 1;
        if hex != want {
            wrong.push(format!("{escaped}: got {hex}, Spark {want}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {total} differ:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(15)].join("\n")
    );
}
