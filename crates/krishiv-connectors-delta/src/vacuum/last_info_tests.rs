// SPDX-License-Identifier: Apache-2.0
//! `_last_vacuum_info`: the JSON forms, and a read and a write on a local table.

use super::last_info::{parse, render};
use super::{read_last_info, write_last_info};
use crate::engine::tests::Fixture;

#[test]
fn the_json_forms() {
    assert_eq!(
        render(Some(7)),
        r#"{"latestCommitVersionOutsideOfRetentionWindow":7}"#
    );
    assert_eq!(render(None), "{}");
    assert_eq!(parse(render(Some(7)).as_bytes()), Some(7));
    for none in [
        "{}",
        r#"{"latestCommitVersionOutsideOfRetentionWindow":null}"#,
        "not json",
        "",
        "[1]",
    ] {
        assert_eq!(parse(none.as_bytes()), None, "{none}");
    }
}

#[test]
fn missing_written_erased_and_corrupt() {
    let f = Fixture::new();
    f.write("_delta_log/00000000000000000000.json", "{}\n");
    assert_eq!(f.block_on(read_last_info(&f.engine)).unwrap(), None);
    f.block_on(write_last_info(&f.engine, Some(3))).unwrap();
    assert_eq!(f.block_on(read_last_info(&f.engine)).unwrap(), Some(3));
    // A FULL run erases it.
    f.block_on(write_last_info(&f.engine, None)).unwrap();
    let body = std::fs::read_to_string(f.dir.join("_delta_log/_last_vacuum_info")).unwrap();
    assert_eq!(body, "{}");
    assert_eq!(f.block_on(read_last_info(&f.engine)).unwrap(), None);
    f.write("_delta_log/_last_vacuum_info", "{\"latestCommitVersion");
    assert_eq!(f.block_on(read_last_info(&f.engine)).unwrap(), None);
}

#[test]
fn a_failed_write_is_swallowed() {
    let f = Fixture::new();
    // The name is a non-empty directory, so the put fails; the run goes on.
    f.write("_delta_log/_last_vacuum_info/x", "x");
    f.block_on(write_last_info(&f.engine, Some(1))).unwrap();
    assert!(f.dir.join("_delta_log/_last_vacuum_info/x").is_file());
}
