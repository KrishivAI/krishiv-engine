// SPDX-License-Identifier: Apache-2.0
//! Tests of the sink's progress metrics.

use super::*;

fn waiting(table: &str, since_ms: u64) -> Waiting {
    Waiting {
        table: table.to_owned(),
        uuid: format!("uuid of {table}"),
        branch: "main".to_owned(),
        since_ms,
        error: format!("{table} is down"),
    }
}

fn pairs(waiting: &[Waiting]) -> Vec<(String, String)> {
    metrics(waiting).into_iter().collect()
}

fn pair(name: &str, value: &str) -> (String, String) {
    (name.to_owned(), value.to_owned())
}

#[test]
fn without_deferred_tables_only_the_count_is_reported() {
    assert_eq!(pairs(&[]), [pair("deferredTables", "0")]);
}

#[test]
fn the_oldest_table_is_named_with_its_error() {
    let expected = [
        pair("deferredTables", "2"),
        pair("oldestDeferredError", "lake.b is down"),
        pair("oldestDeferredSinceMs", "1000"),
        pair("oldestDeferredTable", "lake.b"),
    ];
    let waiting = [waiting("lake.a", 2000), waiting("lake.b", 1000)];
    assert_eq!(pairs(&waiting), expected);
}
