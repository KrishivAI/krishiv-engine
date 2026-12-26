// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the partition commands.

use super::paths::unescape_path_name;
use super::*;

fn run(s: &Session, sql: &str) {
    futures::executor::block_on(async { s.sql(sql).await?.collect().await })
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn name() -> crate::table_commands::TableName {
    crate::table_commands::TableName {
        namespace: "default".to_owned(),
        name: "r".to_owned(),
        written: "`r`".to_owned(),
        bare: true,
        session_view: false,
    }
}

fn spec(p: &str) -> Vec<(String, String)> {
    vec![("p".to_owned(), p.to_owned())]
}

/// A RENAME PARTITION waits for a write into its table that holds the table's partition lock (an INSERT holds
/// it from its write to its partition registration), then runs; a write into another table does not hold it.
#[test]
fn a_rename_waits_for_a_write_in_progress() {
    let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
    let s = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().to_str().unwrap_or_default(),
        )
        .build()
        .unwrap_or_else(|e| panic!("{e}"));
    run(
        &s,
        "create table r (a int, p int) using parquet partitioned by (p)",
    );
    run(&s, "insert into r values (1, 1)");
    run(
        &s,
        "create table o (a int, p int) using parquet partitioned by (p)",
    );
    run(&s, "insert into o values (1, 1)");
    let store = Arc::clone(&s.state.catalog.store);
    let location = |t: &str| {
        store
            .table("default", t)
            .unwrap_or_else(|| panic!("no table {t}"))
            .location
            .clone()
    };
    let renamed = |p: &str| {
        store
            .table("default", "r")
            .is_some_and(|t| find_partition(&t, &spec(p)).is_some())
    };
    // A write held on another table never holds a rename back.
    let other = futures::executor::block_on(store.partition_write(&location("o")));
    run(
        &s,
        "alter table r partition (p=1) rename to partition (p=2)",
    );
    drop(other);
    run(
        &s,
        "alter table r partition (p=2) rename to partition (p=1)",
    );
    let write = futures::executor::block_on(store.partition_write(&location("r")));
    std::thread::scope(|scope| {
        let rename = scope.spawn(|| {
            run(
                &s,
                "alter table r partition (p=1) rename to partition (p=5)",
            );
        });
        // Without the lock the rename is done well inside this (milliseconds); with it, it waits.
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert!(
            renamed("1") && !renamed("5"),
            "the rename ran during the write"
        );
        drop(write);
        rename
            .join()
            .unwrap_or_else(|_| panic!("the rename panicked"));
    });
    assert!(renamed("5") && !renamed("1"));
}

/// A rename's catalog swap goes against the entry as it is now: a concurrent change of another part of it is
/// kept, and a dropped table or a partition taken meanwhile refuses the swap (the rename then moves back).
#[test]
fn a_rename_swaps_against_a_fresh_entry() {
    let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
    let s = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().to_str().unwrap_or_default(),
        )
        .build()
        .unwrap_or_else(|e| panic!("{e}"));
    run(
        &s,
        "create table r (a int, p int) using parquet partitioned by (p)",
    );
    run(&s, "insert into r values (1, 1)");
    let store = &s.state.catalog.store;
    let old = store
        .table("default", "r")
        .unwrap_or_else(|| panic!("no table"));
    let source = find_partition(&old, &spec("1"))
        .unwrap_or_else(|| panic!("no partition"))
        .location
        .clone();
    let target = partition_path(&old.location, &spec("5"));
    // A concurrent SET TBLPROPERTIES replaced the entry after the rename read it.
    run(&s, "alter table r set tblproperties ('k' = 'v')");
    assert!(matches!(
        s.swap_renamed(&old, &name(), &spec("1"), &source, &spec("5"), &target),
        Swap::Done
    ));
    let now = store
        .table("default", "r")
        .unwrap_or_else(|| panic!("no table"));
    assert_eq!(now.properties.get("k").map(String::as_str), Some("v"));
    assert!(find_partition(&now, &spec("5")).is_some_and(|p| p.location == target));
    assert!(find_partition(&now, &spec("1")).is_none());
    // The partition is gone under the old spec: nothing to swap.
    assert!(matches!(
        s.swap_renamed(&old, &name(), &spec("1"), &source, &spec("6"), &target),
        Swap::Lost
    ));
    // A partition taken meanwhile.
    run(&s, "alter table r add partition (p=7)");
    let t5 = partition_path(&old.location, &spec("5"));
    assert!(matches!(
        s.swap_renamed(&now, &name(), &spec("5"), &t5, &spec("7"), &target),
        Swap::Lost
    ));
    // A dropped table, then one made again under the name: neither is the statement's table.
    run(&s, "drop table r");
    assert!(matches!(
        s.swap_renamed(&now, &name(), &spec("5"), &t5, &spec("8"), &target),
        Swap::Gone
    ));
    assert!(s.fresh_entry(&now, &name()).is_err());
    run(
        &s,
        "create table r (a int, p int) using parquet partitioned by (p)",
    );
    let again = store
        .table("default", "r")
        .unwrap_or_else(|| panic!("no table"));
    assert!(s.fresh_entry(&again, &name()).is_ok());
    if again.created_ms != now.created_ms {
        assert!(s.fresh_entry(&now, &name()).is_err());
    }
}

#[test]
fn path_names_round_trip() {
    assert_eq!(
        unescape_path_name("2018-11-17 13%3A33%3A33"),
        "2018-11-17 13:33:33"
    );
    assert_eq!(unescape_path_name("a%2"), "a%2");
    assert_eq!(unescape_path_name("%zz"), "%zz");
    assert_eq!(escape_path_name("a:b"), "a%3Ab");
    assert_eq!(
        partition_name(&[
            ("c".to_owned(), "U/s".to_owned()),
            ("d".to_owned(), "1".to_owned())
        ]),
        "c=U%2Fs/d=1"
    );
    assert_eq!(
        spec_text(&[
            ("c".to_owned(), "Us".to_owned()),
            ("d".to_owned(), "2".to_owned())
        ]),
        "PARTITION (`c` = Us, `d` = 2)"
    );
}
