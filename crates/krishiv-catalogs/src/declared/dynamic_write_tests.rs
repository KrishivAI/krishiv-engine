// SPDX-License-Identifier: Apache-2.0
//! Streaming queries whose rows name their Iceberg table (`format("iceberg")` with `dynamicTableColumn`), over
//! the loopback REST catalog of `write_tests`: every row once in the table it names, also after a restart; a
//! table that is not there; an older writer token; the refusals of a start.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test helpers")]

use std::path::Path;
use std::time::{Duration, Instant};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::stream::StreamingQuery;
use krishiv_session::{DataFrame, Session};

use super::read_tests::rows;
use super::stream_write_tests::{BEFORE, assert_ended_by, data_files, session, ticks};
use super::write_tests::{catalog, catalog_of_two};

/// The options of a write into the tables of `lake.db` that are there already.
const EXISTING: [(&str, &str); 4] = [
    ("dynamicTableColumn", "target"),
    ("dynamicNamespace", "lake.db"),
    ("dynamicCreateTables", "false"),
    ("dynamicEvolve", "none"),
];

/// Every value as a row of the table that `target`, an expression over it, names.
fn routed(s: &Session, target: &str) -> DataFrame {
    let target = format!("{target} AS target");
    ticks(s)
        .select_expr([
            target.as_str(),
            "coalesce(value, 0L) + 100 AS id",
            "concat('n', value) AS name",
        ])
        .unwrap()
}

/// Starts `df` from the checkpoint location `at`.
fn start(
    df: &DataFrame,
    at: &Path,
    mode: &str,
    options: &[(&str, &str)],
) -> Result<StreamingQuery, KrishivError> {
    let writer = df
        .write_stream()
        .format("iceberg")
        .output_mode(mode)
        .option("checkpointLocation", at.to_str().unwrap())
        .options(options.iter().copied());
    block_on(writer.start())
}

/// The rows that queries added to `lake.db.<table>`, once there are `n` or more.
fn added(s: &Session, query: Option<&StreamingQuery>, table: &str, n: usize) -> Vec<(i64, String)> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut found = rows(s, &format!("SELECT id, name FROM lake.db.{table}"));
        found.retain(|(id, _)| *id >= 100);
        if found.len() >= n {
            found.sort();
            return found;
        }
        if let Some(query) = query {
            assert!(query.is_active(), "{:?}", query.exception());
        }
        assert!(Instant::now() < deadline, "no {n} rows: {found:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `found` is every second value from `first`, each once and none left out.
fn assert_every_second(found: &[(i64, String)], first: i64) {
    let expected: Vec<(i64, String)> = (first..)
        .step_by(2)
        .take(found.len())
        .map(|v| (v + 100, format!("n{v}")))
        .collect();
    assert_eq!(found, expected);
}

#[test]
fn each_row_is_once_in_the_table_it_names_also_after_a_restart() {
    const TARGET: &str = "CASE WHEN value % 2 = 0 THEN 't' ELSE 'u' END";
    let (t, u) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let checkpoint = tempfile::tempdir().unwrap();
    let server = catalog_of_two(
        &write_table(t.path()).unwrap(),
        &write_table(u.path()).unwrap(),
    );
    let mut seen = (0, 0);
    for _ in 0..2 {
        let s = session(&server, true);
        let df = routed(&s, TARGET);
        let query = start(&df, checkpoint.path(), "append", &EXISTING).unwrap();
        added(&s, Some(&query), "t", seen.0 + 6);
        added(&s, Some(&query), "u", seen.1 + 6);
        block_on(query.stop()).unwrap();
        assert!(query.exception().is_none(), "{:?}", query.exception());
        let (even, odd) = (added(&s, None, "t", 1), added(&s, None, "u", 1));
        assert_every_second(&even, 0);
        assert_every_second(&odd, 1);
        seen = (even.len(), odd.len());
    }
    let s = session(&server, true);
    let all = rows(&s, "SELECT id, name FROM lake.db.t");
    assert_eq!(all.len(), seen.0 + BEFORE.len());
}

/// The sink may not make the table, and the default for rows without one is to fail.
#[test]
fn a_row_for_a_missing_table_ends_the_query() {
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let s = session(&server, true);
    let mut options = EXISTING.to_vec();
    options.push(("onTableError", "fail"));
    let query = start(
        &routed(&s, "'missing'"),
        checkpoint.path(),
        "append",
        &options,
    )
    .unwrap();
    assert_ended_by(&query, "missing");
}

/// As for one table: the second deployment has its own checkpoint, and the table knows the token.
#[test]
fn a_deployment_with_an_older_token_is_refused_by_the_tables_it_names() {
    let lake = tempfile::tempdir().unwrap();
    let (newer, older) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let deployed = |token: &str| {
        let s = session(&server, true);
        s.conf().set("krishiv.stream.writerScope", "pipe").unwrap();
        s.conf().set("krishiv.stream.writerToken", token).unwrap();
        s
    };
    let s = deployed("5");
    let query = start(&routed(&s, "'t'"), newer.path(), "append", &EXISTING).unwrap();
    added(&s, Some(&query), "t", 3);
    block_on(query.stop()).unwrap();
    let written = added(&s, None, "t", 3);

    let s = deployed("4");
    let query = start(&routed(&s, "'t'"), older.path(), "append", &EXISTING).unwrap();
    assert_ended_by(
        &query,
        "it has the writer token 4, and the table has already seen 5",
    );
    assert_eq!(added(&s, None, "t", 3), written);
}

/// What a case changes: the options added to or replacing those of `EXISTING`, the mode, the class.
type Refused<'a> = (&'a [(&'a str, &'a str)], &'a str, &'a str);

#[test]
fn a_start_that_cannot_write_is_refused_and_writes_nothing() {
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let before = data_files(lake.path());
    let (server, _state) = catalog(&table, &[]);
    let s = session(&server, true);
    let unsupported = "KRISHIV_UNSUPPORTED_FEATURE";
    let cases: [Refused<'_>; 4] = [
        (&[("dynamicNamespace", "nowhere.db")], "append", unsupported),
        (&[("path", "/somewhere")], "append", unsupported),
        (
            &[("dynamicCreateTables", "perhaps")],
            "append",
            "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
        ),
        (
            &[],
            "update",
            "STREAMING_OUTPUT_MODE.UNSUPPORTED_DATASOURCE",
        ),
    ];
    let df = routed(&s, "'t'");
    for (changed, mode, class) in cases {
        let mut options = EXISTING.to_vec();
        options.extend(changed);
        match start(&df, checkpoint.path(), mode, &options) {
            Ok(_) => panic!("started: {changed:?} {mode}"),
            Err(e) => assert_eq!(e.error_class().name(), class, "{e}"),
        }
    }
    let read_only = session(&server, false);
    let df = routed(&read_only, "'t'");
    match start(&df, checkpoint.path(), "append", &EXISTING) {
        Ok(_) => panic!("a read-only catalog was written"),
        Err(e) => assert_eq!(e.error_class().name(), unsupported, "{e}"),
    }
    assert_eq!(data_files(lake.path()), before);
}
