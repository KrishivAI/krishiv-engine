// SPDX-License-Identifier: Apache-2.0
//! `DataFrame::loader_frame`: which frames the ML data loader opens (ADR 0081). A folder of plain
//! Parquet files gives its row groups with their row counts; the files of a Delta or Iceberg table
//! read by path, a query the loader does not read and a reader whose rows a policy filters are
//! refused.
#![cfg(test)]
use std::path::Path;
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::StreamExt as _;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_exec::loader::read_hashes;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion, RowColumnPolicy};
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{
    AccessDecision, AccessPolicy, AllowAll, CancelReason, DataFrame, EngineRuntime, Principal,
    PrincipalKind, Privilege, Securable, Session,
};

const UNSUPPORTED: &str = "KRISHIV_UNSUPPORTED_FEATURE";

/// Every read is allowed with a row and column policy.
struct FilteredReads;

impl AccessPolicy for FilteredReads {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = if privilege == Privilege::Select {
            AccessDecision::AllowWith(RowColumnPolicy::default())
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

fn session() -> Session {
    Session::builder().build().unwrap()
}

/// Writes ten rows (`id` 0 to 9) as one Parquet file in `dir`.
fn write(s: &Session, dir: &Path) {
    let rows = block_on(s.sql("SELECT id FROM range(0, 10, 1, 1)")).unwrap();
    block_on(rows.write().parquet(dir.to_str().unwrap())).unwrap();
}

fn read(s: &Session, dir: &Path) -> DataFrame {
    s.read().parquet([dir.to_str().unwrap()])
}

/// The condition and message `df` is refused with.
fn refusal(df: &DataFrame) -> (String, String) {
    match block_on(df.loader_frame()) {
        Ok(_) => ("OK".to_owned(), String::new()),
        Err(e) => (e.error_class().name().to_owned(), e.to_string()),
    }
}

/// Creates an empty file `name` below `dir`.
fn touch(dir: &Path, name: &str) {
    let path = dir.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, "").unwrap();
}

#[test]
fn a_parquet_folder_opens_with_its_row_groups_counted() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = session();
    write(&s, &dir);

    let frame = block_on(read(&s, &dir).loader_frame()).unwrap();
    assert_eq!(frame.files().len(), 1);
    assert_eq!(frame.schema().field(0).name(), "id");
    let units = block_on(frame.units(false, 1)).unwrap();
    let rows: Vec<_> = units.iter().map(|u| (u.group_rows, u.size.rows)).collect();
    assert_eq!(rows, [(10, 10)]);

    // A filter's rows are counted by running the query.
    let few = block_on(
        read(&s, &dir)
            .filter_expr("id >= 7")
            .unwrap()
            .loader_frame(),
    )
    .unwrap();
    let units = block_on(few.units(true, 1)).unwrap();
    let rows: Vec<_> = units.iter().map(|u| (u.group_rows, u.size.rows)).collect();
    assert_eq!(rows, [(10, 3)]);
}

#[test]
fn the_files_of_a_delta_or_iceberg_table_are_refused() {
    // (the marker file, whether it lies in the folder read or in the one above, the lake named)
    let cases = [
        ("_delta_log/00000000000000000000.json", false, "Delta"),
        ("_delta_log/00000000000000000000.json", true, "Delta"),
        ("metadata/v1.metadata.json", false, "Iceberg"),
        ("metadata/v1.metadata.json", true, "Iceberg"),
    ];
    for (marker, above, lake) in cases {
        let tmp = tempfile::tempdir().unwrap();
        let table = tmp.path().join("table");
        let dir = table.join("data");
        let s = session();
        write(&s, &dir);
        touch(if above { &table } else { &dir }, marker);
        let (class, message) = refusal(&read(&s, &dir));
        assert_eq!(class, UNSUPPORTED, "{marker} above: {above}");
        assert!(
            message.contains(&format!("the files of a {lake} table")),
            "{message}"
        );
    }
}

/// The folders above the allowed roots are not the session's to list: the search for a lake
/// marker stops there. A marker inside them that links out is still refused.
#[cfg(unix)]
#[test]
fn a_session_confined_to_allowed_roots_opens_its_folder() {
    let tmp = tempfile::tempdir().unwrap();
    let (allowed, outside) = (tmp.path().join("allowed"), tmp.path().join("outside"));
    std::fs::create_dir(&allowed).unwrap();
    std::fs::create_dir(&outside).unwrap();
    let s = Session::builder()
        .config("krishiv.io.local.allowedRoots", allowed.to_str().unwrap())
        .build()
        .unwrap();
    let dir = allowed.join("t");
    write(&s, &dir);
    assert_eq!(refusal(&read(&s, &dir)).0, "OK");
    std::os::unix::fs::symlink(&outside, dir.join("_delta_log")).unwrap();
    assert_eq!(
        refusal(&read(&s, &dir)).0,
        "KRISHIV_INSUFFICIENT_PERMISSIONS"
    );
}

#[test]
fn a_marker_above_a_refused_folder_is_still_found() {
    let tmp = tempfile::tempdir().unwrap();
    let table = tmp.path().join("t");
    let (data, metadata) = (table.join("data/partition"), table.join("metadata"));
    write(&session(), &data);
    touch(&table, "metadata/v1.metadata.json");
    // Neither `t/data` nor `t` is allowed, only a folder under each.
    let roots = format!("{},{}", data.display(), metadata.display());
    let s = Session::builder()
        .config("krishiv.io.local.allowedRoots", &roots)
        .build()
        .unwrap();
    let file = std::fs::read_dir(&data)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|x| x == "parquet"))
        .unwrap();
    let (class, message) = refusal(&read(&s, &file));
    assert_eq!(class, UNSUPPORTED, "{message}");
    assert!(message.contains("Iceberg"), "{message}");
}

#[test]
fn a_table_whose_data_and_metadata_are_allowed_one_by_one_is_still_found() {
    let tmp = tempfile::tempdir().unwrap();
    let table = tmp.path().join("t");
    let (data, metadata) = (table.join("data"), table.join("metadata"));
    write(&session(), &data);
    touch(&table, "metadata/v1.metadata.json");
    let roots = format!("{},{}", data.display(), metadata.display());
    let s = Session::builder()
        .config("krishiv.io.local.allowedRoots", &roots)
        .build()
        .unwrap();
    // One data file: a read of the folder is already refused, for the folder above it.
    let file = std::fs::read_dir(&data)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|x| x == "parquet"))
        .unwrap();
    let (class, message) = refusal(&read(&s, &file));
    assert_eq!(class, UNSUPPORTED, "{message}");
    assert!(message.contains("Iceberg"), "{message}");
}

#[test]
fn a_folder_that_only_looks_like_a_lake_table_opens() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = session();
    write(&s, &dir);
    // Another table beside it, and a `metadata` folder of something else.
    touch(tmp.path(), "other/_delta_log/00000000000000000000.json");
    touch(tmp.path(), "metadata/notes.json");
    assert_eq!(refusal(&read(&s, &dir)).0, "OK");
}

#[test]
fn a_query_of_more_than_one_row_per_row_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = session();
    write(&s, &dir);
    let df = read(&s, &dir);
    assert_eq!(refusal(&df.limit(3)).0, UNSUPPORTED);
    assert_eq!(refusal(&df.distinct()).0, UNSUPPORTED);
}

#[test]
fn a_reader_with_a_row_or_column_policy_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    write(&session(), &dir);
    let filtered = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(FilteredReads))
        .build()
        .unwrap();
    assert_eq!(refusal(&read(&filtered, &dir)).0, UNSUPPORTED);
}

/// The read hashes of `df`, for a table written as `table` in the plan.
fn hashes(df: &DataFrame, table: &str, schema: &str) -> Vec<(u32, String)> {
    let frame = block_on(df.loader_frame()).unwrap();
    read_hashes(frame.analyzed(), table, schema)
        .into_iter()
        .map(|h| (h.version, h.hash))
        .collect()
}

/// Writes the rows of `query` as Parquet in `dir` and reads them back.
fn table(s: &Session, dir: &Path, query: &str) -> DataFrame {
    let rows = block_on(s.sql(query)).unwrap();
    block_on(rows.write().parquet(dir.to_str().unwrap())).unwrap();
    read(s, dir)
}

#[test]
fn the_read_hash_covers_what_the_query_reads() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    let make = |name: &str, columns: &str| {
        let query = format!("SELECT {columns} FROM range(0, 10, 1, 1)");
        table(&s, &tmp.path().join(name), &query)
    };
    let ab = make("ab", "id AS a, id + 1 AS b, id + 2 AS c");
    let query = |df: &DataFrame, expr: &str| df.select_expr([expr]).unwrap();
    let base = hashes(&query(&ab, "abs(a) AS x"), "t", "schema");
    assert!(!base.is_empty());

    // The same facts: the query again, its name in capitals, the table's
    // columns in another order, and a column nothing reads.
    let moved = make("moved", "id + 2 AS c, id + 1 AS b, id AS a");
    let more = make("more", "id AS a, id + 1 AS b, id + 2 AS c, 'z' AS d");
    for (what, df) in [
        ("again", query(&ab, "abs(a) AS x")),
        ("capitals", query(&ab, "ABS(a) AS x")),
        ("columns moved", query(&moved, "abs(a) AS x")),
        ("a column added", query(&more, "abs(a) AS x")),
    ] {
        assert_eq!(hashes(&df, "t", "schema"), base, "{what}");
    }

    // One fact changed at a time.
    let typed = make("typed", "CAST(id AS INT) AS a, id + 1 AS b, id + 2 AS c");
    let same = query(&ab, "abs(a) AS x");
    for (what, got) in [
        ("table", hashes(&same, "u", "schema")),
        ("output schema", hashes(&same, "t", "other")),
        ("column", hashes(&query(&ab, "abs(b) AS x"), "t", "schema")),
        ("type", hashes(&query(&typed, "abs(a) AS x"), "t", "schema")),
        (
            "function",
            hashes(&query(&ab, "negative(a) AS x"), "t", "schema"),
        ),
        (
            "column of the filter",
            hashes(
                &query(&ab.filter_expr("b > 3").unwrap(), "abs(a) AS x"),
                "t",
                "schema",
            ),
        ),
    ] {
        assert_eq!(got.len(), base.len(), "{what}");
        assert!(got.iter().zip(&base).all(|(g, b)| g != b), "{what}");
    }
}

/// Every row the loader reads of `df`, unit by unit.
fn rows(df: &DataFrame) -> Vec<RecordBatch> {
    let frame = block_on(df.loader_frame()).unwrap();
    let units = block_on(frame.units(true, 2)).unwrap();
    let reader = frame.reader();
    units
        .iter()
        .flat_map(|unit| block_on(reader.read(unit).collect::<Vec<_>>()))
        .map(Result::unwrap)
        .collect()
}

/// A plan is made on one machine and read on others: neither the rows nor what
/// the plan stores may depend on the session time zone. The table's times are
/// around the hour New York skips.
#[test]
fn accepted_casts_and_functions_ignore_the_time_zone() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    table(
        &session(),
        &dir,
        "SELECT id, date_add(DATE'2024-03-08', CAST(id AS INT)) AS d, \
         TIMESTAMP_NTZ'2024-03-10 02:30:00' AS n, \
         CAST(date_add(DATE'2024-03-08', CAST(id AS INT)) AS STRING) AS s, \
         id * 1.5D AS x FROM range(0, 10, 1, 1)",
    );
    let in_zone = |zone: &str| {
        let s = Session::builder()
            .config("spark.sql.session.timeZone", zone)
            .build()
            .unwrap();
        let df = read(&s, &dir);
        for refused in [
            "CAST(d AS TIMESTAMP)",
            "CAST(n AS TIMESTAMP)",
            "CAST(s AS TIMESTAMP)",
        ] {
            let df = df.select_expr([refused]).unwrap();
            assert_eq!(refusal(&df).0, UNSUPPORTED, "{refused} in {zone}");
        }
        let df = df
            .filter_expr("d >= DATE'2024-03-09' AND n < TIMESTAMP_NTZ'2024-03-10 03:00:00'")
            .unwrap()
            .select_expr([
                "id",
                "CAST(d AS STRING) AS d_text",
                "CAST(d AS TIMESTAMP_NTZ) AS d_ntz",
                "CAST(n AS STRING) AS n_text",
                "CAST(n AS DATE) AS n_date",
                "CAST(s AS DATE) AS s_date",
                "CAST(x AS STRING) AS x_text",
                "CAST(x AS INT) AS x_int",
                "upper(concat(s, '-', CAST(id AS STRING))) AS joined",
                "coalesce(CAST(n AS DATE), d) AS either",
                "abs(x) AS size",
            ])
            .unwrap();
        let settings = block_on(df.loader_frame()).unwrap().settings().clone();
        (rows(&df), settings, hashes(&df, "t", "schema"))
    };
    let utc = in_zone("UTC");
    assert_eq!(utc.0.iter().map(RecordBatch::num_rows).sum::<usize>(), 9);
    for zone in ["America/New_York", "Asia/Kolkata", "Pacific/Kiritimati"] {
        assert_eq!(in_zone(zone), utc, "{zone}");
    }
}

#[test]
fn a_frame_over_a_definer_view_is_refused_to_its_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let engine = EngineRuntime::builder().build().unwrap();
    let grants = Grants::new(Arc::new(MemoryGrantStore::new()));
    let session = |name: &str, admin: bool| {
        let policy = Arc::new(GrantsPolicy::new(
            Arc::clone(&grants),
            Arc::new(AllowAll),
            admin,
        ));
        Session::builder()
            .runtime(Arc::clone(&engine))
            .principal(Principal::new(name, PrincipalKind::User))
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .grants(policy)
            .build()
            .unwrap()
    };
    let ok = |s: &Session, sql: &str| {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    };
    let root = session("root", true);
    let dir = tmp.path().join("t");
    ok(
        &root,
        &format!(
            "CREATE TABLE t USING parquet LOCATION '{}' AS SELECT 1 AS a",
            dir.display()
        ),
    );
    ok(
        &root,
        "CREATE VIEW dv SQL SECURITY DEFINER AS SELECT a FROM t",
    );
    ok(&root, "GRANT SELECT ON VIEW dv TO user:bob");
    let bob = session("bob", false);
    assert_eq!(
        refusal(&bob.table("dv")).0,
        "KRISHIV_INSUFFICIENT_PERMISSIONS"
    );
}

#[test]
fn a_loader_may_not_read_after_its_session_closed_or_was_drained() {
    let runtime = EngineRuntime::builder().build().unwrap();
    let open = || {
        Session::builder()
            .runtime(Arc::clone(&runtime))
            .build()
            .unwrap()
    };
    let (closed, drained) = (open(), open());
    assert!(closed.check_loader_read().is_ok());
    closed.close();
    let e = closed.check_loader_read().unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_HANDLE.SESSION_CLOSED");

    runtime.set_draining(true);
    assert!(drained.check_loader_read().is_ok(), "running reads finish");
    runtime.cancel_all(CancelReason::Drain);
    let e = drained.check_loader_read().unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_SERVER_DRAINING");
    runtime.set_draining(false);
    assert!(drained.check_loader_read().is_ok());
}

#[tokio::test]
async fn a_waiting_loader_read_is_dropped_when_its_session_closes() {
    let session = Session::builder().build().unwrap();
    let other = session.clone();
    let closer = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        other.close();
    });
    let e = session
        .loader_read(std::future::pending::<Result<(), KrishivError>>())
        .await
        .unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_HANDLE.SESSION_CLOSED");
    closer.await.unwrap();
    // A batch requested after `close` is refused before it is read.
    let e = session
        .loader_read(async { Ok::<_, KrishivError>(()) })
        .await
        .unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_HANDLE.SESSION_CLOSED");
}
