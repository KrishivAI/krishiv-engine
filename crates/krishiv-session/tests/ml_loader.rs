// SPDX-License-Identifier: Apache-2.0
//! `DataFrame::loader_frame`: which frames the ML data loader opens (ADR 0081). A folder of plain
//! Parquet files gives its row groups with their row counts; the files of a Delta or Iceberg table
//! read by path, a query the loader does not read and a reader whose rows a policy filters are
//! refused.
#![cfg(test)]
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Float32Type, Float64Type, Int64Type};
use arrow_array::{Array as _, ArrayRef, FixedSizeListArray, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field};
use futures::StreamExt as _;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_exec::loader::{
    EpochEnd, MemoryBound, OrderSettings, RankShape, UnitSize, read_hashes,
};
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion, RowColumnPolicy};
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{
    AccessDecision, AccessPolicy, AllowAll, DataFrame, EngineRuntime, ExplainMode, Principal,
    PrincipalKind, Privilege, Securable, Session,
};
use parquet::arrow::ArrowWriter;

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

/// The files of `dir` as [`read`] gives them, and with `mergeSchema`.
fn plain_and_merged(s: &Session, dir: &Path) -> [DataFrame; 2] {
    let merged = s.read().option("mergeSchema", "true");
    [read(s, dir), merged.parquet([dir.to_str().unwrap()])]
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

/// A partition the filter excludes is never read, so a file in it whose column does not fit the
/// table's type does not stop the plan.
#[test]
fn a_file_of_an_excluded_partition_need_not_fit_the_table() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = session();
    for (part, query) in [
        ("p=1", "SELECT id FROM range(0, 10, 1, 1)"),
        (
            "p=2",
            "SELECT concat('x', id) AS id FROM range(0, 10, 1, 1)",
        ),
    ] {
        let part = dir.join(part);
        let rows = block_on(s.sql(query)).unwrap();
        block_on(rows.write().parquet(part.to_str().unwrap())).unwrap();
    }
    let units = |filter: &str| {
        let reader = s.read().schema_ddl("id BIGINT, p INT").unwrap();
        let df = reader.parquet([dir.to_str().unwrap()]);
        let frame = block_on(df.filter_expr(filter).unwrap().loader_frame()).unwrap();
        block_on(frame.units(true, 2))
    };
    let first = units("p = 1").unwrap();
    assert_eq!(first.iter().map(|u| u.size.rows).sum::<u64>(), 10);
    // The file is one a read of its partition refuses.
    assert!(units("p = 2").is_err());
}

#[test]
fn the_memory_limit_is_the_smaller_of_the_process_and_the_session() {
    const MIB: u64 = 1 << 20;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    write(&session(), &dir);
    let limits = |settings: &[(&str, &str)]| {
        let mut builder = Session::builder();
        for (key, value) in settings {
            builder = builder.config(*key, *value);
        }
        let frame = block_on(read(&builder.build().unwrap(), &dir).loader_frame()).unwrap();
        (
            frame.memory_limit(1).unwrap(),
            frame.memory_limit(4).unwrap(),
            frame.memory_limit_is_set(),
        )
    };
    let process = ("krishiv.memory.limit", "256m");
    // A small machine or container lowers it. It is one process's: the ranks do not divide it.
    let (own, four, set) = limits(&[process]);
    assert!(own <= 256 * MIB && set);
    assert_eq!(four, own);
    let session = ("krishiv.session.memoryLimit", "64m");
    let least = own.min(64 * MIB);
    assert_eq!(limits(&[process, session]), (least, least, true));
    // The default is the machine's, divided by its ranks; the session's limit still holds.
    let (one, four, set) = limits(&[]);
    assert!(!set);
    assert_eq!(four, one / 4);
    let session_of = |limit: u64| limit.min(64 * MIB);
    assert_eq!(
        limits(&[session]),
        (session_of(one), session_of(four), false)
    );
}

#[test]
fn a_small_session_limit_lowers_the_decode_threads_and_refuses_a_large_window() {
    const MIB: u64 = 1 << 20;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    write(&session(), &dir);
    let units = [UnitSize {
        rows: 1000,
        bytes: MIB,
        decoded_bytes: 8 * MIB,
    }; 16];
    let order = OrderSettings {
        global_batch: 10,
        lanes: 1,
        window_units: 2,
        seed: 0,
        shuffle: true,
        epoch_end: EpochEnd::default(),
    };
    let rank = RankShape {
        ranks: 1,
        decode_threads: 8,
        prefetch_batches: 2,
    };
    // Two windows of 2 MiB, then 8 MiB for each thread.
    let fit = |session_limit: Option<&str>| {
        let mut builder = Session::builder().config("krishiv.memory.limit", "256m");
        if let Some(limit) = session_limit {
            builder = builder.config("krishiv.session.memoryLimit", limit);
        }
        let frame = block_on(read(&builder.build().unwrap(), &dir).loader_frame()).unwrap();
        MemoryBound::fit(&units, &order, &rank, frame.memory_limit(1).unwrap())
            .map(|(threads, _)| threads)
    };
    assert_eq!(fit(None).unwrap(), 8);
    assert_eq!(fit(Some("32m")).unwrap(), 3);
    let refused = fit(Some("8m")).unwrap_err().to_string();
    assert!(refused.contains("KRISHIV_ML_LOADER.MEMORY"), "{refused}");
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
fn a_definer_view_opens_only_for_a_reader_of_its_sources() {
    let tmp = tempfile::tempdir().unwrap();
    let rt = EngineRuntime::builder()
        .config(
            "spark.sql.warehouse.dir",
            tmp.path().join("wh").to_str().unwrap(),
        )
        .build()
        .unwrap();
    let grants = Grants::new(Arc::new(MemoryGrantStore::new()));
    let user = |name: &str, admin: bool| {
        let policy = Arc::new(GrantsPolicy::new(
            Arc::clone(&grants),
            Arc::new(AllowAll),
            admin,
        ));
        Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new(name, PrincipalKind::User))
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .grants(policy)
            .build()
            .unwrap()
    };
    let (root, bob) = (user("root", true), user("bob", false));
    for sql in [
        "CREATE TABLE t (id BIGINT) USING parquet",
        "INSERT INTO t VALUES (1)",
        "CREATE VIEW dv SQL SECURITY DEFINER AS SELECT id FROM t",
        "GRANT SELECT ON VIEW dv TO user:bob",
        "CREATE TABLE n (s STRUCT<inner_name: BIGINT>) USING parquet",
        "CREATE VIEW unread SQL SECURITY DEFINER AS SELECT CAST(s AS STRING) AS c FROM n",
        "GRANT SELECT ON VIEW unread TO user:bob",
        "GRANT USAGE ON SCHEMA default TO user:bob",
    ] {
        block_on(async { root.sql(sql).await?.collect().await }).unwrap();
    }
    let view = || block_on(bob.sql("SELECT id FROM dv")).unwrap();
    // A query the loader does not read: the refusal describes the view's text.
    let unread = || block_on(bob.sql("SELECT c FROM unread")).unwrap();
    assert_eq!(refusal(&view()).0, "KRISHIV_INSUFFICIENT_PERMISSIONS");
    let (class, text) = refusal(&unread());
    assert_eq!(class, "KRISHIV_INSUFFICIENT_PERMISSIONS", "{text}");
    assert!(!text.contains("inner_name"), "{text}");
    for table in ["t", "n"] {
        let sql = format!("GRANT SELECT ON TABLE {table} TO user:bob");
        block_on(async { root.sql(&sql).await?.collect().await }).unwrap();
    }
    assert_eq!(refusal(&view()).0, "OK");
    let (class, text) = refusal(&unread());
    assert_eq!(class, UNSUPPORTED, "{text}");
    assert!(text.contains("inner_name"), "{text}");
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
    let column = |name: &str| -> Vec<String> {
        utc.0
            .iter()
            .flat_map(|b| {
                let text = arrow_cast::cast(
                    b.column_by_name(name).unwrap(),
                    &arrow_schema::DataType::Utf8,
                )
                .unwrap();
                let text = text.as_string::<i32>();
                (0..text.len())
                    .map(|i| text.value(i).to_owned())
                    .collect::<Vec<_>>()
            })
            .collect()
    };
    // The expected values are Spark's casts and functions of the written rows, worked by hand:
    // ids 1 to 9 pass the filter, `d` is 2024-03-08 plus the id and `x` is the id times 1.5.
    let days: Vec<String> = (9..=17).map(|d| format!("2024-03-{d:02}")).collect();
    for name in ["d_text", "s_date", "either"] {
        let expected = if name == "either" {
            vec!["2024-03-10".to_owned(); 9]
        } else {
            days.clone()
        };
        assert_eq!(column(name), expected, "{name}");
    }
    let x = [
        "1.5", "3.0", "4.5", "6.0", "7.5", "9.0", "10.5", "12.0", "13.5",
    ];
    assert_eq!(column("x_text"), x);
    assert_eq!(column("size"), x);
    assert_eq!(column("n_date"), vec!["2024-03-10"; 9]);
    let wall: Vec<String> = column("n_text");
    assert_eq!(wall, vec!["2024-03-10 02:30:00"; 9]);
    let midnights: Vec<String> = days.iter().map(|d| format!("{d}T00:00:00")).collect();
    assert_eq!(column("d_ntz"), midnights);
    assert_eq!(
        column("x_int"),
        ["1", "3", "4", "6", "7", "9", "10", "12", "13"]
    );
    let joined: Vec<String> = days
        .iter()
        .zip(1..)
        .map(|(d, id)| format!("{d}-{id}"))
        .collect();
    assert_eq!(column("joined"), joined);
    for zone in ["America/New_York", "Asia/Kolkata", "Pacific/Kiritimati"] {
        assert_eq!(in_zone(zone), utc, "{zone}");
    }
}

/// The plan's memory limits depend on how much of a file one read takes, so a
/// process with other settings is seen.
#[test]
fn the_settings_have_what_decides_the_size_of_a_read() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    write(&session(), &dir);
    let settings = |config: &[(&str, &str)], options: &[(&str, &str)]| {
        let mut builder = Session::builder();
        for (key, value) in config {
            builder = builder.config(*key, *value);
        }
        let s = builder.build().unwrap();
        let mut reader = s.read();
        for (name, value) in options {
            reader = reader.option(name, value);
        }
        let df = reader.parquet([dir.to_str().unwrap()]);
        block_on(df.loader_frame()).unwrap().settings().clone()
    };
    let usual = settings(&[], &[]);
    assert_eq!(usual["krishiv.io.coalesceBytes"], "1048576");
    assert_eq!(usual["krishiv.io.coalesceWasteDivisor"], "16");
    assert_eq!(usual["krishiv.io.maxRequestBytes"], "16777216");
    assert!(!usual.contains_key("krishiv.io.coalesceWasteBytes"));
    for name in ["pageIndex", "bloomFilter", "dictionaryFilter"] {
        assert_eq!(usual[&format!("krishiv.io.parquet.{name}.enabled")], "true");
    }
    let differs = |other: &std::collections::BTreeMap<String, String>| -> Vec<String> {
        let names = other.iter().filter(|(k, v)| usual.get(*k) != Some(*v));
        names.map(|(k, _)| k.clone()).collect()
    };
    for (key, value) in [
        ("krishiv.io.coalesceBytes", "4096"),
        ("krishiv.io.coalesceWasteBytes", "4096"),
        ("krishiv.io.coalesceWasteDivisor", "3"),
        ("krishiv.io.maxRequestBytes", "1048576"),
    ] {
        assert_eq!(differs(&settings(&[(key, value)], &[])), [key]);
    }
    assert_eq!(
        differs(&settings(&[], &[("pageIndex", "false")])),
        ["krishiv.io.parquet.pageIndex.enabled"]
    );
}

/// Writes rows `id` from `first` with `v`, a vector of `n` floats equal to `id`, as the file
/// `name` of `dir`, in the Arrow types pyarrow stores (`FixedSizeList`).
fn write_vectors(dir: &Path, name: &str, first: i64, n: i32) {
    write_vectors_of(dir, name, first, n, "item");
}

/// As [`write_vectors`], the vectors' child field named `child`.
fn write_vectors_of(dir: &Path, name: &str, first: i64, n: i32, child: &str) {
    std::fs::create_dir_all(dir).unwrap();
    let ids: Vec<i64> = (first..first + 4).collect();
    let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        ids.iter().map(|id| {
            Some(vec![
                Some(f32::from(i16::try_from(*id).unwrap()));
                usize::try_from(n).unwrap()
            ])
        }),
        n,
    );
    let element = Field::new(child, DataType::Float32, child == "item");
    let (_, _, values, nulls) = vectors.into_parts();
    let vectors = FixedSizeListArray::try_new(Arc::new(element), n, values, nulls).unwrap();
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
        ("v", Arc::new(vectors) as ArrayRef),
    ])
    .unwrap();
    let file = std::fs::File::create(dir.join(name)).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// The type of the column `v` the loader reads.
fn loaded_type(df: &DataFrame) -> DataType {
    let frame = block_on(df.loader_frame()).unwrap();
    frame
        .schema()
        .field_with_name("v")
        .unwrap()
        .data_type()
        .clone()
}

/// The loader makes a matrix of a vector column, which needs its length; a query reads the same
/// files as Spark does, as an array.
#[test]
fn the_vectors_of_parquet_files_keep_their_length() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = session();
    write_vectors(&dir, "a.parquet", 0, 3);
    write_vectors(&dir, "b.parquet", 4, 3);

    let df = read(&s, &dir);
    assert!(matches!(loaded_type(&df), DataType::FixedSizeList(_, 3)));
    let of_rows = block_on(df.collect()).unwrap();
    let of_rows = of_rows[0].column_by_name("v").unwrap().data_type();
    assert!(matches!(of_rows, DataType::List(_)), "{of_rows}");

    // Also for a frame whose plan was shown first: its tables were opened for a query.
    let shown = read(&s, &dir);
    block_on(shown.explain(ExplainMode::Extended)).unwrap();
    assert!(matches!(loaded_type(&shown), DataType::FixedSizeList(_, 3)));

    // A filter over the vectors gives the rows a query gives.
    let few = df.filter_expr("id >= 2 AND v IS NOT NULL").unwrap();
    assert!(matches!(loaded_type(&few), DataType::FixedSizeList(_, 3)));
    let frame = block_on(few.loader_frame()).unwrap();
    let units = block_on(frame.units(true, 1)).unwrap();
    assert_eq!(units.iter().map(|u| u.size.rows).sum::<u64>(), 6);
    let mut read = Vec::new();
    for batch in rows(&few) {
        let vectors = batch.column_by_name("v").unwrap().as_fixed_size_list();
        assert_eq!(vectors.value_length(), 3);
        read.extend_from_slice(vectors.values().as_primitive::<Float32Type>().values());
    }
    let expected: Vec<f32> = (2_u8..8).flat_map(|id| [f32::from(id); 3]).collect();
    assert_eq!(read, expected);
}

/// The rows of `batches` as `id` and the numbers of the array or vector `v`, by `id`.
fn vectors_by_id(batches: &[RecordBatch]) -> Vec<(i64, Option<Vec<f64>>)> {
    let mut out = Vec::new();
    for batch in batches {
        let ids = batch.column_by_name("id").unwrap();
        let ids = ids.as_primitive::<Int64Type>();
        let v = batch.column_by_name("v").unwrap();
        for i in 0..batch.num_rows() {
            let numbers = v.is_valid(i).then(|| {
                let row = match v.data_type() {
                    DataType::FixedSizeList(..) => v.as_fixed_size_list().value(i),
                    _ => v.as_list::<i32>().value(i),
                };
                match row.as_primitive_opt::<Float32Type>() {
                    Some(row) => row.values().iter().copied().map(f64::from).collect(),
                    None => row.as_primitive::<Float64Type>().values().to_vec(),
                }
            });
            out.push((ids.value(i), numbers));
        }
    }
    out.sort_by_key(|(id, _)| *id);
    out
}

/// Every kind of expression over an array the loader accepts gets the vectors, and gives what it
/// gives a query.
#[test]
fn expressions_over_vectors_give_what_a_query_gives() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = session();
    write_vectors(&dir, "a.parquet", 0, 3);
    write_vectors(&dir, "b.parquet", 4, 3);
    for v in [
        "v",
        "CAST(v AS ARRAY<DOUBLE>)",
        "if(id > 3, v, NULL)",
        "CASE WHEN id > 3 THEN v ELSE CAST(CAST(v AS ARRAY<DOUBLE>) AS ARRAY<FLOAT>) END",
        "coalesce(if(id > 3, v, NULL), CAST(v AS ARRAY<DOUBLE>))",
    ] {
        let df = read(&s, &dir)
            .select_expr(["id".to_owned(), format!("{v} AS v")])
            .unwrap();
        let query = vectors_by_id(&block_on(df.collect()).unwrap());
        assert_eq!(query.len(), 8, "{v}");
        assert_eq!(vectors_by_id(&rows(&df)), query, "{v}");
    }
    for filter in [
        "v = v",
        "v > CAST(NULL AS ARRAY<FLOAT>) OR id = 5",
        "v <=> v",
    ] {
        let df = read(&s, &dir).filter_expr(filter).unwrap();
        let query = vectors_by_id(&block_on(df.collect()).unwrap());
        assert!(!query.is_empty(), "{filter}");
        assert_eq!(vectors_by_id(&rows(&df)), query, "{filter}");
    }
}

#[test]
fn files_with_vectors_of_different_lengths_read_as_arrays() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    write_vectors(&dir, "a.parquet", 0, 3);
    write_vectors(&dir, "b.parquet", 4, 2);
    for df in plain_and_merged(&session(), &dir) {
        assert!(matches!(loaded_type(&df), DataType::List(_)));
        let query = vectors_by_id(&block_on(df.collect()).unwrap());
        assert_eq!(query.len(), 8);
        assert_eq!(vectors_by_id(&rows(&df)), query);
    }
}

/// Writers name the child of a vector differently (`item`, `element`) and may say it holds no
/// null; the vectors are the same.
#[test]
fn files_that_name_the_numbers_of_a_vector_differently_agree() {
    for (first, second) in [("item", "element"), ("element", "item")] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("t");
        write_vectors_of(&dir, "a.parquet", 0, 3, first);
        write_vectors_of(&dir, "b.parquet", 4, 3, second);
        for df in plain_and_merged(&session(), &dir) {
            let DataType::FixedSizeList(child, 3) = loaded_type(&df) else {
                panic!("not vectors of 3: {:?}", loaded_type(&df));
            };
            assert!(child.is_nullable(), "one file allows nulls");
            let query = vectors_by_id(&block_on(df.collect()).unwrap());
            assert_eq!(query.len(), 8);
            assert_eq!(vectors_by_id(&rows(&df)), query);
        }
    }
}

/// A plan reads its own files only, so a file added later does not change its columns; a new plan
/// sees it. A file without rows never counts: no plan has units of it.
#[test]
fn a_file_added_after_the_plan_does_not_change_its_vectors() {
    for merged in [0, 1] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("t");
        let s = session();
        let opened = || plain_and_merged(&s, &dir)[merged].clone();
        write_vectors(&dir, "b.parquet", 0, 3);
        write_vectors(&dir, "c.parquet", 4, 3);
        let frame = block_on(opened().loader_frame()).unwrap();
        let units = block_on(frame.units(false, 1)).unwrap();

        write_vectors(&dir, "a.parquet", 8, 2);
        assert!(matches!(loaded_type(&opened()), DataType::List(_)));
        let frame = block_on(opened().planned_loader_frame(&units)).unwrap();
        assert_eq!(frame.files().len(), 3);
        let (_, v) = frame.schema().column_with_name("v").unwrap();
        assert!(matches!(v.data_type(), DataType::FixedSizeList(_, 3)));
    }
}
