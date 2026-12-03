// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE .. RECOVER PARTITIONS`, `TRUNCATE TABLE .. PARTITION`, `ALTER TABLE .. ADD COLUMNS` with `FIRST` /
//! `AFTER` and `ALTER VIEW .. RENAME TO`, as a Spark 4.2.0 run answers them (QA3-11, QA3-15).
#![cfg(test)]
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

fn session(dir: &std::path::Path) -> Session {
    Session::builder()
        .config("spark.sql.warehouse.dir", dir.to_str().unwrap())
        .build()
        .unwrap()
}

fn run(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await?.collect().await }).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn err(s: &Session, sql: &str) -> KrishivError {
    match block_on(async { s.sql(sql).await?.collect().await }) {
        Ok(_) => panic!("{sql}: no error"),
        Err(e) => e,
    }
}

fn class(s: &Session, sql: &str) -> String {
    err(s, sql).error_class().name().to_owned()
}

fn rows(s: &Session, sql: &str) -> Vec<String> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    for b in &batches {
        for i in 0..b.num_rows() {
            let cells: Vec<String> = (0..b.num_columns())
                .map(|c| {
                    let col = b.column(c);
                    if col.is_null(i) {
                        return String::new();
                    }
                    match col.data_type() {
                        ArrowType::Utf8View => col.as_string_view().value(i).to_owned(),
                        ArrowType::Utf8 => col.as_string::<i32>().value(i).to_owned(),
                        _ => arrow_cast::display::array_value_to_string(col, i).unwrap(),
                    }
                })
                .collect();
            out.push(cells.join("\t").trim_end().to_owned());
        }
    }
    out
}

#[test]
fn recover_partitions_registers_the_directories_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table p(a int, k string) using parquet partitioned by (k)",
    );
    run(&s, "insert into p values (1,'a')");
    std::fs::create_dir_all(dir.path().join("p/k=b")).unwrap();
    assert_eq!(rows(&s, "show partitions p"), ["k=a"]);
    run(&s, "alter table p recover partitions");
    assert_eq!(rows(&s, "show partitions p"), ["k=a", "k=b"]);
}

#[test]
fn recover_partitions_of_an_unpartitioned_table_or_a_view_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "create table np(a int) using parquet");
    let e = err(&s, "alter table np recover partitions");
    assert_eq!(e.error_class().name(), "NOT_A_PARTITIONED_TABLE");
    assert!(
        e.to_string().contains("ALTER TABLE RECOVER PARTITIONS"),
        "{e}"
    );
    run(&s, "create view v as select 1 as a");
    assert_eq!(
        class(&s, "alter table v recover partitions"),
        "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE"
    );
}

#[test]
fn truncate_partition_deletes_the_data_and_keeps_the_partition() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
    );
    run(&s, "insert into q values (1,1,1),(2,1,2),(3,2,1)");
    // A partial spec empties every sub-partition; the partitions stay listed.
    run(&s, "truncate table q partition (a=1)");
    assert_eq!(
        rows(&s, "show partitions q"),
        ["a=1/b=1", "a=1/b=2", "a=2/b=1"]
    );
    assert_eq!(rows(&s, "select v from q order by v"), ["3"]);
    // A non-leading column works too.
    run(&s, "truncate table q partition (b=1)");
    assert_eq!(rows(&s, "select count(*) from q"), ["0"]);
    assert_eq!(rows(&s, "show partitions q").len(), 3);
}

#[test]
fn truncate_partition_with_no_match_is_partitions_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
    );
    run(&s, "insert into q values (1,1,1)");
    assert_eq!(
        class(&s, "truncate table q partition (a=9, b=9)"),
        "PARTITIONS_NOT_FOUND"
    );
    assert_eq!(
        class(&s, "truncate table q partition (nope=1)"),
        "PARTITIONS_NOT_FOUND"
    );
    run(&s, "create table np(a int) using parquet");
    assert_eq!(
        class(&s, "truncate table np partition (a=1)"),
        "_LEGACY_ERROR_TEMP_1267"
    );
    assert_eq!(rows(&s, "select v from q"), ["1"]);
}

#[test]
fn add_columns_ignores_the_position_but_checks_after() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table t(a int, b int, k int) using parquet partitioned by (k)",
    );
    run(
        &s,
        "alter table t add columns (n1 int, n2 int first, n3 int after b, n4 int after n1)",
    );
    let columns = rows(&s, "select * from t limit 0");
    assert!(columns.is_empty());
    let described: Vec<String> = rows(&s, "describe t")
        .into_iter()
        .map(|r| r.split('\t').next().unwrap().to_owned())
        .take(7)
        .collect();
    assert_eq!(described, ["a", "b", "n1", "n2", "n3", "n4", "k"]);
    assert_eq!(
        class(&s, "alter table t add columns (z int after missing)"),
        "FIELD_NOT_FOUND"
    );
    assert_eq!(
        class(&s, "alter table t add columns (a int first)"),
        "COLUMN_ALREADY_EXISTS"
    );
    // The partition column is a valid AFTER target, in any case.
    run(&s, "alter table t add column z int after K");
}

#[test]
fn alter_view_rename_to_renames_a_plain_view() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "create view v1 as select 1 as a");
    run(&s, "create view taken as select 2 as a");
    run(&s, "create table tbl(a int) using parquet");
    run(&s, "alter view v1 rename to V2");
    assert_eq!(rows(&s, "select a from v2"), ["1"]);
    assert_eq!(class(&s, "select a from v1"), "TABLE_OR_VIEW_NOT_FOUND");
    assert_eq!(
        class(&s, "alter view v2 rename to taken"),
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
    assert_eq!(
        class(&s, "alter view v2 rename to v2"),
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
    assert_eq!(
        class(&s, "alter view tbl rename to w"),
        "EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE"
    );
    assert_eq!(
        class(&s, "alter view nothing rename to w"),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        class(&s, "alter table v2 rename to w"),
        "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW"
    );
}

#[test]
fn truncate_with_a_partial_spec_that_matches_nothing_is_a_no_op() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
    );
    run(&s, "insert into q values (1,1,1)");
    run(&s, "truncate table q partition (a=9)");
    run(&s, "truncate table q partition (b=9)");
    assert_eq!(rows(&s, "select v from q"), ["1"]);
}

#[test]
fn truncate_refuses_a_key_without_a_value_in_the_parser() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
    );
    for sql in [
        "truncate table q partition (a)",
        "truncate table q partition (a=1, b)",
    ] {
        assert_eq!(class(&s, sql), "INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE");
    }
}

#[test]
fn add_columns_after_a_missing_column_names_the_column_being_added() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "create table t(a int, b int) using parquet");
    let e = err(&s, "alter table t add columns (z int after missing)");
    assert_eq!(e.error_class().name(), "FIELD_NOT_FOUND");
    assert!(e.to_string().contains("`z`"), "{e}");
}

#[test]
fn a_temporary_view_is_renamed_and_a_view_is_no_alternative_for_set_location_and_show_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "create temporary view tv as select 1 as a");
    run(&s, "alter view tv rename to tv2");
    assert_eq!(rows(&s, "select * from tv2"), ["1"]);
    assert_eq!(class(&s, "select * from tv"), "TABLE_OR_VIEW_NOT_FOUND");
    run(&s, "create view v as select 1 as a");
    for sql in ["alter table v set location '/tmp/x'", "show partitions v"] {
        assert_eq!(class(&s, sql), "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE");
    }
}

// ---- replay of the vendored Spark goldens -------------------------------------------------------------------

/// Steps where Krishiv still differs from the Spark run, as `case/step-index/version-prefix` (`*` = every version).
/// Each is a named gap, not a skip: the replay asserts these still differ so a fix removes the entry.
const OPEN: &[&str] = &[
    // Spark 3.5 words these refusals as `_LEGACY_ERROR_TEMP_*` (1013 for a view where a table is expected, 1231,
    // 1252, 1253); Krishiv answers with the 4.x class under the 3.5 profile too. Known difference: the 3.5 classes.
    "recover_view/1/3.5",
    "truncate_partition_errors/3/3.5",
    "truncate_partition_errors/4/3.5",
    "truncate_partition_view/1/3.5",
    "add_columns_first_view/1/3.5",
    "alter_view_rename_names/2/3.5",
    "alter_view_rename_names/3/3.5",
    "alter_view_rename_names/4/3.5",
    "alter_view_rename_names/5/3.5",
    "alter_view_rename_names/6/3.5",
    "alter_view_rename_names/7/3.5",
    "alter_view_rename_names/8/3.5",
    "alter_view_rename_names/9/3.5",
    "alter_view_rename_names/10/3.5",
    // 3.5 does not parse `WITH SCHEMA`; Krishiv's parser takes it under every profile.
    "alter_view_rename_names/11/3.5",
    "alter_view_rename_names/12/3.5",
    "alter_view_rename_names/13/3.5",
    "alter_view_rename_plain/8/3.5",
    "alter_view_rename_plain/10/3.5",
    "view_partition_actions/1/3.5",
    "view_partition_actions/2/3.5",
    "view_partition_actions/3/3.5",
    "view_partition_actions/4/3.5",
    "view_partition_actions/5/3.5",
    "view_partition_actions/6/3.5",
    "view_partition_actions/7/3.5",
    "view_partition_actions/8/3.5",
    "view_partition_actions/9/3.5",
    // `ALTER VIEW|TABLE` of a temporary view: the 3.5 classes (1013, 1014) and no `WITH SCHEMA` grammar.
    "alter_view_local_temp/3/3.5",
    "alter_view_local_temp/4/3.5",
    "alter_view_local_temp/5/3.5",
    "alter_view_local_temp/6/3.5",
    "alter_view_local_temp/11/3.5",
    "alter_view_local_temp/12/3.5",
    "alter_view_global_temp/3/3.5",
    "alter_view_global_temp/4/3.5",
    "alter_view_global_temp/5/3.5",
    "alter_view_global_temp/6/3.5",
    "alter_view_global_temp/11/3.5",
    "alter_view_global_temp/12/3.5",
    "alter_view_temp_shadows/7/3.5",
    "alter_view_wrong_kind_written_database/1/3.5",
    "alter_view_wrong_kind_written_database/2/3.5",
    "alter_view_wrong_kind_written_database/3/3.5",
    "alter_view_wrong_kind_written_database/4/3.5",
];

fn str_field<'a>(v: &'a serde_json::Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or("")
}

/// One golden step: success and rows, or the error class and every message parameter (values included).
fn replay_step(s: &Session, dir: &std::path::Path, step: &serde_json::Value) -> Result<(), String> {
    // `{db}` is the Spark run's own database; Krishiv's is `default`.
    let sql = &str_field(step, "sql")
        .replace("{db}", "default")
        .replace("{DB}", "DEFAULT");
    if let Some(path) = sql.strip_prefix("mkdir ") {
        std::fs::create_dir_all(dir.join(path)).map_err(|e| e.to_string())?;
        return Ok(());
    }
    if let Some(parse) = step.get("parse") {
        // A parse-ok step carries a Spark plan string; the statement must get past the parser (a later analysis
        // error, for a table the case does not have, is not a parse failure).
        if parse == "ok" {
            let stmt = sql.strip_prefix("parse ").unwrap_or(sql);
            return match block_on(async { s.sql(stmt).await?.collect().await }) {
                Err(e)
                    if [
                        "PARSE_",
                        "INVALID_SQL_SYNTAX",
                        "ALTER_TABLE_COLUMN_DESCRIPTOR_DUPLICATE",
                    ]
                    .iter()
                    .any(|p| e.error_class().name().starts_with(p)) =>
                {
                    Err(format!(
                        "{stmt}: parse error {}, Spark parses it",
                        e.error_class().name()
                    ))
                }
                _ => Ok(()),
            };
        }
        let stmt = sql.strip_prefix("parse ").unwrap_or(sql);
        return match block_on(async { s.sql(stmt).await?.collect().await }) {
            Ok(_) => Err(format!("{stmt}: parsed, Spark refuses")),
            Err(e) if e.error_class().name() == str_field(step, "class") => Ok(()),
            Err(e) => Err(format!(
                "{stmt}: class {} != {}",
                e.error_class().name(),
                str_field(step, "class")
            )),
        };
    }
    let outcome = block_on(async { s.sql(sql).await?.collect().await });
    if step["ok"].as_bool() == Some(true) {
        if let Err(e) = outcome {
            return Err(format!("{sql}: {e}"));
        }
        let want: Vec<String> = step["rows"]
            .as_array()
            .map(|a| a.iter().map(str_field_of).collect())
            .unwrap_or_default();
        let is_query = sql.trim_start().to_ascii_lowercase().starts_with("select")
            || sql.trim_start().to_ascii_lowercase().starts_with("show");
        if is_query {
            // A Spark run names its database `c<N>`; Krishiv's is `default`.
            let got: Vec<String> = rows(s, sql)
                .into_iter()
                .map(|r| match r.split_once('\t') {
                    Some((db, rest))
                        if db.starts_with('c') && db[1..].bytes().all(|b| b.is_ascii_digit()) =>
                    {
                        format!("default\t{rest}")
                    }
                    _ => r,
                })
                .collect();
            let want: Vec<String> = want
                .iter()
                .map(|r| match r.split_once('\t') {
                    Some((db, rest))
                        if db.starts_with('c') && db[1..].bytes().all(|b| b.is_ascii_digit()) =>
                    {
                        format!("default\t{rest}")
                    }
                    _ => r.clone(),
                })
                .collect();
            if got != want {
                return Err(format!("{sql}: rows {got:?} != {want:?}"));
            }
        }
        return Ok(());
    }
    match outcome {
        Ok(_) => Err(format!(
            "{sql}: succeeded, Spark: {}",
            str_field(step, "class")
        )),
        Err(e) => {
            let want = str_field(step, "class");
            if e.error_class().name() != want {
                return Err(format!("{sql}: class {} != {want}", e.error_class().name()));
            }
            // A Spark run names its database `c<N>`; Krishiv's is `default`.
            let want_params: Vec<String> = step["params"]
                .as_array()
                .map(|a| a.iter().map(|p| unrun_database(&str_field_of(p))).collect())
                .unwrap_or_default();
            let got_params: Vec<String> = e
                .message_parameters()
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            for p in &want_params {
                if !got_params.contains(p) {
                    return Err(format!("{sql}: parameter {p} missing, have {got_params:?}"));
                }
            }
            Ok(())
        }
    }
}

/// ``c19`` (a Spark run's database) as `default`, wherever it appears quoted in a parameter.
fn unrun_database(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(i) = rest.find("`c") {
        let tail = &rest[i + 2..];
        let digits = tail.bytes().take_while(u8::is_ascii_digit).count();
        out.push_str(&rest[..i]);
        if digits > 0 && tail[digits..].starts_with('`') {
            out.push_str("`default`");
            rest = &tail[digits + 1..];
        } else {
            out.push_str("`c");
            rest = tail;
        }
    }
    out.push_str(rest);
    // The database as a statement wrote it in upper case (`{DB}`).
    for n in (1..100).rev() {
        out = out.replace(&format!("`C{n}`"), "`DEFAULT`");
    }
    // `db=c19` (before 4.3 a database parameter is not quoted).
    match out.split_once('=') {
        Some((key, db))
            if db.starts_with('c')
                && db.len() > 1
                && db[1..].bytes().all(|b| b.is_ascii_digit()) =>
        {
            format!("{key}=default")
        }
        _ => out,
    }
}

fn str_field_of(v: &serde_json::Value) -> String {
    v.as_str().unwrap_or("").to_owned()
}

#[test]
fn replays_the_spark_goldens_for_every_version() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures");
    let mut seen = 0;
    let mut failures = Vec::new();
    for entry in std::fs::read_dir(&root).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(ver) = name.strip_prefix("spark-") else {
            continue;
        };
        let file = entry.path().join("ddl-partitions-columns.json");
        let Ok(text) = std::fs::read_to_string(&file) else {
            continue;
        };
        seen += 1;
        let doc: serde_json::Value = serde_json::from_str(&text).unwrap();
        for case in doc["cases"].as_array().unwrap() {
            let cname = str_field(case, "name");
            let dir = tempfile::tempdir().unwrap();
            let profile = match ver {
                v if v.starts_with("3.5") => SparkProfile::V3_5,
                v if v.starts_with("4.0") => SparkProfile::V4_0,
                v if v.starts_with("4.1") => SparkProfile::V4_1,
                v if v.starts_with("4.2") => SparkProfile::V4_2,
                _ => SparkProfile::V4_3,
            };
            let s = Session::builder()
                .profile(profile)
                .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
                .build()
                .unwrap();
            for (i, step) in case["steps"].as_array().unwrap().iter().enumerate() {
                let key = format!("{cname}/{i}/{ver}");
                let open = OPEN.iter().any(|o| {
                    let mut p = o.splitn(3, '/');
                    let (c, n, v) = (p.next(), p.next(), p.next().unwrap_or("*"));
                    c == Some(cname)
                        && n == Some(&i.to_string())
                        && (v == "*" || ver.starts_with(v))
                });
                match (replay_step(&s, dir.path(), step), open) {
                    (Ok(()), true) => failures.push(format!("{key}: listed open but now passes")),
                    (Ok(()), false) | (Err(_), true) => {}
                    (Err(e), false) => failures.push(format!("{key}: {e}")),
                }
            }
        }
    }
    assert!(seen >= 5, "found {seen} fixture files");
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
