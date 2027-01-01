// SPDX-License-Identifier: Apache-2.0
//! Lance tables written through the session (feature `lance`): what each save mode, an append's
//! columns and a refused option do, as lance-spark 0.9.0 on Spark 4.2.0 does it
//! (`WRITE.json` of `gen_lance_fixtures.py`).
#![cfg(test)]

use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, RecordBatch};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::{
    AccessDecision, AccessPolicy, Principal, PrincipalKind, Privilege, Securable, Session,
};

/// Runs `query` and saves its rows to `path`.
fn save(
    s: &Session,
    query: &str,
    mode: &str,
    options: &[(&str, &str)],
    path: &str,
) -> Result<(), KrishivError> {
    let mut writer = block_on(s.sql(query))?.write().format("lance").mode(mode);
    for (key, value) in options {
        writer = writer.option(key, value);
    }
    block_on(writer.save(path))
}

fn load(s: &Session, path: &str, version: Option<u64>) -> Result<Vec<RecordBatch>, KrishivError> {
    let mut reader = s.read().format("lance");
    if let Some(version) = version {
        reader = reader.option("version", version.to_string().as_str());
    }
    block_on(reader.load([path]).collect())
}

/// Column `column` of the table, sorted, nulls first.
fn ints(s: &Session, path: &str, version: Option<u64>, column: usize) -> Vec<Option<i32>> {
    let mut out: Vec<_> = load(s, path, version)
        .unwrap()
        .iter()
        .flat_map(|b| {
            b.column(column)
                .as_primitive::<Int32Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect();
    out.sort_unstable();
    out
}

/// The number of versions, counted as the versions that can be read from 1 up.
fn versions(s: &Session, path: &str) -> u64 {
    (1..)
        .take_while(|v| load(s, path, Some(*v)).is_ok())
        .last()
        .unwrap_or(0)
}

fn table(folder: &Path) -> String {
    folder.join("path.lance").to_string_lossy().into_owned()
}

const ONE: &str = "SELECT 1 AS id, 'a' AS name";
const TWO: &str = "SELECT 2 AS id, 'b' AS name";

#[test]
fn every_save_mode_does_what_spark_does() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = Session::new().unwrap();

    save(&s, ONE, "errorifexists", &[], &path).unwrap();
    assert_eq!(versions(&s, &path), 1);
    let e = save(&s, TWO, "errorifexists", &[], &path).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewAlreadyExists);
    let quoted = format!("`{}`.`path.lance`", folder.path().display());
    assert!(e.to_string().contains(&quoted), "{e}");
    save(&s, TWO, "ignore", &[], &path).unwrap();
    assert_eq!(versions(&s, &path), 1);
    save(&s, TWO, "append", &[], &path).unwrap();
    assert_eq!(ints(&s, &path, None, 0), [Some(1), Some(2)]);
    save(&s, "SELECT 9 AS id, 'z' AS name", "overwrite", &[], &path).unwrap();
    assert_eq!(ints(&s, &path, None, 0), [Some(9)]);
    // The history stays readable.
    assert_eq!(versions(&s, &path), 3);
    assert_eq!(ints(&s, &path, Some(2), 0), [Some(1), Some(2)]);
}

#[test]
fn only_errorifexists_and_ignore_make_a_missing_table() {
    let folder = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    for mode in ["errorifexists", "ignore"] {
        let path = folder.path().join(mode).to_string_lossy().into_owned();
        save(&s, ONE, mode, &[], &path).unwrap();
        assert_eq!(ints(&s, &path, None, 0), [Some(1)], "{mode}");
        let read = load(&s, &path, None).unwrap();
        assert!(
            read[0].schema().fields().iter().all(|f| f.is_nullable()),
            "{mode}"
        );
    }
    for mode in ["append", "overwrite"] {
        let path = folder.path().join(mode);
        let e = save(&s, ONE, mode, &[], &path.to_string_lossy()).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{mode}");
        let quoted = format!("`{}`.`{mode}`", folder.path().display());
        assert!(e.to_string().contains(&quoted), "{e}");
        assert!(!path.exists(), "{mode}");
    }
}

#[test]
fn an_append_takes_columns_by_name_and_fills_a_missing_one() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = Session::new().unwrap();
    save(&s, ONE, "errorifexists", &[], &path).unwrap();
    save(&s, "SELECT 'b' AS name, 2 AS id", "append", &[], &path).unwrap();
    save(&s, "SELECT 3 AS id", "append", &[], &path).unwrap();
    assert_eq!(ints(&s, &path, None, 0), [Some(1), Some(2), Some(3)]);
    let nulls: usize = load(&s, &path, None)
        .unwrap()
        .iter()
        .map(|b| b.column(1).logical_null_count())
        .sum();
    assert_eq!(nulls, 1);

    let extra = "SELECT 4 AS id, 'd' AS name, 5 AS more";
    let e = save(&s, extra, "append", &[], &path).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::InsertColumnArityMismatchTooManyDataColumns
    );
    assert_eq!(versions(&s, &path), 3);
}

#[test]
fn an_overwrite_keeps_the_tables_columns() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = Session::new().unwrap();
    save(&s, ONE, "errorifexists", &[], &path).unwrap();
    let e = save(&s, "SELECT 7 AS other", "overwrite", &[], &path).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::IncompatibleDataForTableExtraColumns
    );
    for mode in ["append", "overwrite"] {
        let e = save(&s, "SELECT 'x' AS id", mode, &[], &path).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::IncompatibleDataForTableCannotSafelyCast,
            "{mode}"
        );
    }
    assert_eq!(versions(&s, &path), 1);
    assert_eq!(ints(&s, &path, None, 0), [Some(1)]);

    // A column the rows do not have becomes null, and a wider integer is cast.
    save(&s, "SELECT 7L AS id", "overwrite", &[], &path).unwrap();
    assert_eq!(ints(&s, &path, None, 0), [Some(7)]);
    let read = load(&s, &path, None).unwrap();
    assert_eq!(read[0].schema().field(1).name(), "name");
    assert_eq!(read[0].column(1).logical_null_count(), 1);
}

#[test]
fn a_table_can_be_overwritten_with_its_own_rows() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = Session::new().unwrap();
    save(&s, ONE, "errorifexists", &[], &path).unwrap();
    save(&s, TWO, "append", &[], &path).unwrap();
    let kept = s.read().format("lance").load([&path]).limit(1);
    block_on(kept.write().format("lance").mode("overwrite").save(&path)).unwrap();
    assert_eq!(ints(&s, &path, None, 0).len(), 1);
}

#[test]
fn what_a_write_refuses_leaves_no_new_version() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = Session::new().unwrap();
    save(&s, ONE, "errorifexists", &[], &path).unwrap();
    for option in ["branch", "tag", "version", "Branch"] {
        let e = save(&s, TWO, "append", &[(option, "1")], &path).unwrap_err();
        assert!(e.to_string().contains("read-only"), "{option}: {e}");
    }
    save(&s, TWO, "append", &[("file_format_version", "9.9")], &path).unwrap_err();
    save(&s, TWO, "append", &[("max_row_per_file", "x")], &path).unwrap_err();
    let partitioned = block_on(s.sql(TWO))
        .unwrap()
        .write()
        .format("lance")
        .mode("append")
        .partition_by(["id"]);
    let e = block_on(partitioned.save(&path)).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert_eq!(versions(&s, &path), 1);
    // An option Lance does not know has no effect.
    save(&s, TWO, "append", &[("no_such_option", "x")], &path).unwrap();
    assert_eq!(versions(&s, &path), 2);
}

#[test]
fn a_repeated_save_with_the_same_key_writes_once() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = Session::new().unwrap();
    let keyed = |query: &str, mode: &str, key: &str| {
        let options = [("krishiv.write.idempotencyKey", key)];
        save(&s, query, mode, &options, &path).unwrap();
    };
    keyed(ONE, "errorifexists", "make");
    keyed(ONE, "errorifexists", "make");
    assert_eq!(versions(&s, &path), 1);
    keyed(TWO, "append", "add");
    // Another write lands before the job is run again.
    save(&s, "SELECT 3 AS id, 'c' AS name", "append", &[], &path).unwrap();
    keyed(TWO, "append", "add");
    assert_eq!(versions(&s, &path), 3);
    assert_eq!(ints(&s, &path, None, 0), [Some(1), Some(2), Some(3)]);
    keyed("SELECT 9 AS id, 'z' AS name", "overwrite", "replace");
    save(&s, TWO, "append", &[], &path).unwrap();
    keyed("SELECT 9 AS id, 'z' AS name", "overwrite", "replace");
    assert_eq!(versions(&s, &path), 5);
    assert_eq!(ints(&s, &path, None, 0), [Some(2), Some(9)]);
}

/// A row-level statement finds rows by the hidden columns, and writes none of them.
#[test]
fn rows_are_changed_and_deleted_by_their_hidden_columns() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = Session::new().unwrap();
    save(&s, ONE, "errorifexists", &[], &path).unwrap();
    save(&s, TWO, "append", &[], &path).unwrap();
    let run = |statement: &str| block_on(async { s.sql(statement).await?.collect().await });

    // The second save's fragment is 1, and its first row is at 1 << 32.
    run(&format!(
        "UPDATE lance.`{path}` SET id = 19 + _fragid WHERE _rowaddr = 4294967296"
    ))
    .unwrap();
    assert_eq!(ints(&s, &path, None, 0), [Some(1), Some(20)]);

    run(&format!("DELETE FROM lance.`{path}` WHERE _fragid = 0")).unwrap();
    assert_eq!(ints(&s, &path, None, 0), [Some(20)]);
    let left = load(&s, &path, None).unwrap();
    assert!(left.iter().all(|b| b.num_columns() == 2));
}

/// A session with the table at `path` declared as `t`, holding the row of [`ONE`].
fn declared(path: &str) -> Session {
    let s = Session::new().unwrap();
    save(&s, ONE, "errorifexists", &[], path).unwrap();
    run(&s, &format!("CREATE TABLE t USING lance LOCATION '{path}'")).unwrap();
    s
}

fn run(s: &Session, statement: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(statement).await?.collect().await })
}

#[test]
fn insert_statements_write_a_declared_table() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = declared(&path);
    run(&s, "INSERT INTO t VALUES (2, 'b')").unwrap();
    run(&s, "INSERT INTO t (name, id) VALUES ('c', 3)").unwrap();
    assert_eq!(ints(&s, &path, None, 0), [Some(1), Some(2), Some(3)]);
    assert_eq!(versions(&s, &path), 3);
    run(&s, "INSERT OVERWRITE t SELECT 9, 'z'").unwrap();
    assert_eq!(ints(&s, &path, None, 0), [Some(9)]);
    // An overwrite may read the table it replaces: it reads the version before.
    run(&s, "INSERT OVERWRITE t SELECT id + 1, name FROM t").unwrap();
    assert_eq!(ints(&s, &path, None, 0), [Some(10)]);
    assert_eq!(versions(&s, &path), 5);
}

/// The columns are the table's now, not those it had at `CREATE TABLE`.
#[test]
fn an_insert_fills_a_column_added_later() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = declared(&path);
    run(&s, "ALTER TABLE t ADD COLUMNS (more INT)").unwrap();
    run(&s, "INSERT INTO t VALUES (2, 'b', 20)").unwrap();
    run(&s, "INSERT INTO t (id) VALUES (3)").unwrap();
    assert_eq!(ints(&s, &path, None, 2), [None, None, Some(20)]);
    let e = run(&s, "INSERT INTO t VALUES (4, 'd')").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::InsertColumnArityMismatchNotEnoughDataColumns
    );
}

#[test]
fn what_an_insert_refuses_leaves_no_new_version() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = declared(&path);
    for (statement, class) in [
        (
            "INSERT INTO t PARTITION (id = 2) SELECT 'b'",
            ErrorClass::PartitionsNotFound,
        ),
        (
            "INSERT INTO t VALUES (3000000000, 'b')",
            ErrorClass::CastOverflowInTableInsert,
        ),
        (
            "INSERT INTO t VALUES (2, 'b', 3)",
            ErrorClass::InsertColumnArityMismatchTooManyDataColumns,
        ),
    ] {
        let error = run(&s, statement).unwrap_err();
        assert_eq!(error.error_class(), class, "{statement}");
    }
    let two = || block_on(s.sql(TWO)).unwrap().write();
    let e = block_on(two().option("branch", "b").insert_into("t")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivInvalidFormatOptionValue);
    let e = block_on(two().format("lance").mode("append").save_as_table("t")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation
    );
    assert_eq!(versions(&s, &path), 1);
}

#[test]
fn the_dataframe_inserts_write_a_declared_table() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = declared(&path);
    let rows = |query: &str| block_on(s.sql(query)).unwrap();
    block_on(rows(TWO).write().insert_into("t")).unwrap();
    // `writeTo(..).append()` matches the columns by name.
    block_on(
        rows("SELECT 'c' AS name, 3 AS id")
            .write_to_table("t")
            .append(),
    )
    .unwrap();
    assert_eq!(ints(&s, &path, None, 0), [Some(1), Some(2), Some(3)]);
    block_on(rows(TWO).write().mode("overwrite").insert_into("t")).unwrap();
    assert_eq!(ints(&s, &path, None, 0), [Some(2)]);
}

#[test]
fn a_repeated_insert_with_the_same_key_writes_once() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = declared(&path);
    let keyed = || {
        let rows = block_on(s.sql(TWO)).unwrap().write();
        block_on(
            rows.option("krishiv.write.idempotencyKey", "add")
                .insert_into("t"),
        )
        .unwrap();
    };
    keyed();
    run(&s, "INSERT INTO t VALUES (3, 'c')").unwrap();
    keyed();
    assert_eq!(ints(&s, &path, None, 0), [Some(1), Some(2), Some(3)]);
    s.conf().set("krishiv.write.idempotencyKey", "job").unwrap();
    for _ in 0..2 {
        run(&s, "INSERT INTO t VALUES (4, 'd')").unwrap();
    }
    assert_eq!(versions(&s, &path), 4);
    assert_eq!(
        ints(&s, &path, None, 0),
        [Some(1), Some(2), Some(3), Some(4)]
    );
}

/// Writes every path but holds no `Manage`.
struct WriterWithoutManage;

impl AccessPolicy for WriterWithoutManage {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        Box::pin(async move {
            Ok(if privilege == Privilege::Manage {
                AccessDecision::Deny {
                    reason: "no Manage".to_owned(),
                }
            } else {
                AccessDecision::Allow
            })
        })
    }
}

/// A store endpoint in the write options needs `Manage`, asked before the store is used: an
/// `append` to a missing table is refused, not answered with "no such table".
#[test]
fn a_store_option_is_authorized_before_the_target_is_read() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = Session::builder()
        .principal(Principal::new("w", PrincipalKind::User))
        .access_policy(std::sync::Arc::new(WriterWithoutManage))
        .build()
        .unwrap();
    let endpoint = [("fs.s3a.endpoint", "http://10.0.0.1:9000")];
    for mode in ["append", "overwrite", "errorifexists", "ignore"] {
        let e = save(&s, ONE, mode, &endpoint, &path).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{mode}: {e}"
        );
    }
    assert!(!Path::new(&path).exists(), "nothing written");
}

/// The legacy file format cannot be read back, so asking for it is refused before anything is
/// written.
#[test]
fn a_legacy_file_format_is_refused() {
    let folder = tempfile::tempdir().unwrap();
    let path = table(folder.path());
    let s = Session::new().unwrap();
    for version in ["legacy", "0.1"] {
        let options = [("file_format_version", version)];
        let e = save(&s, ONE, "errorifexists", &options, &path).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
            "{version}: {e}"
        );
    }
    assert!(!Path::new(&path).exists(), "nothing written");
}
