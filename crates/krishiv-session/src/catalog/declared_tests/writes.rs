// SPDX-License-Identifier: Apache-2.0
//! `INSERT` into a declared catalog's table (W1 step 2, design 0.4-commit-protocol §12.2): the
//! rows reach the table's own writer through the provider the writing query opened, the mode its
//! capabilities allow, and a table that declares no write mode refuses as Spark's
//! `TableCapabilityCheck` does.

use std::sync::{Arc, PoisonError};

use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType as A, Field, Schema};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::{
    MemoryTable, TableCapabilities, TableProvider, WriteMode, WriteRequest,
};
use krishiv_exec::{GlobalState, LocalState, ScanPushdown, Sink, SinkStatus, TaskContext};
use krishiv_plan::analyzer::BoxFuture;
use krishiv_types::batch::Batch;

use super::{Lake, Written, error_class, grants_session, lake_runtime, session, xs};
use crate::catalog_registry::{DeclaredTable, ScanInputs};

/// `db.w`: reads as empty, writes into the lake's log.
#[derive(Debug)]
pub(super) struct Writable(pub(super) Written);

impl DeclaredTable for Writable {
    fn open(
        self: Arc<Self>,
        _inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        let written = Arc::clone(&self.0);
        Box::pin(async move { Ok(Arc::new(WritableTable(written)) as Arc<dyn TableProvider>) })
    }
}

#[derive(Debug)]
struct WritableTable(Written);

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("x", A::Int32, true)]))
}

impl TableProvider for WritableTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        MemoryTable::new(schema(), Vec::new()).scan()
    }

    fn capabilities(&self) -> TableCapabilities {
        let mut caps = TableCapabilities::default();
        caps.batch_write = true;
        caps.truncate = true;
        caps
    }

    fn writer(&self, request: &WriteRequest) -> krishiv_exec::Result<Arc<dyn Sink>> {
        self.capabilities()
            .check(&request.mode, &request.table_name)?;
        let mode = match request.mode {
            WriteMode::Append => "append",
            WriteMode::Truncate => "truncate",
            WriteMode::OverwriteByFilter(_) => "filter",
            WriteMode::OverwriteDynamic => "dynamic",
            _ => "other",
        };
        Ok(Arc::new(Collect {
            log: Arc::clone(&self.0),
            mode,
            rows: std::sync::Mutex::new(Vec::new()),
        }))
    }
}

/// Collects the rows; its finalize commits them to the log.
#[derive(Debug)]
struct Collect {
    log: Written,
    mode: &'static str,
    rows: std::sync::Mutex<Vec<i32>>,
}

impl Sink for Collect {
    fn global_state(&self, _ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Ok(Arc::new(()))
    }

    fn local_state(
        &self,
        _ctx: &TaskContext,
        _global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(()))
    }

    fn sink(
        &self,
        input: Batch,
        _local: &mut LocalState,
        _global: &GlobalState,
    ) -> krishiv_exec::Result<SinkStatus> {
        let batch: RecordBatch = input.into_parts().0;
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| crate::session::internal("db.w takes INT rows".to_owned()))?;
        self.rows
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(column.iter().flatten());
        Ok(SinkStatus::NeedMoreInput)
    }

    fn combine(&self, _local: LocalState, _global: &GlobalState) -> krishiv_exec::Result<()> {
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        _global: &'a GlobalState,
        _ctx: &'a TaskContext,
    ) -> BoxFuture<'a, krishiv_exec::Result<()>> {
        let mut rows =
            std::mem::take(&mut *self.rows.lock().unwrap_or_else(PoisonError::into_inner));
        rows.sort_unstable();
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((self.mode, rows));
        Box::pin(async { Ok(()) })
    }
}

fn run(s: &crate::Session, sql: &str) {
    block_on(async { s.sql(sql).await?.collect().await }).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn log(lake: &Lake) -> Vec<(&'static str, Vec<i32>)> {
    lake.written
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// `INSERT INTO` appends and `INSERT OVERWRITE` truncates through the table's own writer, by
/// its full name and by a name bound in the current position (`USE lake.db`).
#[test]
fn insert_reaches_a_declared_tables_writer() {
    let lake = Arc::new(Lake::default());
    let s = session(&lake);
    run(&s, "INSERT INTO lake.db.w VALUES (4), (5)");
    assert_eq!(log(&lake), [("append", vec![4, 5])]);
    run(&s, "INSERT OVERWRITE lake.db.w SELECT x FROM lake.db.t");
    assert_eq!(log(&lake)[1], ("truncate", vec![1, 2, 3]));
    run(&s, "USE lake.db");
    run(&s, "INSERT INTO w VALUES (7)");
    run(&s, "INSERT INTO db.w (x) VALUES (8)");
    assert_eq!(log(&lake)[2..], [("append", vec![7]), ("append", vec![8])]);
    // The read side is unchanged.
    assert_eq!(xs(&s, "SELECT x FROM t"), [1, 2, 3]);
    // A name another catalog heads is not prefixed with the current one (CodeRabbit #1267):
    // `system.session.v` stays the temporary view's name.
    let env = s.query_env();
    let parts = |p: &[&str]| p.iter().map(|x| (*x).to_owned()).collect::<Vec<_>>();
    assert_eq!(
        s.declared_parts(parts(&["system", "session", "v"]), &env),
        None
    );
    assert_eq!(
        s.declared_parts(parts(&["spark_catalog", "default", "v"]), &env),
        None
    );
    assert_eq!(
        s.declared_parts(parts(&["LAKE", "db", "w"]), &env),
        Some(parts(&["lake", "db", "w"]))
    );
    assert_eq!(
        s.declared_parts(parts(&["ns", "sub", "w"]), &env),
        Some(parts(&["lake", "ns", "sub", "w"]))
    );
}

/// A table whose columns changed between the write's match and its reload is refused with
/// Spark 4.3.0's `INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH`, one line per
/// change (`SchemaUtils.validateSchemaCompatibility`), and nothing is written (review of
/// #1267 at 8d7acf60e, findings 2 and 4).
#[test]
fn a_declared_table_changed_after_the_match_is_refused_with_sparks_lines() {
    use krishiv_plan::analyzer::TableColumn;
    use krishiv_types::DataType;
    let cases: [(Vec<TableColumn>, &str); 4] = [
        (
            vec![TableColumn::new("y", DataType::Integer, true)],
            "- `x` INT has been removed\n- `y` INT has been added",
        ),
        (
            vec![TableColumn::new("x", DataType::Long, true)],
            "- `x` type has changed from INT to BIGINT",
        ),
        (
            vec![TableColumn::new("x", DataType::Integer, false)],
            "- `x` is no longer nullable",
        ),
        (
            vec![
                TableColumn::new("x", DataType::Integer, true),
                TableColumn::new("z", DataType::String, false),
            ],
            "- `z` STRING NOT NULL has been added",
        ),
    ];
    for (columns, lines) in cases {
        let lake = Arc::new(Lake::default());
        *lake
            .w_changes_to
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(columns);
        let s = session(&lake);
        let e = block_on(async {
            s.sql("INSERT INTO lake.db.w VALUES (4)")
                .await?
                .collect()
                .await
        })
        .unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
            "{e}"
        );
        let text = e.to_string();
        assert!(text.contains("table `lake`.`db`.`w` after"), "{text}");
        assert!(
            text.contains(&format!("Data columns have changed:\n{lines}")),
            "{text}"
        );
        assert!(log(&lake).is_empty(), "{lines}");
    }
}

/// A table that declares no write mode refuses the insert before anything runs
/// (`UNSUPPORTED_FEATURE.TABLE_OPERATION`, Spark's `TableCapabilityCheck`); a missing table is
/// `TABLE_OR_VIEW_NOT_FOUND`; the column count is checked as for any table.
#[test]
fn insert_into_a_declared_table_is_checked() {
    let lake = Arc::new(Lake::default());
    let s = session(&lake);
    assert_eq!(
        error_class(&s, "INSERT INTO lake.db.t VALUES (4)"),
        "UNSUPPORTED_FEATURE.TABLE_OPERATION"
    );
    assert_eq!(
        error_class(&s, "INSERT INTO lake.db.nope VALUES (4)"),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        error_class(&s, "INSERT INTO lake.db.w VALUES (4, 5)"),
        "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS"
    );
    assert!(log(&lake).is_empty());
}

/// An `INSERT` into a declared table asks `MODIFY` on it, as on any table: `SELECT` alone is
/// refused (42501) and nothing is written; `MODIFY` lets it through.
#[test]
fn insert_into_a_declared_table_needs_modify() {
    let lake = Arc::new(Lake::default());
    let grants = crate::grants::Grants::new(Arc::new(crate::grants::MemoryGrantStore::new()));
    let rt = lake_runtime(&lake);
    let root = grants_session(&rt, &grants, "root", true);
    for statement in [
        "GRANT USAGE ON CATALOG lake TO user:ana",
        "GRANT SELECT ON TABLE lake.db.w TO user:ana",
    ] {
        run(&root, statement);
    }
    let ana = grants_session(&rt, &grants, "ana", false);
    assert_eq!(
        error_class(&ana, "INSERT INTO lake.db.w VALUES (1)"),
        "KRISHIV_INSUFFICIENT_PERMISSIONS"
    );
    assert!(log(&lake).is_empty());
    run(&root, "GRANT MODIFY ON TABLE lake.db.w TO user:ana");
    run(&ana, "INSERT INTO lake.db.w VALUES (1)");
    assert_eq!(log(&lake), [("append", vec![1])]);
}

/// The rows `SELECT <values> AS x` gives.
fn rows(s: &crate::Session, values: &str) -> crate::dataframe::DataFrame {
    block_on(s.sql(&format!("SELECT x FROM VALUES {values} AS v(x)")))
        .unwrap_or_else(|e| panic!("{values}: {e}"))
}

/// The DataFrame writers reach the same writer: `insertInto` by position (append, and an
/// overwrite truncates), `writeTo(..).append()` and an append `saveAsTable` by name, and a
/// name under `USE lake.db`.
#[test]
fn dataframe_writers_reach_a_declared_tables_writer() {
    let lake = Arc::new(Lake::default());
    let s = session(&lake);
    block_on(rows(&s, "(4)").write().insert_into("lake.db.w")).unwrap();
    block_on(
        rows(&s, "(5)")
            .write()
            .mode("overwrite")
            .insert_into("lake.db.w"),
    )
    .unwrap();
    block_on(rows(&s, "(6)").write_to_table("lake.db.w").append()).unwrap();
    block_on(
        rows(&s, "(7)")
            .write()
            .mode("append")
            .save_as_table("lake.db.w"),
    )
    .unwrap();
    run(&s, "USE lake.db");
    block_on(rows(&s, "(8)").write().insert_into("w")).unwrap();
    assert_eq!(
        log(&lake),
        [
            ("append", vec![4]),
            ("truncate", vec![5]),
            ("append", vec![6]),
            ("append", vec![7]),
            ("append", vec![8]),
        ]
    );
}

/// A writer call the declared table cannot take is refused before anything is written: an
/// append to a table without the capability (`UNSUPPORTED_FEATURE.TABLE_OPERATION`), a create
/// or a replace (`KRISHIV_UNSUPPORTED_FEATURE`), and without `MODIFY` (42501).
#[test]
fn dataframe_writers_into_a_declared_table_are_checked() {
    let lake = Arc::new(Lake::default());
    let s = session(&lake);
    let class = |r: Result<(), KrishivError>| r.unwrap_err().error_class().name().to_owned();
    assert_eq!(
        class(block_on(
            rows(&s, "(1)").write_to_table("lake.db.t").append()
        )),
        "UNSUPPORTED_FEATURE.TABLE_OPERATION"
    );
    assert_eq!(
        class(block_on(
            rows(&s, "(1)").write_to_table("lake.db.w").create()
        )),
        "KRISHIV_UNSUPPORTED_FEATURE"
    );
    assert_eq!(
        class(block_on(
            rows(&s, "(1)")
                .write()
                .mode("overwrite")
                .save_as_table("lake.db.w")
        )),
        "KRISHIV_UNSUPPORTED_FEATURE"
    );
    assert_eq!(
        class(block_on(
            rows(&s, "(1)").write().insert_into("lake.db.nope")
        )),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert!(log(&lake).is_empty());

    let grants = crate::grants::Grants::new(Arc::new(crate::grants::MemoryGrantStore::new()));
    let rt = lake_runtime(&lake);
    let root = grants_session(&rt, &grants, "root", true);
    for statement in [
        "GRANT USAGE ON CATALOG lake TO user:ana",
        "GRANT SELECT ON TABLE lake.db.w TO user:ana",
    ] {
        run(&root, statement);
    }
    let ana = grants_session(&rt, &grants, "ana", false);
    assert_eq!(
        class(block_on(rows(&ana, "(1)").write().insert_into("lake.db.w"))),
        "KRISHIV_INSUFFICIENT_PERMISSIONS"
    );
    assert_eq!(
        class(block_on(
            rows(&ana, "(1)").write_to_table("lake.db.w").append()
        )),
        "KRISHIV_INSUFFICIENT_PERMISSIONS"
    );
    assert!(log(&lake).is_empty());
}

/// A writer is authorized before the catalog is asked (review of 23036651f, finding 1): without
/// `MODIFY`, `insertInto`, `writeTo(..).append()` and an append `saveAsTable` of a missing table
/// are 42501, as of one that exists, and no table is loaded, so the refusal tells nothing of
/// which tables exist.
#[test]
fn a_writer_without_modify_never_asks_the_catalog() {
    let lake = Arc::new(Lake::default());
    let grants = crate::grants::Grants::new(Arc::new(crate::grants::MemoryGrantStore::new()));
    let rt = lake_runtime(&lake);
    let root = grants_session(&rt, &grants, "root", true);
    run(&root, "GRANT USAGE ON CATALOG lake TO user:ana");
    let ana = grants_session(&rt, &grants, "ana", false);
    lake.loaded
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    let class = |r: Result<(), KrishivError>| r.unwrap_err().error_class().name().to_owned();
    for table in ["lake.db.nope", "lake.db.w"] {
        assert_eq!(
            class(block_on(rows(&ana, "(1)").write().insert_into(table))),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{table}"
        );
        assert_eq!(
            class(block_on(rows(&ana, "(1)").write_to_table(table).append())),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{table}"
        );
        assert_eq!(
            class(block_on(
                rows(&ana, "(1)")
                    .write()
                    .mode("append")
                    .save_as_table(table)
            )),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{table}"
        );
    }
    let loaded = lake
        .loaded
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert!(
        !loaded.iter().any(|n| n == "nope" || n == "w"),
        "{loaded:?}"
    );
    assert!(log(&lake).is_empty());
}

/// Under `USE lake` (no namespace) a bare name names no table: an insert into it is
/// `TABLE_OR_VIEW_NOT_FOUND`, as its read is and as in Spark (review of 23036651f, finding 2).
#[test]
fn a_bare_name_under_a_declared_catalog_alone_is_not_found() {
    let lake = Arc::new(Lake::default());
    let s = session(&lake);
    run(&s, "USE lake");
    assert_eq!(
        error_class(&s, "INSERT INTO w VALUES (1)"),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    let e = block_on(rows(&s, "(1)").write().insert_into("w")).unwrap_err();
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
    assert!(log(&lake).is_empty());
}

/// An append `saveAsTable` of a missing declared table would create it, as Spark's does: it is
/// the create refusal (`KRISHIV_UNSUPPORTED_FEATURE`), never `TABLE_OR_VIEW_NOT_FOUND` (review of
/// 23036651f, finding 3); so is the bare name under `USE lake.db`.
#[test]
fn an_append_save_as_table_of_a_missing_declared_table_is_a_create() {
    let lake = Arc::new(Lake::default());
    let s = session(&lake);
    let append = |table: &str| {
        block_on(rows(&s, "(1)").write().mode("append").save_as_table(table)).unwrap_err()
    };
    let e = append("lake.db.nope");
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    run(&s, "USE lake.db");
    let e = append("nope");
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert!(log(&lake).is_empty());
}

/// Every privilege allowed; `SELECT` on the table `t` through the row filter `x > 1`.
struct FilteredT;

impl crate::AccessPolicy for FilteredT {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a crate::Principal,
        securable: &'a crate::Securable,
        privilege: crate::Privilege,
    ) -> BoxFuture<'a, Result<crate::AccessDecision, KrishivError>> {
        let filtered = privilege == crate::Privilege::Select
            && matches!(securable, crate::Securable::Table(t) if t.name == "t");
        let decision = if filtered {
            let filter = krishiv_sql::parse_and_lower_named_expression(
                "x > 1",
                &krishiv_sql::ParserOptions::default(),
                krishiv_plan::SourceId(0),
            )
            .unwrap();
            crate::AccessDecision::AllowWith(krishiv_plan::analyzer::RowColumnPolicy {
                row_filter: Some(filter),
                ..Default::default()
            })
        } else {
            crate::AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// E14: rows read through a row filter reach no declared table either, by `INSERT` or by a
/// DataFrame writer, also when only a subquery reads them; a write that reads no filtered table
/// goes through.
#[test]
fn rows_of_a_filtered_table_are_never_written_to_a_declared_table() {
    const DENIED: &str = "KRISHIV_INSUFFICIENT_PERMISSIONS";
    let lake = Arc::new(Lake::default());
    let s = crate::Session::builder()
        .runtime(lake_runtime(&lake))
        .principal(crate::Principal::new("ana", crate::PrincipalKind::User))
        .access_policy(Arc::new(FilteredT))
        .build()
        .unwrap();
    assert_eq!(xs(&s, "SELECT x FROM lake.db.t"), [2, 3]);
    for sql in [
        "INSERT INTO lake.db.w SELECT x FROM lake.db.t",
        "INSERT OVERWRITE lake.db.w SELECT x FROM lake.db.t",
        "INSERT INTO lake.db.w SELECT (SELECT max(x) FROM lake.db.t)",
    ] {
        assert_eq!(error_class(&s, sql), DENIED, "{sql}");
    }
    let t = block_on(s.sql("SELECT x FROM lake.db.t")).unwrap();
    for result in [
        block_on(t.write().insert_into("lake.db.w")),
        block_on(t.write().mode("append").save_as_table("lake.db.w")),
        block_on(t.write_to_table("lake.db.w").append()),
    ] {
        assert_eq!(result.unwrap_err().error_class().name(), DENIED);
    }
    assert!(log(&lake).is_empty());
    run(&s, "INSERT INTO lake.db.w VALUES (4)");
    assert_eq!(log(&lake), [("append", vec![4])]);
}

/// E14: a definer view over a declared catalog's table that its definer reads through a row
/// filter is refused: the reader's plan would read the table whole. `FilteredT` filters every
/// principal, so the view's reader is filtered as well and would see 1 only through the view.
#[test]
fn a_definer_view_never_shows_what_its_definer_is_filtered_from() {
    let lake = Arc::new(Lake::default());
    let s = crate::Session::builder()
        .runtime(lake_runtime(&lake))
        .principal(crate::Principal::new("ana", crate::PrincipalKind::User))
        .access_policy(Arc::new(FilteredT))
        .build()
        .unwrap();
    run(
        &s,
        "CREATE VIEW spark_catalog.default.invoked SQL SECURITY INVOKER AS SELECT x FROM lake.db.t",
    );
    assert_eq!(
        xs(&s, "SELECT x FROM spark_catalog.default.invoked"),
        [2, 3]
    );
    // Refused when it is created or when it is read; never read whole.
    let created = block_on(async {
        s.sql("CREATE VIEW spark_catalog.default.defined SQL SECURITY DEFINER AS SELECT x FROM lake.db.t")
            .await?
            .collect()
            .await
    });
    let refused = match created {
        Err(e) => e.error_class().name().to_owned(),
        Ok(_) => error_class(&s, "SELECT x FROM spark_catalog.default.defined"),
    };
    assert_eq!(refused, "KRISHIV_UNSUPPORTED_FEATURE");
}
