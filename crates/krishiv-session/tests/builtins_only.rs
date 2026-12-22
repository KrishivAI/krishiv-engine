// SPDX-License-Identifier: Apache-2.0
//! A session limited to built-in functions (`Session::new_built_ins_only_session_as_with_profile`):
//! a read that reaches a user function is refused, however it reaches it, and the refusal names the
//! function only when the caller wrote it.
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field, Schema};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::PythonEvalType;
use krishiv_session::{AllowAll, EngineRuntime, Principal, PrincipalKind, PythonUdfDef, Session};
use krishiv_types::{DataType, StructField, StructType};

/// A server's session and the caller's, on one runtime with a warehouse of its own.
fn sessions() -> (Session, Session, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let rt = EngineRuntime::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().join("wh").to_str().unwrap(),
        )
        .build()
        .unwrap();
    let base = Session::builder().runtime(rt).build().unwrap();
    let caller = base.new_built_ins_only_session_as_with_profile(
        Principal::new("mia", PrincipalKind::User),
        Arc::new(AllowAll),
        base.spark_profile(),
    );
    (base, caller, dir)
}

/// An unlimited session of the caller's own principal: global views are shared by one principal's
/// sessions only.
fn unlimited(base: &Session) -> Session {
    base.new_session_as(
        Principal::new("mia", PrincipalKind::User),
        Arc::new(AllowAll),
    )
}

fn run(s: &Session, sql: &str) -> Result<usize, KrishivError> {
    block_on(async {
        let batches = s.sql(sql).await?.collect().await?;
        Ok(batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
    })
}

/// The message of the refusal of `sql`, whose class must be the read-only one.
fn refusal(s: &Session, sql: &str) -> String {
    let e = run(s, sql).expect_err(sql);
    assert_eq!(
        e.error_class().name(),
        "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
        "{sql}: {e}"
    );
    e.to_string()
}

#[test]
fn built_in_functions_run() {
    let (_, caller, _dir) = sessions();
    assert_eq!(run(&caller, "SELECT upper('a'), abs(-1)").unwrap(), 1);
    assert_eq!(run(&caller, "SELECT sum(id) FROM range(4)").unwrap(), 1);
    assert_eq!(run(&caller, "SELECT explode(array(1, 2))").unwrap(), 2);
}

#[test]
fn an_unknown_function_keeps_its_own_error() {
    let (_, caller, _dir) = sessions();
    let e = run(&caller, "SELECT no_such_function(1)").unwrap_err();
    assert_eq!(e.error_class().name(), "UNRESOLVED_ROUTINE");
}

#[test]
fn a_sql_function_is_refused_by_the_name_the_caller_wrote() {
    let (base, caller, _dir) = sessions();
    run(
        &base,
        "CREATE FUNCTION secret_fn(x INT) RETURNS INT RETURN x + 1",
    )
    .unwrap();
    assert_eq!(run(&base, "SELECT secret_fn(1)").unwrap(), 1);
    for sql in [
        "SELECT Secret_Fn(1)",
        "SELECT default.Secret_Fn(1)",
        "SELECT id FROM range(3) WHERE id > (SELECT max(Secret_Fn(1)))",
    ] {
        let message = refusal(&caller, sql);
        assert!(message.contains("Secret_Fn"), "{sql}: {message}");
    }
}

#[test]
fn a_function_inside_a_view_is_refused_without_its_name() {
    let (base, caller, _dir) = sessions();
    run(
        &base,
        "CREATE FUNCTION secret_fn(x INT) RETURNS INT RETURN x + 1",
    )
    .unwrap();
    run(&base, "CREATE VIEW v AS SELECT secret_fn(1) AS a").unwrap();
    assert_eq!(run(&base, "SELECT * FROM v").unwrap(), 1);
    let message = refusal(&caller, "SELECT * FROM v");
    assert!(!message.contains("secret_fn"), "{message}");
}

/// The stored plan of a `DataFrame`'s view holds the Python function resolved: no name is looked up.
#[test]
fn a_python_relation_inside_a_global_view_is_refused_without_its_name() {
    let (base, caller, _dir) = sessions();
    let owner = unlimited(&base);
    let udf = PythonUdfDef {
        name: "secret_map".to_owned(),
        eval_type: PythonEvalType::MapArrowIter,
        return_type: DataType::Struct(StructType::new([StructField::new(
            "id",
            DataType::Long,
            true,
        )])),
        deterministic: true,
        thread_safe: true,
    };
    let df = owner
        .range(0, 3, 1, None)
        .map_in_python(&udf, 1, false)
        .unwrap();
    block_on(df.create_global_temp_view("gv")).unwrap();
    for sql in [
        "SELECT * FROM global_temp.gv",
        "SELECT 1 WHERE EXISTS (SELECT * FROM global_temp.gv)",
    ] {
        let message = refusal(&caller, sql);
        assert!(!message.contains("secret_map"), "{sql}: {message}");
    }
}

#[test]
fn a_data_source_inside_a_global_view_is_refused_before_it_runs() {
    let (base, caller, _dir) = sessions();
    let owner = unlimited(&base);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "id",
        ArrowDataType::Int64,
        true,
    )]));
    let runs = Arc::new(AtomicUsize::new(0));
    let (counted, declared) = (Arc::clone(&runs), Arc::clone(&schema));
    owner
        .register_batch_source(
            "secret_source",
            "secret_label",
            schema,
            Arc::new(move || {
                counted.fetch_add(1, Ordering::SeqCst);
                let ids = Arc::new(Int64Array::from(vec![1, 2]));
                let batch = RecordBatch::try_new(Arc::clone(&declared), vec![ids]).unwrap();
                Ok(vec![batch])
            }),
        )
        .unwrap();
    let df = block_on(owner.sql("SELECT id FROM secret_source")).unwrap();
    block_on(df.create_global_temp_view("gv")).unwrap();
    for sql in [
        "SELECT * FROM global_temp.gv",
        "SELECT 1 WHERE EXISTS (SELECT * FROM global_temp.gv)",
        "EXPLAIN SELECT * FROM global_temp.gv WHERE id = 1",
    ] {
        let message = refusal(&caller, sql);
        assert!(!message.contains("secret"), "{sql}: {message}");
    }
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    assert_eq!(run(&owner, "SELECT * FROM global_temp.gv").unwrap(), 2);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

/// A session made from a limited one never runs more than it.
#[test]
fn a_session_made_from_a_limited_one_is_limited() {
    let (base, caller, _dir) = sessions();
    run(&base, "CREATE FUNCTION f(x INT) RETURNS INT RETURN x").unwrap();
    let child = caller.new_read_only_session_as_with_profile(
        Principal::new("mia", PrincipalKind::User),
        Arc::new(AllowAll),
        base.spark_profile(),
    );
    refusal(&child, "SELECT f(1)");
    refusal(&caller.clone_session().unwrap(), "SELECT f(1)");
    refusal(&caller, "DROP FUNCTION f");
}

/// The setting cannot be changed in a session that only reads, so the session itself never
/// substitutes, nor does one made from it.
#[test]
fn variables_are_left_as_written() {
    let (base, caller, _dir) = sessions();
    let text = |s: &Session| {
        let batches = block_on(async {
            let df = s.sql("SELECT '${env:PATH}' AS path").await.unwrap();
            df.collect().await.unwrap()
        });
        arrow_cast::display::array_value_to_string(batches[0].column(0), 0).unwrap()
    };
    assert!(base.substitutes_variables());
    assert_ne!(text(&base), "${env:PATH}");
    for session in [caller.clone_session().unwrap(), caller] {
        assert!(!session.substitutes_variables());
        assert_eq!(text(&session), "${env:PATH}");
    }
}
