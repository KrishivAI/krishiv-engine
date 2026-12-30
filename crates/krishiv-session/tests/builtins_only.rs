// SPDX-License-Identifier: Apache-2.0
//! A session limited to built-in functions (`Session::new_built_ins_only_session_as_with_profile`):
//! a read that reaches a user function is refused, however it reaches it, and the refusal names the
//! function only when the caller wrote it.
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field, Schema};
use futures::executor::block_on;
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, KrishivUdfNotAvailable};
use krishiv_exec::python_eval::{PreparedUdf, UdfCallSpec, UdfRuntime};
use krishiv_exec::python_udtf::{UdtfAnalysis, UdtfAnalyzeSpec};
use krishiv_plan::analyzer::{PolicyVersion, RowColumnPolicy};
use krishiv_plan::{Expr, ExprNode, FunctionCall, PythonEvalType};
use krishiv_session::{
    AccessDecision, AccessPolicy, AllowAll, ArgField, EngineRuntime, InvokeContext, Principal,
    PrincipalKind, Privilege, PythonUdfDef, PythonUdtfDef, ReturnField, ScalarUdf, Securable,
    Session, Signature, UdfArg, UdfError,
};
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

#[test]
fn a_sql_table_function_is_refused() {
    let (base, caller, _dir) = sessions();
    run(
        &base,
        "CREATE FUNCTION secret_rows() RETURNS TABLE (o INT) RETURN SELECT 1",
    )
    .unwrap();
    run(&base, "CREATE VIEW v AS SELECT o FROM secret_rows()").unwrap();
    assert_eq!(run(&base, "SELECT * FROM v").unwrap(), 1);
    let message = refusal(&caller, "SELECT * FROM Secret_Rows()");
    assert!(message.contains("Secret_Rows"), "{message}");
    let message = refusal(&caller, "SELECT * FROM v");
    assert!(!message.contains("secret_rows"), "{message}");
}

/// `secret_native()` is 1, and counts its runs.
#[derive(Debug)]
struct Native(Signature, Arc<AtomicUsize>);

impl ScalarUdf for Native {
    fn name(&self) -> &str {
        "secret_native"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Long,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        _: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        self.1.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(Int64Array::from(vec![1; rows])))
    }
}

#[test]
fn a_native_function_inside_a_global_view_is_refused_before_it_runs() {
    let (base, caller, _dir) = sessions();
    let owner = unlimited(&base);
    let runs = Arc::new(AtomicUsize::new(0));
    owner
        .register_udf(Native(Signature::Exact(Vec::new()), Arc::clone(&runs)))
        .unwrap();
    let df = block_on(owner.sql("SELECT secret_native() AS a FROM range(2)")).unwrap();
    block_on(df.create_global_temp_view("gv")).unwrap();
    assert_eq!(run(&owner, "SELECT * FROM global_temp.gv").unwrap(), 2);
    let before = runs.load(Ordering::SeqCst);
    assert!(before > 0);
    let message = refusal(&caller, "SELECT * FROM global_temp.gv");
    assert!(!message.contains("secret_native"), "{message}");
    assert_eq!(runs.load(Ordering::SeqCst), before);
}

/// So no native function is ever in a limited session's own registry.
#[test]
fn a_native_function_cannot_be_registered() {
    let (_base, caller, _dir) = sessions();
    let native = Native(Signature::Exact(Vec::new()), Arc::default());
    let refused = caller.register_udf(native).unwrap_err();
    assert_eq!(
        refused.error_class().name(),
        "KRISHIV_MCP_STATEMENT_NOT_ALLOWED"
    );
    let unknown = run(&caller, "SELECT secret_native()").unwrap_err();
    assert_eq!(unknown.error_class().name(), "UNRESOLVED_ROUTINE");
}

/// A Python runtime that only answers `analyze`, and counts the calls.
#[derive(Debug, Default)]
struct Analyzes(Arc<AtomicUsize>);

impl UdfRuntime for Analyzes {
    fn prepare(&self, spec: &UdfCallSpec) -> Result<Arc<dyn PreparedUdf>, KrishivError> {
        Err(KrishivError::from(KrishivUdfNotAvailable {
            name: spec.name.clone(),
            version: spec.version.to_string(),
        }))
    }

    fn analyze_udtf(
        &self,
        _: &UdtfAnalyzeSpec,
    ) -> BoxFuture<'static, Result<UdtfAnalysis, KrishivError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(UdtfAnalysis {
            schema: DataType::Struct(StructType::new([StructField::new(
                "a",
                DataType::Integer,
                true,
            )])),
            pickled: Arc::from(b"pickled".to_vec()),
            with_single_partition: false,
            partition_by: Vec::new(),
            order_by: Vec::new(),
            select: Vec::new(),
        })))
    }
}

#[test]
fn python_functions_inside_a_global_view_are_refused_and_analyze_does_not_run() {
    let (base, caller, _dir) = sessions();
    let owner = unlimited(&base);
    let analyzed = Arc::new(AtomicUsize::new(0));
    // The caller's session has a runtime too, so only the gate can stop the call.
    for session in [&owner, &caller] {
        session.set_python_udf_runtime(Arc::new(Analyzes(Arc::clone(&analyzed))));
    }
    owner.register_python_udf(PythonUdfDef {
        name: "secret_scalar".to_owned(),
        eval_type: PythonEvalType::ArrowBatched,
        return_type: DataType::Long,
        deterministic: true,
        thread_safe: true,
    });
    let table = PythonUdtfDef {
        name: "secret_table".to_owned(),
        eval_type: PythonEvalType::ArrowTableUdf,
        return_type: None,
        deterministic: true,
    };
    owner.register_python_udtf(table.clone()).unwrap();
    for (view, sql) in [
        ("scalars", "SELECT secret_scalar(id) AS a FROM range(2)"),
        ("tables", "SELECT * FROM secret_table(1)"),
    ] {
        let df = block_on(owner.sql(sql)).unwrap();
        block_on(df.create_global_temp_view(view)).unwrap();
    }
    // An inline call resolves in any session, and outside the gate it does run `analyze`.
    let inline = |s: &Session| {
        let df = s.python_udtf_frame(&table, 1 << 31, Vec::new()).unwrap();
        block_on(df.schema())
    };
    inline(&owner).unwrap();
    let before = analyzed.load(Ordering::SeqCst);
    assert!(before > 0);
    let e = inline(&caller).unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
        "{e}"
    );
    let message = refusal(&caller, "SELECT * FROM global_temp.scalars");
    assert!(!message.contains("secret"), "{message}");
    // No session, its owner's included, can read a stored Python table function yet.
    for session in [&owner, &caller] {
        let e = run(session, "SELECT * FROM global_temp.tables").unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
        assert!(!e.to_string().contains("secret"), "{e}");
    }
    assert_eq!(analyzed.load(Ordering::SeqCst), before);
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

/// Reads of a table go through a row filter, or a mask of `id`, that calls `secret_fn`.
struct CallsAUserFunction {
    masked: bool,
}

impl AccessPolicy for CallsAUserFunction {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let call = Arc::new(Expr::new(ExprNode::Function(FunctionCall {
            sql_operator: None,
            name: "secret_fn".to_owned(),
            qualifier: Vec::new(),
            arg_names: Vec::new(),
            args: vec![Arc::new(Expr::column(["id"]))],
            distinct: false,
            filter: None,
            within_group: Vec::new(),
        })));
        let decision = if privilege != Privilege::Select {
            AccessDecision::Allow
        } else if self.masked {
            AccessDecision::AllowWith(RowColumnPolicy {
                column_masks: [("id".to_owned(), call)].into(),
                ..RowColumnPolicy::default()
            })
        } else {
            AccessDecision::AllowWith(RowColumnPolicy {
                row_filter: Some(call),
                ..RowColumnPolicy::default()
            })
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// The caller never wrote the function a policy's row filter or mask calls, so the read is refused as
/// one that uses a user function, without its name.
#[test]
fn a_row_filter_or_mask_that_calls_a_user_function_is_refused() {
    let (base, _, _dir) = sessions();
    for sql in [
        "CREATE FUNCTION secret_fn(x BIGINT) RETURNS BOOLEAN RETURN x > 1",
        "CREATE TABLE guarded AS SELECT id FROM range(3)",
    ] {
        run(&base, sql).unwrap();
    }
    for masked in [false, true] {
        let caller = base.new_built_ins_only_session_as_with_profile(
            Principal::new("mia", PrincipalKind::User),
            Arc::new(CallsAUserFunction { masked }),
            base.spark_profile(),
        );
        let e = run(&caller, "SELECT id FROM guarded").unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
            "{e}"
        );
        assert!(!e.to_string().contains("secret_fn"), "{e}");
    }
}

/// Denies the use of functions.
struct NoFunctions;

impl AccessPolicy for NoFunctions {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let function = matches!(securable, Securable::Function(_));
        let decision = if function && privilege == Privilege::Select {
            AccessDecision::Deny {
                reason: "private".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// The lookup records the function before its privilege is checked; a caller who may not use it is
/// not told that it is a user function.
#[test]
fn a_denied_user_function_is_answered_as_denied() {
    let (base, _, _dir) = sessions();
    run(&base, "CREATE FUNCTION f(x INT) RETURNS INT RETURN x").unwrap();
    let caller = base.new_built_ins_only_session_as_with_profile(
        Principal::new("mia", PrincipalKind::User),
        Arc::new(NoFunctions),
        base.spark_profile(),
    );
    for sql in ["SELECT f(1)", "SELECT id FROM range(3) WHERE f(id) = 1"] {
        let e = run(&caller, sql).expect_err(sql);
        let class = e.error_class().name();
        assert_eq!(class, "KRISHIV_INSUFFICIENT_PERMISSIONS", "{sql}: {e}");
    }
}

#[test]
fn a_read_only_copy_still_runs_built_ins_only() {
    let (base, caller, _dir) = sessions();
    run(&base, "CREATE FUNCTION f(x INT) RETURNS INT RETURN x").unwrap();
    let copy = caller.clone_read_only().unwrap();
    let sql = "SELECT 1 WHERE abs(-1) = 1";
    assert_eq!(run(&copy, sql).unwrap(), 1);
    refusal(&copy, "SELECT f(1)");
}
