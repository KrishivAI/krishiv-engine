// SPDX-License-Identifier: Apache-2.0
//! Tests of [`super::order_insensitive`] and [`crate::Scan::repeatability`].

use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;
use crate::expr::BoundColumn;
use crate::{AttrId, Builtin, FunctionKind, Literal, TableVersion};

fn col(t: DataType) -> Expr {
    Expr::new(ExprNode::Resolved(ResolvedExpr::Column(BoundColumn {
        id: AttrId(1),
        name: "c".to_owned(),
        data_type: t,
        nullable: true,
    })))
}

fn function(id: FunctionId, args: Vec<Expr>, t: DataType) -> ResolvedFunction {
    ResolvedFunction {
        id,
        kind: FunctionKind::Scalar,
        args: args.into_iter().map(Arc::new).collect(),
        distinct: false,
        filter: None,
        within_group: Vec::new(),
        data_type: t,
        nullable: true,
        deterministic: true,
    }
}

fn call(f: ResolvedFunction) -> Expr {
    Expr::new(ExprNode::Resolved(ResolvedExpr::Function(f)))
}

fn registry(name: &str) -> FunctionId {
    FunctionId::Registry {
        name: name.to_owned(),
        id: 0,
    }
}

fn named(name: &str, arg: Expr, t: DataType) -> Expr {
    call(function(registry(name), vec![arg], t))
}

#[test]
fn columns_literals_and_row_functions_hold() {
    let c = col(DataType::Integer);
    assert!(order_insensitive(&c, true));
    let one = Expr::new(ExprNode::Literal(Literal::Integer(1)));
    let sum = call(function(
        FunctionId::Builtin(Builtin::Add),
        vec![c, one],
        DataType::Integer,
    ));
    assert!(order_insensitive(&sum, true));
    let upper = named("upper", col(DataType::String), DataType::String);
    assert!(order_insensitive(&upper, true));
}

#[test]
fn a_nondeterministic_call_fails_at_any_depth() {
    let mut f = function(
        registry("upper"),
        vec![col(DataType::String)],
        DataType::String,
    );
    f.deterministic = false;
    let inner = call(f);
    assert!(!order_insensitive(&inner, false));
    let outer = named("lower", inner, DataType::String);
    assert!(!order_insensitive(&outer, false));
}

#[test]
fn an_unresolved_call_fails() {
    let e = named("no_such_function", col(DataType::Long), DataType::Long);
    assert!(!order_insensitive(&e, false));
}

#[test]
fn sum_and_max_read_the_argument_type_and_the_mode() {
    let sum = |t| named("sum", col(t), DataType::Long);
    assert!(order_insensitive(&sum(DataType::Integer), false));
    assert!(!order_insensitive(&sum(DataType::Integer), true));
    assert!(!order_insensitive(&sum(DataType::Double), false));
    let max = |t: DataType| named("max", col(t.clone()), t);
    assert!(order_insensitive(&max(DataType::Long), true));
    assert!(!order_insensitive(&max(DataType::Double), true));
}

#[test]
fn a_python_udf_holds_only_when_it_sees_one_row() {
    for (eval_type, holds) in [
        (PythonEvalType::ArrowBatched, true),
        (PythonEvalType::ScalarPandas, false),
    ] {
        let id = FunctionId::PythonUdf {
            name: "f".to_owned(),
            eval_type,
            version: 1,
            thread_safe: false,
            arg_names: Vec::new(),
        };
        let e = call(function(id, vec![col(DataType::Long)], DataType::Long));
        assert_eq!(order_insensitive(&e, true), holds, "{eval_type:?}");
    }
}

/// Its call is deterministic, and still sees a whole batch and the memory of the one before.
#[test]
fn a_wasm_udf_does_not_hold() {
    let id = FunctionId::WasmUdf {
        name: "f".to_owned(),
        version: 1,
        digest: [0; 32],
    };
    let f = function(id, vec![col(DataType::Long)], DataType::Long);
    assert!(f.deterministic);
    assert!(!order_insensitive(&call(f), false));
}

fn scan(source: ReadSource, version: Option<i64>) -> Repeatability {
    Scan {
        source,
        output: Vec::new(),
        version: version.map(|v| TableVersion(v).into()),
        variant_requests: Vec::new(),
        approx_nearest: None,
    }
    .repeatability()
}

#[test]
fn a_scan_repeats_by_its_version_or_its_files() {
    let files = |f: &str| ReadSource::files(f, Vec::new(), BTreeMap::new());
    let table = || ReadSource::table(vec!["t".to_owned()], BTreeMap::new());
    for f in krishiv_io::SPARK_FILE_SOURCES {
        assert_eq!(scan(files(f), None), Repeatability::IfUnchanged, "{f}");
    }
    assert_eq!(scan(files("delta"), None), Repeatability::NotRepeatable);
    assert_eq!(scan(files("delta"), Some(3)), Repeatability::Pinned);
    assert_eq!(scan(table(), None), Repeatability::NotRepeatable);
    assert_eq!(scan(table(), Some(0)), Repeatability::Pinned);
}

#[test]
fn a_connector_never_repeats_even_with_a_version() {
    let c = || ReadSource::connector("kafka", BTreeMap::new());
    assert_eq!(scan(c(), None), Repeatability::NotRepeatable);
    assert_eq!(scan(c(), Some(1)), Repeatability::NotRepeatable);
}
