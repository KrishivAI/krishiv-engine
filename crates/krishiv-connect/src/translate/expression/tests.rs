// SPDX-License-Identifier: Apache-2.0
//! Tests of the expression translation.

use krishiv_common::error::ErrorClass;
use krishiv_plan::{Expr, ExprNode, FunctionCall};

use super::super::testing::{attr, attr_with, conf, expr, fails, func, lit, proto_type};
use super::super::{TranslateConf, translate_expression};
use super::*;
use crate::proto::v4_3::data_type as dt;
use crate::proto::v4_3::expression::literal::LiteralType;

fn text(e: &Expression) -> String {
    translate_expression(e, &conf())
        .unwrap_or_else(|e| panic!("{e}"))
        .to_string()
}

fn err(e: &Expression) -> KrishivError {
    fails(translate_expression(e, &conf()))
}

fn function(e: &Expr) -> &FunctionCall {
    match &e.node {
        ExprNode::Function(f) => f,
        other => panic!("not a function: {other:?}"),
    }
}

#[test]
fn attributes_keep_their_plan_id_and_split_their_name() {
    let e = translate_expression(&attr_with("t.`a.b`", Some(7)), &conf()).unwrap();
    let ExprNode::Column(c) = &e.node else {
        panic!("not a column")
    };
    assert_eq!(c.name, ["t", "a.b"]);
    assert_eq!(c.plan_id, Some(PlanId(7)));
    assert_eq!(e.to_string(), "t.`a.b`@plan7");
    // plan_id 0 is a plan id like any other.
    assert_eq!(text(&attr_with("a", Some(0))), "a@plan0");
    assert_eq!(text(&attr("a")), "a");
}

#[test]
fn bad_attribute_names_and_metadata_columns() {
    assert_eq!(
        err(&attr("a..b")).error_class(),
        ErrorClass::InvalidAttributeNameSyntax
    );
    let metadata = expr(ExprType::UnresolvedAttribute(
        expression::UnresolvedAttribute {
            unparsed_identifier: "_metadata".into(),
            plan_id: Some(3),
            is_metadata_column: Some(true),
        },
    ));
    let metadata = translate_expression(&metadata, &conf()).unwrap();
    assert!(
        matches!(&metadata.node, ExprNode::Column(c) if c.metadata && c.plan_id == Some(PlanId(3))),
        "{metadata:?}"
    );
    // A metadata flag of false is the default.
    let plain = expr(ExprType::UnresolvedAttribute(
        expression::UnresolvedAttribute {
            unparsed_identifier: "a".into(),
            plan_id: None,
            is_metadata_column: Some(false),
        },
    ));
    assert_eq!(text(&plain), "a");
}

#[test]
fn operators_get_their_canonical_names() {
    let a = || attr("a");
    let b = || attr("b");
    // Every spelling the table of `krishiv_plan::function` lists.
    for (sent, canonical) in [
        ("==", "=="),
        ("=", "=="),
        ("<=>", "<=>"),
        ("<", "<"),
        ("<=", "<="),
        (">", ">"),
        (">=", ">="),
        ("and", "and"),
        ("AND", "and"),
        ("Or", "or"),
        ("not", "not"),
        ("+", "+"),
        ("-", "-"),
        ("*", "*"),
        ("/", "/"),
        ("%", "%"),
        ("negative", "negative"),
        ("isNull", "isnull"),
        ("isNotNull", "isnotnull"),
        ("in", "in"),
        ("between", "between"),
        ("like", "like"),
        ("ILIKE", "ilike"),
        ("rlike", "rlike"),
        ("when", "when"),
        ("concat", "concat"),
    ] {
        let e = translate_expression(&func(sent, vec![a(), b()]), &conf()).unwrap();
        assert_eq!(function(&e).name, canonical, "{sent}");
        assert_eq!(function(&e).args.len(), 2);
    }
}

#[test]
fn not_equal_is_not_of_equal() {
    for spelling in ["!=", "<>"] {
        let e = translate_expression(&func(spelling, vec![attr("a"), attr("b")]), &conf()).unwrap();
        assert_eq!(function(&e).name, "not", "{spelling}");
        let [inner] = function(&e).args.as_slice() else {
            panic!("one argument")
        };
        assert_eq!(function(inner).name, "==");
        assert_eq!(e.to_string(), "(NOT (a == b))");
    }
}

#[test]
fn other_functions_keep_their_name_and_distinct_flag() {
    let sum = expr(ExprType::UnresolvedFunction(
        expression::UnresolvedFunction {
            function_name: "Sum".into(),
            arguments: vec![attr("c")],
            is_distinct: true,
            ..expression::UnresolvedFunction::default()
        },
    ));
    let e = translate_expression(&sum, &conf()).unwrap();
    let call = function(&e);
    assert_eq!(
        (call.name.as_str(), call.distinct, call.filter.is_none()),
        ("Sum", true, true)
    );
    assert_eq!(
        text(&func(
            "count",
            vec![expr(ExprType::UnresolvedStar(Default::default()))]
        )),
        "count(*)"
    );
    assert_eq!(text(&func("current_date", vec![])), "current_date()");
    // The distinct flag survives on an operator too.
    let distinct_eq = expr(ExprType::UnresolvedFunction(
        expression::UnresolvedFunction {
            function_name: "=".into(),
            arguments: vec![attr("a"), attr("b")],
            is_distinct: true,
            ..expression::UnresolvedFunction::default()
        },
    ));
    assert!(function(&translate_expression(&distinct_eq, &conf()).unwrap()).distinct);
}

#[test]
fn qualified_and_internal_functions_are_unsupported() {
    let mut udf = expression::UnresolvedFunction {
        function_name: "db.f".into(),
        ..expression::UnresolvedFunction::default()
    };
    udf.is_user_defined_function = true;
    let e = err(&expr(ExprType::UnresolvedFunction(udf)));
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(
        e.message().contains("is_user_defined_function"),
        "{}",
        e.message()
    );
    let internal = expression::UnresolvedFunction {
        function_name: "product".into(),
        is_internal: Some(true),
        ..expression::UnresolvedFunction::default()
    };
    assert!(
        err(&expr(ExprType::UnresolvedFunction(internal)))
            .message()
            .contains("is_internal")
    );
    let not_internal = expression::UnresolvedFunction {
        function_name: "product".into(),
        is_internal: Some(false),
        ..expression::UnresolvedFunction::default()
    };
    assert_eq!(
        text(&expr(ExprType::UnresolvedFunction(not_internal))),
        "product()"
    );
}

#[test]
fn call_function_splits_the_qualifier_and_named_arguments_name_parameters() {
    let call = |name: &str, args: Vec<Expression>| {
        expr(ExprType::CallFunction(crate::proto::v4_3::CallFunction {
            function_name: name.into(),
            arguments: args,
        }))
    };
    let e = translate_expression(&call("upper", vec![attr("a")]), &conf()).unwrap();
    let f = function(&e);
    assert_eq!(
        (f.name.as_str(), f.qualifier.len(), f.args.len()),
        ("upper", 0, 1)
    );
    assert!(f.arg_names.is_empty() && !f.distinct);
    // `collate(value, 'name')` lowers to the COLLATE node, as the unresolved-function form does.
    let e = translate_expression(
        &call(
            "collate",
            vec![attr("a"), lit(LiteralType::String("utf8_lcase".into()))],
        ),
        &conf(),
    )
    .unwrap();
    assert!(matches!(e.node, ExprNode::Collate { .. }));
    // `=`, `==`, `!=` and `<>` are the canonical equality functions, as in the unresolved-function form.
    for (op, outer) in [("=", "=="), ("==", "=="), ("!=", "not"), ("<>", "not")] {
        let e = translate_expression(
            &call(&format!("`{op}`"), vec![attr("a"), attr("b")]),
            &conf(),
        )
        .unwrap();
        assert_eq!(function(&e).name, outer, "{op}");
    }
    // A named argument keeps `collate` an ordinary call (the analyzer rejects the name).
    let named_collate = expr(ExprType::UnresolvedFunction(
        expression::UnresolvedFunction {
            function_name: "collate".into(),
            arguments: vec![
                expr(ExprType::NamedArgumentExpression(Box::new(
                    crate::proto::v4_3::NamedArgumentExpression {
                        key: "bogus".into(),
                        value: Some(Box::new(attr("a"))),
                    },
                ))),
                lit(LiteralType::String("utf8_lcase".into())),
            ],
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
        },
    ));
    let e = translate_expression(&named_collate, &conf()).unwrap();
    assert_eq!(function(&e).name, "collate");
    // One argument is an ordinary call.
    let e = translate_expression(&call("collate", vec![attr("a")]), &conf()).unwrap();
    assert_eq!(function(&e).name, "collate");
    let e = translate_expression(&call("session.f", vec![]), &conf()).unwrap();
    assert_eq!(function(&e).qualifier, ["session"]);
    let named = expr(ExprType::NamedArgumentExpression(Box::new(
        crate::proto::v4_3::NamedArgumentExpression {
            key: "n".into(),
            value: Some(Box::new(attr("b"))),
        },
    )));
    let e = translate_expression(&call("f", vec![attr("a"), named.clone()]), &conf()).unwrap();
    assert_eq!(function(&e).arg_names, [None, Some("n".to_owned())]);
    // A named argument outside a call is refused, a name that does not parse is a syntax error.
    assert_eq!(
        err(&named).error_class(),
        ErrorClass::KrishivUnsupportedFeature
    );
    assert_eq!(
        err(&call("", vec![])).error_class(),
        ErrorClass::ParseSyntaxError
    );
}

fn alias(names: &[&str], metadata: Option<&str>) -> Expression {
    expr(ExprType::Alias(Box::new(expression::Alias {
        expr: Some(Box::new(attr("a"))),
        name: names.iter().map(|n| (*n).to_owned()).collect(),
        metadata: metadata.map(str::to_owned),
    })))
}

#[test]
fn aliases() {
    assert_eq!(text(&alias(&["x"], None)), "a AS x");
    assert_eq!(
        text(&alias(&["x"], Some(""))),
        "a AS x",
        "empty metadata is none"
    );
    let e = translate_expression(&alias(&["x"], Some("{\"k\":1}")), &conf()).unwrap();
    assert!(
        matches!(&e.node, ExprNode::Alias { expr, .. } if matches!(expr.node, ExprNode::WithMetadata { .. })),
        "{e:?}"
    );
    assert_eq!(text(&alias(&["x", "y"], None)), "a AS (x, y)");
    for metadata in ["{\"k\":1}", ""] {
        let e = err(&alias(&["x", "y"], Some(metadata)));
        assert_eq!(
            e.error_class(),
            ErrorClass::ConnectInvalidPlanAliasWithMultipleIdentifiersAndMetadata,
            "Spark takes no metadata with several names"
        );
    }
    let e = err(&alias(&[], None));
    assert_eq!(
        e.error_class(),
        ErrorClass::ConnectInvalidPlanFieldCannotBeEmpty
    );
    assert!(
        e.message().contains("name") && e.message().contains("Expression.Alias"),
        "{}",
        e.message()
    );
    let no_child = expr(ExprType::Alias(Box::new(expression::Alias {
        name: vec!["x".into()],
        ..expression::Alias::default()
    })));
    assert_eq!(
        err(&no_child).error_class(),
        ErrorClass::ConnectInvalidPlanInvalidOneOfFieldNotSet
    );
}

fn cast(to: Option<CastToType>, mode: i32) -> Expression {
    expr(ExprType::Cast(Box::new(expression::Cast {
        expr: Some(Box::new(attr("a"))),
        eval_mode: mode,
        cast_to_type: to,
    })))
}

#[test]
fn casts_take_a_type_or_a_ddl_string() {
    let int = CastToType::Type(proto_type(dt::Kind::Integer(dt::Integer::default())));
    assert_eq!(text(&cast(Some(int), 0)), "CAST(a AS INT)");
    for (ddl, shown) in [
        ("int", "INT"),
        ("decimal(5)", "DECIMAL(5,0)"),
        ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ"),
        ("  bigint ", "BIGINT"),
    ] {
        assert_eq!(
            text(&cast(Some(CastToType::TypeStr(ddl.into())), 0)),
            format!("CAST(a AS {shown})"),
            "{ddl}"
        );
    }
    let decimal = CastToType::Type(proto_type(dt::Kind::Decimal(dt::Decimal {
        precision: Some(10),
        scale: Some(2),
        ..dt::Decimal::default()
    })));
    assert_eq!(text(&cast(Some(decimal), 0)), "CAST(a AS DECIMAL(10,2))");
}

/// A cast's type string reads a bare `TIMESTAMP` as `spark.sql.timestampType` names it (Spark
/// Connect parses it with the session's `DataTypeAstBuilder`), at any depth; a typed cast and
/// `TIMESTAMP_LTZ` keep their type.
#[test]
fn a_cast_type_string_follows_the_session_timestamp_type() {
    let mut conf = TranslateConf::default();
    conf.parser.timestamp_ntz = true;
    let under = |ddl: &str, conf: &TranslateConf| {
        translate_expression(&cast(Some(CastToType::TypeStr(ddl.into())), 0), conf)
            .unwrap()
            .to_string()
    };
    assert_eq!(under("timestamp", &conf), "CAST(a AS TIMESTAMP_NTZ)");
    assert_eq!(
        under("array<timestamp>", &conf),
        "CAST(a AS ARRAY<TIMESTAMP_NTZ>)"
    );
    assert_eq!(under("timestamp_ltz", &conf), "CAST(a AS TIMESTAMP)");
    assert_eq!(
        under("timestamp", &TranslateConf::default()),
        "CAST(a AS TIMESTAMP)"
    );
}

#[test]
fn cast_eval_modes() {
    let to = || Some(CastToType::TypeStr("int".into()));
    let mode = |m| {
        let e = translate_expression(&cast(to(), m), &conf()).unwrap();
        match &e.node {
            ExprNode::Cast { mode, .. } => *mode,
            other => panic!("not a cast: {other:?}"),
        }
    };
    assert_eq!(mode(0), CastMode::Default);
    assert_eq!(mode(1), CastMode::Legacy);
    assert_eq!(mode(2), CastMode::Ansi);
    assert_eq!(mode(3), CastMode::Try);
    assert_eq!(
        mode(99),
        CastMode::Default,
        "an unknown mode is the default, as in Spark"
    );
    assert_eq!(text(&cast(to(), 3)), "TRY_CAST(a AS INT)");
}

#[test]
fn cast_errors() {
    assert_eq!(
        err(&cast(None, 0)).error_class(),
        ErrorClass::ConnectInvalidPlanInvalidOneOfFieldNotSet
    );
    let e = err(&cast(Some(CastToType::TypeStr("array<char(3)>".into())), 0));
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    let e = err(&cast(Some(CastToType::TypeStr("notatype".into())), 0));
    assert_eq!(e.error_class(), ErrorClass::UnsupportedDatatype);
    let e = err(&cast(Some(CastToType::TypeStr("".into())), 0));
    assert_eq!(e.error_class(), ErrorClass::ParseEmptyStatement);
    let e = err(&cast(
        Some(CastToType::Type(proto_type(dt::Kind::Char(
            dt::Char::default(),
        )))),
        0,
    ));
    assert_eq!(
        e.error_class(),
        ErrorClass::ConnectInvalidPlanInvalidOneOfFieldNotSupported
    );
    let no_input = expr(ExprType::Cast(Box::new(expression::Cast {
        cast_to_type: Some(CastToType::TypeStr("int".into())),
        ..expression::Cast::default()
    })));
    assert_eq!(
        err(&no_input).error_class(),
        ErrorClass::ConnectInvalidPlanInvalidOneOfFieldNotSet
    );
}

#[test]
fn collate_and_collated_casts() {
    // `F.collate(col, "name")` and `Column.collate("name")` arrive as the function `collate`.
    let collate = |name: &str| {
        func(
            "collate",
            vec![attr("a"), lit(LiteralType::String(name.into()))],
        )
    };
    let e = translate_expression(&collate("utf8_lcase"), &conf()).unwrap();
    let ExprNode::Collate {
        expr: value,
        collation,
        name,
    } = &e.node
    else {
        panic!("not a COLLATE: {e:?}");
    };
    assert!(matches!(&value.node, ExprNode::Column(c) if c.name == ["a"]));
    assert_eq!(
        *collation,
        krishiv_types::Collation::parse("UTF8_LCASE").unwrap()
    );
    assert_eq!(name, "utf8_lcase");
    assert_eq!(
        err(&collate("NO_SUCH_COLLATION")).error_class(),
        ErrorClass::CollationInvalidName
    );
    // A collation that is not a string literal stays an ordinary call.
    let e = translate_expression(&func("collate", vec![attr("a"), attr("b")]), &conf()).unwrap();
    assert_eq!(function(&e).name, "collate");
    // `collate` with DISTINCT is an ordinary call, not the COLLATE form.
    let distinct = expr(ExprType::UnresolvedFunction(
        expression::UnresolvedFunction {
            function_name: "collate".into(),
            arguments: vec![attr("a"), lit(LiteralType::String("utf8_lcase".into()))],
            is_distinct: true,
            is_user_defined_function: false,
            is_internal: None,
        },
    ));
    let e = translate_expression(&distinct, &conf()).unwrap();
    assert_eq!(function(&e).name, "collate");
    // A cast to a collated string, by type or by DDL string, stays refused until Connect types
    // are gated by profile and backed by a golden (Opus review of #531).
    for to in [
        CastToType::Type(proto_type(dt::Kind::String(dt::String {
            collation: "UTF8_LCASE".into(),
            ..dt::String::default()
        }))),
        CastToType::TypeStr("string collate UTF8_LCASE".into()),
    ] {
        assert_eq!(
            err(&cast(Some(to), 0)).error_class(),
            ErrorClass::KrishivUnsupportedFeature
        );
    }
}

fn star(target: Option<&str>, plan_id: Option<i64>) -> Expression {
    expr(ExprType::UnresolvedStar(expression::UnresolvedStar {
        unparsed_target: target.map(str::to_owned),
        plan_id,
    }))
}

#[test]
fn stars() {
    assert_eq!(text(&star(None, None)), "*");
    assert_eq!(text(&star(Some("t.*"), None)), "t.*");
    assert_eq!(text(&star(Some("`a.b`.c.*"), None)), "`a.b`.c.*");
    assert_eq!(text(&star(None, Some(4))), "*@plan4");
    assert_eq!(text(&star(None, Some(0))), "*@plan0");
    let e = err(&star(Some("t"), None));
    assert_eq!(
        e.error_class(),
        ErrorClass::ConnectInvalidPlanUnresolvedStarTargetInvalid
    );
    assert!(
        e.message().contains("'t'") || e.message().contains(" t"),
        "{}",
        e.message()
    );
    assert_eq!(
        err(&star(Some("*"), None)).error_class(),
        ErrorClass::ConnectInvalidPlanUnresolvedStarTargetInvalid
    );
    assert_eq!(
        err(&star(Some("t.*"), Some(1))).error_class(),
        ErrorClass::ConnectInvalidPlanUnresolvedStarWithBothTargetAndPlanId
    );
    assert_eq!(
        err(&star(Some("a..b.*"), None)).error_class(),
        ErrorClass::InvalidAttributeNameSyntax
    );
}

#[test]
fn unsupported_expression_kinds_are_named() {
    for (kind, name) in [
        (
            ExprType::UnresolvedRegex(Default::default()),
            "unresolved_regex",
        ),
        (ExprType::SortOrder(Box::default()), "sort_order"),
        (
            ExprType::SubqueryExpression(Default::default()),
            "subquery_expression",
        ),
    ] {
        let e = err(&expr(kind));
        assert_eq!(
            e.error_class(),
            ErrorClass::ConnectInvalidPlanInvalidOneOfFieldNotSupported,
            "{name}"
        );
        assert_eq!(e.sql_state(), Some("56K00"));
        assert!(
            e.message().contains("spark.connect.Expression")
                && e.message().contains(&name.to_ascii_uppercase()),
            "{name}: {}",
            e.message()
        );
    }
}

#[test]
fn extract_value_is_the_call_sql_subscripts_lower_to() {
    let extract = |child: Option<Expression>, extraction: Option<Expression>| {
        expr(ExprType::UnresolvedExtractValue(Box::new(
            expression::UnresolvedExtractValue {
                child: child.map(Box::new),
                extraction: extraction.map(Box::new),
            },
        )))
    };
    let key = lit(LiteralType::String("k".into()));
    let e = extract(Some(attr_with("m", None)), Some(key.clone()));
    assert_eq!(text(&e), text_of_sql("m['k']"));
    let ExprNode::Function(f) = &translate_expression(&e, &conf()).unwrap().node else {
        panic!("not a call")
    };
    assert_eq!(f.sql_operator.as_deref(), Some("unresolvedextractvalue"));

    for unset in [
        extract(None, Some(key)),
        extract(Some(attr_with("m", None)), None),
    ] {
        assert_eq!(err(&unset).sql_state(), Some("56K00"));
    }
}

#[test]
fn an_unset_expression_is_a_plan_error() {
    let e = err(&Expression::default());
    assert_eq!(
        e.error_class(),
        ErrorClass::ConnectInvalidPlanInvalidOneOfFieldNotSet
    );
    assert!(e.message().contains("EXPR_TYPE_NOT_SET"), "{}", e.message());
    // A literal inside a function is translated, and an unset one fails it.
    let e = err(&func("f", vec![Expression::default()]));
    assert_eq!(
        e.error_class(),
        ErrorClass::ConnectInvalidPlanInvalidOneOfFieldNotSet
    );
}

fn order(direction: i32, nulls: i32) -> expression::SortOrder {
    expression::SortOrder {
        child: Some(Box::new(attr("a"))),
        direction,
        null_ordering: nulls,
    }
}

#[test]
fn sort_orders_default_like_spark() {
    let conf = TranslateConf::default();
    let mut t = Translator::new(&conf);
    let mut show = |d, n| {
        let o = t.sort_order(&order(d, n)).unwrap();
        (o.direction, o.nulls)
    };
    assert_eq!(
        show(1, 1),
        (SortDirection::Ascending, NullOrdering::NullsFirst)
    );
    assert_eq!(
        show(1, 2),
        (SortDirection::Ascending, NullOrdering::NullsLast)
    );
    assert_eq!(
        show(2, 1),
        (SortDirection::Descending, NullOrdering::NullsFirst)
    );
    assert_eq!(
        show(2, 2),
        (SortDirection::Descending, NullOrdering::NullsLast)
    );
    // Spark: only ASCENDING is ascending and only NULLS_FIRST is nulls first.
    assert_eq!(
        show(0, 0),
        (SortDirection::Descending, NullOrdering::NullsLast)
    );
    assert_eq!(
        show(7, 7),
        (SortDirection::Descending, NullOrdering::NullsLast)
    );
    let no_child = expression::SortOrder::default();
    assert!(t.sort_order(&no_child).is_err());
}

#[test]
fn literals_are_translated_in_place() {
    assert_eq!(text(&lit(LiteralType::Integer(5))), "5");
    assert_eq!(text(&lit(LiteralType::String("it's".into()))), "'it\\'s'");
}

#[test]
fn deep_expressions_translate_on_a_small_stack() {
    // 900 nested calls (the IR allows 1000 levels) on a thread with 1 MiB:
    // the translator moves to a big stack after a few levels.
    let deep = nested_not(900);
    on_small_stack(1 << 20, move || {
        let e = translate_expression(&deep, &conf()).expect("translates");
        assert!(e.to_string().starts_with("(NOT (NOT"));
        drop(deep);
    });
}

#[test]
fn expressions_deeper_than_the_ir_are_too_complex() {
    for (depth, ok) in [(999, true), (1000, false)] {
        // `depth` calls and the literal at the bottom: depth + 1 levels.
        let deep = nested_not(depth);
        let result = std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(move || {
                let r = translate_expression(&deep, &conf());
                drop(deep);
                r.map(|_| ())
            })
            .unwrap()
            .join()
            .unwrap();
        match (ok, result) {
            (true, Ok(())) => {}
            (false, Err(e)) => assert_eq!(e.error_class(), ErrorClass::FailedToParseTooComplex),
            (ok, r) => panic!("depth {depth}: expected ok={ok}, got {r:?}"),
        }
    }
}

/// `not(not(... not(true)))`, `calls` deep.
fn nested_not(calls: usize) -> Expression {
    let mut e = lit(LiteralType::Boolean(true));
    for _ in 0..calls {
        e = func("not", vec![e]);
    }
    e
}

/// Runs `f` on a thread with `stack` bytes.
fn on_small_stack(stack: usize, f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(stack)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn an_expression_string_is_parsed_like_select_expr() {
    let e = expr(ExprType::ExpressionString(expression::ExpressionString {
        expression: "a + 1 AS b".to_owned(),
    }));
    assert_eq!(text(&e), text_of_sql("a + 1 AS b"));
    // The parser's own error, with its class, and no echo of the text.
    let bad = expr(ExprType::ExpressionString(expression::ExpressionString {
        expression: "CANARY +".to_owned(),
    }));
    let e = err(&bad);
    assert_eq!(
        e.error_class(),
        ErrorClass::from_name("PARSE_SYNTAX_ERROR").unwrap()
    );
}

#[test]
fn an_expression_string_is_parsed_with_the_conf_parser_options() {
    // `"x"` is a string literal by default and an identifier under `doubleQuotedIdentifiers`:
    // the options are the conf's.
    let e = expr(ExprType::ExpressionString(expression::ExpressionString {
        expression: "\"x\"".to_owned(),
    }));
    let default = translate_expression(&e, &TranslateConf::default()).unwrap();
    let conf = TranslateConf {
        parser: krishiv_sql::ParserOptions {
            double_quoted_identifiers: true,
            ..krishiv_sql::ParserOptions::default()
        },
        ..TranslateConf::default()
    };
    let quoted = translate_expression(&e, &conf).unwrap();
    assert_ne!(default, quoted);
    // The control: the default options give the same answer as the default conf.
    let control = TranslateConf {
        parser: krishiv_sql::ParserOptions::default(),
        ..TranslateConf::default()
    };
    assert_eq!(translate_expression(&e, &control).unwrap(), default);
}

fn text_of_sql(sql: &str) -> String {
    krishiv_sql::parse_and_lower_named_expression(
        sql,
        &krishiv_sql::ParserOptions::default(),
        krishiv_plan::SourceId(u32::MAX),
    )
    .unwrap()
    .to_string()
}

fn lambda_variable(name: &str) -> Expression {
    expr(ExprType::UnresolvedNamedLambdaVariable(
        expression::UnresolvedNamedLambdaVariable {
            name_parts: vec![name.to_owned()],
        },
    ))
}

fn lambda(params: &[&str], body: Expression) -> Expression {
    expr(ExprType::LambdaFunction(Box::new(
        expression::LambdaFunction {
            function: Some(Box::new(body)),
            arguments: params
                .iter()
                .map(|p| expression::UnresolvedNamedLambdaVariable {
                    name_parts: vec![(*p).to_owned()],
                })
                .collect(),
        },
    )))
}

#[test]
fn a_lambda_is_a_lambda_over_its_variables() {
    // F.transform(xs, lambda x, i: x + i)
    let body = func("+", vec![lambda_variable("x"), lambda_variable("i")]);
    let e = translate_expression(&lambda(&["x", "i"], body), &conf()).unwrap();
    let ExprNode::Lambda { params, body } = &e.node else {
        panic!("not a lambda: {e:?}")
    };
    assert_eq!(
        params.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        ["x", "i"]
    );
    assert_eq!(body.to_string(), "(x + i)");
    // As the argument of the call, the way the client sends it.
    let call = func(
        "transform",
        vec![attr("xs"), lambda(&["x"], lambda_variable("x"))],
    );
    assert_eq!(text(&call), "transform(xs, (x) -> x)");
}

#[test]
fn a_lambda_variable_needs_a_name_and_a_parameter_a_plain_one() {
    let nameless = expr(ExprType::UnresolvedNamedLambdaVariable(
        expression::UnresolvedNamedLambdaVariable { name_parts: vec![] },
    ));
    assert_eq!(
        err(&nameless).error_class(),
        ErrorClass::ConnectInvalidPlanUnresolvedNamedLambdaVariableRequiresNamePart
    );
    let qualified = expr(ExprType::LambdaFunction(Box::new(
        expression::LambdaFunction {
            function: Some(Box::new(lambda_variable("x"))),
            arguments: vec![expression::UnresolvedNamedLambdaVariable {
                name_parts: vec!["a".into(), "b".into()],
            }],
        },
    )));
    assert_eq!(
        err(&qualified).error_class(),
        ErrorClass::KrishivUnsupportedFeature
    );
}

#[test]
fn a_lambda_takes_one_to_three_parameters_each_with_a_name() {
    for count in [0_usize, 4] {
        let params: Vec<String> = (0..count).map(|i| format!("x{i}")).collect();
        let refs: Vec<&str> = params.iter().map(String::as_str).collect();
        let e = err(&lambda(&refs, lambda_variable("x")));
        assert_eq!(
            e.error_class(),
            ErrorClass::ConnectInvalidPlanLambdaFunctionArgumentCountInvalid
        );
        assert!(e.message().contains(&format!("got {count} ones")), "{e}");
    }
    let nameless = expr(ExprType::LambdaFunction(Box::new(
        expression::LambdaFunction {
            function: Some(Box::new(lambda_variable("x"))),
            arguments: vec![expression::UnresolvedNamedLambdaVariable { name_parts: vec![] }],
        },
    )));
    assert_eq!(
        err(&nameless).error_class(),
        ErrorClass::ConnectInvalidPlanUnresolvedNamedLambdaVariableRequiresNamePart
    );
}

#[test]
fn a_window_expression_carries_partition_order_and_frame() {
    use expression::window::{
        WindowFrame,
        window_frame::{FrameBoundary, FrameType, frame_boundary::Boundary},
    };
    let bound = |b| Some(Box::new(FrameBoundary { boundary: Some(b) }));
    let w = expr(ExprType::Window(Box::new(expression::Window {
        window_function: Some(Box::new(func("row_number", vec![]))),
        partition_spec: vec![attr("k")],
        order_spec: vec![expression::SortOrder {
            child: Some(Box::new(attr("v"))),
            direction: expression::sort_order::SortDirection::Ascending as i32,
            null_ordering: expression::sort_order::NullOrdering::SortNullsFirst as i32,
        }],
        frame_spec: Some(Box::new(WindowFrame {
            frame_type: FrameType::Row as i32,
            lower: bound(Boundary::Unbounded(true)),
            upper: bound(Boundary::CurrentRow(true)),
        })),
    })));
    let e = translate_expression(&w, &conf()).unwrap();
    let krishiv_plan::ExprNode::Window(win) = &e.node else {
        panic!("a window expression")
    };
    let krishiv_plan::WindowSpecRef::Spec(spec) = &win.window else {
        panic!("an inline window")
    };
    assert_eq!(spec.partition_by.len(), 1);
    assert_eq!(spec.order_by.len(), 1);
    let frame = spec.frame.as_ref().unwrap();
    assert_eq!(frame.units, krishiv_plan::FrameUnits::Rows);
    assert_eq!(frame.lower, krishiv_plan::FrameBound::UnboundedPreceding);
    assert_eq!(frame.upper, krishiv_plan::FrameBound::CurrentRow);

    // A frame with no lower bound is refused, and so is a missing window function.
    let no_lower = expr(ExprType::Window(Box::new(expression::Window {
        window_function: Some(Box::new(func("row_number", vec![]))),
        frame_spec: Some(Box::new(WindowFrame {
            frame_type: FrameType::Row as i32,
            lower: None,
            upper: bound(Boundary::CurrentRow(true)),
        })),
        ..Default::default()
    })));
    assert!(translate_expression(&no_lower, &conf()).is_err());
    let no_function = expr(ExprType::Window(Box::default()));
    assert!(translate_expression(&no_function, &conf()).is_err());
}

#[test]
fn window_frames_take_value_bounds_range_units_and_refuse_an_undefined_type() {
    use expression::window::{
        WindowFrame,
        window_frame::{FrameBoundary, FrameType, frame_boundary::Boundary},
    };
    let boundary = |b| Some(Box::new(FrameBoundary { boundary: Some(b) }));
    let window = |frame_type: FrameType, lower, upper| {
        expr(ExprType::Window(Box::new(expression::Window {
            window_function: Some(Box::new(func("sum", vec![attr("v")]))),
            frame_spec: Some(Box::new(WindowFrame {
                frame_type: frame_type as i32,
                lower,
                upper,
            })),
            ..Default::default()
        })))
    };
    let frame_of = |w: &Expression| {
        let e = translate_expression(w, &conf()).unwrap();
        let krishiv_plan::ExprNode::Window(win) = &e.node else {
            panic!("a window expression")
        };
        let krishiv_plan::WindowSpecRef::Spec(spec) = &win.window else {
            panic!("an inline window")
        };
        spec.frame.clone().unwrap()
    };
    // `rangeBetween(-1, 1)`: value bounds keep their expressions, the units are RANGE.
    let w = window(
        FrameType::Range,
        boundary(Boundary::Value(Box::new(attr("lo")))),
        boundary(Boundary::Value(Box::new(attr("hi")))),
    );
    let f = frame_of(&w);
    assert_eq!(f.units, krishiv_plan::FrameUnits::Range);
    assert!(matches!(f.lower, krishiv_plan::FrameBound::Offset(_)));
    assert!(matches!(f.upper, krishiv_plan::FrameBound::Offset(_)));
    // CURRENT ROW to UNBOUNDED FOLLOWING.
    let w = window(
        FrameType::Row,
        boundary(Boundary::CurrentRow(true)),
        boundary(Boundary::Unbounded(true)),
    );
    let f = frame_of(&w);
    assert_eq!(f.lower, krishiv_plan::FrameBound::CurrentRow);
    assert_eq!(f.upper, krishiv_plan::FrameBound::UnboundedFollowing);
    // An undefined frame type, and a boundary with nothing set, are refused.
    let w = window(
        FrameType::Undefined,
        boundary(Boundary::CurrentRow(true)),
        boundary(Boundary::CurrentRow(true)),
    );
    assert!(translate_expression(&w, &conf()).is_err());
    let w = window(
        FrameType::Row,
        Some(Box::new(FrameBoundary { boundary: None })),
        boundary(Boundary::CurrentRow(true)),
    );
    assert!(translate_expression(&w, &conf()).is_err());
}

#[test]
fn lag_and_lead_without_an_offset_or_default_get_spark_s_constructors() {
    for name in ["lag", "lead"] {
        assert_eq!(
            text(&func(name, vec![attr("id")])),
            format!("{name}(id, 1, NULL)")
        );
        assert_eq!(
            text(&func(name, vec![attr("id"), lit(LiteralType::Integer(2))])),
            format!("{name}(id, 2, NULL)")
        );
        assert_eq!(
            text(&func(
                name,
                vec![
                    attr("id"),
                    lit(LiteralType::Integer(2)),
                    lit(LiteralType::Integer(7))
                ]
            )),
            format!("{name}(id, 2, 7)")
        );
    }
}

#[test]
fn product_takes_the_internal_name_of_the_aggregate() {
    for name in ["product", "Product"] {
        let e = translate_expression(&func(name, vec![attr("x")]), &conf()).unwrap();
        assert_eq!(function(&e).name, "__product", "{name}");
    }
    // Any other argument count is left to resolve as written.
    let e = translate_expression(&func("product", vec![attr("x"), attr("y")]), &conf()).unwrap();
    assert_eq!(function(&e).name, "product");
}
