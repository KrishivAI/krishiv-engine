// SPDX-License-Identifier: Apache-2.0
//! Unit tests for constant folding.

use krishiv_common::error::ErrorClass;
use krishiv_types::DecimalType;

use super::*;
use crate::analyzer::{BuiltinFunctions, FunctionLookup};

fn one_row_map(pairs: &[(&str, Option<&str>)]) -> ArrayRef {
    use arrow_array::builder::{MapBuilder, StringBuilder};
    let mut b = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for (k, v) in pairs {
        b.keys().append_value(k);
        match v {
            Some(v) => b.values().append_value(v),
            None => b.values().append_null(),
        }
    }
    b.append(true).unwrap();
    Arc::new(b.finish())
}

#[test]
fn a_string_map_and_a_binary_fold_to_constants() {
    let m = one_row_map(&[("mode", Some("PERMISSIVE")), ("k", None)]);
    assert_eq!(
        string_map(&m),
        Some(vec![
            ("mode".to_owned(), Some("PERMISSIVE".to_owned())),
            ("k".to_owned(), None)
        ])
    );
    assert_eq!(string_map(&one_row_map(&[])), Some(Vec::new()));
    let b: ArrayRef = Arc::new(arrow_array::BinaryArray::from(vec![&[1u8, 2, 3][..]]));
    assert!(matches!(
        value(&b, true),
        Ok(Constant::Binary(v)) if v == [1, 2, 3]
    ));
}

fn constant(e: &Expr, ansi: bool) -> Option<Constant> {
    super::constant(
        &Arc::new(e.clone()),
        Conf::new(ansi, true, false, (false, false), SparkProfile::V4_2, None),
        &mut Memo::default(),
        &BuiltinFunctions::new(),
    )
}

fn lit(v: Literal) -> Expr {
    Expr::new(ExprNode::Literal(v))
}

fn cast(v: Literal, to: DataType) -> Expr {
    cast_of(lit(v), to)
}

fn cast_of(inner: Expr, to: DataType) -> Expr {
    Expr::new(ExprNode::Cast {
        expr: Arc::new(inner),
        to,
        mode: CastMode::Default,
    })
}

fn dec(unscaled: i128, p: u32, s: u32) -> Literal {
    Literal::Decimal {
        unscaled,
        data_type: DecimalType::try_new(p, s).unwrap(),
    }
}

fn class(c: Option<Constant>) -> Option<ErrorClass> {
    match c {
        Some(Constant::Error(e)) => Some(e.error_class()),
        _ => None,
    }
}

/// Spark 4.2: `round(x, CAST(1.5 AS FLOAT))` has scale 1.
#[test]
fn casts_of_literals_to_numbers_fold() {
    let n = |v: i64| Some(Constant::Integral(v));
    let f = |v: i64| Some(Constant::Fractional(v));
    let ansi = true;
    assert_eq!(
        constant(&cast(Literal::Integer(7), DataType::Byte), ansi),
        n(7)
    );
    assert_eq!(
        constant(&cast(Literal::Byte(-3), DataType::Long), ansi),
        n(-3)
    );
    assert_eq!(constant(&cast(dec(15, 2, 1), DataType::Float), ansi), f(1));
    assert_eq!(
        constant(&cast(dec(-15, 2, 1), DataType::Double), ansi),
        f(-1)
    );
    assert_eq!(
        constant(&cast(Literal::Double(2.9), DataType::Float), ansi),
        f(2)
    );
    // A decimal target rounds half up first: 1.5 is 2 at scale 0.
    assert_eq!(
        constant(
            &cast(
                dec(15, 2, 1),
                DataType::Decimal(DecimalType::try_new(10, 0).unwrap())
            ),
            ansi
        ),
        f(2)
    );
    assert_eq!(
        constant(
            &cast(
                dec(15, 2, 1),
                DataType::Decimal(DecimalType::try_new(10, 2).unwrap())
            ),
            ansi
        ),
        f(1)
    );
    // Strings parse as the cast kernel parses them.
    assert_eq!(
        constant(
            &cast(Literal::String("2.7".to_owned()), DataType::Float),
            ansi
        ),
        f(2)
    );
    assert_eq!(
        constant(
            &cast(Literal::String(" 12 ".to_owned()), DataType::Integer),
            ansi
        ),
        n(12)
    );
    // Casts nest.
    let inner = cast(Literal::Integer(3), DataType::Float);
    assert_eq!(constant(&cast_of(inner, DataType::Double), ansi), f(3));
    // A NULL stays NULL through any cast.
    assert_eq!(
        constant(&cast(Literal::Null(None), DataType::Float), ansi),
        Some(Constant::Null)
    );
    // Literals alone: a fractional one is the INT it casts to.
    assert_eq!(constant(&lit(Literal::Double(-2.5)), ansi), f(-2));
    assert_eq!(constant(&lit(dec(15, 2, 1)), ansi), f(1));
    assert_eq!(constant(&lit(Literal::Long(5)), ansi), n(5));
}

/// A cast Spark raises on is an error value, raised by the function
/// that reads it; legacy mode follows the kernels' legacy rules.
#[test]
fn failing_casts_fold_to_errors() {
    let ansi = true;
    assert_eq!(
        class(constant(&cast(Literal::Integer(300), DataType::Byte), ansi)),
        Some(ErrorClass::CastOverflow)
    );
    assert_eq!(
        class(constant(
            &cast(Literal::Double(1e30), DataType::Integer),
            ansi
        )),
        Some(ErrorClass::CastOverflow)
    );
    assert_eq!(
        class(constant(&lit(Literal::Double(1e30)), ansi)),
        Some(ErrorClass::CastOverflow)
    );
    assert_eq!(
        class(constant(
            &cast(Literal::String("x".to_owned()), DataType::Float),
            ansi
        )),
        Some(ErrorClass::CastInvalidInput)
    );
    assert_eq!(
        class(constant(
            &cast(
                dec(995, 3, 1),
                DataType::Decimal(DecimalType::try_new(2, 0).unwrap())
            ),
            ansi
        )),
        Some(ErrorClass::NumericValueOutOfRangeWithSuggestion)
    );
    // Not ANSI: the malformed string is NULL, the wrapped byte is 44.
    assert_eq!(
        constant(
            &cast(Literal::String("x".to_owned()), DataType::Float),
            false
        ),
        Some(Constant::Null)
    );
    assert_eq!(
        constant(&cast(Literal::Integer(300), DataType::Byte), false),
        Some(Constant::Integral(44))
    );
}

/// Casts to `STRING` and `DATE` fold through the cast kernels: a number
/// or a date has a string, a well-formed string has a date. A folded
/// date is not a value the typing rules read, but the calls reading it
/// still fold.
#[test]
fn casts_to_string_and_date_fold() {
    assert_eq!(
        constant(&cast(Literal::Date(0), DataType::String), true),
        string("1970-01-01")
    );
    assert_eq!(
        constant(
            &cast(Literal::String("2024-01-01".to_owned()), DataType::Date),
            true
        ),
        None
    );
    assert_eq!(
        constant(
            &named(
                "year",
                vec![cast(
                    Literal::String("2024-01-01".to_owned()),
                    DataType::Date
                )],
                DataType::Integer
            ),
            true
        ),
        Some(Constant::Integral(2024))
    );
    assert_eq!(
        constant(
            &named(
                "length",
                vec![cast(Literal::Integer(12), DataType::String)],
                DataType::Integer
            ),
            true
        ),
        Some(Constant::Integral(2))
    );
    // Malformed input fails as the cast kernels fail it.
    assert_eq!(
        class(constant(
            &cast(Literal::String("x".to_owned()), DataType::Date),
            true
        )),
        Some(ErrorClass::CastInvalidInput)
    );
}

/// What is neither foldable nor a literal is not a constant.
#[test]
fn other_expressions_are_not_constants() {
    let ansi = true;
    let col = Expr::new(ExprNode::Column(crate::ColumnRef::new(vec![
        "a".to_owned(),
    ])));
    assert_eq!(constant(&col, ansi), None);
    assert_eq!(constant(&cast_of(col, DataType::Float), ansi), None);
}

fn call(id: FunctionId, args: Vec<Expr>, data_type: DataType) -> Expr {
    Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id,
            kind: FunctionKind::Scalar,
            args: args.into_iter().map(Arc::new).collect(),
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type,
            nullable: true,
            deterministic: true,
        },
    )))
}

fn op(b: Builtin, args: Vec<Expr>, data_type: DataType) -> Expr {
    call(FunctionId::Builtin(b), args, data_type)
}

#[test]
fn the_length_of_an_oversized_repeat_folds_without_building_it() {
    let repeat = named(
        "repeat",
        vec![
            lit(Literal::String("x".to_owned())),
            lit(Literal::Integer(1_048_577)),
        ],
        DataType::String,
    );
    let length = named("length", vec![repeat.clone()], DataType::Integer);
    assert_eq!(constant(&length, true), Some(Constant::Integral(1_048_577)));
    // The string itself stays unfolded (its size limit holds).
    assert_eq!(constant(&repeat, true), None);
}

#[test]
fn the_length_of_a_repeat_past_the_byte_offset_limit_is_not_folded() {
    // 2^30 characters of two bytes each fit an INT as a count, not as bytes: the kernel
    // refuses that size, so the call stays unfolded and fails there.
    let repeat = named(
        "repeat",
        vec![
            lit(Literal::String("\u{e9}".to_owned())),
            lit(Literal::Integer(1_073_741_824)),
        ],
        DataType::String,
    );
    let length = named("length", vec![repeat], DataType::Integer);
    assert_eq!(constant(&length, true), None);
}

fn named(name: &str, args: Vec<Expr>, data_type: DataType) -> Expr {
    call(
        FunctionId::Registry {
            name: name.to_owned(),
            id: 0,
        },
        args,
        data_type,
    )
}

fn udf(name: &str, version: u32, args: Vec<Expr>, deterministic: bool) -> Expr {
    Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            within_group: Vec::new(),
            id: FunctionId::Udf {
                name: name.to_owned(),
                version,
            },
            kind: FunctionKind::Scalar,
            args: args.into_iter().map(Arc::new).collect(),
            distinct: false,
            filter: None,
            data_type: DataType::Integer,
            nullable: true,
            deterministic,
        },
    )))
}

/// `x + 1` over `INT`, deterministic or not, failing at version 9.
#[derive(Debug)]
struct TestUdf {
    name: &'static str,
    version: u32,
    deterministic: bool,
}

impl krishiv_udf_sdk::ScalarUdf for TestUdf {
    fn name(&self) -> &str {
        self.name
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn signature(&self) -> &krishiv_udf_sdk::Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<krishiv_udf_sdk::Signature> = OnceLock::new();
        SIG.get_or_init(|| {
            krishiv_udf_sdk::Signature::Exact(vec![krishiv_udf_sdk::UdfInputType::Exact(
                DataType::Integer,
            )])
        })
    }

    fn return_field(
        &self,
        _: &[krishiv_udf_sdk::ArgField],
    ) -> Result<krishiv_udf_sdk::ReturnField, krishiv_udf_sdk::UdfError> {
        Ok(krishiv_udf_sdk::ReturnField {
            data_type: DataType::Integer,
            nullable: true,
        })
    }

    fn properties(&self) -> krishiv_udf_sdk::UdfProperties {
        krishiv_udf_sdk::UdfProperties {
            deterministic: self.deterministic,
            null_handling: krishiv_udf_sdk::NullHandling::Strict,
        }
    }

    fn invoke(
        &self,
        args: &[krishiv_udf_sdk::UdfArg<'_>],
        rows: usize,
        _: &krishiv_udf_sdk::InvokeContext,
    ) -> Result<ArrayRef, krishiv_udf_sdk::UdfError> {
        use arrow_array::Int32Array;
        if self.version == 9 {
            return Err(krishiv_udf_sdk::UdfError::new("test failure"));
        }
        let input = args[0].array();
        let input = input
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| krishiv_udf_sdk::UdfError::new("needs INT"))?;
        assert_eq!(
            input.len(),
            if matches!(args[0], krishiv_udf_sdk::UdfArg::Scalar(_)) {
                1
            } else {
                rows
            }
        );
        Ok(Arc::new(
            input
                .iter()
                .map(|v| v.map(|v| v.wrapping_add(1)))
                .collect::<Int32Array>(),
        ))
    }
}

/// A registry hosting `TestUdf` at versions 2 (deterministic) and 3
/// (nondeterministic), plus a failing version 9.
#[derive(Debug, Default)]
struct TestUdfs {
    library: krishiv_udf_sdk::UdfLibrary,
}

impl TestUdfs {
    fn new() -> Self {
        let library = krishiv_udf_sdk::UdfLibrary::new();
        for (name, version, deterministic) in [
            ("test_udf", 2, true),
            ("test_udf_nondet", 3, false),
            ("test_udf_failing", 9, true),
        ] {
            library
                .register(Arc::new(TestUdf {
                    name,
                    version,
                    deterministic,
                }))
                .unwrap();
        }
        Self { library }
    }
}

impl FunctionRegistry for TestUdfs {
    fn lookup(&self, _name: &[String], _profile: SparkProfile) -> FunctionLookup {
        FunctionLookup::NotFound
    }

    fn resolve_udf(&self, name: &str, version: u32) -> Option<Arc<dyn krishiv_udf_sdk::ScalarUdf>> {
        self.library.get_versioned(name, version)
    }

    fn version(&self) -> u64 {
        self.library.version()
    }
}

fn fold_udf(name: &str, version: u32, deterministic: bool) -> Option<Constant> {
    super::constant(
        &Arc::new(udf(name, version, vec![int(41)], deterministic)),
        Conf::new(true, true, false, (false, false), SparkProfile::V4_2, None),
        &mut Memo::default(),
        &TestUdfs::new(),
    )
}

/// A deterministic UDF call of literals folds through the binding; a
/// failure folds to the raising-literal form, and anything else does
/// not fold.
#[test]
fn udf_calls_fold_like_builtin_calls() {
    // `test_udf@2` is deterministic: folds to its value.
    assert_eq!(fold_udf("test_udf", 2, true), Some(Constant::Integral(42)));
    // `test_udf_nondet@3` is nondeterministic: never folds.
    assert_eq!(fold_udf("test_udf_nondet", 3, false), None);
    // An unregistered version never folds.
    assert_eq!(fold_udf("test_udf", 4, true), None);
    // A failure folds to the raising-literal form.
    assert_eq!(
        class(fold_udf("test_udf_failing", 9, true)),
        Some(ErrorClass::FailedExecuteUdf)
    );
    // A non-literal argument never folds.
    let col = Expr::new(ExprNode::Column(crate::ColumnRef::new(vec![
        "a".to_owned(),
    ])));
    assert_eq!(
        super::constant(
            &Arc::new(udf("test_udf", 2, vec![col], true)),
            Conf::new(true, true, false, (false, false), SparkProfile::V4_2, None),
            &mut Memo::default(),
            &TestUdfs::new(),
        ),
        None
    );
    // A cast of a literal folds first, as for built-ins (implicit
    // casts no longer block folding).
    assert_eq!(
        super::constant(
            &Arc::new(udf(
                "test_udf",
                2,
                vec![cast_of(lit(Literal::Short(41)), DataType::Integer)],
                true
            )),
            Conf::new(true, true, false, (false, false), SparkProfile::V4_2, None),
            &mut Memo::default(),
            &TestUdfs::new(),
        ),
        Some(Constant::Integral(42))
    );
    // A nested UDF call folds first too.
    assert_eq!(
        super::constant(
            &Arc::new(udf(
                "test_udf",
                2,
                vec![udf("test_udf", 2, vec![int(41)], true)],
                true
            )),
            Conf::new(true, true, false, (false, false), SparkProfile::V4_2, None),
            &mut Memo::default(),
            &TestUdfs::new(),
        ),
        Some(Constant::Integral(43))
    );
    // An argument that folds to an error propagates, as for built-ins.
    assert_eq!(
        class(super::constant(
            &Arc::new(udf(
                "test_udf",
                2,
                vec![udf("test_udf_failing", 9, vec![int(41)], true)],
                true
            )),
            Conf::new(true, true, false, (false, false), SparkProfile::V4_2, None),
            &mut Memo::default(),
            &TestUdfs::new(),
        )),
        Some(ErrorClass::FailedExecuteUdf)
    );
    // The fixtures expose their contracts directly.
    let registry = TestUdfs::new();
    assert!(matches!(
        registry.lookup(&["anything".to_owned()], SparkProfile::V4_2),
        FunctionLookup::NotFound
    ));
    assert!(registry.version() > 0);
    let udf_impl = TestUdf {
        name: "test_udf",
        version: 2,
        deterministic: true,
    };
    assert_eq!(krishiv_udf_sdk::ScalarUdf::name(&udf_impl), "test_udf");
    assert_eq!(krishiv_udf_sdk::ScalarUdf::version(&udf_impl), 2);
    let field = krishiv_udf_sdk::ScalarUdf::return_field(&udf_impl, &[]).unwrap();
    assert_eq!(field.data_type, DataType::Integer);
    assert!(field.nullable);
    let props = krishiv_udf_sdk::ScalarUdf::properties(&udf_impl);
    assert!(props.deterministic);
    // The column path reports its rows.
    let array: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![1, 2]));
    let out = krishiv_udf_sdk::ScalarUdf::invoke(
        &udf_impl,
        &[krishiv_udf_sdk::UdfArg::Column(&array)],
        2,
        &krishiv_udf_sdk::InvokeContext {
            partition: 0,
            ansi: true,
            time_zone: None,
        },
    )
    .unwrap();
    assert_eq!(out.len(), 2);
}

fn int(v: i32) -> Expr {
    lit(Literal::Integer(v))
}

fn text(v: &str) -> Expr {
    lit(Literal::String(v.to_owned()))
}

fn truth(v: bool) -> Expr {
    lit(Literal::Boolean(v))
}

fn string(v: &str) -> Option<Constant> {
    Some(Constant::String(v.to_owned()))
}

/// An expression whose folding raises under ANSI: `1 / 0` over doubles.
fn failing() -> Expr {
    op(
        Builtin::Divide,
        vec![lit(Literal::Double(1.0)), lit(Literal::Double(0.0))],
        DataType::Double,
    )
}

/// `e_n = e_(n-1) + e_(n-1)` over one shared node each: 2^n evaluations
/// without a memo, one per node with it, and a second fold of the same
/// expression (an enclosing call's) evaluates nothing again.
#[test]
fn a_shared_subtree_folds_once() {
    let long = || lit(Literal::Long(1));
    let mut e = Arc::new(op(Builtin::Add, vec![long(), long()], DataType::Long));
    let depth = 200;
    for _ in 0..depth {
        e = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id: FunctionId::Builtin(Builtin::Add),
                kind: FunctionKind::Scalar,
                args: vec![Arc::clone(&e), Arc::clone(&e)],
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type: DataType::Long,
                nullable: false,
                deterministic: true,
            },
        ))));
    }
    let conf = Conf::new(false, true, false, (false, false), SparkProfile::V4_2, None);
    let mut memo = Memo::default();
    // 2 * 2^200 wraps to 0 in legacy mode: the value is the kernels'.
    let first = super::constant(&e, conf, &mut memo, &BuiltinFunctions::new());
    assert!(first.is_some());
    assert_eq!(memo.map.len(), depth + 1, "one entry per distinct node");
    assert_eq!(
        super::constant(&e, conf, &mut memo, &BuiltinFunctions::new()),
        first
    );
    assert_eq!(memo.map.len(), depth + 1);
    // Another setting folds under its own entries.
    let ansi = Conf::new(true, true, false, (false, false), SparkProfile::V4_2, None);
    let _ = super::constant(&e, ansi, &mut memo, &BuiltinFunctions::new());
    assert_eq!(memo.map.len(), 2 * (depth + 1));
}

/// The kernels raise the session's Spark line's error: `%` by zero is
/// `DIVIDE_BY_ZERO` before 4.1 and `REMAINDER_BY_ZERO` after it.
#[test]
fn folding_follows_the_session_spark_line() {
    let rem = Arc::new(op(
        Builtin::Remainder,
        vec![int(1), int(0)],
        DataType::Integer,
    ));
    let class = |profile| match super::constant(
        &rem,
        Conf::new(true, true, false, (false, false), profile, None),
        &mut Memo::default(),
        &BuiltinFunctions::new(),
    ) {
        Some(Constant::Error(e)) => e.error_class(),
        other => panic!("{other:?}"),
    };
    assert_eq!(class(SparkProfile::V4_0), ErrorClass::DivideByZero);
    assert_eq!(class(SparkProfile::V3_5), ErrorClass::DivideByZero);
    assert_eq!(class(SparkProfile::V4_1), ErrorClass::RemainderByZero);
    assert_eq!(class(SparkProfile::V4_2), ErrorClass::RemainderByZero);
}

#[test]
fn arithmetic_folds_through_the_kernels() {
    let sum = |a, b| op(Builtin::Add, vec![int(a), int(b)], DataType::Integer);
    let n = |v: i64| Some(Constant::Integral(v));
    assert_eq!(constant(&sum(1, 2), true), n(3));
    let nested = op(
        Builtin::Multiply,
        vec![sum(1, 2), int(3)],
        DataType::Integer,
    );
    assert_eq!(constant(&nested, true), n(9));
    // Overflow raises under ANSI and wraps in legacy mode.
    assert_eq!(
        class(constant(&sum(i32::MAX, 1), true)),
        Some(ErrorClass::ArithmeticOverflow)
    );
    assert_eq!(constant(&sum(i32::MAX, 1), false), n(i64::from(i32::MIN)));
    let sub = op(Builtin::Subtract, vec![int(1), int(5)], DataType::Integer);
    assert_eq!(constant(&sub, true), n(-4));
    let neg = op(Builtin::Negative, vec![int(5)], DataType::Integer);
    assert_eq!(constant(&neg, true), n(-5));
    let rem = op(Builtin::Remainder, vec![int(7), int(4)], DataType::Integer);
    assert_eq!(constant(&rem, true), n(3));
    let long = |v: i64| lit(Literal::Long(v));
    let div = op(
        Builtin::IntegralDivide,
        vec![long(7), long(2)],
        DataType::Long,
    );
    assert_eq!(constant(&div, true), n(3));
    // Division by zero: an error, or NULL.
    assert_eq!(
        class(constant(&failing(), true)),
        Some(ErrorClass::DivideByZero)
    );
    assert_eq!(constant(&failing(), false), Some(Constant::Null));
    // A double is the integer it truncates to.
    let half = op(
        Builtin::Add,
        vec![lit(Literal::Double(1.5)), lit(Literal::Double(1.5))],
        DataType::Double,
    );
    assert_eq!(constant(&half, true), Some(Constant::Fractional(3)));
    // NULL operands give NULL.
    let null = op(
        Builtin::Add,
        vec![cast(Literal::Null(None), DataType::Integer), int(1)],
        DataType::Integer,
    );
    assert_eq!(constant(&null, true), Some(Constant::Null));
    let mixed = op(
        Builtin::Add,
        vec![int(1), lit(Literal::Long(1))],
        DataType::Long,
    );
    assert_eq!(constant(&mixed, true), None);
}

#[test]
fn comparisons_and_logic_fold() {
    let b = |v: bool| Some(Constant::Boolean(v));
    let lt = |x, y| op(Builtin::Lt, vec![int(x), int(y)], DataType::Boolean);
    assert_eq!(constant(&lt(1, 2), true), b(true));
    assert_eq!(constant(&lt(2, 1), true), b(false));
    let with_null = op(
        Builtin::Eq,
        vec![lit(Literal::Null(None)), int(1)],
        DataType::Boolean,
    );
    assert_eq!(constant(&with_null, true), Some(Constant::Null));
    assert_eq!(
        constant(
            &op(Builtin::Not, vec![truth(true)], DataType::Boolean),
            true
        ),
        b(false)
    );
    assert_eq!(
        constant(&op(Builtin::IsNull, vec![int(1)], DataType::Boolean), true),
        b(false)
    );
    assert_eq!(
        constant(
            &op(
                Builtin::IsNotNull,
                vec![lit(Literal::Null(None))],
                DataType::Boolean
            ),
            true
        ),
        b(false)
    );
    let null = || lit(Literal::Null(Some(DataType::Boolean)));
    let and = |x, y| op(Builtin::And, vec![x, y], DataType::Boolean);
    let or = |x, y| op(Builtin::Or, vec![x, y], DataType::Boolean);
    assert_eq!(constant(&and(truth(true), truth(true)), true), b(true));
    assert_eq!(constant(&and(truth(true), truth(false)), true), b(false));
    assert_eq!(
        constant(&and(truth(true), null()), true),
        Some(Constant::Null)
    );
    assert_eq!(constant(&and(null(), truth(false)), true), b(false));
    assert_eq!(constant(&or(truth(false), truth(false)), true), b(false));
    assert_eq!(constant(&or(null(), truth(true)), true), b(true));
    assert_eq!(
        constant(&or(truth(false), null()), true),
        Some(Constant::Null)
    );
    // The left operand decides, as in Spark: its error is raised, and
    // a decided left operand hides the right one's.
    let boom = || {
        op(
            Builtin::Eq,
            vec![failing(), lit(Literal::Double(0.0))],
            DataType::Boolean,
        )
    };
    assert_eq!(constant(&and(truth(false), boom()), true), b(false));
    assert_eq!(constant(&or(truth(true), boom()), true), b(true));
    assert_eq!(
        class(constant(&and(boom(), truth(false)), true)),
        Some(ErrorClass::DivideByZero)
    );
    assert_eq!(
        class(constant(&and(truth(true), boom()), true)),
        Some(ErrorClass::DivideByZero)
    );
}

#[test]
fn conditionals_evaluate_lazily() {
    let n = |v: i64| Some(Constant::Integral(v));
    let boom = || op(Builtin::Add, vec![int(i32::MAX), int(1)], DataType::Integer);
    let when = |args| op(Builtin::When, args, DataType::Integer);
    assert_eq!(
        constant(&when(vec![truth(true), int(1), boom()]), true),
        n(1)
    );
    assert_eq!(
        constant(&when(vec![truth(false), boom(), int(2)]), true),
        n(2)
    );
    assert_eq!(
        constant(&when(vec![truth(false), int(1), truth(true), int(3)]), true),
        n(3)
    );
    // No branch taken and no ELSE: NULL.
    assert_eq!(
        constant(&when(vec![truth(false), int(1)]), true),
        Some(Constant::Null)
    );
    // The taken branch's error is raised.
    assert_eq!(
        class(constant(&when(vec![truth(true), boom(), int(1)]), true)),
        Some(ErrorClass::ArithmeticOverflow)
    );
    let coalesce = |args| named("coalesce", args, DataType::Integer);
    assert_eq!(
        constant(
            &coalesce(vec![lit(Literal::Null(None)), int(2), boom()]),
            true
        ),
        n(2)
    );
    assert_eq!(
        constant(&coalesce(vec![lit(Literal::Null(None))]), true),
        Some(Constant::Null)
    );
    let iff = |c, a, b| named("if", vec![c, a, b], DataType::Integer);
    assert_eq!(constant(&iff(truth(true), int(1), boom()), true), n(1));
    assert_eq!(constant(&iff(truth(false), boom(), int(2)), true), n(2));
    assert_eq!(
        constant(&iff(lit(Literal::Null(None)), boom(), int(2)), true),
        n(2)
    );
    // One argument that is not foldable keeps the call from folding.
    let col = Expr::new(ExprNode::Column(crate::ColumnRef::new(vec![
        "a".to_owned(),
    ])));
    assert_eq!(constant(&iff(truth(true), int(1), col), true), None);
}

#[test]
fn strings_and_registry_functions_fold() {
    let concat = |parts: Vec<Expr>| op(Builtin::Concat, parts, DataType::String);
    assert_eq!(
        constant(&concat(vec![text("a"), text("b")]), true),
        string("ab")
    );
    let null = lit(Literal::Null(None));
    assert_eq!(
        constant(&concat(vec![text("a"), null]), true),
        Some(Constant::Null)
    );
    assert_eq!(
        constant(
            &concat(vec![text("a"), lit(Literal::String(String::new()))]),
            true
        ),
        string("a")
    );
    let cmp = op(Builtin::Lt, vec![text("a"), text("b")], DataType::Boolean);
    assert_eq!(constant(&cmp, true), Some(Constant::Boolean(true)));
    // Casts to a string fold through the cast kernels, so `concat` of
    // mixed literals folds too.
    assert_eq!(
        constant(&cast(Literal::Integer(12), DataType::String), true),
        string("12")
    );
    let mixed = |parts: Vec<Expr>| op(Builtin::Concat, parts, DataType::String);
    assert_eq!(
        constant(
            &named(
                "length",
                vec![mixed(vec![
                    text("a"),
                    cast(Literal::Integer(1), DataType::String)
                ])],
                DataType::Integer
            ),
            true
        ),
        Some(Constant::Integral(2))
    );
    // Deterministic string, math and arithmetic functions.
    assert_eq!(
        constant(&named("upper", vec![text("ab")], DataType::String), true),
        string("AB")
    );
    assert_eq!(
        constant(&named("length", vec![text("abc")], DataType::Integer), true),
        Some(Constant::Integral(3))
    );
    let abs = named("abs", vec![int(-2)], DataType::Integer);
    assert_eq!(constant(&abs, true), Some(Constant::Integral(2)));
    // The day and field datetime functions fold over dates; a folded
    // date has no constant (the typing rules do not read dates), so
    // `date_add` of literals is still not a constant, while `year` of
    // one is. Clock, session and unknown functions never fold.
    let date = lit(Literal::Date(0));
    assert_eq!(
        constant(&named("date_add", vec![date, int(1)], DataType::Date), true),
        None
    );
    assert_eq!(
        constant(
            &named("year", vec![lit(Literal::Date(0))], DataType::Integer),
            true
        ),
        Some(Constant::Integral(1970))
    );
    assert_eq!(
        constant(
            &named(
                "datediff",
                vec![lit(Literal::Date(1)), lit(Literal::Date(0))],
                DataType::Integer
            ),
            true
        ),
        Some(Constant::Integral(1))
    );
    // Over timestamps the same functions read the session time zone,
    // which the folder has not: they stay unfolded.
    assert_eq!(
        constant(
            &named(
                "year",
                vec![cast(
                    Literal::String("2024-01-01".to_owned()),
                    DataType::Timestamp
                )],
                DataType::Integer
            ),
            true
        ),
        None
    );
    for clock in ["current_date", "current_timestamp", "localtimestamp"] {
        assert_eq!(
            constant(&named(clock, vec![], DataType::Date), true),
            None,
            "{clock}"
        );
    }
    assert_eq!(
        constant(&named("nosuchfn", vec![int(1)], DataType::Integer), true),
        None
    );
    // A function the kernels lack for the argument types is not folded.
    assert_eq!(
        constant(&named("abs", vec![text("x")], DataType::Integer), true),
        None
    );
    // Nondeterministic, `DISTINCT` and filtered calls are not constants.
    let mut f = ResolvedFunction {
        id: FunctionId::Registry {
            name: "abs".to_owned(),
            id: 0,
        },
        kind: FunctionKind::Scalar,
        args: vec![Arc::new(int(1))],
        distinct: false,
        filter: None,
        within_group: Vec::new(),
        data_type: DataType::Integer,
        nullable: false,
        deterministic: false,
    };
    let expr =
        |f: &ResolvedFunction| Expr::new(ExprNode::Resolved(ResolvedExpr::Function(f.clone())));
    assert_eq!(constant(&expr(&f), true), None);
    f.deterministic = true;
    assert_eq!(constant(&expr(&f), true), Some(Constant::Integral(1)));
    f.distinct = true;
    assert_eq!(constant(&expr(&f), true), None);
    f.distinct = false;
    f.filter = Some(Arc::new(truth(true)));
    assert_eq!(constant(&expr(&f), true), None);
    f.filter = None;
    f.kind = FunctionKind::Aggregate;
    assert_eq!(constant(&expr(&f), true), None);
}

#[test]
fn a_literal_is_not_a_folded_expression() {
    assert!(is_literal(&truth(true)));
    assert!(!is_literal(&op(
        Builtin::Not,
        vec![truth(false)],
        DataType::Boolean
    )));
    assert!(!is_literal(&cast(Literal::Integer(1), DataType::Long)));
    // `constant` folds the second; the flag of `first` needs the first.
    assert_eq!(
        constant(
            &op(Builtin::Not, vec![truth(false)], DataType::Boolean),
            true
        ),
        Some(Constant::Boolean(true))
    );
}

/// A foldable expression near [`crate::MAX_DEPTH`] folds on a 2 MiB
/// thread: every `STEP` levels hop to a fresh stack, so without the hop
/// this overflows the thread's stack.
#[test]
fn deep_foldable_expression_survives_small_stack() {
    let mut e = int(0);
    for _ in 0..crate::MAX_DEPTH - 1 {
        e = op(Builtin::Add, vec![e, int(1)], DataType::Integer);
    }
    let e = Arc::new(e);
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(move || {
            let conf = Conf::new(false, true, false, (false, false), SparkProfile::V4_2, None);
            let mut memo = Memo::default();
            assert_eq!(
                super::constant(&e, conf, &mut memo, &BuiltinFunctions::new()),
                Some(Constant::Integral(crate::MAX_DEPTH as i64 - 1))
            );
        })
        .unwrap()
        .join()
        .unwrap();
}
/// A cast to a narrower `TIME` folds to the value the executor gives (R3 review 13).
#[test]
fn a_cast_to_a_narrow_time_folds_to_the_cut_value() {
    let fold_to = |text: &str, p: u32| {
        let e = Arc::new(cast(
            Literal::String(text.to_owned()),
            DataType::time(p).unwrap(),
        ));
        let conf = Conf::new(true, true, false, (false, false), SparkProfile::V4_2, None);
        let a = array(&e, conf, &mut Memo::default(), &BuiltinFunctions::new())
            .expect("folds")
            .expect("valid");
        a.as_primitive::<Time64NanosecondType>().value(0)
    };
    let noon = 12 * 3_600 * 1_000_000_000_i64;
    // Spark 4.2: a string cast to `time(p)` keeps six digits whatever `p`
    // (goldens `cast_str_time`, `cast_str_time6`).
    assert_eq!(fold_to("12:00:00.123456789", 6), noon + 123_456_000);
    assert_eq!(fold_to("12:00:00.123456789", 0), noon + 123_456_000);
    assert_eq!(fold_to("12:00:00.123456789", 9), noon + 123_456_789);
    assert_eq!(fold_to("01:00:00", 6), 3_600 * 1_000_000_000);
    // Spark 4.3: the analyzer reads the string as a `time(9)` first, which
    // a cast to `time(p)` cuts to `p` digits.
    let via_nanos = |text: &str, p: u32| {
        let nine = cast(Literal::String(text.to_owned()), DataType::time(9).unwrap());
        let e = Arc::new(cast_of(nine, DataType::time(p).unwrap()));
        let conf = Conf::new(true, true, false, (false, false), SparkProfile::V4_3, None);
        let a = array(&e, conf, &mut Memo::default(), &BuiltinFunctions::new())
            .expect("folds")
            .expect("valid");
        a.as_primitive::<Time64NanosecondType>().value(0)
    };
    assert_eq!(via_nanos("12:00:00.123456789", 0), noon);
    assert_eq!(via_nanos("12:00:00.123456789", 3), noon + 123_000_000);
    assert_eq!(via_nanos("12:00:00.123456789", 7), noon + 123_456_700);
}

#[test]
fn a_large_string_map_folds_and_a_non_string_map_does_not() {
    use arrow_array::builder::{Int32Builder, LargeStringBuilder, MapBuilder};
    let mut b = MapBuilder::new(None, LargeStringBuilder::new(), LargeStringBuilder::new());
    b.keys().append_value("sep");
    b.values().append_value(";");
    b.keys().append_value("k");
    b.values().append_null();
    b.append(true).unwrap();
    let m: ArrayRef = Arc::new(b.finish());
    assert_eq!(
        string_map(&m),
        Some(vec![
            ("sep".to_owned(), Some(";".to_owned())),
            ("k".to_owned(), None)
        ])
    );
    let mut b = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
    b.keys().append_value(1);
    b.values().append_value(2);
    b.append(true).unwrap();
    let m: ArrayRef = Arc::new(b.finish());
    assert_eq!(string_map(&m), None);
    let not_a_map: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    assert_eq!(string_map(&not_a_map), None);
}

#[test]
fn folded_arrays_of_every_constant_type_become_constants() {
    use arrow_array::{
        BinaryViewArray, DurationMicrosecondArray, IntervalYearMonthArray, LargeBinaryArray,
        NullArray, TimestampMicrosecondArray,
    };
    let of = |a: ArrayRef| value(&a, false).unwrap();
    assert_eq!(of(Arc::new(NullArray::new(1))), Constant::Null);
    assert_eq!(of(Arc::new(Int32Array::from(vec![None]))), Constant::Null);
    assert_eq!(
        of(Arc::new(BooleanArray::from(vec![true]))),
        Constant::Boolean(true)
    );
    assert_eq!(
        of(Arc::new(Int8Array::from(vec![-8i8]))),
        Constant::Integral(-8)
    );
    assert_eq!(
        of(Arc::new(Int16Array::from(vec![300i16]))),
        Constant::Integral(300)
    );
    assert_eq!(
        of(Arc::new(Int64Array::from(vec![1i64 << 40]))),
        Constant::Integral(1 << 40)
    );
    assert_eq!(
        of(Arc::new(StringArray::from(vec!["x"]))),
        Constant::String("x".to_owned())
    );
    assert_eq!(
        of(Arc::new(LargeBinaryArray::from(vec![&[7u8][..]]))),
        Constant::Binary(vec![7])
    );
    assert_eq!(
        of(Arc::new(BinaryViewArray::from(vec![&[8u8, 9][..]]))),
        Constant::Binary(vec![8, 9])
    );
    assert_eq!(
        of(Arc::new(DurationMicrosecondArray::from(vec![5_000_000i64]))),
        Constant::Interval(5_000_000)
    );
    assert_eq!(
        of(Arc::new(IntervalYearMonthArray::from(vec![14]))),
        Constant::Interval(14)
    );
    assert_eq!(
        of(Arc::new(
            TimestampMicrosecondArray::from(vec![86_400_000_000i64]).with_timezone("UTC")
        )),
        Constant::Timestamp(86_400_000_000)
    );
    assert_eq!(
        of(Arc::new(Float64Array::from(vec![2.75f64]))),
        Constant::Fractional(2)
    );
    assert_eq!(
        of(Arc::new(Float32Array::from(vec![-1.5f32]))),
        Constant::Fractional(-1)
    );
    let d: ArrayRef = Arc::new(
        Decimal128Array::from(vec![12_345i128])
            .with_precision_and_scale(10, 2)
            .unwrap(),
    );
    assert_eq!(of(d), Constant::Fractional(123));
    // Out of INT range: saturated without ANSI (Java's `(int)`), the
    // cast's overflow error with it.
    let big: ArrayRef = Arc::new(Float64Array::from(vec![1e12f64]));
    assert_eq!(
        value(&big, false).unwrap(),
        Constant::Fractional(i64::from(i32::MAX))
    );
    assert!(value(&big, true).is_err());
    let date: ArrayRef = Arc::new(Date32Array::from(vec![1]));
    assert!(value(&date, false).is_err());
}

#[test]
fn quantile_percentages_read_as_doubles() {
    use arrow_array::builder::{Float64Builder, ListBuilder};
    let one = |a: ArrayRef| doubles_of(&a).unwrap();
    assert_eq!(one(Arc::new(Int8Array::from(vec![1i8]))), vec![Some(1.0)]);
    assert_eq!(one(Arc::new(Int16Array::from(vec![2i16]))), vec![Some(2.0)]);
    assert_eq!(one(Arc::new(Int32Array::from(vec![3]))), vec![Some(3.0)]);
    assert_eq!(one(Arc::new(Int64Array::from(vec![4i64]))), vec![Some(4.0)]);
    assert_eq!(
        one(Arc::new(Float32Array::from(vec![0.5f32]))),
        vec![Some(0.5)]
    );
    assert_eq!(
        one(Arc::new(Float64Array::from(vec![0.25f64]))),
        vec![Some(0.25)]
    );
    assert_eq!(one(Arc::new(Float64Array::from(vec![None]))), vec![None]);
    assert_eq!(
        one(Arc::new(Float64Array::from(Vec::<f64>::new()))),
        vec![None]
    );
    let d128: ArrayRef = Arc::new(
        Decimal128Array::from(vec![-5i128])
            .with_precision_and_scale(3, 2)
            .unwrap(),
    );
    assert_eq!(one(d128), vec![Some(-0.05)]);
    let d64: ArrayRef = Arc::new(
        arrow_array::Decimal64Array::from(vec![75i64])
            .with_precision_and_scale(4, 1)
            .unwrap(),
    );
    assert_eq!(one(d64), vec![Some(7.5)]);
    // An array of percentages, one NULL among them.
    let mut b = ListBuilder::new(Float64Builder::new());
    b.values().append_value(0.1);
    b.values().append_null();
    b.values().append_value(0.9);
    b.append(true);
    let list: ArrayRef = Arc::new(b.finish());
    assert_eq!(one(list), vec![Some(0.1), None, Some(0.9)]);
    // A NULL array is one NULL percentage, not an empty list.
    let mut b = ListBuilder::new(Float64Builder::new());
    b.append(false);
    let null_list: ArrayRef = Arc::new(b.finish());
    assert_eq!(one(null_list), vec![None]);
    let s: ArrayRef = Arc::new(StringArray::from(vec!["0.5"]));
    // The caller type-checks first: a string here is an internal error.
    let err = doubles_of(&s).unwrap_err();
    assert!(err.to_string().contains("quantile percentage"), "{err}");
}

#[test]
fn decimals_become_the_nearest_double() {
    assert_eq!(decimal_to_double(0, 0).unwrap(), 0.0);
    assert_eq!(decimal_to_double(5, 3).unwrap(), 0.005);
    assert_eq!(decimal_to_double(-123_456, 2).unwrap(), -1234.56);
    assert_eq!(decimal_to_double(42, 0).unwrap(), 42.0);
    assert_eq!(decimal_to_double(1, 38).unwrap(), 1e-38);
    // A negative scale is read as scale 0 (no Spark decimal has one).
    assert_eq!(decimal_to_double(7, -2).unwrap(), 7.0);
}

/// `array(...)` of constants, and its cast to an array of numbers, fold only for a caller that reads the array.
#[test]
fn a_constant_array_folds_when_asked_for() {
    let of = |t: DataType| DataType::Array(Arc::new(krishiv_types::ArrayType::new(t, true)));
    let conf = Conf::new(true, true, false, (false, false), SparkProfile::V4_2, None);
    let mut memo = Memo::default();
    let mut fold = |e: &Expr, conf: Conf| {
        array(
            &Arc::new(e.clone()),
            conf,
            &mut memo,
            &BuiltinFunctions::new(),
        )
    };
    let doubles = named(
        "array",
        vec![
            lit(Literal::Double(0.5)),
            lit(Literal::Null(Some(DataType::Double))),
        ],
        of(DataType::Double),
    );
    let floats = cast_of(doubles.clone(), of(DataType::Float));
    for e in [&doubles, &floats] {
        assert!(fold(e, conf).is_none());
    }
    let a = fold(&floats, conf.with_arrays()).unwrap().unwrap();
    let row = a.as_list::<i32>().value(0);
    let got: Vec<Option<f32>> = row
        .as_primitive::<arrow_array::types::Float32Type>()
        .iter()
        .collect();
    assert_eq!(got, [Some(0.5), None]);
    // An element that does not fit fails the cast, as it does outside an array.
    let wide = named("array", vec![int(300)], of(DataType::Integer));
    let e = fold(&cast_of(wide, of(DataType::Byte)), conf.with_arrays())
        .unwrap()
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::CastOverflow);
    // Strings are not numbers: the cast stays a call.
    let texts = cast_of(doubles, of(DataType::String));
    assert!(fold(&texts, conf.with_arrays()).is_none());
}
