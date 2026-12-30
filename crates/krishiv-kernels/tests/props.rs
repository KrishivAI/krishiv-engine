// SPDX-License-Identifier: Apache-2.0
//! Fast path == reference for every specialization (the `kernel_props!`
//! harness of the kernel framework).
//!
//! Each case draws a length from {0, 1, 63, 64, 65, 4095, 4096, random}, a
//! slice offset 0..8 (non-byte-aligned validity bitmaps), a null density
//! from {none, sparse, half, all}, edge values (MIN, MAX, -1, 0, NaN, ±0.0,
//! decimal precision bounds) mixed with random ones, and an operand shape
//! (array/array, array/scalar, scalar/array, NULL scalar). Every monomorph
//! runs on every CPU target this machine supports and must equal the
//! row-at-a-time reference: same values, same NULLs, and on error the same
//! error class, message and row. Under Miri the case count and lengths are
//! reduced (the cases are interpreted).

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] fns fail loudly"
)]

use std::fmt::Debug;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type,
};
use arrow_array::{Array, ArrayRef, ArrowPrimitiveType, BooleanArray, PrimitiveArray};
use arrow_buffer::{NullBuffer, ScalarBuffer, ToByteSlice};
use krishiv_kernels::bm25::{Bm25Params, Bm25Term};
use krishiv_kernels::compare::{
    self, BoolOperand, BytesOperand, CompareKind, CompareOp, Equal, Greater, GreaterEq, Less,
    LessEq, NotEqual, SparkOrd, Validity,
};
use krishiv_kernels::decimal::{
    DecimalCarrier, DecimalOp, DecimalOperand, DecimalPlan, DecimalStorage, decimal_arith,
    decimal_arith_any, decimal_integral_divide, decimal_integral_divide_any, result_type,
};
use krishiv_kernels::float::{self, SparkFloat};
use krishiv_kernels::integer::{SparkIntegral, UnaryOp, binary, integral_divide, remainder, unary};
use krishiv_kernels::ops::BinaryOp;
use krishiv_kernels::pq::ProductQuantizer;
use krishiv_kernels::rank_fusion::{Ranking, reciprocal_rank_fusion};
use krishiv_kernels::reference;
use krishiv_kernels::{
    Add, AnsiError, ArithOp, JavaWrap, KernelCtx, KernelError, Mul, NullOnOverflow, Operand,
    Overflow, OverflowMode, SparkVersion, Sub, Target, Unchecked,
};
use proptest::prelude::*;

#[cfg(not(miri))]
const LENGTHS: &[usize] = &[0, 1, 63, 64, 65, 4095, 4096];
#[cfg(miri)]
const LENGTHS: &[usize] = &[0, 1, 63, 64, 65, 130];

#[cfg(not(miri))]
const MAX_RANDOM_LEN: usize = 300;
#[cfg(miri)]
const MAX_RANDOM_LEN: usize = 70;

fn config() -> ProptestConfig {
    // `PROPTEST_CASES` (default 256) sets the count; Miri interprets each
    // case, so it runs two.
    let default = ProptestConfig::default();
    ProptestConfig {
        cases: if cfg!(miri) { 2 } else { default.cases },
        failure_persistence: None,
        ..default
    }
}

/// Every available target. `KRISHIV_REQUIRE_TARGETS` (e.g.
/// `baseline,x86_64v3`) makes a missing target a failure, not a skip.
fn contexts() -> Vec<KernelCtx> {
    let required = std::env::var("KRISHIV_REQUIRE_TARGETS").unwrap_or_default();
    Target::check_required(&required).unwrap();
    Target::available()
        .map(|t| KernelCtx::with_target(t).unwrap())
        .collect()
}

/// A column before slicing: `offset` leading junk rows, then `len` rows.
#[derive(Debug, Clone)]
struct Column<T> {
    values: Vec<T>,
    valid: Vec<bool>,
    offset: usize,
}

impl<T: arrow_buffer::ArrowNativeType> Column<T> {
    /// The sliced array. The drawn value stays in the slot under a NULL
    /// (Arrow leaves those slots arbitrary), so overflowing values hide
    /// under NULLs and must never raise.
    fn array<P: ArrowPrimitiveType<Native = T>>(&self) -> PrimitiveArray<P> {
        let all = PrimitiveArray::<P>::new(
            ScalarBuffer::from(self.values.clone()),
            Some(NullBuffer::from(self.valid.clone())),
        );
        all.slice(self.offset, self.values.len() - self.offset)
    }
}

#[derive(Debug, Clone, Copy)]
enum Shape<T> {
    ArrayArray,
    ArrayScalar(Option<T>),
    ScalarArray(Option<T>),
}

#[derive(Debug, Clone)]
struct Case<T> {
    l: Column<T>,
    r: Column<T>,
    shape: Shape<T>,
}

impl<T: arrow_buffer::ArrowNativeType> Case<T> {
    fn with<P: ArrowPrimitiveType<Native = T>, R>(
        &self,
        f: impl Fn(Operand<'_, P>, Operand<'_, P>) -> R,
    ) -> R {
        let (l, r) = (self.l.array::<P>(), self.r.array::<P>());
        match self.shape {
            Shape::ArrayArray => f(Operand::Array(&l), Operand::Array(&r)),
            Shape::ArrayScalar(s) => f(Operand::Array(&l), Operand::Scalar(s)),
            Shape::ScalarArray(s) => f(Operand::Scalar(s), Operand::Array(&r)),
        }
    }
}

fn len_strategy() -> impl Strategy<Value = usize> {
    prop_oneof![proptest::sample::select(LENGTHS), 0..=MAX_RANDOM_LEN,]
}

/// Validity for `n` rows at a density drawn from {none, sparse, half, all}.
fn validity(n: usize) -> impl Strategy<Value = Vec<bool>> {
    prop_oneof![Just(0_u8), Just(1), Just(2), Just(3)].prop_flat_map(move |d| {
        proptest::collection::vec(
            (0..20_u8).prop_map(move |x| match d {
                0 => true,
                1 => x != 0,
                2 => x % 2 == 0,
                _ => false,
            }),
            n,
        )
    })
}

fn case<T: Debug + Clone + Copy + 'static>(
    value: impl Strategy<Value = T> + Clone + 'static,
) -> impl Strategy<Value = Case<T>> {
    (len_strategy(), 0..8_usize, 0..8_usize).prop_flat_map(move |(len, lo, ro)| {
        let col = |off: usize| {
            (
                proptest::collection::vec(value.clone(), len + off),
                validity(len + off),
            )
                .prop_map(move |(values, valid)| Column {
                    values,
                    valid,
                    offset: off,
                })
        };
        let scalar = proptest::option::weighted(0.9, value.clone());
        let shape = prop_oneof![
            2 => Just(Shape::ArrayArray),
            1 => scalar.clone().prop_map(Shape::ArrayScalar),
            1 => scalar.prop_map(Shape::ScalarArray),
        ];
        (col(lo), col(ro), shape).prop_map(|(l, r, shape)| Case { l, r, shape })
    })
}

fn int_value<T>(
    edges: &'static [T],
    small: impl Strategy<Value = T> + Clone + 'static,
    any: impl Strategy<Value = T> + Clone + 'static,
) -> impl Strategy<Value = T> + Clone
where
    T: Debug + Clone + Copy + 'static,
{
    prop_oneof![proptest::sample::select(edges), small, any]
}

fn assert_same<A: PartialEq + Debug>(fast: &Result<A, KernelError>, slow: &Result<A, KernelError>) {
    match (fast, slow) {
        (Ok(f), Ok(s)) => assert_eq!(f, s),
        (Err(f), Err(s)) => {
            assert_eq!(f, s, "error (class, message, row) differs");
            assert!(f.row().is_some());
        }
        _ => panic!("fast {fast:?} vs reference {slow:?}"),
    }
}

/// Every available target, under every Spark version (errors differ by
/// version; values do not); under Miri, one version.
fn version_contexts() -> Vec<KernelCtx> {
    // Miri interprets every case: there one older version stands for all.
    let versions: &[SparkVersion] = if cfg!(miri) {
        &[SparkVersion::V4_0]
    } else {
        &SparkVersion::ALL
    };
    contexts()
        .into_iter()
        .flat_map(|c| versions.iter().map(move |&v| c.with_spark_version(v)))
        .collect()
}

fn check_int<P, Op, O>(c: &Case<P::Native>)
where
    P: SparkIntegral,
    Op: BinaryOp,
    O: Overflow,
{
    for ctx in version_contexts() {
        let v = ctx.spark_version();
        let slow = c.with::<P, _>(|l, r| reference::integer_binary::<P>(Op::OP, O::MODE, v, l, r));
        let fast = c.with::<P, _>(|l, r| binary::<P, Op, O>(l, r, &ctx));
        assert_same(&fast, &slow);
        let slow = c.with::<P, _>(|l, r| reference::integer_remainder::<P>(O::MODE, v, l, r));
        let fast = c.with::<P, _>(|l, r| remainder::<P, O>(l, r, &ctx));
        assert_same(&fast, &slow);
        let left = c.l.array::<P>();
        for op in [UnaryOp::Negate, UnaryOp::Abs] {
            let slow = reference::integer_unary::<P>(op, O::MODE, v, &left);
            assert_same(&unary::<P, O>(op, &left, &ctx), &slow);
        }
    }
}

/// `div` is defined on `bigint` only (Spark widens its operands first).
fn check_div<O: Overflow>(c: &Case<i64>) {
    let slow = c.with::<Int64Type, _>(|l, r| reference::integer_divide(O::MODE, l, r));
    for ctx in contexts() {
        let fast = c.with::<Int64Type, _>(|l, r| integral_divide::<O>(l, r, &ctx));
        assert_same(&fast, &slow);
    }
}

fn check_int_all<P: SparkIntegral, Op: BinaryOp>(c: &Case<P::Native>) {
    check_int::<P, Op, Unchecked>(c);
    check_int::<P, Op, JavaWrap>(c);
    check_int::<P, Op, NullOnOverflow>(c);
    check_int::<P, Op, AnsiError>(c);
}

fn i8_value() -> impl Strategy<Value = i8> + Clone {
    int_value(&[i8::MIN, i8::MAX, -1, 0, 1], -10..10_i8, any::<i8>())
}

fn i16_value() -> impl Strategy<Value = i16> + Clone {
    int_value(&[i16::MIN, i16::MAX, -1, 0, 1], -100..100_i16, any::<i16>())
}

fn i32_value() -> impl Strategy<Value = i32> + Clone {
    int_value(
        &[i32::MIN, i32::MAX, -1, 0, 1],
        -1000..1000_i32,
        any::<i32>(),
    )
}

fn i64_value() -> impl Strategy<Value = i64> + Clone {
    int_value(
        &[i64::MIN, i64::MAX, -1, 0, 1],
        -1000..1000_i64,
        any::<i64>(),
    )
}

macro_rules! int_props {
    ($($name:ident: $p:ty, $op:ty, $v:expr;)*) => {
        proptest! {
            #![proptest_config(config())]
            $(
                #[test]
                fn $name(c in case($v)) {
                    check_int_all::<$p, $op>(&c);
                }
            )*
        }
    };
}

int_props! {
    i8_add: Int8Type, Add, i8_value();
    i8_mul: Int8Type, Mul, i8_value();
    i16_sub: Int16Type, Sub, i16_value();
    i16_mul: Int16Type, Mul, i16_value();
    i32_add: Int32Type, Add, i32_value();
    i32_sub: Int32Type, Sub, i32_value();
    i32_mul: Int32Type, Mul, i32_value();
    i64_add: Int64Type, Add, i64_value();
    i64_sub: Int64Type, Sub, i64_value();
    i64_mul: Int64Type, Mul, i64_value();
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn i64_div(c in case(i64_value())) {
        check_div::<JavaWrap>(&c);
        check_div::<NullOnOverflow>(&c);
        check_div::<AnsiError>(&c);
        check_div::<Unchecked>(&c);
    }
}

fn f64_value() -> impl Strategy<Value = f64> + Clone {
    prop_oneof![
        proptest::sample::select(
            &[
                f64::NAN,
                -f64::NAN,
                0.0,
                -0.0,
                1.0,
                -1.0,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::MIN,
                f64::MAX,
                f64::MIN_POSITIVE,
            ][..]
        ),
        any::<f64>(),
    ]
}

fn f32_value() -> impl Strategy<Value = f32> + Clone {
    prop_oneof![
        proptest::sample::select(
            &[
                f32::NAN,
                -f32::NAN,
                0.0,
                -0.0,
                1.0,
                -1.0,
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::MIN,
                f32::MAX,
            ][..]
        ),
        any::<f32>(),
    ]
}

/// A reference comparison.
type CmpRef<P> =
    dyn Fn(CompareKind, Operand<'_, P>, Operand<'_, P>) -> Result<BooleanArray, KernelError>;

/// Two optional byte strings.
type BytesRow = (Option<Vec<u8>>, Option<Vec<u8>>);

/// Checks one comparison and, for `=`, the null-safe `<=>` built on it.
fn check_cmp<P, Op>(c: &Case<P::Native>, slow: &CmpRef<P>)
where
    P: ArrowPrimitiveType<Native: SparkOrd>,
    Op: CompareOp,
{
    let expect = c.with::<P, _>(|l, r| slow(Op::KIND, l, r)).unwrap();
    for ctx in contexts() {
        let fast = c.with::<P, _>(|l, r| compare::compare::<P, Op>(l, r, &ctx));
        assert_eq!(fast.unwrap(), expect);
    }
    if Op::KIND == CompareKind::Equal {
        let (la, ra) = (c.l.array::<P>(), c.r.array::<P>());
        let eq = c.with::<P, _>(|l, r| compare::compare::<P, Equal>(l, r, &KernelCtx::new()));
        let rows = |a: &PrimitiveArray<P>| {
            (0..a.len())
                .map(|i| a.is_valid(i).then(|| a.value(i)))
                .collect::<Vec<_>>()
        };
        let (lv, rv, ls, rs) = match c.shape {
            Shape::ArrayArray => (
                rows(&la),
                rows(&ra),
                Validity::Array(la.nulls()),
                Validity::Array(ra.nulls()),
            ),
            Shape::ArrayScalar(v) => (
                rows(&la),
                vec![v; la.len()],
                Validity::Array(la.nulls()),
                Validity::Scalar { null: v.is_none() },
            ),
            Shape::ScalarArray(v) => (
                vec![v; ra.len()],
                rows(&ra),
                Validity::Scalar { null: v.is_none() },
                Validity::Array(ra.nulls()),
            ),
        };
        // `<=>` equality of present values follows Spark's order too.
        let expect: BooleanArray = lv
            .iter()
            .zip(&rv)
            .map(|(a, b)| {
                Some(match (a, b) {
                    (Some(a), Some(b)) => P::Native::spark_eq(*a, *b),
                    (None, None) => true,
                    _ => false,
                })
            })
            .collect();
        assert_eq!(compare::null_safe(&eq.unwrap(), ls, rs).unwrap(), expect);
    }
}

fn check_cmp_all<P: ArrowPrimitiveType<Native: SparkOrd>>(c: &Case<P::Native>, slow: &CmpRef<P>) {
    check_cmp::<P, Equal>(c, slow);
    check_cmp::<P, NotEqual>(c, slow);
    check_cmp::<P, Less>(c, slow);
    check_cmp::<P, LessEq>(c, slow);
    check_cmp::<P, Greater>(c, slow);
    check_cmp::<P, GreaterEq>(c, slow);
}

fn check_float_arith<P: ArrowPrimitiveType<Native: SparkFloat>>(c: &Case<P::Native>) {
    let same = |fast: Result<PrimitiveArray<P>, KernelError>,
                slow: Result<PrimitiveArray<P>, KernelError>| {
        match (fast, slow) {
            // Compare bit patterns (-0.0 included); any NaN equals any NaN
            // (IEEE leaves NaN payloads unspecified and Spark never shows them).
            (Ok(f), Ok(s)) => {
                let nulls =
                    |a: &PrimitiveArray<P>| (0..a.len()).map(|i| a.is_null(i)).collect::<Vec<_>>();
                assert_eq!(nulls(&f), nulls(&s));
                for i in (0..f.len()).filter(|&i| f.is_valid(i)) {
                    let (a, b) = (f.value(i), s.value(i));
                    if !(a.is_nan() && b.is_nan()) {
                        assert_eq!(a.to_byte_slice(), b.to_byte_slice(), "row {i}");
                    }
                }
            }
            (f, s) => assert_same(&f, &s),
        }
    };
    for ctx in version_contexts() {
        let v = ctx.spark_version();
        for op in [ArithOp::Add, ArithOp::Subtract, ArithOp::Multiply] {
            let slow = c.with::<P, _>(|l, r| {
                reference::float_arith(Some(op), false, OverflowMode::AnsiError, v, l, r)
            });
            same(c.with::<P, _>(|l, r| float::binary(op, l, r, &ctx)), slow);
        }
        for rem in [false, true] {
            for mode in [OverflowMode::JavaWrap, OverflowMode::AnsiError] {
                let slow = c.with::<P, _>(|l, r| reference::float_arith(None, rem, mode, v, l, r));
                let fast = c.with::<P, _>(|l, r| match (rem, mode) {
                    (false, OverflowMode::JavaWrap) => float::divide::<P, JavaWrap>(l, r, &ctx),
                    (false, _) => float::divide::<P, AnsiError>(l, r, &ctx),
                    (true, OverflowMode::JavaWrap) => float::remainder::<P, JavaWrap>(l, r, &ctx),
                    (true, _) => float::remainder::<P, AnsiError>(l, r, &ctx),
                });
                same(fast, slow);
            }
        }
    }
}

/// A decimal type, its values and a result precision.
/// `(op, left type, right type, (result type choice, precision, scale), values)`.
type DecimalCase = (DecimalOp, (u8, i8), (u8, i8), (u8, u8, u8), Case<i128>);

type DecOperand<'a> = Operand<'a, Decimal128Type>;
type DecResult = Result<PrimitiveArray<Decimal128Type>, KernelError>;

fn decimal_case() -> impl Strategy<Value = DecimalCase> {
    let ty = (1..=38_u8)
        .prop_flat_map(|p| (Just(p), prop_oneof![0..=p.min(20), 0..=p]))
        .prop_map(|(p, s)| (p, i8::try_from(s).unwrap()));
    let op = proptest::sample::select(
        &[
            DecimalOp::Add,
            DecimalOp::Subtract,
            DecimalOp::Multiply,
            DecimalOp::Divide,
            DecimalOp::Remainder,
        ][..],
    );
    let out = (0..3_u8, 1..=38_u8, 0..=38_u8);
    (op, ty.clone(), ty, out).prop_flat_map(|(op, l, r, out)| {
        let max = |p: u8| 10_i128.pow(u32::from(p)) - 1;
        let (ml, mr) = (max(l.0), max(r.0));
        // One value strategy covering both sides' precisions. Valid values
        // are clamped to their side's precision below; values under NULLs
        // keep any i128, including ones outside the declared precision.
        let m = ml.max(mr);
        let v = prop_oneof![
            Just(m),
            Just(-m),
            Just(0_i128),
            Just(1),
            -1000..1000_i128,
            -m..=m,
            any::<i128>(),
        ];
        case(v).prop_map(move |mut c| {
            for (x, ok) in c.l.values.iter_mut().zip(&c.l.valid) {
                if *ok {
                    *x = (*x).clamp(-ml, ml);
                }
            }
            for (x, ok) in c.r.values.iter_mut().zip(&c.r.valid) {
                if *ok {
                    *x = (*x).clamp(-mr, mr);
                }
            }
            c.shape = match c.shape {
                Shape::ArrayScalar(s) => Shape::ArrayScalar(s.map(|x| x.clamp(-mr, mr))),
                Shape::ScalarArray(s) => Shape::ScalarArray(s.map(|x| x.clamp(-ml, ml))),
                s => s,
            };
            (op, l, r, out, c)
        })
    })
}

fn decimal_array(c: &Column<i128>, t: (u8, i8)) -> PrimitiveArray<Decimal128Type> {
    c.array::<Decimal128Type>()
        .with_precision_and_scale(t.0, t.1)
        .unwrap()
}

fn check_decimal<O: krishiv_kernels::decimal::DecimalOverflow>(
    plan: &DecimalPlan,
    l: (u8, i8),
    r: (u8, i8),
    c: &Case<i128>,
) {
    let (la, ra) = (decimal_array(&c.l, l), decimal_array(&c.r, r));
    let run = |f: &dyn Fn(DecOperand<'_>, DecOperand<'_>) -> DecResult| match c.shape {
        Shape::ArrayArray => f(Operand::Array(&la), Operand::Array(&ra)),
        Shape::ArrayScalar(s) => f(Operand::Array(&la), Operand::Scalar(s)),
        Shape::ScalarArray(s) => f(Operand::Scalar(s), Operand::Array(&ra)),
    };
    for ctx in version_contexts() {
        let v = ctx.spark_version();
        let slow = run(&|a, b| reference::decimal_arith(plan, O::MODE, v, a, b));
        let mut storages = vec![DecimalStorage::I128];
        if plan.storage() == DecimalStorage::I64 {
            storages.push(DecimalStorage::I64);
        }
        for s in storages {
            let p = plan.with_storage(s).unwrap();
            let fast = run(&|a, b| decimal_arith::<O>(a, b, &p, &ctx));
            if O::MODE == OverflowMode::Unchecked && slow.is_ok() {
                assert_eq!(fast.unwrap(), slow.clone().unwrap());
            } else {
                assert_same(&fast, &slow);
            }
        }
    }
    check_decimal_carriers::<O>(plan, l, r, c, &la, &ra);
    if plan.types_op() == DecimalOp::Divide {
        let slow = c.with_decimal(&la, &ra, |a, b| {
            reference::decimal_integral_divide(l, r, O::MODE, a, b)
        });
        for ctx in contexts() {
            let fast = c.with_decimal(&la, &ra, |a, b| {
                decimal_integral_divide::<O>(a, b, l, r, &ctx)
            });
            assert_same(&fast, &slow);
        }
    }
}

/// A `Decimal64` column of a case's values (valid ones are within
/// precision 18; garbage under NULL slots saturates to `i64::MIN`/`MAX`).
fn decimal64_array(c: &Column<i128>, t: (u8, i8)) -> PrimitiveArray<Decimal64Type> {
    let sat = |v: i128| i64::try_from(v).unwrap_or(if v < 0 { i64::MIN } else { i64::MAX });
    let narrow = Column {
        values: c.values.iter().map(|&v| sat(v)).collect(),
        valid: c.valid.clone(),
        offset: c.offset,
    };
    narrow
        .array::<Decimal64Type>()
        .with_precision_and_scale(t.0, t.1)
        .unwrap()
}

/// A result of either carrier as `Decimal128`, checking its Arrow type.
fn as_decimal128(
    a: Result<ArrayRef, KernelError>,
    carrier: DecimalCarrier,
    out: (u8, i8),
) -> DecResult {
    let a = a?;
    assert_eq!(*a.data_type(), carrier.data_type(out));
    Ok(match carrier {
        DecimalCarrier::Decimal128 => a.as_primitive::<Decimal128Type>().clone(),
        DecimalCarrier::Decimal64 => a
            .as_primitive::<Decimal64Type>()
            .unary::<_, Decimal128Type>(i128::from)
            .with_data_type(DecimalCarrier::Decimal128.data_type(out)),
    })
}

/// The case on every other carrier combination the types allow
/// (`Decimal64` for a side or result of precision at most 18): the same
/// values, NULLs and errors as the `Decimal128` reference.
fn check_decimal_carriers<O: krishiv_kernels::decimal::DecimalOverflow>(
    plan: &DecimalPlan,
    l: (u8, i8),
    r: (u8, i8),
    c: &Case<i128>,
    la: &PrimitiveArray<Decimal128Type>,
    ra: &PrimitiveArray<Decimal128Type>,
) {
    let narrow = |p: u8| {
        if p <= 18 {
            vec![false, true]
        } else {
            vec![false]
        }
    };
    let d64 = |col: &Column<i128>, t: (u8, i8)| (t.0 <= 18).then(|| decimal64_array(col, t));
    let (l64, r64) = (d64(&c.l, l), d64(&c.r, r));
    let side = |use64: bool, w: &'static str, s: Option<i128>| -> DecimalOperand<'_> {
        match (w, use64, &l64, &r64) {
            ("s", ..) => DecimalOperand::Scalar(s),
            ("l", true, Some(a), _) => DecimalOperand::Decimal64(a),
            ("l", ..) => DecimalOperand::Decimal128(la),
            (_, true, _, Some(b)) => DecimalOperand::Decimal64(b),
            _ => DecimalOperand::Decimal128(ra),
        }
    };
    let out = plan.out();
    for ctx in contexts() {
        let slow = c.with_decimal(la, ra, |a, b| {
            reference::decimal_arith(plan, O::MODE, ctx.spark_version(), a, b)
        });
        for lw in narrow(l.0) {
            for rw in narrow(r.0) {
                let (a, b) = match c.shape {
                    Shape::ArrayArray => (side(lw, "l", None), side(rw, "r", None)),
                    Shape::ArrayScalar(s) => (side(lw, "l", None), side(rw, "s", s)),
                    Shape::ScalarArray(s) => (side(lw, "s", s), side(rw, "r", None)),
                };
                for carrier in [DecimalCarrier::Decimal128, DecimalCarrier::Decimal64] {
                    if (carrier == DecimalCarrier::Decimal64 && out.0 > 18)
                        || (!lw && !rw && carrier == DecimalCarrier::Decimal128)
                    {
                        continue;
                    }
                    let fast = as_decimal128(
                        decimal_arith_any::<O>(a, b, plan, carrier, &ctx),
                        carrier,
                        out,
                    );
                    if O::MODE == OverflowMode::Unchecked && slow.is_ok() {
                        assert_eq!(fast.unwrap(), slow.clone().unwrap());
                    } else {
                        assert_same(&fast, &slow);
                    }
                }
                if plan.types_op() == DecimalOp::Divide && (lw || rw) {
                    let slow = c.with_decimal(la, ra, |x, y| {
                        reference::decimal_integral_divide(l, r, O::MODE, x, y)
                    });
                    let fast = decimal_integral_divide_any::<O>(a, b, l, r, &ctx);
                    assert_same(&fast, &slow);
                }
            }
        }
    }
}

impl Case<i128> {
    fn with_decimal<R>(
        &self,
        la: &PrimitiveArray<Decimal128Type>,
        ra: &PrimitiveArray<Decimal128Type>,
        f: impl Fn(DecOperand<'_>, DecOperand<'_>) -> R,
    ) -> R {
        match self.shape {
            Shape::ArrayArray => f(Operand::Array(la), Operand::Array(ra)),
            Shape::ArrayScalar(s) => f(Operand::Array(la), Operand::Scalar(s)),
            Shape::ScalarArray(s) => f(Operand::Scalar(s), Operand::Array(ra)),
        }
    }
}

fn check_decimal_op(plan: &DecimalPlan, l: (u8, i8), r: (u8, i8), c: &Case<i128>) {
    check_decimal::<NullOnOverflow>(plan, l, r, c);
    check_decimal::<AnsiError>(plan, l, r, c);
    if plan.overflow_impossible() {
        check_decimal::<Unchecked>(plan, l, r, c);
    }
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn f64_compare(c in case(f64_value())) {
        check_cmp_all::<Float64Type>(&c, &reference::compare);
        check_float_arith::<Float64Type>(&c);
    }

    #[test]
    fn i32_compare(c in case(i32_value())) {
        check_cmp_all::<Int32Type>(&c, &reference::compare_ord);
    }

    #[test]
    fn i64_compare(c in case(i64_value())) {
        check_cmp_all::<Int64Type>(&c, &reference::compare_ord);
        // A `Decimal64` column compares as its unscaled longs.
        check_cmp_all::<Decimal64Type>(&c, &reference::compare_ord);
    }

    #[test]
    fn i128_compare(c in case(any::<i128>())) {
        check_cmp_all::<Decimal128Type>(&c, &reference::compare_ord);
    }

    #[test]
    fn bytes_compare(
        rows in proptest::collection::vec(
            (proptest::option::weighted(0.8, proptest::collection::vec(any::<u8>(), 0..4)),
             proptest::option::weighted(0.8, proptest::collection::vec(any::<u8>(), 0..4))),
            0..150,
        ),
        scalar in proptest::option::weighted(0.9, proptest::collection::vec(any::<u8>(), 0..4)),
    ) {
        check_bytes(&rows, scalar.as_deref());
    }

    #[test]
    fn bool_compare(
        rows in proptest::collection::vec(
            (proptest::option::weighted(0.8, any::<bool>()), proptest::option::weighted(0.8, any::<bool>())),
            0..150,
        ),
        scalar in proptest::option::weighted(0.9, any::<bool>()),
    ) {
        check_bool(&rows, scalar);
    }

    #[test]
    fn f32_compare(c in case(f32_value())) {
        check_cmp_all::<Float32Type>(&c, &reference::compare);
        check_float_arith::<Float32Type>(&c);
    }

    #[test]
    fn decimal_ops((op, l, r, (choice, out_p, out_s), c) in decimal_case()) {
        let (ls, rs) = (l.1.unsigned_abs(), r.1.unsigned_abs());
        let exact = match op {
            DecimalOp::Multiply => ls + rs,
            DecimalOp::Divide => 38,
            _ => ls.max(rs),
        };
        let out = match choice {
            0 | 1 => result_type(op, l, r, choice == 0).unwrap(),
            _ => {
                prop_assume!(exact <= 38);
                let s = if op == DecimalOp::Remainder { exact } else { out_s.min(exact) };
                (out_p.max(s).max(1), i8::try_from(s).unwrap())
            }
        };
        let plan = DecimalPlan::new(op, l, r, out).unwrap();
        check_decimal_op(&plan, l, r, &c);
    }
}

/// Values bounded by `10^k - 1` for a random `k`, so whole batches fall
/// under the per-batch range proof (P2-T160) or just above it: the proof
/// path (unchecked 64- or 128-bit lanes) must equal the reference.
fn decimal_proof_case() -> impl Strategy<Value = DecimalCase> {
    let ty = (1..=38_u8)
        .prop_flat_map(|p| (Just(p), 0..=p))
        .prop_map(|(p, s)| (p, i8::try_from(s).unwrap()));
    let op =
        proptest::sample::select(&[DecimalOp::Add, DecimalOp::Subtract, DecimalOp::Multiply][..]);
    // A magnitude cap per side: `10^k - 1`, or `2^j - 1` near 2^63 (the
    // 64-bit lanes' edge), where the proof's `OR + 1` bound is tight, so
    // products and sums land just above or below the result bound.
    let cap = prop_oneof![
        (0..=38_u32).prop_map(|k| 10_i128.pow(k).saturating_sub(1).max(1)),
        (60..=66_u32).prop_map(|j| (1_i128 << j) - 1),
    ];
    let two63 = 1_i128 << 63;
    let v = prop_oneof![
        Just(i128::MAX),
        Just(i128::MIN + 1),
        Just(0_i128),
        Just(1),
        Just(two63 - 1),
        Just(two63),
        (two63 - 4)..=(two63 + 4),
        any::<i128>(),
        any::<i64>().prop_map(i128::from),
        any::<i32>().prop_map(i128::from),
    ];
    (op, ty.clone(), ty, 0..2_u8, cap.clone(), cap, any::<bool>()).prop_flat_map(
        move |(op, l, r, choice, cap_l, cap_r, junk)| {
            let max = |p: u8, cap: i128| (10_i128.pow(u32::from(p)) - 1).min(cap);
            let (ml, mr) = (max(l.0, cap_l), max(r.0, cap_r));
            // Halving keeps more values below the cap; `±(m/2 + 1)` pairs
            // overflow a sum at the cap.
            let fit = |x: i128, m: i128| match x.rem_euclid(4) {
                0 => x.clamp(-m, m),
                1 => (x / 2).clamp(-m, m),
                2 => (m / 2 + 1) * x.signum(),
                _ => x % m.max(1),
            };
            case(v.clone()).prop_map(move |mut c| {
                // Valid values within the cap; NULL slots hold garbage
                // (`i128::MIN`/`MAX` when `junk`), which no proof or lane
                // may act on wrongly.
                for (col, m) in [(&mut c.l, ml), (&mut c.r, mr)] {
                    for (i, (x, ok)) in col.values.iter_mut().zip(&col.valid).enumerate() {
                        *x = match (ok, junk, i % 2) {
                            (false, true, 0) => i128::MIN,
                            (false, true, _) => i128::MAX,
                            _ => fit(*x, m),
                        };
                    }
                }
                c.shape = match c.shape {
                    Shape::ArrayScalar(s) => Shape::ArrayScalar(s.map(|x| fit(x, mr))),
                    Shape::ScalarArray(s) => Shape::ScalarArray(s.map(|x| fit(x, ml))),
                    s => s,
                };
                (op, l, r, (choice, 0, 0), c)
            })
        },
    )
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn decimal_batch_proof((op, l, r, (choice, _, _), c) in decimal_proof_case()) {
        let out = result_type(op, l, r, choice == 0).unwrap();
        let plan = DecimalPlan::new(op, l, r, out).unwrap();
        check_decimal_op(&plan, l, r, &c);
    }
}

/// Regression for `decimal_ops`: a quotient whose 39-decimal expansion does
/// not fit 256 bits made the reference oracle saturate, then round to a value
/// that fit, so it disagreed with the (correct) kernel. Spark 4.2 returns
/// NULL for these divisions, or under ANSI raises with the value text below.
#[test]
fn decimal_divide_with_a_quotient_beyond_256_bits() {
    let (l, r) = ((33, 1), (16, 8));
    let col = |v: i128| Column {
        values: vec![v],
        valid: vec![true],
        offset: 0,
    };
    // 99999999999999999999999999999999.9 / 0.00000001 and / 0.000001.
    let dividend = 10_i128.pow(33) - 1;
    for (divisor, out, want) in [
        (1, (38, 6), None),
        (1, (38, 0), None),
        (100, (38, 6), None),
        (
            100,
            (38, 0),
            Some(99_999_999_999_999_999_999_999_999_999_999_900_000),
        ),
    ] {
        let c = Case {
            l: col(dividend),
            r: col(divisor),
            shape: Shape::ArrayArray,
        };
        let plan = DecimalPlan::new(DecimalOp::Divide, l, r, out).unwrap();
        check_decimal_op(&plan, l, r, &c);
        let (la, ra) = (decimal_array(&c.l, l), decimal_array(&c.r, r));
        let got = reference::decimal_arith(
            &plan,
            OverflowMode::NullOnOverflow,
            SparkVersion::V4_2,
            Operand::Array(&la),
            Operand::Array(&ra),
        )
        .unwrap();
        assert_eq!(got.iter().next(), Some(want), "/ {divisor} as {out:?}");
    }
    let plan = DecimalPlan::new(DecimalOp::Divide, l, r, (38, 6)).unwrap();
    let (la, ra) = (decimal_array(&col(dividend), l), decimal_array(&col(1), r));
    let ctx = KernelCtx::default().with_spark_version(SparkVersion::V4_2);
    let err = decimal_arith::<AnsiError>(Operand::Array(&la), Operand::Array(&ra), &plan, &ctx)
        .unwrap_err();
    let spark = " 9999999999999999999999999999999990000000.000000000000000000000000000000000000000 \
                 cannot be represented as Decimal(38, 6).";
    assert!(err.error().message().starts_with(spark), "{err:?}");
}

const KINDS: [CompareKind; 6] = [
    CompareKind::Equal,
    CompareKind::NotEqual,
    CompareKind::Less,
    CompareKind::LessEq,
    CompareKind::Greater,
    CompareKind::GreaterEq,
];

/// Strings and binary against byte-slice order, array/array and
/// array/scalar, plus `<=>`.
fn check_bytes(rows: &[BytesRow], scalar: Option<&[u8]>) {
    use arrow_array::BinaryArray;
    let l: Vec<Option<&[u8]>> = rows.iter().map(|r| r.0.as_deref()).collect();
    let r: Vec<Option<&[u8]>> = rows.iter().map(|r| r.1.as_deref()).collect();
    let (la, ra) = (BinaryArray::from(l.clone()), BinaryArray::from(r.clone()));
    let s = vec![scalar; l.len()];
    for kind in KINDS {
        macro_rules! run {
            ($op:ty) => {
                (
                    compare::compare_bytes::<_, $op>(
                        BytesOperand::Array(&la),
                        BytesOperand::Array(&ra),
                    )
                    .unwrap(),
                    compare::compare_bytes::<_, $op>(
                        BytesOperand::Array(&la),
                        BytesOperand::Scalar(scalar),
                    )
                    .unwrap(),
                )
            };
        }
        let (aa, asc) = match kind {
            CompareKind::Equal => run!(Equal),
            CompareKind::NotEqual => run!(NotEqual),
            CompareKind::Less => run!(Less),
            CompareKind::LessEq => run!(LessEq),
            CompareKind::Greater => run!(Greater),
            CompareKind::GreaterEq => run!(GreaterEq),
        };
        assert_eq!(aa, reference::compare_bytes(kind, &l, &r));
        assert_eq!(asc, reference::compare_bytes(kind, &l, &s));
    }
    let eq = compare::compare_bytes::<_, Equal>(BytesOperand::Array(&la), BytesOperand::Array(&ra))
        .unwrap();
    let ns = compare::null_safe(
        &eq,
        Validity::Array(la.nulls()),
        Validity::Array(ra.nulls()),
    );
    assert_eq!(ns.unwrap(), reference::null_safe_equal(&l, &r));
}

/// Booleans against `false < true`, array/array and array/scalar.
fn check_bool(rows: &[(Option<bool>, Option<bool>)], scalar: Option<bool>) {
    let l: Vec<Option<bool>> = rows.iter().map(|r| r.0).collect();
    let r: Vec<Option<bool>> = rows.iter().map(|r| r.1).collect();
    let (la, ra) = (BooleanArray::from(l.clone()), BooleanArray::from(r.clone()));
    let expect = |kind: CompareKind, rhs: &[Option<bool>]| -> BooleanArray {
        l.iter()
            .zip(rhs)
            .map(|(a, b)| Some(kind.holds((*a)?.cmp(&(*b)?))))
            .collect()
    };
    for kind in KINDS {
        macro_rules! run {
            ($op:ty) => {
                (
                    compare::compare_bool::<$op>(BoolOperand::Array(&la), BoolOperand::Array(&ra))
                        .unwrap(),
                    compare::compare_bool::<$op>(
                        BoolOperand::Array(&la),
                        BoolOperand::Scalar(scalar),
                    )
                    .unwrap(),
                    compare::compare_bool::<$op>(
                        BoolOperand::Scalar(scalar),
                        BoolOperand::Array(&ra),
                    )
                    .unwrap(),
                )
            };
        }
        let (aa, asc, sca) = match kind {
            CompareKind::Equal => run!(Equal),
            CompareKind::NotEqual => run!(NotEqual),
            CompareKind::Less => run!(Less),
            CompareKind::LessEq => run!(LessEq),
            CompareKind::Greater => run!(Greater),
            CompareKind::GreaterEq => run!(GreaterEq),
        };
        assert_eq!(aa, expect(kind, &r));
        assert_eq!(asc, expect(kind, &vec![scalar; l.len()]));
        let flipped: BooleanArray = r
            .iter()
            .map(|b| Some(kind.holds(scalar?.cmp(&(*b)?))))
            .collect();
        assert_eq!(sca, flipped);
    }
}

proptest! {
    #![proptest_config(config())]

    /// `list::create` interleaves one list per row: the fast path equals
    /// the row-at-a-time oracle, over sliced arguments with NULLs.
    #[test]
    fn list_create_matches_reference(
        rows in 0..=200_usize,
        nargs in 0..=3_usize,
        contains_null in any::<bool>(),
    ) {
        use arrow_array::{ArrayRef, Int32Array};
        use std::sync::Arc;
        let mut args: Vec<ArrayRef> = Vec::new();
        for c in 0..nargs {
            let off = (c * 3 + rows) % 5;
            let mut vals: Vec<Option<i32>> = (0..rows + off)
                .map(|i| {
                    let v = i32::try_from(i)
                        .unwrap_or(i32::MAX)
                        .wrapping_mul(7919 + i32::try_from(c).unwrap_or(i32::MAX))
                        .wrapping_add(i32::try_from(rows).unwrap_or(i32::MAX));
                    if (i + c) % 7 == 0 { None } else { Some(v) }
                })
                .collect();
            if !contains_null {
                for v in vals.iter_mut() {
                    if v.is_none() {
                        *v = Some(0);
                    }
                }
            }
            let full = Int32Array::from(vals);
            args.push(Arc::new(full.slice(off, rows)) as ArrayRef);
        }
        let fast = krishiv_kernels::list::create(&args, rows, contains_null).unwrap();
        let slow = reference::list_create(&args, rows, contains_null).unwrap();
        assert_eq!(fast, slow);
    }
}

/// Text built from the pieces of a `TIME` (and some that are not), so most
/// strings are close to valid.
fn time_text() -> impl Strategy<Value = String> {
    let piece = proptest::sample::select(
        &[
            "0", "1", "2", "5", "9", "12", "23", "24", "59", "60", "99", "123", ":", ":", ".", " ",
            "\t", "\u{a0}", "T", "AM", "PM", "pm", "-", "x",
        ][..],
    );
    proptest::collection::vec(piece, 1..9).prop_map(|p| p.concat())
}

proptest! {
    #![proptest_config(config())]

    /// The string-to-`TIME` cast agrees with the byte scanner on every row.
    #[test]
    fn time_text_reads_like_the_reference(
        rows in proptest::collection::vec(proptest::option::weighted(0.9, time_text()), 0..64)
    ) {
        use krishiv_kernels::cast::{CastMode, CastOptions, FixedOffset, cast};
        let input: arrow_array::StringArray = rows.iter().map(|r| r.as_deref()).collect();
        let opts = CastOptions { mode: CastMode::Legacy, time_zone: &FixedOffset(0) };
        let fast = cast(&input, &arrow_schema::DataType::Time64(arrow_schema::TimeUnit::Nanosecond), &opts)
            .unwrap();
        let fast = fast.as_primitive::<arrow_array::types::Time64NanosecondType>();
        for (i, r) in rows.iter().enumerate() {
            let want = r.as_deref().and_then(reference::time_parse);
            prop_assert_eq!((!fast.is_null(i)).then(|| fast.value(i)), want, "{:?}", r);
        }
    }

    /// Showing a time and reading it back is the identity (to the
    /// microsecond, the widest `TIME`), and the seconds cast agrees.
    #[test]
    fn time_shows_and_reads_back(micros in 0_i64..86_400_000_000) {
        use krishiv_kernels::cast::{format_time, parse_time};
        let nanos = micros * 1_000;
        let text = format_time(nanos);
        prop_assert_eq!(parse_time(&text), Some(nanos));
        prop_assert_eq!(reference::time_parse(&text), Some(nanos));
    }
}

/// Text from the characters the collations treat specially: ASCII case, trailing spaces, a tab,
/// `U+0130` (two code points lowered), the sigmas, `ß` (unchanged) and a supplementary letter.
fn collated_text() -> impl Strategy<Value = Option<String>> {
    let chars = prop::sample::select(vec![
        'a',
        'A',
        'z',
        'Z',
        ' ',
        '\t',
        '\u{130}',
        'Σ',
        'σ',
        'ς',
        'ß',
        'É',
        '日',
        '\u{10400}',
    ]);
    prop::option::weighted(0.85, prop::collection::vec(chars, 0..8))
        .prop_map(|c| c.map(|c| c.into_iter().collect()))
}

proptest! {
    #![proptest_config(config())]

    /// `collation_key` of an `ARRAY<STRING COLLATE c>` column, on either string carrier, equals the
    /// row-at-a-time oracle: the shape, the NULL lists and NULL elements are the value's.
    #[test]
    fn collation_key_matches_reference(
        rows in prop::collection::vec(
            prop::option::weighted(0.9, prop::collection::vec(collated_text(), 0..5)),
            0..40,
        ),
        collation in prop::sample::select(vec![
            "UTF8_BINARY", "UTF8_BINARY_RTRIM", "UTF8_LCASE", "UTF8_LCASE_RTRIM",
        ]),
        view in any::<bool>(),
    ) {
        use std::sync::Arc;
        use arrow_array::builder::{ListBuilder, StringBuilder, StringViewBuilder};
        use krishiv_types::{ArrayType, Collation, DataType};
        let c = Collation::parse(collation).unwrap();
        let list: ArrayRef = if view {
            let mut b = ListBuilder::new(StringViewBuilder::new());
            for row in &rows {
                match row {
                    Some(l) => {
                        l.iter().for_each(|e| b.values().append_option(e.as_deref()));
                        b.append(true);
                    }
                    None => b.append(false),
                }
            }
            Arc::new(b.finish())
        } else {
            let mut b = ListBuilder::new(StringBuilder::new());
            for row in &rows {
                match row {
                    Some(l) => {
                        l.iter().for_each(|e| b.values().append_option(e.as_deref()));
                        b.append(true);
                    }
                    None => b.append(false),
                }
            }
            Arc::new(b.finish())
        };
        let t = DataType::Array(Arc::new(ArrayType::new(DataType::collated_string(c), true)));
        let fast = krishiv_kernels::string::collation_key(&t, &list).unwrap();
        let fast = fast.as_list::<i32>();
        let got: Vec<Option<Vec<Option<Vec<u8>>>>> = (0..fast.len())
            .map(|i| {
                fast.is_valid(i).then(|| {
                    let v = fast.value(i);
                    let v = v.as_binary_view();
                    v.iter().map(|e| e.map(<[u8]>::to_vec)).collect()
                })
            })
            .collect();
        let want = reference::collation_key_lists(c, &rows).unwrap();
        prop_assert_eq!(got, want);
    }
}

proptest! {
    #![proptest_config(config())]

    /// BM25 equals the printed formula, and `max_score` bounds every score.
    #[test]
    fn bm25_equals_the_formula(
        k1 in 0.0_f64..10.0,
        b in 0.0_f64..=1.0,
        term_freq in 0_u32..10_000,
        doc_len in 0_u32..1_000_000,
        avg_doc_len in 0.01_f64..1e6,
        (doc_freq, doc_count) in (0_u64..1_000_000_000).prop_flat_map(|n| (0..=n, Just(n))),
    ) {
        let params = Bm25Params::new(k1, b).unwrap();
        let term = Bm25Term::new(params, doc_freq, doc_count, avg_doc_len);
        let fast = term.score(term_freq, doc_len);
        let slow = reference::bm25((k1, b), term_freq, doc_freq, doc_len, avg_doc_len, doc_count);
        // `ln(1 + x)` loses digits for a small x where `ln_1p` does not, so
        // the difference allowed is absolute as well as relative.
        prop_assert!((fast - slow).abs() <= 1e-9 * slow.max(1e-3), "{fast} != {slow}");
        prop_assert!((0.0..=term.max_score()).contains(&fast));
    }

    /// PQ codes and estimates equal the part-by-part oracle.
    #[test]
    fn pq_equals_the_oracle(
        width in 1_usize..5,
        subspaces in 1_usize..5,
        centroids in 1_usize..20,
        rows in 0_usize..10,
        values in prop::collection::vec(-1000.0_f32..1000.0, 4 * 4 * 20),
    ) {
        let dim = width * subspaces;
        let codebook = values[..dim * centroids].to_vec();
        let pq = ProductQuantizer::new(dim, subspaces, centroids, codebook.clone()).unwrap();
        let data: Vec<f32> = values.iter().rev().take(rows * dim).copied().collect();
        let mut codes = Vec::new();
        pq.encode(&data, &mut codes).unwrap();
        let want: Vec<u8> = data
            .chunks_exact(dim)
            .flat_map(|v| reference::pq_encode(v, width, centroids, &codebook))
            .collect();
        prop_assert_eq!(&codes, &want);

        let query = &values[values.len() - dim..];
        let (mut l2, mut ip) = (Vec::new(), Vec::new());
        pq.l2_table(query).unwrap().estimate(&codes, &mut l2).unwrap();
        pq.inner_product_table(query).unwrap().estimate(&codes, &mut ip).unwrap();
        for ((code, l2), ip) in codes.chunks_exact(subspaces).zip(l2).zip(ip) {
            let square = |q: f64, c: f64| (q - c) * (q - c);
            let want = reference::pq_estimate(query, code, centroids, &codebook, square);
            prop_assert_eq!(l2.to_bits(), want.to_bits());
            let want = reference::pq_estimate(query, code, centroids, &codebook, |q, c| q * c);
            prop_assert_eq!(ip, want);
        }
    }

    /// Rank fusion equals the item-by-item oracle.
    #[test]
    fn rank_fusion_equals_the_oracle(
        lists in prop::collection::vec(
            (prop::collection::vec(0_u64..20, 0..15), prop::sample::select(vec![0.0, -0.0, 0.5, 1.0, 2.0])),
            0..4,
        ),
        k in 0_u32..100,
        limit in 0_usize..25,
    ) {
        let rankings: Vec<Ranking<'_, u64>> = lists
            .iter()
            .map(|(items, weight)| Ranking { items, weight: *weight })
            .collect();
        let slices: Vec<(&[u64], f64)> = lists.iter().map(|(i, w)| (i.as_slice(), *w)).collect();
        let k = f64::from(k);
        let got = reciprocal_rank_fusion(&rankings, k, limit).unwrap();
        prop_assert_eq!(got, reference::reciprocal_rank_fusion(&slices, k, limit));
    }

    /// Every row's list is a nearest centroid. The kernel sums `f32` lanes,
    /// so of two centroids closer together than its rounding either is right.
    #[test]
    fn kmeans_assign_picks_a_nearest_centroid(
        dim in 1_usize..40,
        rows in 0_usize..20,
        lists in 1_usize..12,
        values in prop::collection::vec(-1000.0_f32..1000.0, 32 * 40),
    ) {
        let (data, centroids) = (&values[..rows * dim], &values[20 * 40..][..lists * dim]);
        let mut got = vec![u32::MAX; rows];
        krishiv_kernels::kmeans::assign(data, dim, centroids, &mut got);
        for (row, &list) in data.chunks_exact(dim).zip(&got) {
            let all = reference::centroid_distances(row, centroids);
            let best = all.iter().copied().fold(f64::INFINITY, f64::min);
            prop_assert!(all[list as usize] <= best * (1.0 + 1e-5), "{all:?} {list}");
        }
    }
}
