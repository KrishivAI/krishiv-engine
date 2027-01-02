// SPDX-License-Identifier: Apache-2.0
//! The join state bounds against Spark 4.2.0's and 4.3.0's `state cleanup` predicates and its support matrix.

use serde_json::Value;

use super::{
    Comparison, Conjunct, JoinInputs, JoinSide, SignedTerm, StateCleanup, TimeTerm, state_cleanup,
    state_value_watermark, watermark_bound,
};
use crate::{AttrId, JoinKind};

const SEC: i64 = 1_000_000;

/// `lt`: the left event-time column, with the watermark.
const LT: TimeTerm = TimeTerm::Column {
    side: JoinSide::Left,
    id: AttrId(1),
    watermark: true,
};
/// `rt`: the right event-time column, with the watermark.
const RT: TimeTerm = TimeTerm::Column {
    side: JoinSide::Right,
    id: AttrId(2),
    watermark: true,
};
/// Spark's `_common_expr` for `CAST(lt AS LONG)` under `BETWEEN`: a left column without the watermark.
const LT_COMMON: TimeTerm = TimeTerm::Column {
    side: JoinSide::Left,
    id: AttrId(3),
    watermark: false,
};

fn p(t: TimeTerm) -> SignedTerm {
    SignedTerm::plus(t)
}

fn m(t: TimeTerm) -> SignedTerm {
    SignedTerm::minus(t)
}

fn cmp(lhs: Vec<SignedTerm>, op: Comparison, rhs: Vec<SignedTerm>) -> Conjunct {
    Conjunct::Compare { op, lhs, rhs }
}

fn secs(n: i64) -> TimeTerm {
    TimeTerm::Interval(n * SEC)
}

/// The analyzed condition, which [`watermark_bound`] reads: as [`condition`], but a `BETWEEN` is still a
/// [`Conjunct::Between`], and `CAST(lt AS LONG)` is `lt` to Spark's `collectTerms` (numbers count as seconds).
fn analyzed(name: &str) -> (Vec<Conjunct>, Option<bool>) {
    match name {
        "interval_cast_long" => (
            vec![Conjunct::Between {
                input: vec![p(LT)],
                lower: vec![p(RT), m(TimeTerm::Number(5.0))],
                upper: vec![p(RT), p(TimeTerm::Number(15.0))],
            }],
            None,
        ),
        other => condition(other),
    }
}

/// The optimized time conjuncts of the generator's `COND` entries, which [`state_cleanup`] reads (equality and
/// non-time conjuncts are `Other`; a `BETWEEN` is two comparisons, a non-column operand a derived column).
fn condition(name: &str) -> (Vec<Conjunct>, Option<bool>) {
    use Comparison::{Ge, Gt, Le, Lt};
    let c = match name {
        "equi_only" | "non_time_residual" => vec![Conjunct::Other],
        "interval_between" | "one_sided_pred" | "null_safe_key" => vec![
            cmp(vec![p(LT)], Ge, vec![p(RT), p(secs(-5))]),
            cmp(vec![p(LT)], Le, vec![p(RT), p(secs(15))]),
        ],
        "interval_gt_lt" => vec![
            cmp(vec![p(LT)], Gt, vec![p(RT), m(secs(5))]),
            cmp(vec![p(LT)], Lt, vec![p(RT), p(secs(15))]),
        ],
        "interval_ge_le" => vec![
            cmp(vec![p(LT)], Ge, vec![p(RT)]),
            cmp(vec![p(LT)], Le, vec![p(RT), p(secs(60))]),
        ],
        "interval_arith_both" => vec![
            cmp(vec![p(LT), p(secs(5))], Gt, vec![p(RT)]),
            cmp(vec![p(LT)], Lt, vec![p(RT), p(secs(10))]),
        ],
        "interval_cast_long" => vec![
            cmp(
                vec![p(LT_COMMON)],
                Ge,
                vec![p(RT), m(TimeTerm::Number(5.0))],
            ),
            cmp(
                vec![p(LT_COMMON)],
                Le,
                vec![p(RT), p(TimeTerm::Number(15.0))],
            ),
        ],
        "lower_only" => vec![cmp(vec![p(LT)], Gt, vec![p(RT), m(secs(8))])],
        "upper_only" => vec![cmp(vec![p(LT)], Lt, vec![p(RT), p(secs(8))])],
        "equal_time" => return (vec![Conjunct::Other], Some(false)),
        "window_key" => return (vec![Conjunct::Other], Some(true)),
        other => panic!("unknown condition {other}"),
    };
    (c, None)
}

/// `key` is the condition's time key; it carries the watermark only when one side has one (Spark's
/// `isWatermarkInJoinKeys` reads the column's watermark metadata).
fn inputs(watermark: &str, key: Option<bool>) -> JoinInputs {
    let left_watermark = matches!(watermark, "both" | "left");
    let right_watermark = matches!(watermark, "both" | "right");
    JoinInputs {
        left_watermark,
        right_watermark,
        watermark_key: key.filter(|_| left_watermark || right_watermark),
    }
}

const VERSIONS: [&str; 2] = ["4.2.0", "4.3.0"];

fn golden(version: &str) -> Value {
    let path = format!(
        "{}/../../tests/spark-golden/streaming/join/spark-{version}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// Spark's text of one side's cleanup (`left = null`, `left value predicate: (... <= N)`,
/// `left key predicate: (....end <= N)`) as a [`StateCleanup`].
fn parse_side(text: &str, side: &str) -> Option<StateCleanup> {
    let at = text.find(&format!("{side} ")).map(|i| i + side.len() + 1);
    let rest = &text[at.unwrap_or(text.len())..];
    assert!(!rest.is_empty(), "no {side} in {text}");
    if rest.starts_with("= null") {
        None
    } else {
        Some(parse_predicate(rest))
    }
}

fn parse_predicate(rest: &str) -> StateCleanup {
    let pred = &rest[..rest.find(')').unwrap()];
    let upto_us: i64 = pred.rsplit("<= ").next().unwrap().trim().parse().unwrap();
    if rest.starts_with("key predicate") {
        StateCleanup::Key {
            upto_us,
            window: pred.contains(".end <="),
        }
    } else {
        assert!(rest.starts_with("value predicate"), "{rest}");
        StateCleanup::Value { upto_us }
    }
}

/// From a plan line: the eviction watermark (ms) and Spark's `[left, right]` cleanup.
fn parse_plan(line: &str) -> (i64, [Option<StateCleanup>; 2]) {
    let ids = line.find("stateStoreCkptIds = None, ").unwrap() + "stateStoreCkptIds = None, ".len();
    let mut nums = line[ids..].split(", ");
    let _late: i64 = nums.next().unwrap().parse().unwrap();
    let eviction: i64 = nums.next().unwrap().parse().unwrap();
    let c = line.find("state cleanup [ ").unwrap() + "state cleanup [ ".len();
    let cleanup = &line[c..];
    let right_at = cleanup.find("right ").unwrap();
    (
        eviction,
        [
            parse_side(&cleanup[..right_at], "left"),
            parse_side(&cleanup[right_at..], "right"),
        ],
    )
}

/// Every join plan of every scripted run (chains aside): the eviction bounds equal Spark's.
#[test]
fn cleanup_matches_spark_join_plans() {
    for version in VERSIONS {
        let g = golden(version);
        let mut checked = 0;
        for run in g["runs"].as_array().unwrap() {
            let id = run["id"].as_str().unwrap();
            if id.starts_with("chain") || run["observed"]["kind"] != "steps" {
                continue;
            }
            let (conjuncts, key) = condition(run["cond"].as_str().unwrap());
            let inp = inputs(run["wm"].as_str().unwrap_or("both"), key);
            for step in run["observed"]["steps"].as_array().unwrap() {
                for line in step["join_plan"].as_array().unwrap() {
                    let line = line.as_str().unwrap();
                    if !line.contains("state cleanup") {
                        continue;
                    }
                    let (eviction, spark) = parse_plan(line);
                    assert_eq!(
                        state_cleanup(&conjuncts, &inp, eviction),
                        spark,
                        "{version}: {id} at eviction watermark {eviction}"
                    );
                    checked += 1;
                }
            }
        }
        // The 4.2.0 goldens also hold the plans of the join runs.
        let plans = if version == "4.2.0" { 339 } else { 209 };
        assert_eq!(checked, plans, "join plans checked in {version}");
    }
}

/// The stream-stream outer and semi cells of the support matrix in append mode: a query starts exactly when
/// the bound holds.
#[test]
fn watermark_bound_matches_spark_support_matrix() {
    for version in VERSIONS {
        let g = golden(version);
        let mut checked = 0;
        for cell in g["support_matrix"].as_array().unwrap() {
            if cell["streams"] != "both" || cell["mode"] != "append" {
                continue;
            }
            let kind = match cell["how"].as_str().unwrap() {
                "left_outer" => JoinKind::LeftOuter,
                "right_outer" => JoinKind::RightOuter,
                "full_outer" => JoinKind::FullOuter,
                "left_semi" => JoinKind::LeftSemi,
                _ => continue,
            };
            let (conjuncts, key) = analyzed(cell["cond"].as_str().unwrap());
            let inp = inputs(cell["watermark"].as_str().unwrap(), key);
            let started = cell["observed"]["kind"] == "started";
            assert_eq!(
                watermark_bound(kind, &conjuncts, &inp),
                started,
                "{version}: {cell}"
            );
            checked += 1;
        }
        assert_eq!(checked, 64, "cells checked in {version}");
    }
}

#[test]
fn strict_and_non_strict_bounds_differ_by_one_millisecond() {
    let inp = inputs("both", None);
    let strict = [cmp(vec![p(LT)], Comparison::Gt, vec![p(RT), m(secs(5))])];
    let loose = [cmp(vec![p(LT)], Comparison::Ge, vec![p(RT), m(secs(5))])];
    assert_eq!(
        state_value_watermark(&strict, &inp, JoinSide::Left, 60_000),
        Some(55_000)
    );
    assert_eq!(
        state_value_watermark(&loose, &inp, JoinSide::Left, 60_000),
        Some(54_999)
    );
    // The upper bound on the left bounds the right side, not the left.
    let upper = [cmp(vec![p(LT)], Comparison::Lt, vec![p(RT), p(secs(8))])];
    assert_eq!(
        state_value_watermark(&upper, &inp, JoinSide::Left, 60_000),
        None
    );
    assert_eq!(
        state_value_watermark(&upper, &inp, JoinSide::Right, 60_000),
        Some(52_000)
    );
}

/// A bound below every `Long` saturates at the smallest one (Scala's `Double.toLong`); one less and the scaling to
/// microseconds then wrap, as Spark's `Long` arithmetic does (`StreamingJoinHelper.getStateValueWatermark`,
/// `WatermarkSupport.watermarkExpression`).
#[test]
fn a_bound_below_every_long_wraps_as_in_spark() {
    let inp = inputs("both", None);
    let far = || vec![p(RT), p(TimeTerm::Number(-1e30))];
    let cases = [
        (cmp(vec![p(LT)], Comparison::Gt, far()), i64::MIN, 0),
        (cmp(far(), Comparison::Lt, vec![p(LT)]), i64::MIN, 0),
        (cmp(vec![p(LT)], Comparison::Ge, far()), i64::MAX, -1000),
        (cmp(far(), Comparison::Le, vec![p(LT)]), i64::MAX, -1000),
        (
            Conjunct::Between {
                input: vec![p(LT)],
                lower: far(),
                upper: vec![p(RT), p(secs(15))],
            },
            i64::MAX,
            -1000,
        ),
    ];
    for (conjunct, ms, upto_us) in cases {
        let conjuncts = [conjunct];
        assert_eq!(
            state_value_watermark(&conjuncts, &inp, JoinSide::Left, 60_000),
            Some(ms),
            "{conjuncts:?}"
        );
        assert_eq!(
            state_cleanup(&conjuncts, &inp, 60_000)[0],
            Some(StateCleanup::Value { upto_us }),
            "{conjuncts:?}"
        );
    }
}

#[test]
fn the_smallest_bound_over_the_conjuncts_wins() {
    let inp = inputs("both", None);
    let c = [
        cmp(vec![p(LT)], Comparison::Gt, vec![p(RT), m(secs(5))]),
        cmp(vec![p(LT)], Comparison::Gt, vec![p(RT), m(secs(20))]),
        Conjunct::Other,
    ];
    assert_eq!(
        state_value_watermark(&c, &inp, JoinSide::Left, 60_000),
        Some(40_000)
    );
}

#[test]
fn unsolvable_conjuncts_give_no_bound() {
    let inp = inputs("both", None);
    let none = |c: Conjunct| state_value_watermark(&[c], &inp, JoinSide::Left, 60_000);
    // An unsupported term (a function call, a month interval) voids the conjunct.
    assert_eq!(
        none(cmp(
            vec![p(LT)],
            Comparison::Gt,
            vec![p(RT), m(TimeTerm::Unsupported)]
        )),
        None
    );
    // Two columns of the state side.
    let lt2 = TimeTerm::Column {
        side: JoinSide::Left,
        id: AttrId(9),
        watermark: true,
    };
    assert_eq!(
        none(cmp(vec![p(LT), p(lt2)], Comparison::Gt, vec![p(RT)])),
        None
    );
    // The state column cancels out.
    assert_eq!(
        none(cmp(vec![p(LT)], Comparison::Gt, vec![p(LT), m(secs(1))])),
        None
    );
    // The other side has no watermark at all.
    assert_eq!(
        state_value_watermark(
            &[cmp(vec![p(LT)], Comparison::Gt, vec![p(RT)])],
            &inputs("left", None),
            JoinSide::Left,
            60_000
        ),
        None
    );
    // Nothing but the state column (`0 < lt`): Spark's reduce of an empty set throws.
    assert_eq!(none(cmp(vec![], Comparison::Lt, vec![p(LT)])), None);
}

#[test]
fn numbers_are_seconds_and_equal_terms_count_once() {
    let inp = inputs("both", None);
    let c = [cmp(
        vec![p(LT)],
        Comparison::Gt,
        vec![p(RT), m(TimeTerm::Number(2.5))],
    )];
    assert_eq!(
        state_value_watermark(&c, &inp, JoinSide::Left, 60_000),
        Some(57_500)
    );
    // Spark's ExpressionSet keeps one of two equal terms: `rt - 5 s - 5 s` solves as `rt - 5 s`.
    let twice = [cmp(
        vec![p(LT)],
        Comparison::Gt,
        vec![p(RT), m(secs(5)), m(secs(5))],
    )];
    assert_eq!(
        state_value_watermark(&twice, &inp, JoinSide::Left, 60_000),
        Some(55_000)
    );
}

#[test]
fn a_watermark_key_bounds_both_sides_and_every_join_type() {
    let inp = inputs("both", Some(true));
    assert_eq!(
        state_cleanup(&[Conjunct::Other], &inp, 48_000),
        [
            Some(StateCleanup::Key {
                upto_us: 48_000_000,
                window: true
            }),
            Some(StateCleanup::Key {
                upto_us: 48_000_000,
                window: true
            }),
        ]
    );
    assert!(watermark_bound(
        JoinKind::FullOuter,
        &[Conjunct::Other],
        &inp
    ));
    assert!(watermark_bound(
        JoinKind::Inner,
        &[Conjunct::Other],
        &inputs("none", None)
    ));
}

/// Spark's `Between` case: `lower <= input` first, else `input <= upper`, each one millisecond less. With only
/// the left watermark, the cast condition bounds the right side through its upper bound (the golden's
/// `right_outer`/`interval_cast_long`/`left` cell starts), and the optimized form of the same condition bounds
/// only the left side's state (the plans' derived column carries no watermark).
#[test]
fn a_between_solves_its_lower_bound_first_then_its_upper_bound() {
    let (between, _) = analyzed("interval_cast_long");
    let both = inputs("both", None);
    assert_eq!(
        state_value_watermark(&between, &both, JoinSide::Left, 60_000),
        Some(54_999)
    );
    assert_eq!(
        state_value_watermark(&between, &both, JoinSide::Right, 60_000),
        Some(44_999)
    );
    assert!(watermark_bound(
        JoinKind::RightOuter,
        &between,
        &inputs("left", None)
    ));
    assert!(!watermark_bound(
        JoinKind::RightOuter,
        &between,
        &inputs("right", None)
    ));
    let (optimized, _) = condition("interval_cast_long");
    assert!(!watermark_bound(
        JoinKind::RightOuter,
        &optimized,
        &inputs("left", None)
    ));
}
