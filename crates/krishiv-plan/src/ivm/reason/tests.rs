// SPDX-License-Identifier: Apache-2.0
//! The ADR 0018 update item 3 table and precedence, the names, and the persisted form's golden.

use super::*;
use IncrementalMode::{Always, Auto, Never};
use ModeAction::{ErrorAtCreate, ErrorAtRefresh, Full, NotApplicable};
use krishiv_common::error::ErrorClass;

/// Every initial value, one per kind (the operator one with an operator), in the ADR table's row order.
fn every_initial_value() -> Vec<RefreshReason> {
    vec![
        RefreshReason::InitialRefresh,
        RefreshReason::FullRequested,
        RefreshReason::IncrementalNever,
        RefreshReason::NonIncrementalOperator(NonIncrementalOp::OuterJoin),
        RefreshReason::NonDeterministicExpression,
        RefreshReason::TimeDependentProjection,
        RefreshReason::CostModelFull,
        RefreshReason::ExpiredSourceSnapshot,
        RefreshReason::SourceChangesUnavailable,
        RefreshReason::SourceSchemaChanged,
        RefreshReason::LateRetractionFullRefresh,
        RefreshReason::MissingOperatorState,
        RefreshReason::MvTableModifiedExternally,
        RefreshReason::MvTableHistoryExpired,
        RefreshReason::DefinitionChanged,
    ]
}

/// The initial values and the ones added since (ADR 0018 update 2026-12-30).
fn every_value() -> Vec<RefreshReason> {
    let mut values = every_initial_value();
    values.push(RefreshReason::IncrementalPlanFailed);
    values
}

/// ADR 0018 update 2026-12-07 item 3, one row per value: (AUTO, ALWAYS, NEVER).
#[test]
fn action_is_the_adr_table() {
    let table: [(RefreshReason, [ModeAction; 3]); 16] = [
        (RefreshReason::InitialRefresh, [Full, Full, Full]),
        (RefreshReason::FullRequested, [Full, Full, Full]),
        (
            RefreshReason::IncrementalNever,
            [NotApplicable, NotApplicable, Full],
        ),
        (
            RefreshReason::NonIncrementalOperator(NonIncrementalOp::Window),
            [Full, ErrorAtCreate, Full],
        ),
        (
            RefreshReason::NonDeterministicExpression,
            [Full, ErrorAtCreate, Full],
        ),
        (
            RefreshReason::TimeDependentProjection,
            [Full, ErrorAtCreate, Full],
        ),
        (
            RefreshReason::CostModelFull,
            [Full, NotApplicable, NotApplicable],
        ),
        (
            RefreshReason::ExpiredSourceSnapshot,
            [Full, ErrorAtRefresh, NotApplicable],
        ),
        (
            RefreshReason::SourceChangesUnavailable,
            [Full, ErrorAtRefresh, NotApplicable],
        ),
        (
            RefreshReason::SourceSchemaChanged,
            [Full, ErrorAtRefresh, NotApplicable],
        ),
        (
            RefreshReason::LateRetractionFullRefresh,
            [Full, Full, NotApplicable],
        ),
        (
            RefreshReason::MissingOperatorState,
            [Full, ErrorAtRefresh, NotApplicable],
        ),
        (
            RefreshReason::MvTableModifiedExternally,
            [Full, ErrorAtRefresh, NotApplicable],
        ),
        (
            RefreshReason::MvTableHistoryExpired,
            [Full, ErrorAtRefresh, NotApplicable],
        ),
        (
            RefreshReason::DefinitionChanged,
            [Full, Full, NotApplicable],
        ),
        (
            RefreshReason::IncrementalPlanFailed,
            [Full, ErrorAtRefresh, NotApplicable],
        ),
    ];
    for (reason, [auto, always, never]) in &table {
        assert_eq!(reason.action(Auto), *auto, "{reason} under AUTO");
        assert_eq!(reason.action(Always), *always, "{reason} under ALWAYS");
        assert_eq!(reason.action(Never), *never, "{reason} under NEVER");
    }
    assert_eq!(
        table.iter().map(|(r, _)| r.kind()).collect::<Vec<_>>(),
        every_value()
            .iter()
            .map(RefreshReason::kind)
            .collect::<Vec<_>>(),
        "the table covers every value"
    );
}

#[test]
fn auto_never_errors() {
    for reason in every_value() {
        assert!(
            !matches!(reason.action(Auto), ErrorAtCreate | ErrorAtRefresh),
            "{reason} errors under AUTO"
        );
    }
}

/// ADR 0018 update item 3, "Several causes at once".
#[test]
fn precedence_is_the_adr_order() {
    let order = [
        RefreshReason::InitialRefresh,
        RefreshReason::FullRequested,
        RefreshReason::IncrementalNever,
        RefreshReason::NonIncrementalOperator(NonIncrementalOp::Limit),
        RefreshReason::NonDeterministicExpression,
        RefreshReason::TimeDependentProjection,
        RefreshReason::DefinitionChanged,
        RefreshReason::MissingOperatorState,
        RefreshReason::MvTableHistoryExpired,
        RefreshReason::MvTableModifiedExternally,
        RefreshReason::SourceSchemaChanged,
        RefreshReason::ExpiredSourceSnapshot,
        RefreshReason::SourceChangesUnavailable,
        RefreshReason::LateRetractionFullRefresh,
        RefreshReason::IncrementalPlanFailed,
        RefreshReason::CostModelFull,
    ];
    for (rank, reason) in order.iter().enumerate() {
        assert_eq!(usize::from(reason.precedence()), rank, "{reason}");
    }
    assert_eq!(
        RefreshReason::from_name("later_value").precedence(),
        u8::MAX
    );
}

#[test]
fn reasons_sort_by_precedence_and_dedupe() {
    let reasons = RefreshReasons::new([
        RefreshReason::CostModelFull,
        RefreshReason::MissingOperatorState,
        RefreshReason::FullRequested,
        RefreshReason::MissingOperatorState,
    ]);
    assert_eq!(
        reasons.as_slice(),
        [
            RefreshReason::FullRequested,
            RefreshReason::MissingOperatorState,
            RefreshReason::CostModelFull
        ]
    );
    assert_eq!(
        reasons.to_string(),
        "full_requested, missing_operator_state, cost_model_full"
    );
    // `REFRESH .. FULL` under ALWAYS succeeds whatever else holds: the primary decides.
    assert_eq!(reasons.action(Always), Some(Full));
    assert!(reasons.mode_error("db.mv", Always).is_none());
    assert_eq!(RefreshReasons::default().action(Always), None);
}

#[test]
fn names_round_trip() {
    for reason in every_value() {
        assert_eq!(RefreshReason::from_name(&reason.as_str()), reason);
    }
    for op in NonIncrementalOp::NAMED {
        let reason = RefreshReason::NonIncrementalOperator(op);
        assert_eq!(RefreshReason::from_name(&reason.as_str()), reason);
    }
    assert_eq!(
        RefreshReason::NonIncrementalOperator(NonIncrementalOp::AsOfJoin).as_str(),
        "non_incremental_operator(asof_join)"
    );
    assert_eq!(
        RefreshReason::NonIncrementalOperator(NonIncrementalOp::UnroutableKeyType).as_str(),
        "non_incremental_operator(unroutable_key_type)",
        "persisted name, never renamed"
    );
    assert_eq!(
        RefreshReason::from_name("non_incremental_operator(pivot_v9)"),
        RefreshReason::NonIncrementalOperator(NonIncrementalOp::Other("pivot_v9".into()))
    );
    assert_eq!(
        RefreshReason::IncrementalPlanFailed.as_str(),
        "incremental_plan_failed",
        "persisted name, never renamed"
    );
    let later = RefreshReason::from_name("source_branch_moved");
    assert!(
        matches!(&later, RefreshReason::Unknown(raw) if raw.as_str() == "source_branch_moved"),
        "{later:?}"
    );
    assert_eq!(later.to_string(), "source_branch_moved");
    assert_eq!(later.action(Always), Full);
}

#[test]
fn annotation_and_retention_print() {
    assert_eq!(
        OperatorAnnotation::RecomputeTouchedGroups(RecomputeCause::FloatAggregate).to_string(),
        "recompute_touched_groups(float_aggregate)"
    );
    assert_eq!(Retention::Unbounded.to_string(), "unbounded");
    assert_eq!(
        Retention::Watermark {
            column: "ts".into(),
            lateness_us: 5_000_000
        }
        .to_string(),
        "watermark(ts, 5000000us)"
    );
    assert_eq!(IncrementalMode::default(), Auto);
    assert_eq!(Always.to_string(), "ALWAYS");
}

#[test]
fn always_errors_carry_the_classes() {
    let create = RefreshReasons::new([RefreshReason::NonIncrementalOperator(
        NonIncrementalOp::OuterJoin,
    )])
    .mode_error("db.mv", Always)
    .expect("ALWAYS refuses an outer join at CREATE");
    assert_eq!(
        create.error_class(),
        ErrorClass::KrishivMvNotIncrementalizable
    );
    assert!(
        create
            .to_string()
            .contains("non_incremental_operator(outer_join)"),
        "{create}"
    );

    let refresh = RefreshReasons::new([RefreshReason::MissingOperatorState])
        .mode_error("db.mv", Always)
        .expect("ALWAYS refuses a refresh with lost state");
    assert_eq!(
        refresh.error_class(),
        ErrorClass::KrishivMvIncrementalRefreshFailed
    );
    assert!(
        refresh
            .to_string()
            .contains("REFRESH MATERIALIZED VIEW db.mv FULL"),
        "{refresh}"
    );

    assert!(
        RefreshReasons::new([RefreshReason::MissingOperatorState])
            .mode_error("db.mv", Auto)
            .is_none()
    );
}

/// The v1 bytes of a record holding every initial value (ADR 0018 update item 7): N reads N-1, so this file
/// never changes; a new value gets a new golden.
const GOLDEN_V1: &str = include_str!("reasons-v1.hex");

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    let digits: Vec<u8> = text.bytes().filter(u8::is_ascii_hexdigit).collect();
    digits
        .chunks(2)
        .map(|pair| {
            let s = std::str::from_utf8(pair).expect("ascii");
            u8::from_str_radix(s, 16).expect("hex digit pair")
        })
        .collect()
}

#[test]
fn codec_golden_v1() {
    let all = RefreshReasons::new(every_initial_value());
    assert_eq!(
        hex(&all.encode().expect("encode")),
        GOLDEN_V1.trim(),
        "v1 bytes changed"
    );
    assert_eq!(RefreshReasons::decode(&unhex(GOLDEN_V1)), Ok(all));
}

/// A history record written by a newer build: an operator named in r5 and a reason this build does not know.
const GOLDEN_V1_UNKNOWN: &str = include_str!("reasons-v1-unknown.hex");

#[test]
fn codec_golden_v1_with_an_unknown_value() {
    let read = RefreshReasons::decode(&unhex(GOLDEN_V1_UNKNOWN)).expect("decode");
    assert_eq!(
        read.as_slice(),
        [
            RefreshReason::NonIncrementalOperator(NonIncrementalOp::MultiDistinctAggregate),
            RefreshReason::from_name("source_branch_moved"),
        ]
    );
    assert!(read.to_string().contains("source_branch_moved"));
    assert_eq!(
        hex(&read.encode().expect("encode")),
        GOLDEN_V1_UNKNOWN.trim(),
        "an unknown value round-trips raw"
    );
}

#[test]
fn codec_keeps_unknown_values_and_order() {
    let written = RefreshReasons(vec![
        RefreshReason::from_name("newer_reason"),
        RefreshReason::NonIncrementalOperator(NonIncrementalOp::Other("pivot".into())),
        RefreshReason::CostModelFull,
    ]);
    assert_eq!(
        RefreshReasons::decode(&written.encode().expect("encode")),
        Ok(written)
    );
    assert_eq!(
        RefreshReasons::decode(&RefreshReasons::default().encode().expect("encode")),
        Ok(RefreshReasons::default())
    );
}

#[test]
fn codec_refuses_bad_bytes() {
    let good = RefreshReasons::new([RefreshReason::FullRequested])
        .encode()
        .expect("encode");
    assert_eq!(
        RefreshReasons::decode(&[]),
        Err(ReasonsDecodeError::Truncated(0))
    );
    assert_eq!(
        RefreshReasons::decode(&[2, 0, 0]),
        Err(ReasonsDecodeError::UnknownVersion(2))
    );
    assert_eq!(
        RefreshReasons::decode(&[0, 0, 0]),
        Err(ReasonsDecodeError::UnknownVersion(0))
    );
    for cut in 1..good.len() {
        assert!(
            matches!(
                RefreshReasons::decode(&good[..cut]),
                Err(ReasonsDecodeError::Truncated(_))
            ),
            "cut at {cut}"
        );
    }
    let mut trailing = good;
    trailing.push(0);
    assert_eq!(
        RefreshReasons::decode(&trailing),
        Err(ReasonsDecodeError::Trailing(1))
    );
    assert_eq!(
        RefreshReasons::decode(&[1, 1, 0, 1, 0, 0xff]),
        Err(ReasonsDecodeError::NotUtf8(0))
    );
}

#[test]
fn encode_refuses_what_the_u16_counts_cannot_hold() {
    let long = RefreshReason::NonIncrementalOperator(NonIncrementalOp::Other("é".repeat(40_000)));
    assert_eq!(
        RefreshReasons::new([long]).encode(),
        Err(ReasonsEncodeError::NameTooLong(80_026))
    );
    let names = (0..=u32::from(u16::MAX)).map(|i| RefreshReason::from_name(&format!("later_{i}")));
    // Built directly: `new`'s de-duplication is quadratic.
    let many = RefreshReasons(names.collect());
    assert_eq!(
        many.encode(),
        Err(ReasonsEncodeError::TooMany(many.as_slice().len()))
    );
}

/// Every known value has its own words, and they are pinned: `EXPLAIN INCREMENTAL`, refresh
/// history and the docs page show them.
#[test]
fn every_reason_and_operator_has_words() {
    let mut seen = std::collections::BTreeSet::new();
    for op in NonIncrementalOp::all_known() {
        let text = op.plain_text().into_owned();
        assert!(
            text != op.as_str() && !text.ends_with('.'),
            "{op:?}: {text}"
        );
        assert!(!op.advice().is_empty(), "{op:?}");
        assert!(seen.insert(text), "{op:?}");
    }
    for reason in every_value() {
        let text = reason.plain_text().into_owned();
        assert!(!text.is_empty() && !text.ends_with('.'), "{reason:?}");
        assert!(seen.insert(text), "{reason:?}");
    }
}

#[test]
fn words_of_names_this_build_does_not_know() {
    assert_eq!(
        RefreshReason::from_name("new_reason").plain_text(),
        "new_reason"
    );
    assert_eq!(
        RefreshReason::from_name("non_incremental_operator(new_op)").plain_text(),
        "the query has an operator with no incremental rule: an operator that does not refresh \
         incrementally (new_op)"
    );
}

#[test]
fn the_advice_for_an_aggregate_names_no_aggregate_that_recomputes_fully() {
    let op = NonIncrementalOp::NonLinearAggregate;
    let text = op.plain_text();
    assert!(text.contains("a user-defined aggregate"), "{text}");
    for incremental in ["min or max", "percentile", "median"] {
        assert!(!text.contains(incremental), "{text}");
    }
    assert_ne!(
        op.plain_text(),
        RecomputeCause::NonLinearAggregate.plain_text()
    );
}

#[test]
fn known_in_precedence_order_has_every_reason_once() {
    let known = RefreshReason::known_in_precedence_order();
    assert_eq!(known.len(), every_value().len());
    assert!(
        known
            .iter()
            .all(|r| !matches!(r, RefreshReason::Unknown(_)))
    );
    assert!(
        known
            .windows(2)
            .all(|w| w[0].precedence() < w[1].precedence())
    );
}

#[test]
fn the_words_for_an_aggregate_cause_are_pinned() {
    assert_eq!(
        RecomputeCause::OrderDependentAggregate.plain_text(),
        "the aggregate's result depends on the order of its input"
    );
    assert_eq!(
        RecomputeCause::NonLinearAggregate.plain_text(),
        "the aggregate cannot subtract a removed row"
    );
    assert_eq!(
        RecomputeCause::WindowPartition.plain_text(),
        "a changed row can move the window function's value on every row of its partition"
    );
}
