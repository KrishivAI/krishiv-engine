// SPDX-License-Identifier: Apache-2.0
//! The TTL of a query's operators at a start.

use krishiv_exec::physical::{OperatorId, PhysNode, RangeNode, StreamDedupKey, StreamDedupTime};
use krishiv_types::DataType;

use super::*;
use crate::ttl::TtlClock;

const HOUR: StateTtl = StateTtl {
    duration_us: 3_600_000_000,
    clock: TtlClock::Event,
};

fn config(pairs: &[(&str, &str)]) -> Config {
    let mut config = Config::default();
    for (key, value) in pairs {
        config
            .set(key, value)
            .unwrap_or_else(|e| panic!("{key}={value}: {e}"));
    }
    config
}

fn query_ttl(pairs: &[(&str, &str)], bounds: &[StateBound]) -> Result<QueryTtl, KrishivError> {
    query_ttl_over(pairs, bounds, true)
}

/// As [`query_ttl`], with or without the event time in the operators' input.
fn query_ttl_over(
    pairs: &[(&str, &str)],
    bounds: &[StateBound],
    event_time: bool,
) -> Result<QueryTtl, KrishivError> {
    let operators = bounds
        .iter()
        .enumerate()
        .map(|(i, &bound)| TtlOperator {
            name: format!("op{i}"),
            bound,
            event_time,
        })
        .collect();
    let query = TtlQuery {
        has_watermark: true,
        ..TtlQuery::default()
    };
    QueryTtl::new(&config(pairs), query, operators)
}

fn accepted(pairs: &[(&str, &str)], bounds: &[StateBound]) -> QueryTtl {
    query_ttl(pairs, bounds).unwrap_or_else(|e| panic!("{e}"))
}

fn refusal<T: std::fmt::Debug>(result: Result<T, KrishivError>) -> (String, String) {
    match result {
        Ok(value) => panic!("accepted: {value:?}"),
        Err(e) => (e.error_class().name().to_owned(), e.to_string()),
    }
}

const ONE_HOUR: (&str, &str) = ("krishiv.stream.stateTtl", "1h");
const PROCESSING: (&str, &str) = ("krishiv.stream.stateTtl.clock", "processing");

#[test]
fn only_operators_without_another_bound_get_the_ttl() {
    let ttl = accepted(&[ONE_HOUR], &[StateBound::Ttl, StateBound::Bounded]);
    let with = TtlStart {
        ttl: Some(HOUR),
        previous: None,
    };
    let starts = ttl.starts(&[None, None]).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(starts, [with, TtlStart::default()]);
}

#[test]
fn an_operator_that_applies_no_ttl_refuses_the_conf_and_runs_without_it() {
    let bounds = [StateBound::Ttl, StateBound::Unbounded];
    let (class, text) = refusal(query_ttl(&[ONE_HOUR], &bounds));
    assert_eq!(class, "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(
        text.contains("krishiv.stream.stateTtl") && text.contains("op1"),
        "{text}"
    );

    let starts = accepted(&[], &bounds).starts(&[None, None]);
    assert_eq!(
        starts.unwrap_or_else(|e| panic!("{e}")),
        [TtlStart::default(); 2]
    );
}

#[test]
fn the_event_clock_needs_the_event_time_in_the_rows_of_an_operator_with_the_ttl() {
    let (class, text) = refusal(query_ttl_over(&[ONE_HOUR], &[StateBound::Ttl], false));
    assert_eq!(class, "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(
        text.contains("op0") && text.contains("event-time column"),
        "{text}"
    );

    for (pairs, bound) in [
        (&[ONE_HOUR, PROCESSING][..], StateBound::Ttl),
        (&[ONE_HOUR][..], StateBound::Bounded),
        (&[][..], StateBound::Ttl),
    ] {
        let ttl = query_ttl_over(pairs, &[bound], false);
        assert!(ttl.is_ok(), "{pairs:?} {bound:?}: {ttl:?}");
    }
}

/// T3: the TTL can be turned off and its duration changed; its clock cannot.
#[test]
fn a_restart_keeps_what_the_checkpoint_recorded() {
    let day = StateTtl {
        duration_us: 24 * HOUR.duration_us,
        ..HOUR
    };
    for (pairs, ttl) in [(&[][..], None), (&[ONE_HOUR][..], Some(HOUR))] {
        let starts = accepted(pairs, &[StateBound::Ttl]).starts(&[Some(day)]);
        let expected = TtlStart {
            ttl,
            previous: Some(day),
        };
        assert_eq!(starts.unwrap_or_else(|e| panic!("{e}")), [expected]);
    }
    let changed = accepted(&[ONE_HOUR, PROCESSING], &[StateBound::Ttl]).starts(&[Some(day)]);
    assert_eq!(refusal(changed).0, "KRISHIV_STATE_TTL_CLOCK_CHANGED");
}

#[test]
fn stamped_state_is_refused_where_no_ttl_applies() {
    for bound in [StateBound::Bounded, StateBound::Unbounded] {
        let (class, text) = refusal(accepted(&[], &[bound]).starts(&[Some(HOUR)]));
        assert_eq!(class, "KRISHIV_UNSUPPORTED_FEATURE", "{bound:?}");
        assert!(text.contains("op0"), "{text}");
    }
}

#[test]
fn every_operator_needs_its_recorded_ttl() {
    let (class, _) = refusal(accepted(&[], &[StateBound::Ttl]).starts(&[]));
    assert_eq!(class, "INTERNAL_ERROR");
}

/// T4: an older build refuses the checkpoint, after the TTL is turned off too.
#[test]
fn the_feature_stays_once_it_was_written() {
    let on = TtlStart {
        ttl: Some(HOUR),
        previous: None,
    };
    let off = TtlStart::default();
    let none = BTreeSet::new();
    let written = BTreeSet::from([STATE_TTL_FEATURE.to_owned()]);
    for (start, restored, expected) in [
        (off, &none, &none),
        (on, &none, &written),
        (off, &written, &written),
    ] {
        let mut features = BTreeSet::new();
        add_ttl_feature(&mut features, &[start], restored);
        assert_eq!(&features, expected);
    }
}

#[test]
fn a_deduplication_has_a_ttl_when_the_watermark_removes_nothing() {
    let column = |column, data_type| StreamDedupKey {
        column,
        field: None,
        data_type,
    };
    let (id, time_key) = (column(0, DataType::Long), column(1, DataType::Timestamp));
    let time = Some(StreamDedupTime {
        column: 1,
        window: false,
    });
    let within = StreamDedupKind::WithinWatermark { delay_us: 1 };
    for (keys, time, kind, expected) in [
        (
            vec![id.clone()],
            None,
            StreamDedupKind::Keys,
            StateBound::Ttl,
        ),
        (
            vec![id.clone()],
            time,
            StreamDedupKind::Keys,
            StateBound::Ttl,
        ),
        (
            vec![id.clone(), time_key],
            time,
            StreamDedupKind::Keys,
            StateBound::Bounded,
        ),
        (vec![id], time, within, StateBound::Bounded),
    ] {
        let plan = StreamDedupPlan {
            operator_id: OperatorId(0),
            input: Box::new(PhysNode::Range(RangeNode {
                start: 0,
                end: 1,
                step: 1,
                num_slices: None,
                output: krishiv_plan::AttrId(0),
            })),
            keys,
            time,
            kind,
        };
        assert_eq!(StateBound::of_dedup(&plan), expected, "{plan:?}");
    }
}
