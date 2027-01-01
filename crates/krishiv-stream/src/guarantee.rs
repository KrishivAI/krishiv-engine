// SPDX-License-Identifier: Apache-2.0
//! The delivery guarantee a streaming query gets from its sources and its sink (P4-T054, ADR 0016,
//! design `0.4-S9-system-connectors.md` r3).
//!
//! A guarantee is not a point on one scale: `at_most_once` (rows can be lost, never doubled) and
//! `at_least_once` (the reverse) are not ordered, so [`Guarantee`] has no `Ord`. A query's value
//! comes from two facts: whether any source may lose rows ([`source_may_lose`]) and what reaches the
//! sink's output twice ([`SinkDuplicates`], from [`Delivery`]). A source that can give a row again
//! ([`StreamSource::may_duplicate`]) raises that to [`SinkDuplicates::Any`] for every sink.
//!
//! | may lose | exactly-once sink | idempotent sink | at-least-once sink |
//! |---|---|---|---|
//! | no | `exactly_once` | `idempotent` | `at_least_once` |
//! | yes | `at_most_once` | `none` | `none` |
//!
//! A session's start reads the request with [`crate::delivery::requested_delivery`] and checks it with [`resolve`].
//! Nothing calls [`check_restart`] yet. Its caller has to settle one thing first: [`RestartRefused`] can tell the user to
//! set `krishiv.stream.delivery` to `at_most_once`, `idempotent` or `none`, and that key accepts only `auto`,
//! `exactly_once` and `at_least_once`.

use krishiv_common::config::STREAM_DELIVERY;
use krishiv_common::error::{KrishivError, KrishivStreamDeliveryUnsupported};

use crate::sink::Delivery;
use crate::source::StreamSource;

/// What a streaming query promises about each record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Guarantee {
    /// Each record's effect happens once.
    ExactlyOnce,
    /// Records may be written more than once; the final state per key is right.
    Idempotent,
    /// No record is lost; records may be written more than once.
    AtLeastOnce,
    /// Records may be lost; none is written twice.
    AtMostOnce,
    /// Records may be lost and written twice.
    None,
}

impl Guarantee {
    /// The name `system.streams.delivery_guarantee` and `krishiv.stream.delivery` use.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::ExactlyOnce => "exactly_once",
            Self::Idempotent => "idempotent",
            Self::AtLeastOnce => "at_least_once",
            Self::AtMostOnce => "at_most_once",
            Self::None => "none",
        }
    }
}

/// What a sink writes twice. The faults are nested: none, then duplicates that converge per key,
/// then duplicates. The order is the order of the variants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SinkDuplicates {
    /// No duplicates ([`Delivery::ExactlyOnce`]).
    None,
    /// Duplicates whose final state per key is right ([`Delivery::Idempotent`]).
    Converging,
    /// Duplicates ([`Delivery::AtLeastOnceBatch`], [`Delivery::AtLeastOnceRow`]).
    Any,
}

impl From<Delivery> for SinkDuplicates {
    fn from(d: Delivery) -> Self {
        match d {
            Delivery::ExactlyOnce => Self::None,
            Delivery::Idempotent => Self::Converging,
            Delivery::AtLeastOnceBatch | Delivery::AtLeastOnceRow => Self::Any,
        }
    }
}

/// Whether `source`, as built with its options, may lose rows: it cannot replay, or it reports
/// loss tolerance ([`StreamSource::may_lose`]). The planner reads no option names.
#[must_use]
pub fn source_may_lose(source: &dyn StreamSource) -> bool {
    !source.replayable() || source.may_lose()
}

/// What keeps a query below a guarantee.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Cause {
    /// The source at `index` (in the order given to [`effective`]) may lose rows.
    Source {
        /// The source's position.
        index: usize,
    },
    /// The source at `index` may give a row again.
    Redelivery {
        /// The source's position.
        index: usize,
    },
    /// The sink writes duplicates.
    Sink,
}

/// The two facts a guarantee is derived from; a checkpoint records them at the first start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Facts {
    /// Any source may lose rows.
    pub may_lose: bool,
    /// What the sink writes twice.
    pub sink: SinkDuplicates,
}

impl Facts {
    /// The guarantee these facts give (the 2 x 3 table).
    #[must_use]
    pub const fn guarantee(self) -> Guarantee {
        match (self.may_lose, self.sink) {
            (false, SinkDuplicates::None) => Guarantee::ExactlyOnce,
            (false, SinkDuplicates::Converging) => Guarantee::Idempotent,
            (false, SinkDuplicates::Any) => Guarantee::AtLeastOnce,
            (true, SinkDuplicates::None) => Guarantee::AtMostOnce,
            (true, _) => Guarantee::None,
        }
    }

    /// Whether a request is met: the query has no fault the requested value excludes.
    #[must_use]
    pub fn meets(self, requested: Guarantee) -> bool {
        match requested {
            Guarantee::ExactlyOnce => !self.may_lose && self.sink == SinkDuplicates::None,
            Guarantee::Idempotent => !self.may_lose && self.sink <= SinkDuplicates::Converging,
            Guarantee::AtLeastOnce => !self.may_lose,
            Guarantee::AtMostOnce => self.sink == SinkDuplicates::None,
            Guarantee::None => true,
        }
    }
}

/// A query's facts and what limits them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Effective {
    /// The facts.
    pub facts: Facts,
    /// Every source that may lose rows, every source that may repeat them, then the sink when it
    /// writes duplicates.
    pub limiting: Vec<Cause>,
    /// What the sink itself writes twice; `facts.sink` also has the sources' part.
    pub own_sink: SinkDuplicates,
}

impl Effective {
    /// The query's guarantee.
    #[must_use]
    pub const fn guarantee(&self) -> Guarantee {
        self.facts.guarantee()
    }
}

/// What a source may do to a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct SourceFacts {
    /// See [`source_may_lose`].
    pub may_lose: bool,
    /// See [`StreamSource::may_duplicate`].
    pub may_duplicate: bool,
}

impl SourceFacts {
    /// The facts of `source` as built with its options.
    #[must_use]
    pub fn of(source: &dyn StreamSource) -> Self {
        Self {
            may_lose: source_may_lose(source),
            may_duplicate: source.may_duplicate(),
        }
    }
}

/// The facts of a query with these sources (one entry per source) and a sink that declares `sink`.
pub fn effective(sources: impl IntoIterator<Item = SourceFacts>, sink: Delivery) -> Effective {
    let sources: Vec<SourceFacts> = sources.into_iter().collect();
    let indexes = |wanted: fn(&SourceFacts) -> bool| {
        let found = sources.iter().enumerate().filter(move |(_, s)| wanted(s));
        found.map(|(index, _)| index)
    };
    let mut limiting: Vec<Cause> = indexes(|s| s.may_lose)
        .map(|index| Cause::Source { index })
        .collect();
    let may_lose = !limiting.is_empty();
    let before = limiting.len();
    limiting.extend(indexes(|s| s.may_duplicate).map(|index| Cause::Redelivery { index }));
    let own_sink = SinkDuplicates::from(sink);
    // A row that comes again is written again, and an old value can land after a newer one, so an
    // upsert does not hide it either.
    let sink = if limiting.len() > before {
        SinkDuplicates::Any
    } else {
        own_sink
    };
    if own_sink != SinkDuplicates::None {
        limiting.push(Cause::Sink);
    }
    let facts = Facts { may_lose, sink };
    Effective {
        facts,
        limiting,
        own_sink,
    }
}

/// A requested guarantee the source/sink combination cannot meet; as a [`KrishivError`] it is
/// `KRISHIV_STREAM_DELIVERY_UNSUPPORTED` (0A000), naming both values and every cause.
#[derive(Debug, Clone, PartialEq, Eq, Hash, thiserror::Error)]
#[error(
    "delivery guarantee {} requested, the query gives {}",
    requested.name(),
    effective.name()
)]
pub struct Unmet {
    /// What was asked for.
    pub requested: Guarantee,
    /// What the combination gives.
    pub effective: Guarantee,
    /// Every source and sink the request excludes.
    pub causes: Vec<Cause>,
}

/// The query's guarantee, checked against the one it asked for, if any. A request that is met
/// is granted as the effective value; one that is not is refused, never lowered (ADR 0016).
///
/// # Errors
/// [`Unmet`] when the query has a fault the request excludes.
pub fn resolve(requested: Option<Guarantee>, effective: &Effective) -> Result<Guarantee, Unmet> {
    let value = effective.guarantee();
    let Some(requested) = requested else {
        return Ok(value);
    };
    if effective.facts.meets(requested) {
        return Ok(value);
    }
    let duplicates_excluded = match requested {
        Guarantee::ExactlyOnce | Guarantee::AtMostOnce => {
            effective.facts.sink != SinkDuplicates::None
        }
        Guarantee::Idempotent => effective.facts.sink > SinkDuplicates::Converging,
        Guarantee::AtLeastOnce | Guarantee::None => false,
    };
    let loss_excluded = requested != Guarantee::AtMostOnce;
    let causes = effective
        .limiting
        .iter()
        .copied()
        .filter(|c| match c {
            Cause::Source { .. } => loss_excluded,
            Cause::Redelivery { .. } => duplicates_excluded,
            // Named only when the sink's own duplicates are ones the request excludes.
            Cause::Sink => {
                duplicates_excluded
                    && (requested != Guarantee::Idempotent
                        || effective.own_sink > SinkDuplicates::Converging)
            }
        })
        .collect();
    Err(Unmet {
        requested,
        effective: value,
        causes,
    })
}

/// How a restart relates to the facts recorded at the first start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Restart {
    /// Same facts.
    Unchanged,
    /// The query lost a fault (a sink moved from at-least-once to idempotent): logged, recorded.
    Relaxed {
        /// The recorded guarantee.
        from: Guarantee,
        /// The guarantee now.
        to: Guarantee,
    },
    /// The query gained a fault and the operator's explicit `krishiv.stream.delivery` (set at
    /// this restart or standing, and still met) accepts it: logged with both values, and the new
    /// facts are the baseline.
    Accepted {
        /// The recorded guarantee.
        from: Guarantee,
        /// The guarantee now.
        to: Guarantee,
    },
}

/// A restart that gains a fault with no explicit value that the new facts meet; as a
/// [`KrishivError`] it is `KRISHIV_STREAM_DELIVERY_UNSUPPORTED` (0A000), naming both values and
/// the way to accept the new one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, thiserror::Error)]
#[error(
    "restart gives delivery guarantee {}, the first start recorded {}",
    now.name(),
    recorded.name()
)]
pub struct RestartRefused {
    /// The guarantee of the first start.
    pub recorded: Guarantee,
    /// The guarantee now.
    pub now: Guarantee,
}

impl Cause {
    fn describe(self) -> String {
        match self {
            Self::Source { index } => format!("source {index} may lose rows"),
            Self::Redelivery { index } => format!("source {index} may give a row again"),
            Self::Sink => "the sink writes duplicates".to_owned(),
        }
    }
}

impl Unmet {
    /// The error for a request read from `key`, the sink option or the session key
    /// ([`crate::delivery::requested_delivery_key`]).
    #[must_use]
    pub fn into_error(self, key: &str) -> KrishivError {
        let causes: Vec<String> = self.causes.iter().map(|c| c.describe()).collect();
        // The key takes only two of the five values.
        let accept = match self.effective {
            Guarantee::ExactlyOnce | Guarantee::AtLeastOnce => {
                format!("`{}` or `auto`", self.effective.name())
            }
            _ => "`auto`".to_owned(),
        };
        KrishivStreamDeliveryUnsupported {
            effective: format!("`{}`", self.effective.name()),
            expected: format!("`{}`", self.requested.name()),
            reason: format!("`{key}` asks for it; {}", causes.join(", ")),
            fix: format!("Replace the limiting sources and sinks, or set `{key}` to {accept}."),
        }
        .into()
    }
}

impl From<Unmet> for KrishivError {
    fn from(u: Unmet) -> Self {
        u.into_error(STREAM_DELIVERY.key)
    }
}

impl From<RestartRefused> for KrishivError {
    fn from(r: RestartRefused) -> Self {
        KrishivStreamDeliveryUnsupported {
            effective: format!("`{}`", r.now.name()),
            expected: format!("`{}`", r.recorded.name()),
            reason: "the checkpoint recorded it at the first start, and this restart gains a fault"
                .to_owned(),
            fix: format!(
                "To accept the new guarantee, restart with `krishiv.stream.delivery` set to `{}`.",
                r.now.name()
            ),
        }
        .into()
    }
}

/// Checks a restart from its checkpoint against the facts of the first start. `explicit` is the
/// `krishiv.stream.delivery` in force.
///
/// # Errors
/// [`RestartRefused`] when loss, converging duplicates or duplicates are gained and `explicit`
/// is absent or not met by the new facts.
pub fn check_restart(
    recorded: Facts,
    now: Facts,
    explicit: Option<Guarantee>,
) -> Result<Restart, RestartRefused> {
    let (from, to) = (recorded.guarantee(), now.guarantee());
    if recorded == now {
        return Ok(Restart::Unchanged);
    }
    let gained = (now.may_lose && !recorded.may_lose) || now.sink > recorded.sink;
    if !gained {
        return Ok(Restart::Relaxed { from, to });
    }
    match explicit {
        Some(value) if now.meets(value) => Ok(Restart::Accepted { from, to }),
        _ => Err(RestartRefused {
            recorded: from,
            now: to,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EO: Guarantee = Guarantee::ExactlyOnce;
    const IDEM: Guarantee = Guarantee::Idempotent;
    const AT_LEAST: Guarantee = Guarantee::AtLeastOnce;
    const AT_MOST: Guarantee = Guarantee::AtMostOnce;
    const NONE: Guarantee = Guarantee::None;

    const SINKS: [(Delivery, SinkDuplicates); 4] = [
        (Delivery::ExactlyOnce, SinkDuplicates::None),
        (Delivery::Idempotent, SinkDuplicates::Converging),
        (Delivery::AtLeastOnceBatch, SinkDuplicates::Any),
        (Delivery::AtLeastOnceRow, SinkDuplicates::Any),
    ];

    fn sources(may_lose: impl IntoIterator<Item = bool>) -> Vec<SourceFacts> {
        let facts = |may_lose| SourceFacts {
            may_lose,
            may_duplicate: false,
        };
        may_lose.into_iter().map(facts).collect()
    }

    fn facts(may_lose: bool, sink: SinkDuplicates) -> Facts {
        Facts { may_lose, sink }
    }

    #[test]
    fn the_table_cell_by_cell_for_one_and_for_two_sources() {
        let expected = |lose: bool, d: Delivery| match (lose, d) {
            (false, Delivery::ExactlyOnce) => EO,
            (false, Delivery::Idempotent) => IDEM,
            (false, _) => AT_LEAST,
            (true, Delivery::ExactlyOnce) => AT_MOST,
            (true, _) => NONE,
        };
        for (sink, _) in SINKS {
            for lost in [
                vec![false],
                vec![true],
                vec![false, false],
                vec![false, true],
                vec![true, true],
            ] {
                let lose = lost.iter().any(|l| *l);
                assert_eq!(
                    effective(sources(lost.clone()), sink).guarantee(),
                    expected(lose, sink),
                    "{lost:?} {sink:?}"
                );
            }
        }
    }

    #[test]
    fn a_query_without_sources_gets_the_sinks_value() {
        assert_eq!(
            effective(sources([]), Delivery::ExactlyOnce).guarantee(),
            EO
        );
        assert_eq!(
            effective(sources([]), Delivery::Idempotent).guarantee(),
            IDEM
        );
    }

    #[test]
    fn every_request_against_every_cell() {
        // (requested, [exactly-once sink, idempotent sink, at-least-once sink]) for a source that
        // keeps rows, then for one that may lose them.
        let met = |lose: bool, sink: SinkDuplicates, r: Guarantee| facts(lose, sink).meets(r);
        let rows = [
            (EO, [[true, false, false], [false, false, false]]),
            (IDEM, [[true, true, false], [false, false, false]]),
            (AT_LEAST, [[true, true, true], [false, false, false]]),
            (AT_MOST, [[true, false, false], [true, false, false]]),
            (NONE, [[true, true, true], [true, true, true]]),
        ];
        let sinks = [
            SinkDuplicates::None,
            SinkDuplicates::Converging,
            SinkDuplicates::Any,
        ];
        for (request, by_loss) in rows {
            for (li, lose) in [false, true].into_iter().enumerate() {
                for (si, sink) in sinks.into_iter().enumerate() {
                    assert_eq!(
                        met(lose, sink, request),
                        by_loss[li][si],
                        "{request:?} lose={lose} {sink:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn no_request_takes_the_effective_value() {
        let e = effective(sources([false]), Delivery::AtLeastOnceRow);
        assert_eq!(resolve(None, &e), Ok(AT_LEAST));
    }

    #[test]
    fn a_met_request_is_granted_as_the_effective_value() {
        let e = effective(sources([false]), Delivery::ExactlyOnce);
        assert_eq!(resolve(Some(AT_LEAST), &e), Ok(EO));
        assert_eq!(resolve(Some(IDEM), &e), Ok(EO));
        let lossy = effective(sources([true]), Delivery::ExactlyOnce);
        assert_eq!(resolve(Some(AT_MOST), &lossy), Ok(AT_MOST));
        assert_eq!(
            resolve(
                Some(NONE),
                &effective(sources([true]), Delivery::AtLeastOnceRow)
            ),
            Ok(NONE)
        );
    }

    #[test]
    fn a_lossy_source_with_an_idempotent_sink_is_none_and_refuses_at_most_once() {
        let e = effective(sources([true]), Delivery::Idempotent);
        assert_eq!(e.guarantee(), NONE);
        assert_eq!(
            resolve(Some(AT_MOST), &e),
            Err(Unmet {
                requested: AT_MOST,
                effective: NONE,
                causes: vec![Cause::Sink]
            })
        );
    }

    #[test]
    fn a_stronger_request_than_the_sink_gives_names_the_sink() {
        let e = effective(sources([false]), Delivery::AtLeastOnceRow);
        assert_eq!(
            resolve(Some(EO), &e),
            Err(Unmet {
                requested: EO,
                effective: AT_LEAST,
                causes: vec![Cause::Sink]
            })
        );
        assert_eq!(
            resolve(
                Some(IDEM),
                &effective(sources([false]), Delivery::AtLeastOnceBatch)
            ),
            Err(Unmet {
                requested: IDEM,
                effective: AT_LEAST,
                causes: vec![Cause::Sink]
            })
        );
    }

    #[test]
    fn the_refusal_names_every_limiting_source_and_the_sink() {
        let e = effective(sources([true, false, true]), Delivery::AtLeastOnceRow);
        assert_eq!(
            resolve(Some(EO), &e),
            Err(Unmet {
                requested: EO,
                effective: NONE,
                causes: vec![
                    Cause::Source { index: 0 },
                    Cause::Source { index: 2 },
                    Cause::Sink
                ],
            })
        );
        // At-least-once excludes loss only: the sink is not named.
        assert_eq!(
            resolve(Some(AT_LEAST), &e).unwrap_err().causes,
            vec![Cause::Source { index: 0 }, Cause::Source { index: 2 }]
        );
        // At-most-once excludes duplicates only: the sources are not named.
        assert_eq!(
            resolve(Some(AT_MOST), &e).unwrap_err().causes,
            vec![Cause::Sink]
        );
    }

    #[test]
    fn sink_faults_are_nested() {
        assert!(SinkDuplicates::None < SinkDuplicates::Converging);
        assert!(SinkDuplicates::Converging < SinkDuplicates::Any);
        for (delivery, dup) in SINKS {
            assert_eq!(SinkDuplicates::from(delivery), dup);
        }
    }

    #[test]
    fn a_restart_with_the_same_facts_is_unchanged() {
        let f = facts(false, SinkDuplicates::None);
        assert_eq!(check_restart(f, f, None), Ok(Restart::Unchanged));
    }

    #[test]
    fn a_restart_that_gains_loss_is_refused_without_an_explicit_value() {
        let first = facts(false, SinkDuplicates::None);
        let now = facts(true, SinkDuplicates::None);
        assert_eq!(
            check_restart(first, now, None),
            Err(RestartRefused {
                recorded: EO,
                now: AT_MOST
            })
        );
        // An explicit value the new facts do not meet is no way out.
        assert!(check_restart(first, now, Some(EO)).is_err());
        assert_eq!(
            check_restart(first, now, Some(AT_MOST)),
            Ok(Restart::Accepted {
                from: EO,
                to: AT_MOST
            })
        );
    }

    #[test]
    fn a_restart_from_exactly_once_to_at_least_once_gains_duplicates() {
        let first = facts(false, SinkDuplicates::None);
        let now = facts(false, SinkDuplicates::Any);
        assert!(check_restart(first, now, None).is_err());
        // A standing at_least_once is met by the new facts: accepted with no new action, and the
        // outcome carries both values for the log line.
        assert_eq!(
            check_restart(first, now, Some(AT_LEAST)),
            Ok(Restart::Accepted {
                from: EO,
                to: AT_LEAST
            })
        );
    }

    #[test]
    fn a_restart_from_an_at_least_once_sink_to_an_idempotent_one_loses_a_fault() {
        let first = facts(false, SinkDuplicates::Any);
        let now = facts(false, SinkDuplicates::Converging);
        assert_eq!(
            check_restart(first, now, None),
            Ok(Restart::Relaxed {
                from: AT_LEAST,
                to: IDEM
            })
        );
    }

    #[test]
    fn a_restart_from_exactly_once_to_an_idempotent_sink_gains_converging_duplicates() {
        let first = facts(false, SinkDuplicates::None);
        let now = facts(false, SinkDuplicates::Converging);
        assert!(check_restart(first, now, None).is_err());
        assert_eq!(
            check_restart(first, now, Some(IDEM)),
            Ok(Restart::Accepted { from: EO, to: IDEM })
        );
    }

    #[test]
    fn losing_loss_is_relaxed() {
        let first = facts(true, SinkDuplicates::None);
        let now = facts(false, SinkDuplicates::None);
        assert_eq!(
            check_restart(first, now, None),
            Ok(Restart::Relaxed {
                from: AT_MOST,
                to: EO
            })
        );
    }

    #[test]
    fn names_are_the_reported_values() {
        let names: Vec<_> = [EO, IDEM, AT_LEAST, AT_MOST, NONE]
            .map(Guarantee::name)
            .to_vec();
        assert_eq!(
            names,
            [
                "exactly_once",
                "idempotent",
                "at_least_once",
                "at_most_once",
                "none"
            ]
        );
    }

    #[test]
    fn both_refusals_carry_the_delivery_class_and_sqlstate() {
        use krishiv_common::error::ErrorClass;
        let unmet: KrishivError = Unmet {
            requested: EO,
            effective: NONE,
            causes: vec![Cause::Source { index: 1 }, Cause::Sink],
        }
        .into();
        assert_eq!(
            unmet.error_class(),
            ErrorClass::KrishivStreamDeliveryUnsupported
        );
        assert_eq!(unmet.sql_state(), Some("0A000"));
        let m = unmet.message();
        for part in [
            "`none`",
            "`exactly_once`",
            "source 1 may lose rows",
            "the sink writes duplicates",
        ] {
            assert!(m.contains(part), "{part} missing from {m}");
        }

        let refused: KrishivError = RestartRefused {
            recorded: EO,
            now: AT_MOST,
        }
        .into();
        assert_eq!(
            refused.error_class(),
            ErrorClass::KrishivStreamDeliveryUnsupported
        );
        assert_eq!(refused.sql_state(), Some("0A000"));
        let m = refused.message();
        assert!(
            m.contains("`exactly_once`") && m.contains("`at_most_once`"),
            "{m}"
        );
        assert!(
            m.contains("`krishiv.stream.delivery` set to `at_most_once`"),
            "{m}"
        );
    }

    #[test]
    fn a_source_that_repeats_rows_lowers_every_sink() {
        let repeats = SourceFacts {
            may_lose: false,
            may_duplicate: true,
        };
        for (sink, _) in SINKS {
            assert_eq!(effective([repeats], sink).guarantee(), AT_LEAST, "{sink:?}");
        }
        let lossy = SourceFacts {
            may_lose: true,
            may_duplicate: true,
        };
        assert_eq!(effective([lossy], Delivery::ExactlyOnce).guarantee(), NONE);
        // The sink is named only for duplicates that are its own.
        let upsert = effective([repeats], Delivery::Idempotent);
        assert_eq!(
            resolve(Some(IDEM), &upsert),
            Err(Unmet {
                requested: IDEM,
                effective: AT_LEAST,
                causes: vec![Cause::Redelivery { index: 0 }]
            })
        );
        assert_eq!(
            resolve(Some(EO), &upsert).unwrap_err().causes,
            vec![Cause::Redelivery { index: 0 }, Cause::Sink]
        );
        assert_eq!(resolve(Some(AT_LEAST), &upsert), Ok(AT_LEAST));
    }
}
