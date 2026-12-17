// SPDX-License-Identifier: Apache-2.0
//! The delivery guarantee a streaming query gets from its sources and its sink (P4-T054, ADR 0016).

use crate::sink::Delivery;

/// What a streaming query promises about each record, weakest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Guarantee {
    /// A record may be lost after a recovery: a source cannot replay it.
    AtMostOnce,
    /// A record may be delivered more than once after a recovery.
    AtLeastOnce,
    /// Each record's effect happens once.
    ExactlyOnce,
}

/// What keeps a query below the requested guarantee.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Cause {
    /// The source at `index` (in the order given to [`resolve`]) cannot replay.
    Source {
        /// The source's position.
        index: usize,
    },
    /// The sink's own guarantee is weaker.
    Sink,
}

/// A requested guarantee the source/sink combination cannot meet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Unmet {
    /// What was asked for.
    pub requested: Guarantee,
    /// What the combination gives.
    pub effective: Guarantee,
    /// What limits it.
    pub cause: Cause,
}

/// The guarantee of a query whose sources replay as `replayable` says
/// ([`crate::StreamSource::replayable`]) and whose sink declares `sink`.
pub fn effective(replayable: impl IntoIterator<Item = bool>, sink: Delivery) -> Guarantee {
    if replayable.into_iter().all(|r| r) {
        of_sink(sink)
    } else {
        Guarantee::AtMostOnce
    }
}

fn of_sink(sink: Delivery) -> Guarantee {
    match sink {
        Delivery::ExactlyOnce => Guarantee::ExactlyOnce,
        Delivery::AtLeastOnceBatch | Delivery::AtLeastOnceRow => Guarantee::AtLeastOnce,
    }
}

/// The query's effective guarantee, checked against the one it asked for, if any. A weaker
/// request is granted; a stronger one is never downgraded silently (ADR 0016).
///
/// # Errors
/// [`Unmet`] when the combination is weaker than `requested`.
pub fn resolve(
    requested: Option<Guarantee>,
    replayable: impl IntoIterator<Item = bool>,
    sink: Delivery,
) -> Result<Guarantee, Unmet> {
    let first_lossy = replayable.into_iter().position(|r| !r);
    let effective = effective([first_lossy.is_none()], sink);
    match requested {
        Some(requested) if requested > effective => Err(Unmet {
            requested,
            effective,
            cause: first_lossy.map_or(Cause::Sink, |index| Cause::Source { index }),
        }),
        _ => Ok(effective),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EO: Guarantee = Guarantee::ExactlyOnce;
    const ALO: Guarantee = Guarantee::AtLeastOnce;
    const AMO: Guarantee = Guarantee::AtMostOnce;

    #[test]
    fn replayable_sources_get_the_sinks_guarantee() {
        assert_eq!(effective([true, true], Delivery::ExactlyOnce), EO);
        assert_eq!(effective([true], Delivery::AtLeastOnceBatch), ALO);
        assert_eq!(effective([true], Delivery::AtLeastOnceRow), ALO);
    }

    #[test]
    fn one_source_that_cannot_replay_makes_the_query_at_most_once() {
        for sink in [
            Delivery::ExactlyOnce,
            Delivery::AtLeastOnceBatch,
            Delivery::AtLeastOnceRow,
        ] {
            assert_eq!(effective([false], sink), AMO);
            assert_eq!(effective([true, false], sink), AMO);
        }
    }

    #[test]
    fn a_query_without_sources_gets_the_sinks_guarantee() {
        assert_eq!(effective([], Delivery::ExactlyOnce), EO);
    }

    #[test]
    fn no_request_takes_the_effective_guarantee() {
        assert_eq!(resolve(None, [true], Delivery::AtLeastOnceRow), Ok(ALO));
    }

    #[test]
    fn a_request_the_combination_meets_is_granted_as_the_effective_guarantee() {
        assert_eq!(resolve(Some(EO), [true], Delivery::ExactlyOnce), Ok(EO));
        assert_eq!(resolve(Some(ALO), [true], Delivery::ExactlyOnce), Ok(EO));
        assert_eq!(resolve(Some(AMO), [false], Delivery::ExactlyOnce), Ok(AMO));
    }

    #[test]
    fn a_stronger_request_than_the_sink_gives_is_refused() {
        assert_eq!(
            resolve(Some(EO), [true], Delivery::AtLeastOnceRow),
            Err(Unmet {
                requested: EO,
                effective: ALO,
                cause: Cause::Sink,
            })
        );
    }

    #[test]
    fn a_stronger_request_than_the_sources_allow_names_the_source() {
        for requested in [EO, ALO] {
            assert_eq!(
                resolve(Some(requested), [true, false], Delivery::ExactlyOnce),
                Err(Unmet {
                    requested,
                    effective: AMO,
                    cause: Cause::Source { index: 1 },
                })
            );
        }
    }
}
