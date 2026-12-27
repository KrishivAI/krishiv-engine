// SPDX-License-Identifier: Apache-2.0
//! The state time-to-live of a query: read from its confs at the start, and refused where the
//! query could not keep it (design S14).

use krishiv_common::config::{
    Config, ConfigValue, DETERMINISTIC_ORDER, IVM_LATE_RETRACTION, STREAM_STATE_TTL,
    STREAM_STATE_TTL_CLOCK,
};
use krishiv_common::error::{
    InvalidConfValueRequirement, KrishivError, KrishivStateTtlChangelogInput,
    KrishivStateTtlCompleteMode, KrishivStateTtlNeedsWatermark,
    KrishivStateTtlProcessingNondeterministic,
};

use super::{StateTtl, TtlClock};

/// What the start of a query knows about it that decides whether it can have a state
/// time-to-live.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TtlQuery {
    /// It has an operator whose state no window or watermark bounds. The confs have no effect on a
    /// query without one.
    pub has_unbounded_state: bool,
    /// It has an event-time watermark.
    pub has_watermark: bool,
    /// It writes in complete output mode.
    pub complete_mode: bool,
    /// A source that sends updates and deletes, by name.
    pub changelog_source: Option<String>,
}

impl StateTtl {
    /// The time-to-live `krishiv.stream.stateTtl` gives the unbounded state of a query, `None`
    /// when it is unset or the query has no such state.
    ///
    /// # Errors
    /// - `INVALID_CONF_VALUE.REQUIREMENT`: the duration is under a millisecond.
    /// - `KRISHIV_STATE_TTL_COMPLETE_MODE`: complete mode writes every group again, so none may be
    ///   forgotten.
    /// - `KRISHIV_STATE_TTL_NEEDS_WATERMARK`: the event clock without a watermark never moves.
    /// - `KRISHIV_STATE_TTL_PROCESSING_NONDETERMINISTIC`: the processing clock with
    ///   `krishiv.deterministicOrder` on.
    /// - `KRISHIV_STATE_TTL_CHANGELOG_INPUT`: a changelog source, and `krishiv.ivm.lateRetraction`
    ///   does not say what a retraction of forgotten state does.
    pub fn of_query(config: &Config, query: &TtlQuery) -> Result<Option<Self>, KrishivError> {
        let Some(duration) = config
            .get(&STREAM_STATE_TTL)
            .and_then(ConfigValue::as_duration)
            .filter(|_| query.has_unbounded_state)
        else {
            return Ok(None);
        };
        if duration.as_millis() == 0 {
            return Err(InvalidConfValueRequirement {
                conf_value: format!("{duration:?}"),
                conf_name: STREAM_STATE_TTL.key.to_owned(),
                conf_requirement: "The value must be at least 1 millisecond.".to_owned(),
            }
            .into());
        }
        if query.complete_mode {
            return Err(KrishivStateTtlCompleteMode {}.into());
        }
        // The registry admits only the two names; its default is `event`.
        let clock = config
            .get(&STREAM_STATE_TTL_CLOCK)
            .and_then(ConfigValue::as_str)
            .and_then(TtlClock::from_name)
            .unwrap_or(TtlClock::Event);
        match clock {
            TtlClock::Event if !query.has_watermark => {
                return Err(KrishivStateTtlNeedsWatermark {}.into());
            }
            TtlClock::Processing
                if config
                    .get(&DETERMINISTIC_ORDER)
                    .and_then(ConfigValue::as_bool)
                    == Some(true) =>
            {
                return Err(KrishivStateTtlProcessingNondeterministic {}.into());
            }
            TtlClock::Event | TtlClock::Processing => {}
        }
        if let Some(source) = &query.changelog_source
            && !config.is_set(&IVM_LATE_RETRACTION)
        {
            return Err(KrishivStateTtlChangelogInput {
                source: source.clone(),
            }
            .into());
        }
        Ok(Some(Self {
            duration_us: i64::try_from(duration.as_micros()).unwrap_or(i64::MAX),
            clock,
        }))
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::{ErrorClass, KrishivError};

    use super::*;

    fn config(pairs: &[(&str, &str)]) -> Config {
        let mut config = Config::default();
        for (key, value) in pairs {
            config
                .set(key, value)
                .unwrap_or_else(|e| panic!("{key}={value}: {e}"));
        }
        config
    }

    /// A query with unbounded state and a watermark, over an append-only source.
    fn query() -> TtlQuery {
        TtlQuery {
            has_unbounded_state: true,
            has_watermark: true,
            ..TtlQuery::default()
        }
    }

    fn refused(pairs: &[(&str, &str)], query: &TtlQuery) -> ErrorClass {
        match StateTtl::of_query(&config(pairs), query) {
            Ok(ttl) => panic!("accepted: {ttl:?}"),
            Err(e) => KrishivError::error_class(&e),
        }
    }

    const TTL: (&str, &str) = ("krishiv.stream.stateTtl", "2h");
    const PROCESSING: (&str, &str) = ("krishiv.stream.stateTtl.clock", "processing");

    #[test]
    fn the_confs_give_the_ttl_of_unbounded_state_only() {
        let of = |pairs: &[(&str, &str)], q: &TtlQuery| {
            StateTtl::of_query(&config(pairs), q).unwrap_or_else(|e| panic!("{e}"))
        };
        assert_eq!(of(&[], &query()), None);
        let two_hours = |clock| {
            Some(StateTtl {
                duration_us: 7_200_000_000,
                clock,
            })
        };
        assert_eq!(of(&[TTL], &query()), two_hours(TtlClock::Event));
        assert_eq!(
            of(
                &[TTL, PROCESSING],
                &TtlQuery {
                    has_watermark: false,
                    ..query()
                }
            ),
            two_hours(TtlClock::Processing)
        );
        // Nothing to forget, so nothing to refuse either.
        let bounded = TtlQuery {
            complete_mode: true,
            ..TtlQuery::default()
        };
        assert_eq!(of(&[TTL], &bounded), None);
    }

    #[test]
    fn a_duration_under_a_millisecond_is_refused() {
        let zero = ("krishiv.stream.stateTtl", "0s");
        assert_eq!(
            refused(&[zero], &query()).name(),
            "INVALID_CONF_VALUE.REQUIREMENT"
        );
    }

    /// T8.
    #[test]
    fn the_event_clock_needs_a_watermark() {
        let q = TtlQuery {
            has_watermark: false,
            ..query()
        };
        assert_eq!(
            refused(&[TTL], &q).name(),
            "KRISHIV_STATE_TTL_NEEDS_WATERMARK"
        );
    }

    /// T9.
    #[test]
    fn deterministic_mode_refuses_the_processing_clock() {
        let on = (DETERMINISTIC_ORDER.key, "true");
        assert_eq!(
            refused(&[TTL, PROCESSING, on], &query()).name(),
            "KRISHIV_STATE_TTL_PROCESSING_NONDETERMINISTIC"
        );
        assert!(StateTtl::of_query(&config(&[TTL, on]), &query()).is_ok_and(|t| t.is_some()));
    }

    #[test]
    fn complete_mode_is_refused() {
        let q = TtlQuery {
            complete_mode: true,
            ..query()
        };
        assert_eq!(
            refused(&[TTL], &q).name(),
            "KRISHIV_STATE_TTL_COMPLETE_MODE"
        );
    }

    #[test]
    fn a_changelog_source_needs_an_explicit_late_retraction_rule() {
        let q = TtlQuery {
            changelog_source: Some("orders".to_owned()),
            ..query()
        };
        let Err(e) = StateTtl::of_query(&config(&[TTL]), &q) else {
            panic!("accepted");
        };
        assert_eq!(e.error_class().name(), "KRISHIV_STATE_TTL_CHANGELOG_INPUT");
        assert!(e.to_string().contains("orders"), "{e}");
        let rule = (IVM_LATE_RETRACTION.key, "warn_drop");
        assert!(StateTtl::of_query(&config(&[TTL, rule]), &q).is_ok_and(|t| t.is_some()));
    }
}
