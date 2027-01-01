// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.ivm.lateRetraction` entry: what an
//! incremental refresh does with a retraction its state does not hold (design `0.4-M1-incrementalization.md` §3,
//! r5 F13; ADR 0017 contract-split item 1, whose value names it uses).

use std::borrow::Cow;

use super::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[&IVM_LATE_RETRACTION];

/// `krishiv.ivm.lateRetraction`.
pub static IVM_LATE_RETRACTION: ConfigEntry = ConfigEntry {
    key: "krishiv.ivm.lateRetraction",
    value_type: ValueType::Enum(&["warn_drop", "error", "full_refresh"]),
    default: Some(ConfigValue::String(Cow::Borrowed("error"))),
    doc: "What an incremental materialized-view refresh does when a source change retracts a row \
          the view's operator state does not hold (a late retraction): `error` fails the refresh \
          with KRISHIV_IVM_LATE_RETRACTION, `full_refresh` recomputes the view and records \
          `late_retraction_full_refresh` as the refresh reason, `warn_drop` drops the \
          retraction and logs a warning with the count (the view may then differ from its query \
          until a full refresh); an operator that cannot tell which row to drop, such as an \
          aggregate, a window function or a top-N, recomputes the view as `full_refresh` does. One default for every source: 0.4's \
          sources are lake tables, for which the default is `error`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

#[cfg(test)]
mod tests {
    use super::IVM_LATE_RETRACTION;
    use crate::config::{Config, ConfigValue};
    use crate::error::{ErrorClass, KrishivError, KrishivIvmLateRetraction};

    #[test]
    fn defaults_to_error_and_parses() {
        let mut c = Config::new();
        let get = |c: &Config| {
            c.get(&IVM_LATE_RETRACTION)
                .and_then(ConfigValue::as_str)
                .map(str::to_owned)
        };
        assert_eq!(get(&c).as_deref(), Some("error"));
        for value in ["full_refresh", "warn_drop", "error"] {
            c.set("krishiv.ivm.lateRetraction", value).unwrap();
            assert_eq!(get(&c).as_deref(), Some(value));
        }
        c.set("krishiv.ivm.lateRetraction", "FULL_REFRESH").unwrap();
        assert_eq!(get(&c).as_deref(), Some("full_refresh"));
        assert!(c.set("krishiv.ivm.lateRetraction", "ignore").is_err());
        assert!(
            c.set("krishiv.ivm.lateRetraction", "drop_and_count")
                .is_err()
        );
    }

    /// The error the `error` value raises (the operators raise it from commit 4b): its class,
    /// SQLSTATE and message, which names the operator, the state and this config key.
    #[test]
    fn the_error_value_raises_krishiv_ivm_late_retraction() {
        let error = KrishivError::from(KrishivIvmLateRetraction {
            operator_id: "3".to_owned(),
            state_name: "agg".to_owned(),
        });
        assert_eq!(error.error_class(), ErrorClass::KrishivIvmLateRetraction);
        assert_eq!(error.sql_state(), Some("22000"));
        let message = error.to_string();
        for part in [
            "operator 3",
            "state agg",
            "\"krishiv.ivm.lateRetraction\"",
            "FULL",
        ] {
            assert!(message.contains(part), "{message} names {part}");
        }
    }
}
