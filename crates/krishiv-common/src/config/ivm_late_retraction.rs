// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.ivm.lateRetraction` entry (kept out of `registry.rs`, which is at its size cap): what an
//! incremental refresh does with a retraction its state does not hold (design `0.4-M1-incrementalization.md` §3,
//! r5 F13; ADR 0017 contract-split item 1).

use std::borrow::Cow;

use super::{ConfigEntry, ConfigValue, Scope, SettableBy, ValueType};

/// `krishiv.ivm.lateRetraction`.
pub static IVM_LATE_RETRACTION: ConfigEntry = ConfigEntry {
    key: "krishiv.ivm.lateRetraction",
    value_type: ValueType::Enum(&["error", "full_refresh", "drop_and_count"]),
    default: Some(ConfigValue::String(Cow::Borrowed("error"))),
    doc: "What an incremental materialized-view refresh does when a source change retracts a row \
          the view's operator state does not hold (a late retraction): `error` fails the refresh \
          with KRISHIV_IVM_LATE_RETRACTION, `full_refresh` recomputes the view and records \
          `late_retraction_full_refresh` as the refresh reason, `drop_and_count` drops the \
          retraction and counts it in the refresh metrics (the view may then differ from its \
          query until a full refresh).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

#[cfg(test)]
mod tests {
    use super::IVM_LATE_RETRACTION;
    use crate::config::{Config, ConfigValue};

    #[test]
    fn defaults_to_error_and_parses() {
        let mut c = Config::new();
        let get = |c: &Config| {
            c.get(&IVM_LATE_RETRACTION)
                .and_then(ConfigValue::as_str)
                .map(str::to_owned)
        };
        assert_eq!(get(&c).as_deref(), Some("error"));
        for value in ["full_refresh", "drop_and_count", "error"] {
            c.set("krishiv.ivm.lateRetraction", value).unwrap();
            assert_eq!(get(&c).as_deref(), Some(value));
        }
        c.set("krishiv.ivm.lateRetraction", "FULL_REFRESH").unwrap();
        assert_eq!(get(&c).as_deref(), Some("full_refresh"));
        assert!(c.set("krishiv.ivm.lateRetraction", "ignore").is_err());
    }
}
