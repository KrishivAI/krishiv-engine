// SPDX-License-Identifier: Apache-2.0
//! Spark settings that have no [`ConfigEntry`](super::ConfigEntry) but whose values are still checked when they are
//! set, as Spark checks them: a value of the wrong type or outside the options is Spark's `INVALID_CONF_VALUE`, and
//! a value whose behaviour Krishiv does not have is refused, so no setting is accepted and then ignored (SC-04).
//!
//! The accepted text is kept verbatim with the other unregistered keys; the layer that honours a setting reads it
//! from there.

use crate::error::{
    InvalidConfValueOutOfRangeOfOptions, InvalidConfValueTypeMismatch, KrishivError,
    KrishivUnsupportedFeature,
};

/// The values Spark accepts for a setting.
#[derive(Clone, Copy)]
enum Kind {
    Bool,
    Int,
    Long,
    /// One of these, in any case.
    Options(&'static [&'static str]),
}

/// What Krishiv does with a valid value.
#[derive(Clone, Copy)]
enum Effect {
    /// The engine follows it.
    Honoured,
    /// It changes only how text is shown, and Krishiv does not follow it: accepted with the unknown-key warning.
    Ignored,
    /// Only this value, Spark's default, is accepted.
    Only(&'static str),
}

/// Sorted by key.
const CHECKED: &[(&str, Kind, Effect)] = &[
    (
        "spark.sql.allowNamedFunctionArguments",
        Kind::Bool,
        Effect::Honoured,
    ),
    (
        "spark.sql.chunkBase64String.enabled",
        Kind::Bool,
        Effect::Only("true"),
    ),
    ("spark.sql.crossJoin.enabled", Kind::Bool, Effect::Honoured),
    (
        "spark.sql.debug.maxToStringFields",
        Kind::Int,
        Effect::Ignored,
    ),
    (
        "spark.sql.error.messageFormat",
        Kind::Options(&["PRETTY", "MINIMAL", "STANDARD", "DEBUG"]),
        Effect::Ignored,
    ),
    (
        "spark.sql.files.maxRecordsPerFile",
        Kind::Long,
        Effect::Honoured,
    ),
    (
        "spark.sql.function.eltOutputAsString",
        Kind::Bool,
        Effect::Honoured,
    ),
    (
        "spark.sql.jsonGenerator.ignoreNullFields",
        Kind::Bool,
        Effect::Honoured,
    ),
    (
        "spark.sql.operatorPipeSyntaxEnabled",
        Kind::Bool,
        Effect::Honoured,
    ),
];

/// Checks `value` for `key`. `Ok(true)` when the key is one the engine follows, so setting it needs no warning.
pub(super) fn check(key: &str, value: &str) -> Result<bool, KrishivError> {
    let Some((_, kind, effect)) = CHECKED.iter().find(|(k, ..)| *k == key) else {
        return Ok(false);
    };
    let text = value.trim();
    let mismatch = match kind {
        Kind::Bool => (!["true", "false"]
            .iter()
            .any(|b| text.eq_ignore_ascii_case(b)))
        .then_some("boolean"),
        Kind::Int => text.parse::<i32>().is_err().then_some("int"),
        Kind::Long => text.parse::<i64>().is_err().then_some("long"),
        Kind::Options(options) => {
            if !options.iter().any(|o| value.eq_ignore_ascii_case(o)) {
                return Err(InvalidConfValueOutOfRangeOfOptions {
                    conf_value: value.to_owned(),
                    conf_name: key.to_owned(),
                    conf_options: options.join(", "),
                }
                .into());
            }
            None
        }
    };
    if let Some(conf_type) = mismatch {
        return Err(InvalidConfValueTypeMismatch {
            conf_value: value.to_owned(),
            conf_name: key.to_owned(),
            conf_type: conf_type.to_owned(),
        }
        .into());
    }
    match effect {
        Effect::Honoured => Ok(true),
        Effect::Ignored => Ok(false),
        Effect::Only(default) if text.eq_ignore_ascii_case(default) => Ok(true),
        Effect::Only(default) => Err(refusal(key, value, default)),
    }
}

/// The refusal of a valid Spark value whose behaviour Krishiv does not have.
pub(super) fn refusal(key: &str, value: &str, default: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!(
            "the Spark setting \"{key}\" = \"{value}\"; leave it unset or at its default, {default}"
        ),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::super::{Config, STORE_ASSIGNMENT_POLICY};
    use super::CHECKED;

    fn class(key: &str, value: &str) -> Option<String> {
        let mut conf = Config::default();
        let error = conf.set(key, value).err()?;
        assert_eq!(conf, Config::default(), "a refused value changes nothing");
        Some(error.error_class().name().to_owned())
    }

    #[test]
    fn the_keys_are_sorted_and_not_registered() {
        assert!(CHECKED.windows(2).all(|w| w[0].0 < w[1].0));
        for (key, ..) in CHECKED {
            assert!(super::super::lookup(key).is_none(), "{key}");
        }
    }

    #[test]
    fn a_value_of_the_wrong_type_is_sparks_error() {
        for (key, value) in [
            ("spark.sql.files.maxRecordsPerFile", "abc"),
            ("spark.sql.files.maxRecordsPerFile", "1.5"),
            ("spark.sql.files.maxRecordsPerFile", "9223372036854775808"),
            ("spark.sql.debug.maxToStringFields", "abc"),
            ("spark.sql.crossJoin.enabled", "abc"),
            ("spark.sql.operatorPipeSyntaxEnabled", ""),
            ("spark.sql.chunkBase64String.enabled", "1"),
        ] {
            assert_eq!(
                class(key, value).as_deref(),
                Some("INVALID_CONF_VALUE.TYPE_MISMATCH"),
                "{key}={value}"
            );
        }
        assert_eq!(
            class("spark.sql.error.messageFormat", "xml").as_deref(),
            Some("INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS")
        );
    }

    #[test]
    fn a_followed_setting_is_stored_without_a_warning() {
        let mut conf = Config::default();
        for (key, value) in [
            ("spark.sql.files.maxRecordsPerFile", " 3 "),
            ("spark.sql.files.maxRecordsPerFile", "-1"),
            ("spark.sql.crossJoin.enabled", "FALSE"),
            ("spark.sql.chunkBase64String.enabled", "true"),
        ] {
            assert!(matches!(conf.set(key, value), Ok(None)), "{key}={value}");
        }
        for (key, value) in [
            ("spark.sql.error.messageFormat", "minimal"),
            ("spark.sql.debug.maxToStringFields", "5"),
        ] {
            assert!(matches!(conf.set(key, value), Ok(Some(_))), "{key}={value}");
        }
    }

    #[test]
    fn a_value_krishiv_does_not_follow_is_refused() {
        for (key, value) in [
            ("spark.sql.chunkBase64String.enabled", "false"),
            ("spark.sql.storeAssignmentPolicy", "strict"),
            (STORE_ASSIGNMENT_POLICY.key, "STRICT"),
        ] {
            assert_eq!(
                class(key, value).as_deref(),
                Some("KRISHIV_UNSUPPORTED_FEATURE"),
                "{key}={value}"
            );
        }
        assert_eq!(class("spark.sql.storeAssignmentPolicy", "LEGACY"), None);
    }
}
