// SPDX-License-Identifier: Apache-2.0
//! Typed runtime configuration registry (ADR 0027).
//!
//! Every behaviour flag is a [`ConfigEntry`] in [`REGISTRY`], with a type,
//! default, docs, scope and the version it was added in. Keys are
//! `krishiv.*`; experimental features are `krishiv.experimental.*`. Spark
//! keys are accepted through each entry's `spark_alias`.
//!
//! [`Config`] holds validated values and has no global state:
//! - a registered key or Spark alias is parsed and stored under its
//!   `krishiv.*` key; an invalid value is a `KRISHIV_INVALID_CONFIG_VALUE`
//!   error;
//! - an unknown `krishiv.*` key is a `KRISHIV_UNKNOWN_CONFIG` error;
//! - any other unknown key (e.g. `spark.*`) is kept verbatim and reported as
//!   a [`ConfigWarning`], never an error. The warning is returned and also
//!   logged once per key through `tracing`.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use crate::error::{
    KrishivError, KrishivInvalidConfigValue, KrishivUnknownConfig, KrishivUnsupportedFeature,
};

mod agg_output_filter;
mod agg_sorted_runs;
mod agg_top_n_bound;
mod build_projection;
mod direct_keys;
mod distinct_count;
mod ivm_drift_check;
mod ivm_late_retraction;
mod join_cost;
mod legacy;
mod partition_types;
mod registry;
mod registry_join;
mod registry_pipeline;
mod scan_instance;
mod spark_checked;
mod spark_defaults;
mod spark_empty_text;
mod spark_errors;
mod streaming;
#[cfg(test)]
mod text_charsets_tests;
#[cfg(test)]
mod ui_hosts_tests;

pub use agg_output_filter::EXEC_AGG_OUTPUT_FILTER;
pub use agg_sorted_runs::EXEC_AGG_SORTED_RUNS;
pub use agg_top_n_bound::EXEC_AGG_TOP_N_BOUND;
pub use build_projection::EXEC_JOIN_BUILD_PROJECTION;
pub use direct_keys::EXEC_AGG_DIRECT_KEYS;
pub use distinct_count::EXEC_AGG_DISTINCT_COUNT_AT_MERGE;
pub use ivm_drift_check::IVM_DRIFT_CHECK_INTERVAL;
pub use ivm_late_retraction::IVM_LATE_RETRACTION;
pub use join_cost::JOIN_COST;
pub use partition_types::LEGACY_SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION;
pub use registry::*;
pub use registry_join::*;
pub use registry_pipeline::{
    PIPELINE_DEPLOYMENT_RETENTION, PIPELINE_HISTORY_RETENTION, PIPELINE_MANAGED_STORAGE_ROOT,
    PIPELINE_ON_DEFINITION_CHANGE,
};
pub use scan_instance::EXEC_SCAN_INSTANCE_PROJECTION;
pub use spark_defaults::{
    CoreType, MAX_FALLBACK_HOPS, SparkDefault, SparkEntry, is_spark_core_key, spark_default,
};
pub use spark_empty_text::{EmptyRefusal, spark_empty_text};
pub use streaming::HONOURED_STREAMING_CONFS;

/// Spark's `DOCROOT`, the documentation address in error messages.
pub const SPARK_DOC_ROOT: &str = "https://spark.apache.org/docs/latest";

/// Spark's `TIME` gate, `spark.sql.timeType.enabled` (default off): the
/// analyzer and the CSV / JSON sources read it under this one name.
pub const TIME_TYPE_ENABLED: &str = "spark.sql.timeType.enabled";

/// Where a config entry may be set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// Per session; may change at runtime.
    Session,
    /// Per cluster; fixed at startup.
    Cluster,
}

impl Scope {
    fn as_str(self) -> &'static str {
        match self {
            Scope::Session => "session",
            Scope::Cluster => "cluster",
        }
    }
}

/// What a config entry controls. Every entry names its group (there is no default), because a pipeline runs
/// later, as its owner, with the settings it was deployed with: only [`ConfigGroup::General`] keys may be
/// stored there ([`ConfigEntry::pipeline_settable`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigGroup {
    /// Nothing below.
    General,
    /// Holds a credential, says where one is read or how it is renewed.
    Credential,
    /// How user code is isolated and limited.
    Sandbox,
    /// Which network addresses may be reached.
    Egress,
    /// How external catalogs are reached and which credentials they vend.
    CatalogConnection,
    /// Who may do or see what.
    Security,
}

/// The key prefixes of the settings the registry has no entry for, one by one, but which the engine or a
/// library it stands in for reads by name, with the group of all of them.
const PREFIX_GROUPS: &[(&str, ConfigGroup)] = &[
    ("spark.hadoop.", ConfigGroup::Credential),
    ("fs.", ConfigGroup::Credential),
    ("spark.sql.catalog.", ConfigGroup::CatalogConnection),
    ("spark.datasource.", ConfigGroup::Credential),
    ("krishiv.security.", ConfigGroup::Security),
    ("krishiv.ai.provider.", ConfigGroup::Credential),
    ("krishiv.secrets.", ConfigGroup::Credential),
];

/// The group of a key that has no registry entry, by its prefix. Letter case is ignored: object store settings
/// are looked up without it.
#[must_use]
pub fn prefix_group(key: &str) -> Option<ConfigGroup> {
    PREFIX_GROUPS
        .iter()
        .find(|(prefix, _)| {
            key.get(..prefix.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
        })
        .map(|(_, group)| *group)
}

/// Who may set a config entry once the engine runs (E25). The platform's
/// policy layer enforces it (a per-group `locked` flag or `min`/`max` bounds
/// sit on top); the registry records the widest layer that may ever set the
/// key, so a locked key cannot be moved by a lower layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SettableBy {
    /// Only at process start (startup file or environment): the key is
    /// cluster scope and fixed for the life of the compute.
    Startup,
    /// By an administrator (a policy per group, class or principal, or a
    /// session default the admin sets); a user's `SET` is refused. Session
    /// scope.
    Admin,
    /// By the user with `SET`, within the bounds the policy gives.
    User,
}

impl SettableBy {
    /// The name used in docs.
    pub fn as_str(self) -> &'static str {
        match self {
            SettableBy::Startup => "startup",
            SettableBy::Admin => "admin",
            SettableBy::User => "user",
        }
    }
}

/// The type of a config value and how its string form is parsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueType {
    /// `true` / `false`, ASCII case-insensitive, surrounding whitespace ignored.
    Bool,
    /// A signed 64-bit integer.
    Int,
    /// A signed 64-bit integer that must be at least 1 (Spark's
    /// `checkValue(_ > 0)` settings such as partition counts).
    PositiveInt,
    /// A signed 32-bit integer of at least `min` (Spark's `intConf`,
    /// optionally with `checkValue(_ >= min)`); values outside the range
    /// are refused as Spark's `toInt` does.
    Int32 {
        /// The smallest accepted value.
        min: i32,
    },
    /// A byte count: a number with an optional binary unit suffix
    /// `b`, `k`/`kb`, `m`/`mb`, `g`/`gb`, `t`/`tb`, `p`/`pb` (as Spark);
    /// no suffix means bytes.
    Size,
    /// A byte count that may be negative (Spark's `bytesConf` with
    /// `byteFromString`): an optional `-`, then a [`ValueType::Size`]
    /// whose magnitude fits an `i64`. Stored as a [`ConfigValue::Int`].
    SignedSize,
    /// A duration: a number with an optional suffix `us`, `ms`, `s`,
    /// `m`/`min`, `h`, `d` (as Spark); no suffix means seconds.
    Duration,
    /// A duration whose bare number is milliseconds (Spark's
    /// `timeConf(TimeUnit.MILLISECONDS)`), with the same suffixes as
    /// [`ValueType::Duration`]. Stored as a [`ConfigValue::Duration`].
    Millis,
    /// An amount of money above zero: a decimal number with at most six
    /// digits after the point ([`parse_millionths`]), in no named currency.
    /// Stored as a [`ConfigValue::String`] without surrounding whitespace.
    Amount,
    /// Any string, stored verbatim.
    String,
    /// A session time zone, stored verbatim after validation: `Z`, a
    /// zone offset (`+08:00`, `-0530`, `+8`), a region ID such as
    /// `America/Los_Angeles`, or `UTC`/`GMT`/`UT` optionally followed by an offset.
    TimeZone,
    /// One of the listed values, matched ASCII case-insensitively and
    /// stored in the listed spelling.
    Enum(&'static [&'static str]),
    /// One of the listed values, matched exactly (case-sensitive, no
    /// trimming), as Spark's `stringConf.checkValues` does.
    ExactEnum(&'static [&'static str]),
}

impl ValueType {
    /// Parses `raw`, returning a human-readable reason on failure.
    pub(crate) fn parse(&self, raw: &str) -> Result<ConfigValue, String> {
        let s = raw.trim();
        match self {
            ValueType::Bool => {
                if s.eq_ignore_ascii_case("true") {
                    Ok(ConfigValue::Bool(true))
                } else if s.eq_ignore_ascii_case("false") {
                    Ok(ConfigValue::Bool(false))
                } else {
                    Err("expected `true` or `false`".to_owned())
                }
            }
            ValueType::Int => s
                .parse()
                .map(ConfigValue::Int)
                .map_err(|_| "expected an integer".to_owned()),
            ValueType::PositiveInt => s
                .parse()
                .ok()
                .filter(|v: &i64| *v > 0)
                .map(ConfigValue::Int)
                .ok_or_else(|| "expected a positive integer".to_owned()),
            ValueType::Int32 { min } => s
                .parse()
                .ok()
                .filter(|v: &i32| *v >= *min)
                .map(|v| ConfigValue::Int(i64::from(v)))
                .ok_or_else(|| format!("expected a 32-bit integer of at least {min}")),
            ValueType::Size => parse_with_unit(s, SIZE_UNITS, "b")
                .map(ConfigValue::Size)
                .ok_or_else(|| "expected a byte size such as `128m` or `1g`".to_owned()),
            ValueType::SignedSize => {
                // Spark's `byteFromString` strips the sign, then
                // `byteStringAs` trims what follows.
                let (sign, magnitude) = match s.strip_prefix('-') {
                    Some(rest) => (-1, rest.trim_start()),
                    None => (1, s),
                };
                parse_with_unit(magnitude, SIZE_UNITS, "b")
                    .and_then(|n| i64::try_from(n).ok())
                    .map(|n| ConfigValue::Int(sign * n))
                    .ok_or_else(|| {
                        "expected a byte size such as `10m`, or a negative number".to_owned()
                    })
            }
            ValueType::Duration => parse_with_unit(s, DURATION_UNITS_US, "s")
                .map(|us| ConfigValue::Duration(Duration::from_micros(us)))
                .ok_or_else(|| "expected a duration such as `500ms` or `120s`".to_owned()),
            ValueType::Millis => parse_with_unit(s, DURATION_UNITS_US, "ms")
                .map(|us| ConfigValue::Duration(Duration::from_micros(us)))
                .ok_or_else(|| {
                    "expected a duration such as `500ms` or `120s` (a bare number is milliseconds)"
                        .to_owned()
                }),
            ValueType::Amount => parse_millionths(s)
                .filter(|millionths| *millionths > 0)
                .map(|_| ConfigValue::String(Cow::Owned(s.to_owned())))
                .ok_or_else(|| {
                    "expected an amount above zero such as `2.50`, with at most six digits after the point"
                        .to_owned()
                }),
            ValueType::String => Ok(ConfigValue::String(Cow::Owned(raw.to_owned()))),
            ValueType::TimeZone => {
                // Untrimmed: Spark's `ZoneId.of` takes the text as given, so
                // ` UTC ` is no zone (`INVALID_CONF_VALUE.TIME_ZONE`).
                if is_valid_time_zone(raw) {
                    Ok(ConfigValue::String(Cow::Owned(raw.to_owned())))
                } else {
                    Err(
                        "expected a region ID such as `America/Los_Angeles` or a zone \
                         offset such as `+08:00`"
                            .to_owned(),
                    )
                }
            }
            ValueType::Enum(allowed) => allowed
                .iter()
                .find(|a| a.eq_ignore_ascii_case(s))
                .map(|a| ConfigValue::String(Cow::Borrowed(*a)))
                .ok_or_else(|| format!("expected one of {}", allowed.join(", "))),
            ValueType::ExactEnum(allowed) => allowed
                .iter()
                .find(|a| **a == raw)
                .map(|a| ConfigValue::String(Cow::Borrowed(*a)))
                .ok_or_else(|| format!("expected one of {}", allowed.join(", "))),
        }
    }
}

impl fmt::Display for ValueType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ValueType::Bool => f.write_str("bool"),
            ValueType::Int => f.write_str("int"),
            ValueType::PositiveInt => f.write_str("positive int"),
            ValueType::Int32 { min: i32::MIN } => f.write_str("32-bit int"),
            ValueType::Int32 { min } => write!(f, "32-bit int (min {min})"),
            ValueType::Size => f.write_str("size"),
            ValueType::SignedSize => f.write_str("signed size"),
            ValueType::Duration => f.write_str("duration"),
            ValueType::Millis => f.write_str("duration (bare number: ms)"),
            ValueType::Amount => f.write_str("amount"),
            ValueType::String => f.write_str("string"),
            ValueType::TimeZone => f.write_str("time zone"),
            ValueType::Enum(allowed) | ValueType::ExactEnum(allowed) => {
                let list: Vec<String> = allowed.iter().map(|a| format!("`{a}`")).collect();
                write!(f, "enum ({})", list.join(", "))
            }
        }
    }
}

/// Reads a decimal number of at most six digits after the point as a count
/// of millionths: `2.50` is 2,500,000. `None` for a sign, an exponent, more
/// digits, or a number too large for a `u64` of millionths. Amounts of money
/// go through it, so that no sum of them depends on binary rounding.
#[must_use]
pub fn parse_millionths(text: &str) -> Option<u64> {
    let (whole, fraction) = match text.split_once('.') {
        Some((whole, fraction)) if !fraction.is_empty() => (whole, fraction),
        Some(_) => return None,
        None => (text, ""),
    };
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if whole.is_empty() || !digits(whole) || !digits(fraction) || fraction.len() > 6 {
        return None;
    }
    let fraction: u64 = format!("{fraction:0<6}").parse().ok()?;
    whole
        .parse::<u64>()
        .ok()?
        .checked_mul(1_000_000)?
        .checked_add(fraction)
}

/// Checks the syntax of a Spark session time zone. There is no tz database
/// here, so a region ID is accepted when it is well formed.
fn is_valid_time_zone(s: &str) -> bool {
    if s == "Z" {
        return true;
    }
    for prefix in ["UTC", "GMT", "UT"] {
        if let Some(rest) = s.strip_prefix(prefix) {
            if rest.is_empty() {
                return true;
            }
            // A prefixed offset is decided here; it must not fall through to
            // the region-ID check (which would accept `UTC+25`).
            if rest.starts_with(['+', '-']) {
                return is_valid_offset(rest);
            }
        }
    }
    if is_valid_offset(s) {
        return true;
    }
    // Region ID: `Area/Location[/Sub]` or a bare legacy ID such as `PST`,
    // made of letters, digits and `_ - + .` with a leading letter per segment.
    !s.is_empty()
        && s.split('/').all(|seg| {
            seg.starts_with(|c: char| c.is_ascii_alphabetic())
                && seg
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '+' | '.'))
        })
}

/// `+h`, `+hh`, `+hh:mm`, `+hhmm`, `+hh:mm:ss`, `+hhmmss` (sign required),
/// with hours at most 18 and minutes and seconds below 60.
fn is_valid_offset(s: &str) -> bool {
    let Some(body) = s.strip_prefix(['+', '-']) else {
        return false;
    };
    let parts: Vec<&str> = if body.contains(':') {
        body.split(':').collect()
    } else if body.len() == 4 || body.len() == 6 {
        body.as_bytes()
            .chunks(2)
            .filter_map(|c| std::str::from_utf8(c).ok())
            .collect()
    } else {
        vec![body]
    };
    if parts.is_empty()
        || parts.len() > 3
        || !parts
            .iter()
            .all(|p| (1..=2).contains(&p.len()) && p.bytes().all(|b| b.is_ascii_digit()))
    {
        return false;
    }
    let num = |i: usize| {
        parts
            .get(i)
            .and_then(|p| p.parse::<u32>().ok())
            .unwrap_or(0)
    };
    let (h, m, sec) = (num(0), num(1), num(2));
    // `+h` only allows the hour; `+hh:mm` and longer need two-digit fields.
    let wide_ok = parts.len() == 1 || parts.iter().skip(1).all(|p| p.len() == 2);
    wide_ok && (h < 18 || (h == 18 && m == 0 && sec == 0)) && m < 60 && sec < 60
}

/// Unit suffixes with their multiplier (binary, as Spark's `byteStringAs`).
const SIZE_UNITS: &[(&str, u64)] = &[
    ("b", 1),
    ("k", 1 << 10),
    ("kb", 1 << 10),
    ("m", 1 << 20),
    ("mb", 1 << 20),
    ("g", 1 << 30),
    ("gb", 1 << 30),
    ("t", 1 << 40),
    ("tb", 1 << 40),
    ("p", 1 << 50),
    ("pb", 1 << 50),
];

/// Duration suffixes with their length in microseconds.
const DURATION_UNITS_US: &[(&str, u64)] = &[
    ("us", 1),
    ("ms", 1_000),
    ("s", 1_000_000),
    ("m", 60_000_000),
    ("min", 60_000_000),
    ("h", 3_600_000_000),
    ("d", 86_400_000_000),
];

/// Parses a byte count as Spark's `byteFromString` does for a [`ValueType::Size`] conf that has no
/// registry entry: digits and an optional unit (`1g`, `512mb`), bytes without one.
#[must_use]
pub fn parse_byte_size(raw: &str) -> Option<u64> {
    match ValueType::Size.parse(raw.trim()) {
        Ok(ConfigValue::Size(n)) => Some(n),
        _ => None,
    }
}

/// Parses `<digits><unit>?` (unit ASCII case-insensitive), checking overflow.
fn parse_with_unit(s: &str, units: &[(&str, u64)], default_unit: &str) -> Option<u64> {
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (digits, unit) = s.split_at(split);
    let unit = if unit.is_empty() { default_unit } else { unit };
    let mult = units
        .iter()
        .find(|(u, _)| u.eq_ignore_ascii_case(unit))
        .map(|(_, m)| *m)?;
    digits.parse::<u64>().ok()?.checked_mul(mult)
}

/// A typed config value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigValue {
    /// A [`ValueType::Bool`] value.
    Bool(bool),
    /// A [`ValueType::Int`], [`ValueType::PositiveInt`], [`ValueType::Int32`]
    /// or [`ValueType::SignedSize`] value (bytes).
    Int(i64),
    /// A [`ValueType::Size`] value, in bytes.
    Size(u64),
    /// A [`ValueType::Duration`] value.
    Duration(Duration),
    /// A [`ValueType::String`], [`ValueType::Enum`] or [`ValueType::ExactEnum`] value.
    String(Cow<'static, str>),
}

impl ConfigValue {
    /// The value if it is a bool.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            ConfigValue::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// The value if it is an int.
    pub fn as_int(&self) -> Option<i64> {
        match self {
            ConfigValue::Int(i) => Some(*i),
            _ => None,
        }
    }

    /// The value in bytes if it is a size.
    pub fn as_size(&self) -> Option<u64> {
        match self {
            ConfigValue::Size(n) => Some(*n),
            _ => None,
        }
    }

    /// The value if it is a duration.
    pub fn as_duration(&self) -> Option<Duration> {
        match self {
            ConfigValue::Duration(d) => Some(*d),
            _ => None,
        }
    }

    /// The value if it is a string or enum.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            ConfigValue::String(s) => Some(s),
            _ => None,
        }
    }
}

/// Formats the value in a form its [`ValueType`] parses back.
impl fmt::Display for ConfigValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigValue::Bool(b) => write!(f, "{b}"),
            ConfigValue::Int(i) => write!(f, "{i}"),
            ConfigValue::Size(n) => {
                let unit = [
                    ("PB", 1u64 << 50),
                    ("TB", 1 << 40),
                    ("GB", 1 << 30),
                    ("MB", 1 << 20),
                    ("KB", 1 << 10),
                ]
                .into_iter()
                .find(|(_, m)| *n != 0 && n % m == 0);
                match unit {
                    Some((u, m)) => write!(f, "{}{u}", n / m),
                    None => write!(f, "{n}B"),
                }
            }
            ConfigValue::Duration(d) => {
                let us = d.as_micros();
                let unit = [
                    ("d", 86_400_000_000u128),
                    ("h", 3_600_000_000),
                    ("min", 60_000_000),
                    ("s", 1_000_000),
                    ("ms", 1_000),
                ]
                .into_iter()
                .find(|(_, m)| us != 0 && us % m == 0);
                match unit {
                    Some((u, m)) => write!(f, "{}{u}", us / m),
                    None => write!(f, "{us}us"),
                }
            }
            ConfigValue::String(s) => f.write_str(s),
        }
    }
}

/// A registered configuration entry.
#[derive(Debug)]
pub struct ConfigEntry {
    /// Canonical key, `krishiv.*`.
    pub key: &'static str,
    /// Value type.
    pub value_type: ValueType,
    /// Default value; `None` means unset (the doc says what then applies).
    pub default: Option<ConfigValue>,
    /// One-paragraph description.
    pub doc: &'static str,
    /// Session or cluster scope.
    pub scope: Scope,
    /// The widest layer that may set the key: [`SettableBy::Startup`] for
    /// cluster scope, else [`SettableBy::Admin`] or [`SettableBy::User`].
    pub settable_by: SettableBy,
    /// What the key controls; decides whether a pipeline may store it.
    pub group: ConfigGroup,
    /// Krishiv version that added the entry.
    pub version_added: &'static str,
    /// Spark key accepted as an alias, if any.
    pub spark_alias: Option<&'static str>,
}

impl ConfigEntry {
    /// Whether a pipeline may store a value for this key and apply it to its runs: a key any user may `SET`
    /// at runtime, outside every group that touches credentials, isolation or access.
    #[must_use]
    pub fn pipeline_settable(&self) -> bool {
        self.group == ConfigGroup::General
            && self.scope == Scope::Session
            && self.settable_by == SettableBy::User
    }

    /// Parses `raw` as this entry's type. `key` is the key as the user
    /// wrote it, used in the error message.
    ///
    /// # Errors
    /// The value is not valid for the entry's type: Spark's error class where Spark
    /// has one for the key and value, otherwise `KRISHIV_INVALID_CONFIG_VALUE`.
    pub fn parse(&self, key: &str, raw: &str) -> Result<ConfigValue, KrishivError> {
        self.value_type.parse(raw).map_err(|reason| {
            spark_errors::spark_error(key, raw, self.value_type).unwrap_or_else(|| {
                KrishivInvalidConfigValue {
                    value: format!("'{raw}'"),
                    key: format!("\"{key}\""),
                    reason,
                }
                .into()
            })
        })
    }
}

/// Whether `key` declares an AI model or a provider, or names the default model: `krishiv.ai.models.<name>.<field>`,
/// `krishiv.ai.provider.<id>.<field>` and `krishiv.ai.model.default`. They hold names the user chooses, so the
/// registry cannot list them.
fn is_ai_declaration_key(key: &str) -> bool {
    key == "krishiv.ai.model.default"
        || key.starts_with("krishiv.ai.models.")
        || key.starts_with("krishiv.ai.provider.")
}

/// Finds the entry for a `krishiv.*` key or a Spark alias: a binary search
/// of [`registry::INDEX`] ordered by (length, name): no initialisation or
/// allocation, and most probes compare lengths only.
pub fn lookup(key: &str) -> Option<&'static ConfigEntry> {
    search(registry::INDEX, key).copied()
}

/// The key to look up for `key`: the primary key when `key` is a Spark legacy alternative of a registered
/// one (`withAlternative`), else `key`. Reads, resets and writes all go through it so they address one entry.
#[must_use]
pub fn resolve_alternative(key: &str) -> &str {
    legacy::primary_key(key)
}

/// The value for `key` in `index`, a slice ordered by (length, name) as
/// [`registry::INDEX`] is. Public so the benchmark measures the same search
/// on a fixed-size index (the registry's own size changes as keys are added).
#[doc(hidden)]
pub fn search<'a, T>(index: &'a [(&str, T)], key: &str) -> Option<&'a T> {
    index
        .binary_search_by(|(name, _)| name.len().cmp(&key.len()).then_with(|| (*name).cmp(key)))
        .ok()
        .map(|i| &index[i].1)
}

/// A non-fatal problem found while setting config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigWarning {
    /// The key is not registered; its value was kept but has no effect.
    UnknownKey {
        /// The key as given.
        key: String,
    },
}

impl fmt::Display for ConfigWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigWarning::UnknownKey { key } => {
                write!(
                    f,
                    "config {key} is not recognised by Krishiv and has no effect"
                )
            }
        }
    }
}

/// A set of validated config values; unset entries fall back to defaults.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Config {
    values: BTreeMap<&'static str, ConfigValue>,
    /// A registered entry's value as it was set (Spark's `SQLConf.setConfString` validates a value but stores the
    /// string as given, and `getConfString` returns it so).
    texts: BTreeMap<&'static str, String>,
    unregistered: BTreeMap<String, String>,
}

impl Config {
    /// An empty config: every entry has its default.
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds a config from key/value pairs, collecting warnings. Stops at
    /// the first error.
    ///
    /// # Errors
    /// The first error of [`Self::set`].
    pub fn from_pairs<I, K, V>(pairs: I) -> Result<(Self, Vec<ConfigWarning>), KrishivError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let mut config = Self::new();
        let mut warnings = Vec::new();
        for (k, v) in pairs {
            warnings.extend(config.set(k.as_ref(), v.as_ref())?);
        }
        Ok((config, warnings))
    }

    /// Sets `key` (a `krishiv.*` key, an AI model or provider declaration, a Spark alias or another key) to
    /// `value`. On error the config is unchanged.
    ///
    /// # Errors
    /// An invalid value; an unknown `krishiv.*` key (`KRISHIV_UNKNOWN_CONFIG`); a
    /// refused `spark.sql.legacy.*` setting (`KRISHIV_UNSUPPORTED_FEATURE`); or a
    /// legacy boolean setting given a non-boolean. Other unknown keys only warn.
    pub fn set(&mut self, key: &str, value: &str) -> Result<Option<ConfigWarning>, KrishivError> {
        if let Some(entry) = lookup(legacy::primary_key(key)) {
            let v = entry.parse(key, value)?;
            // Spark's STRICT policy is not implemented; accepting it would store values ANSI allows (SC-04).
            if entry.key == STORE_ASSIGNMENT_POLICY.key
                && value.trim().eq_ignore_ascii_case("STRICT")
            {
                return Err(spark_checked::refusal(key, value, "ANSI"));
            }
            self.values.insert(entry.key, v);
            self.texts.insert(entry.key, value.to_owned());
            Ok(None)
        } else if is_ai_declaration_key(key) {
            // The names in these keys are the user's; `krishiv-ai` checks the fields and values.
            self.unregistered.insert(key.to_owned(), value.to_owned());
            Ok(None)
        } else if key.starts_with("krishiv.") {
            Err(KrishivUnknownConfig {
                key: format!("\"{key}\""),
            }
            .into())
        } else {
            spark_errors::check_unregistered(key, value)?;
            // A Spark legacy setting Krishiv does not honour: a Spark default changes nothing, any other value
            // asks for behaviour it does not have (P3 PR-05).
            if key.starts_with("spark.sql.legacy.") {
                match legacy::check(key, value) {
                    legacy::Verdict::Refuse { since } => {
                        return Err(KrishivUnsupportedFeature {
                            feature: format!(
                                "the Spark setting \"{key}\" = \"{value}\" (legacy behaviour, Spark {since}); \
                                 leave it unset or at its default"
                            ),
                        }
                        .into());
                    }
                    legacy::Verdict::Accept => {
                        self.unregistered.insert(key.to_owned(), value.to_owned());
                        return Ok(None);
                    }
                    legacy::Verdict::Handled => {
                        // The engine reads these as booleans; Spark refuses another text when it is set.
                        if legacy::BOOLEAN_HANDLED.contains(&key)
                            && !matches!(
                                value.trim().to_ascii_lowercase().as_str(),
                                "true" | "false"
                            )
                        {
                            return Err(crate::error::InvalidConfValueTypeMismatch {
                                conf_value: value.to_owned(),
                                conf_name: key.to_owned(),
                                conf_type: "boolean".to_owned(),
                            }
                            .into());
                        }
                    }
                    legacy::Verdict::Unknown => {}
                }
            }
            if spark_checked::check(key, value)?
                || streaming::HONOURED_STREAMING_CONFS
                    .binary_search(&key)
                    .is_ok()
            {
                self.unregistered.insert(key.to_owned(), value.to_owned());
                return Ok(None);
            }
            // One warning per key: re-setting a key already seen stays silent.
            if self
                .unregistered
                .insert(key.to_owned(), value.to_owned())
                .is_some()
            {
                return Ok(None);
            }
            let warning = ConfigWarning::UnknownKey {
                key: key.to_owned(),
            };
            tracing::warn!("{warning}");
            Ok(Some(warning))
        }
    }

    /// Removes the value of `key` (a `krishiv.*` key, a Spark alias or
    /// another key), so the entry has its default again.
    pub fn unset(&mut self, key: &str) {
        match lookup(legacy::primary_key(key)) {
            Some(entry) => {
                self.values.remove(entry.key);
                self.texts.remove(entry.key);
            }
            None => {
                self.unregistered.remove(key);
            }
        }
    }

    /// Restores `key` (a `krishiv.*` key, a Spark alias or another key) to
    /// its value in `baseline`: the value set there, or the default when
    /// neither sets it.
    pub fn reset_key(&mut self, key: &str, baseline: &Config) {
        match lookup(legacy::primary_key(key)) {
            Some(entry) => {
                self.values.remove(entry.key);
                self.texts.remove(entry.key);
                if let Some(value) = baseline.values.get(entry.key) {
                    self.values.insert(entry.key, value.clone());
                }
                if let Some(text) = baseline.texts.get(entry.key) {
                    self.texts.insert(entry.key, text.clone());
                }
            }
            None => {
                self.unregistered.remove(key);
                if let Some(value) = baseline.unregistered.get(key) {
                    self.unregistered.insert(key.to_owned(), value.clone());
                }
            }
        }
    }

    /// The canonical keys of registered entries with explicitly set
    /// values, in order, with their values as text.
    pub fn explicit_registered(&self) -> Vec<(&'static str, String)> {
        self.values
            .iter()
            .map(|(k, v)| (*k, v.to_string()))
            .collect()
    }

    /// The canonical keys of registered entries with explicitly set values, in order, with each value's text
    /// as it was set (`spark.conf.get` and `SET` show this text, as Spark's `getConfString` does).
    pub fn explicit_registered_as_set(&self) -> Vec<(&'static str, String)> {
        // `set` writes a value and its text together, and `unset` / `reset_key` drop or copy both.
        self.texts.iter().map(|(k, t)| (*k, t.clone())).collect()
    }

    /// The value of `entry` as text, as `spark.conf.get` shows it: the text it was set to, else its default's
    /// text.
    pub fn text(&self, entry: &ConfigEntry) -> Option<String> {
        match self.texts.get(entry.key) {
            Some(text) => Some(text.clone()),
            None => self.get(entry).map(ToString::to_string),
        }
    }

    /// Stores `value` for an unregistered `key` as text, with no check and no warning: for a key that Krishiv
    /// checks but the session's Spark version does not know, which that Spark takes with any value.
    pub fn set_unchecked_text(&mut self, key: &str, value: &str) {
        self.unregistered.insert(key.to_owned(), value.to_owned());
    }

    /// The unregistered keys with explicitly set values, in order.
    pub fn explicit_unregistered(&self) -> Vec<(&str, &str)> {
        self.unregistered
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect()
    }

    /// Whether `entry` has an explicitly set value (not its default).
    pub fn is_set(&self, entry: &ConfigEntry) -> bool {
        self.values.contains_key(entry.key)
    }

    /// The value of `entry`: the set value, else its default.
    pub fn get<'a>(&'a self, entry: &'a ConfigEntry) -> Option<&'a ConfigValue> {
        self.values.get(entry.key).or(entry.default.as_ref())
    }

    /// The raw value of an unregistered key (e.g. an unknown `spark.*` key).
    pub fn get_unregistered(&self, key: &str) -> Option<&str> {
        self.unregistered.get(key).map(String::as_str)
    }
}

/// Renders the config reference as Markdown (`cargo xtask docs-config`).
pub fn docs_markdown() -> String {
    let mut entries: Vec<&ConfigEntry> = REGISTRY.to_vec();
    entries.sort_by_key(|e| e.key);
    let mut out = String::from(
        "---\ndescription: \"Every krishiv.* configuration key, with its type, default, scope and Spark alias.\"\n---\n\n\
         # Krishiv Data Engine configuration reference\n\n\
         <!-- @generated by `cargo xtask docs-config`; do not edit. -->\n\n\
         Keys under `krishiv.experimental.` are experimental and off by default. \
         Spark aliases are accepted in place of the Krishiv key; other unknown \
         `spark.*` keys produce a warning, unknown `krishiv.*` keys an error.\n\n\
         | Key | Type | Default | Scope | Settable by | Since | Spark alias | Description |\n\
         |---|---|---|---|---|---|---|---|\n",
    );
    for e in entries {
        let default = e
            .default
            .as_ref()
            .map_or_else(|| "(none)".to_owned(), |d| format!("`{d}`"));
        let alias = e.spark_alias.map(|a| format!("`{a}`")).unwrap_or_default();
        out.push_str(&format!(
            "| `{}` | {} | {} | {} | {} | {} | {} | {} |\n",
            e.key,
            e.value_type,
            default,
            e.scope.as_str(),
            e.settable_by.as_str(),
            e.version_added,
            alias,
            e.doc.replace('|', "\\|"),
        ));
    }
    out
}

#[cfg(test)]
mod tests;
