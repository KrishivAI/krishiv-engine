// SPDX-License-Identifier: Apache-2.0
//! The error of a rejected value for a Spark key: Spark's `INVALID_CONF_VALUE`
//! subclass, with the type name, options and requirement text a Spark 4.3.0
//! server reports for that key. A value Spark would accept but Krishiv does not,
//! and a key Spark does not define, keep Krishiv's own class.

use crate::error::{
    InvalidConfValueOutOfRangeOfOptions, InvalidConfValueRequirement, InvalidConfValueTypeMismatch,
    KrishivError,
};

use super::ValueType;

/// Spark's `longConf` keys among the registered aliases; every other integer key is an `intConf`.
const LONG_KEYS: &[&str] = &[
    "spark.sql.session.localRelationBatchOfChunksSizeBytes",
    "spark.sql.session.localRelationChunkSizeBytes",
    "spark.sql.session.localRelationSizeLimit",
];

/// Each integer key's `checkValue` message (`SQLConf`, v4.3.0).
const REQUIREMENTS: &[(&str, &str)] = &[
    (
        "spark.sql.shuffle.partitions",
        "The value of spark.sql.shuffle.partitions must be positive",
    ),
    (
        "spark.sql.files.maxPartitionNum",
        "The maximum number of partitions must be a positive integer.",
    ),
    (
        "spark.sql.files.minPartitionNum",
        "The min partition number must be a positive integer.",
    ),
    (
        "spark.sql.leafNodeDefaultParallelism",
        "The value of spark.sql.leafNodeDefaultParallelism must be positive.",
    ),
    (
        "spark.sql.optimizer.windowGroupLimitThreshold",
        "The threshold of window group limit must be -1, 0 or positive integer.",
    ),
    (
        "spark.sql.session.localRelationBatchOfChunksSizeBytes",
        "The batch size in bytes must be positive",
    ),
    (
        "spark.sql.session.localRelationCacheThreshold",
        "The threshold of cached local relations must not be negative",
    ),
    (
        "spark.sql.session.localRelationChunkSizeBytes",
        "The chunk size in bytes must be positive",
    ),
    (
        "spark.sql.session.localRelationChunkSizeRows",
        "The chunk size in number of rows must be positive",
    ),
    (
        "spark.sql.session.localRelationSizeLimit",
        "The local relation size in bytes must be positive",
    ),
    (
        "spark.sql.sources.bucketing.maxBuckets",
        "the value of spark.sql.sources.bucketing.maxBuckets must be greater than 0",
    ),
];

/// Spark's error for `raw`, which `value_type` rejected under `key`, or `None`
/// where Spark has no such error.
pub(super) fn spark_error(key: &str, raw: &str, value_type: ValueType) -> Option<KrishivError> {
    // Delta's keys are not Spark's: Spark accepts any value.
    if !key.starts_with("spark.") || key.starts_with("spark.databricks.") {
        return None;
    }
    let mismatch = |conf_type: &str| {
        InvalidConfValueTypeMismatch {
            conf_value: raw.to_owned(),
            conf_name: key.to_owned(),
            conf_type: conf_type.to_owned(),
        }
        .into()
    };
    match value_type {
        ValueType::Bool => Some(mismatch("boolean")),
        ValueType::Int | ValueType::PositiveInt | ValueType::Int32 { .. } => {
            let text = raw.trim();
            let (name, parses) = if LONG_KEYS.contains(&key) {
                ("long", text.parse::<i64>().is_ok())
            } else {
                ("int", text.parse::<i32>().is_ok())
            };
            if !parses {
                return Some(mismatch(name));
            }
            let (_, requirement) = REQUIREMENTS.iter().find(|(k, _)| *k == key)?;
            Some(
                InvalidConfValueRequirement {
                    conf_value: raw.to_owned(),
                    conf_name: key.to_owned(),
                    conf_requirement: (*requirement).to_owned(),
                }
                .into(),
            )
        }
        ValueType::Size | ValueType::SignedSize => {
            // `-1` is a byte size to Spark: only text that is none is a mismatch.
            let signed = ValueType::SignedSize.parse(raw).is_ok();
            (!signed).then(|| mismatch("bytes in BYTE"))
        }
        ValueType::Enum(allowed) | ValueType::ExactEnum(allowed) => Some(
            InvalidConfValueOutOfRangeOfOptions {
                conf_value: raw.to_owned(),
                conf_name: key.to_owned(),
                conf_options: allowed.join(", "),
            }
            .into(),
        ),
        ValueType::Duration
        | ValueType::Millis
        | ValueType::Amount
        | ValueType::String
        | ValueType::TimeZone => None,
    }
}

/// Spark's `checkValue` of an unregistered Spark key whose value Spark restricts: the
/// key and the requirement text (`SQLConf`, v4.2.0), with the accepted values, which
/// Spark compares case-insensitively and without trimming.
const UNREGISTERED_CHOICES: &[(&str, &[&str], &str)] = &[(
    "spark.sql.streaming.multipleWatermarkPolicy",
    &["min", "max"],
    "Invalid value for 'spark.sql.streaming.multipleWatermarkPolicy'. Valid values are 'min' and 'max'",
)];

/// Spark's `INVALID_CONF_VALUE.REQUIREMENT` for `value` under an unregistered Spark
/// key that restricts its values; `Ok` for any other key or an accepted value.
pub(super) fn check_unregistered(key: &str, value: &str) -> Result<(), KrishivError> {
    let Some((_, allowed, requirement)) = UNREGISTERED_CHOICES.iter().find(|(k, _, _)| *k == key)
    else {
        return Ok(());
    };
    if allowed.iter().any(|a| a.eq_ignore_ascii_case(value)) {
        return Ok(());
    }
    Err(InvalidConfValueRequirement {
        conf_value: value.to_owned(),
        conf_name: key.to_owned(),
        conf_requirement: (*requirement).to_owned(),
    }
    .into())
}
