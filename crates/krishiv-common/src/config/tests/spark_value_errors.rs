// SPDX-License-Identifier: Apache-2.0
//! A rejected value for a Spark key raises what a Spark 4.3.0 server raises.

use super::*;
use crate::error::ErrorClass;

#[test]
fn a_spark_key_rejects_a_value_with_sparks_error() {
    for (key, value, class, parameter) in [
        (
            "spark.sql.shuffle.partitions",
            "abc",
            ErrorClass::InvalidConfValueTypeMismatch,
            ("confType", "int"),
        ),
        (
            "spark.sql.shuffle.partitions",
            "99999999999",
            ErrorClass::InvalidConfValueTypeMismatch,
            ("confType", "int"),
        ),
        (
            "spark.sql.shuffle.partitions",
            "0",
            ErrorClass::InvalidConfValueRequirement,
            (
                "confRequirement",
                "The value of spark.sql.shuffle.partitions must be positive",
            ),
        ),
        (
            "spark.sql.files.maxPartitionNum",
            "-1",
            ErrorClass::InvalidConfValueRequirement,
            (
                "confRequirement",
                "The maximum number of partitions must be a positive integer.",
            ),
        ),
        (
            "spark.sql.session.localRelationSizeLimit",
            "x",
            ErrorClass::InvalidConfValueTypeMismatch,
            ("confType", "long"),
        ),
        (
            "spark.sql.ansi.enabled",
            "yes",
            ErrorClass::InvalidConfValueTypeMismatch,
            ("confType", "boolean"),
        ),
        (
            "spark.sql.autoBroadcastJoinThreshold",
            "abc",
            ErrorClass::InvalidConfValueTypeMismatch,
            ("confType", "bytes in BYTE"),
        ),
        (
            "spark.sql.timestampType",
            "x",
            ErrorClass::InvalidConfValueOutOfRangeOfOptions,
            ("confOptions", "TIMESTAMP_NTZ, TIMESTAMP_LTZ"),
        ),
        // Spark takes `-1` here; Krishiv does not, so the class is its own.
        (
            "spark.sql.files.openCostInBytes",
            "-1",
            ErrorClass::KrishivInvalidConfigValue,
            ("key", "\"spark.sql.files.openCostInBytes\""),
        ),
        // Not a Spark key.
        (
            "krishiv.metrics.enabled",
            "yes",
            ErrorClass::KrishivInvalidConfigValue,
            ("key", "\"krishiv.metrics.enabled\""),
        ),
    ] {
        let e = Config::new().set(key, value).unwrap_err();
        assert_eq!(e.error_class(), class, "{key}={value}");
        assert!(
            e.message_parameters()
                .contains(&(parameter.0, parameter.1.to_owned())),
            "{key}={value}: {:?}",
            e.message_parameters()
        );
    }
}

#[test]
fn positive_ints_reject_zero_and_negatives() {
    for key in [
        "spark.sql.files.minPartitionNum",
        "spark.sql.files.maxPartitionNum",
        "spark.sql.leafNodeDefaultParallelism",
        "spark.sql.sources.bucketing.maxBuckets",
    ] {
        let mut c = Config::new();
        for bad in ["0", "-3", "x"] {
            let e = c.set(key, bad).unwrap_err();
            let class = if bad == "x" {
                crate::error::ErrorClass::InvalidConfValueTypeMismatch
            } else {
                crate::error::ErrorClass::InvalidConfValueRequirement
            };
            assert_eq!(e.error_class(), class, "{key}={bad}");
        }
        assert!(c.set(key, "4").is_ok());
    }
    assert_eq!(ValueType::PositiveInt.to_string(), "positive int");
}
