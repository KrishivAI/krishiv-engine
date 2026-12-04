// SPDX-License-Identifier: Apache-2.0
//! Int keys whose Spark counterparts have a value range.

use super::*;

/// Spark 4.3.0 `intConf` keys with a `checkValue` range refuse values outside it (probed on
/// apache/spark:4.3.0: `spark.conf.set` of -1, 0 and -2).
#[test]
fn ranged_int_keys_refuse_values_outside_spark_range() {
    let refused = |key: &str, bad: &[&str], good: &[&str]| {
        let mut c = Config::new();
        for b in bad {
            let e = c.set(key, b).unwrap_err();
            assert_eq!(
                e.error_class(),
                crate::error::ErrorClass::KrishivInvalidConfigValue,
                "{key}={b}"
            );
        }
        for g in good {
            assert!(c.set(key, g).is_ok(), "{key}={g}");
        }
    };
    refused(
        "spark.sql.shuffle.partitions",
        &["-1", "0", "-2", "2147483648", "x"],
        &["1", "200"],
    );
    refused(
        "spark.sql.optimizer.windowGroupLimitThreshold",
        &["-2", "x", "2147483648"],
        &["-1", "0", "1000"],
    );
}
