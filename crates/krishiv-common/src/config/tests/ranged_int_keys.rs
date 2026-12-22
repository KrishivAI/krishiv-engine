// SPDX-License-Identifier: Apache-2.0
//! Int keys whose Spark counterparts have a value range.

use super::*;

/// Spark 4.3.0 `intConf` keys with a `checkValue` range refuse values outside it with Spark's
/// `INVALID_CONF_VALUE.REQUIREMENT`, and text that is no int with `INVALID_CONF_VALUE.TYPE_MISMATCH`
/// (probed on apache/spark:4.3.0: `spark.conf.set` of -1, 0, -2, `x` and 2147483648).
#[test]
fn ranged_int_keys_refuse_values_outside_spark_range() {
    use crate::error::ErrorClass::{InvalidConfValueRequirement, InvalidConfValueTypeMismatch};
    let refused = |key: &str, out_of_range: &[&str], not_int: &[&str], good: &[&str]| {
        let mut c = Config::new();
        for (bad, class) in out_of_range
            .iter()
            .map(|b| (b, InvalidConfValueRequirement))
            .chain(not_int.iter().map(|b| (b, InvalidConfValueTypeMismatch)))
        {
            let e = c.set(key, bad).unwrap_err();
            assert_eq!(e.error_class(), class, "{key}={bad}");
            assert_eq!(e.sql_state(), Some("22022"), "{key}={bad}");
        }
        for g in good {
            assert!(c.set(key, g).is_ok(), "{key}={g}");
        }
    };
    refused(
        "spark.sql.shuffle.partitions",
        &["-1", "0", "-2"],
        &["2147483648", "x"],
        &["1", "200"],
    );
    refused(
        "spark.sql.optimizer.windowGroupLimitThreshold",
        &["-2"],
        &["x", "2147483648"],
        &["-1", "0", "1000"],
    );
}
