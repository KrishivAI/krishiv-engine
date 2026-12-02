// SPDX-License-Identifier: Apache-2.0
//! Spark's `TIME` gate, `spark.sql.timeType.enabled` (kept out of `tests.rs`, which is at its size cap).

use super::*;

#[test]
fn time_type_gate_defaults_off_and_sets_under_both_names() {
    let mut c = Config::new();
    assert_eq!(TIME_TYPE.key, "krishiv.sql.timeType.enabled");
    assert_eq!(
        lookup("spark.sql.timeType.enabled").map(|e| e.key),
        Some(TIME_TYPE.key)
    );
    // Off by default, a boolean, set under its Spark name.
    assert_eq!(c.get(&TIME_TYPE), Some(&ConfigValue::Bool(false)));
    assert!(c.set("spark.sql.timeType.enabled", "maybe").is_err());
    assert_eq!(c.set("spark.sql.timeType.enabled", "true").unwrap(), None);
    assert_eq!(c.get(&TIME_TYPE), Some(&ConfigValue::Bool(true)));
    // The same entry under its Krishiv name.
    c.set("krishiv.sql.timeType.enabled", "false").unwrap();
    assert_eq!(c.get(&TIME_TYPE), Some(&ConfigValue::Bool(false)));
}
