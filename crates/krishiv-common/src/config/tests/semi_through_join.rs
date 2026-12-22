// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.optimizer.semiJoinThroughJoin` switch (kept out of `tests.rs`, which is at its size cap).

use super::*;

#[test]
fn semi_join_through_join_defaults_on_and_is_user_settable() {
    let mut c = Config::new();
    let key = "krishiv.optimizer.semiJoinThroughJoin";
    assert_eq!(
        c.get(&SEMI_JOIN_THROUGH_JOIN)
            .and_then(ConfigValue::as_bool),
        Some(true)
    );
    assert_eq!(SEMI_JOIN_THROUGH_JOIN.settable_by, SettableBy::User);
    c.set(key, "false").unwrap();
    assert_eq!(
        c.get(&SEMI_JOIN_THROUGH_JOIN)
            .and_then(ConfigValue::as_bool),
        Some(false)
    );
    assert!(c.set(key, "sometimes").is_err());
}
