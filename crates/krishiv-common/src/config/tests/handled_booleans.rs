// SPDX-License-Identifier: Apache-2.0
//! The handled legacy flags that are booleans in Spark refuse other text.
use super::super::*;

#[test]
fn a_handled_boolean_legacy_flag_refuses_other_text() {
    let mut c = Config::default();
    for key in legacy::BOOLEAN_HANDLED {
        assert!(c.set(key, " False ").is_ok(), "{key}");
        let e = c.set(key, "maybe").expect_err(key).to_string();
        assert!(
            e.contains("TYPE_MISMATCH") && e.contains("'boolean'"),
            "{key}: {e}"
        );
    }
}
