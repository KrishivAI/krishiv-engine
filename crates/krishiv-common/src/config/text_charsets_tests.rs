// SPDX-License-Identifier: Apache-2.0
//! `krishiv.io.text.javaCharsets`.

use super::*;

#[test]
fn java_charset_names_are_off_by_default() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&IO_TEXT_JAVA_CHARSETS),
        Some(&ConfigValue::Bool(false))
    );
    c.set("krishiv.io.text.javaCharsets", "true").unwrap();
    assert_eq!(
        c.get(&IO_TEXT_JAVA_CHARSETS),
        Some(&ConfigValue::Bool(true))
    );
    assert!(c.set("krishiv.io.text.javaCharsets", "maybe").is_err());
}
