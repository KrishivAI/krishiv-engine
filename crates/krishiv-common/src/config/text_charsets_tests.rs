// SPDX-License-Identifier: Apache-2.0
//! The keys of text files whose Spark default differs by release.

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

#[test]
fn json_strings_are_exact_without_surrogates_by_default() {
    let mut c = Config::new();
    for (entry, key, default) in [
        (
            &IO_JSON_EXACT_STRINGS,
            "spark.sql.json.enableExactStringParsing",
            true,
        ),
        (&IO_JSON_SURROGATES, "krishiv.io.json.surrogates", false),
        (&IO_JSON_SORT_KEYS, "krishiv.io.json.sortKeys", true),
    ] {
        assert_eq!(c.get(entry), Some(&ConfigValue::Bool(default)), "{key}");
        c.set(key, if default { "false" } else { "true" }).unwrap();
        assert_eq!(c.get(entry), Some(&ConfigValue::Bool(!default)), "{key}");
        assert!(c.set(key, "maybe").is_err());
    }
    c.set("krishiv.io.json.exactStrings", "true").unwrap();
    assert_eq!(
        c.get(&IO_JSON_EXACT_STRINGS),
        Some(&ConfigValue::Bool(true))
    );
}
