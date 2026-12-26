// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.extensions.*` keys (ADR 0064).

use super::super::*;

#[test]
fn extension_keys_are_startup_settings_that_allow_nothing_by_default() {
    for entry in [
        &EXTENSIONS_ALLOWED,
        &EXTENSIONS_BLOCKED,
        &EXTENSIONS_DIRECTORY,
        &EXTENSIONS_TRUST_ROOT,
        &EXTENSIONS_ALLOW_UNSIGNED,
        &EXTENSIONS_MAX_PACKAGE_BYTES,
    ] {
        assert!(lookup(entry.key).is_some(), "{}", entry.key);
        assert_eq!(entry.scope, Scope::Cluster, "{}", entry.key);
        assert_eq!(entry.settable_by, SettableBy::Startup, "{}", entry.key);
    }
    let mut c = Config::new();
    let text = |c: &Config, e| c.get(e).and_then(ConfigValue::as_str).map(str::to_owned);
    assert_eq!(text(&c, &EXTENSIONS_ALLOWED).as_deref(), Some(""));
    let unsigned = c
        .get(&EXTENSIONS_ALLOW_UNSIGNED)
        .and_then(ConfigValue::as_bool);
    assert_eq!(unsigned, Some(false));
    c.set("krishiv.extensions.maxPackageBytes", "1m").unwrap();
    let limit = c
        .get(&EXTENSIONS_MAX_PACKAGE_BYTES)
        .and_then(ConfigValue::as_size);
    assert_eq!(limit, Some(1 << 20));
}
