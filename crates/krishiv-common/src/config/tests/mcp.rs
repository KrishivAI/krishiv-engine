// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.mcp.*` entries.

use super::*;

#[test]
fn mcp_http_entries_parse_and_default() {
    use super::registry::{
        MCP_AUDIENCE, MCP_HTTP_ENABLED, MCP_HTTP_WRITE_TOOLS, MCP_ISSUER_ENABLED,
        MCP_ISSUER_KEY_FILE, MCP_ISSUER_PREVIOUS_KEY_FILE, MCP_ISSUER_URL, MCP_LIMITS_CONCURRENT,
        MCP_LIMITS_MAX_BYTES, MCP_LIMITS_MAX_COST, MCP_LIMITS_MAX_ROWS, MCP_LIMITS_PER_MINUTE,
        MCP_LIMITS_PER_TOKEN, MCP_LIMITS_TIMEOUT, MCP_REVOCATION_FILE,
    };
    let mut c = Config::new();
    for off in [&MCP_HTTP_ENABLED, &MCP_ISSUER_ENABLED] {
        assert_eq!(c.get(off), Some(&ConfigValue::Bool(false)), "{}", off.key);
    }
    for unset in [
        &MCP_AUDIENCE,
        &MCP_HTTP_WRITE_TOOLS,
        &MCP_ISSUER_URL,
        &MCP_ISSUER_KEY_FILE,
        &MCP_ISSUER_PREVIOUS_KEY_FILE,
        &MCP_REVOCATION_FILE,
        &MCP_LIMITS_MAX_COST,
        &MCP_LIMITS_PER_TOKEN,
    ] {
        assert_eq!(c.get(unset), None, "{}", unset.key);
    }
    assert_eq!(c.get(&MCP_LIMITS_MAX_ROWS), Some(&ConfigValue::Int(10_000)));
    assert_eq!(
        c.get(&MCP_LIMITS_MAX_BYTES),
        Some(&ConfigValue::Size(16 << 20))
    );
    assert_eq!(c.get(&MCP_LIMITS_CONCURRENT), Some(&ConfigValue::Int(4)));
    assert_eq!(c.get(&MCP_LIMITS_PER_MINUTE), Some(&ConfigValue::Int(120)));
    assert_eq!(
        c.get(&MCP_LIMITS_TIMEOUT),
        Some(&ConfigValue::Duration(Duration::from_mins(1)))
    );
    c.set("krishiv.mcp.audience", "krishiv:engine:a:mcp")
        .unwrap();
    assert_eq!(
        c.get(&MCP_AUDIENCE),
        Some(&ConfigValue::String("krishiv:engine:a:mcp".into()))
    );
    for entry in [
        &MCP_ISSUER_URL,
        &MCP_ISSUER_KEY_FILE,
        &MCP_ISSUER_PREVIOUS_KEY_FILE,
        &MCP_REVOCATION_FILE,
    ] {
        c.set(entry.key, "a value").unwrap();
        assert_eq!(c.get(entry), Some(&ConfigValue::String("a value".into())));
    }
    // One value each key takes, and one it refuses.
    for (entry, value, parsed, refused) in [
        (&MCP_HTTP_ENABLED, "true", ConfigValue::Bool(true), "maybe"),
        (
            &MCP_ISSUER_ENABLED,
            "true",
            ConfigValue::Bool(true),
            "maybe",
        ),
        (&MCP_LIMITS_MAX_ROWS, "7", ConfigValue::Int(7), "0"),
        (&MCP_LIMITS_MAX_COST, "7", ConfigValue::Int(7), "0"),
        (&MCP_LIMITS_CONCURRENT, "7", ConfigValue::Int(7), "0"),
        (&MCP_LIMITS_PER_MINUTE, "7", ConfigValue::Int(7), "0"),
        (&MCP_LIMITS_PER_TOKEN, "7", ConfigValue::Int(7), "0"),
        (&MCP_LIMITS_MAX_BYTES, "2k", ConfigValue::Size(2048), "x"),
        (
            &MCP_LIMITS_TIMEOUT,
            "5s",
            ConfigValue::Duration(Duration::from_secs(5)),
            "x",
        ),
    ] {
        c.set(entry.key, value).unwrap();
        assert_eq!(c.get(entry), Some(&parsed), "{}", entry.key);
        assert!(c.set(entry.key, refused).is_err(), "{}", entry.key);
    }
}
