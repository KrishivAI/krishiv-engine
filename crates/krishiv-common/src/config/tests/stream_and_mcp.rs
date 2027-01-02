// SPDX-License-Identifier: Apache-2.0
//! Stream, progress and MCP keys: their defaults and parsing.
use super::*;

#[test]
fn stream_late_rows_parses_and_defaults_to_auto() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&STREAM_LATE_ROWS)
            .and_then(ConfigValue::as_str)
            .map(str::to_owned)
    };
    assert_eq!(get(&c).as_deref(), Some("auto"));
    c.set("krishiv.stream.lateRows", "SIDE_OUTPUT").unwrap();
    assert_eq!(get(&c).as_deref(), Some("side_output"));
    c.set("krishiv.stream.lateRows", "drop").unwrap();
    assert_eq!(get(&c).as_deref(), Some("drop"));
    assert!(c.set("krishiv.stream.lateRows", "keep").is_err());
}

#[test]
fn stream_delivery_parses_and_defaults_to_auto() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&STREAM_DELIVERY)
            .and_then(ConfigValue::as_str)
            .map(str::to_owned)
    };
    assert_eq!(get(&c).as_deref(), Some("auto"));
    c.set("krishiv.stream.delivery", "EXACTLY_ONCE").unwrap();
    assert_eq!(get(&c).as_deref(), Some("exactly_once"));
    c.set("krishiv.stream.delivery", "at_least_once").unwrap();
    assert_eq!(get(&c).as_deref(), Some("at_least_once"));
    assert!(c.set("krishiv.stream.delivery", "idempotent").is_err());
}

/// The S18 join flags are off by default and take only a boolean.
#[test]
fn stream_join_flags_default_off() {
    let mut c = Config::new();
    for key in [
        "krishiv.experimental.streaming.temporalJoin.enabled",
        "krishiv.experimental.streaming.lookupJoin.enabled",
    ] {
        assert!(!crate::experimental::is_enabled(&c, key), "{key}");
        c.set(key, "true").unwrap();
        assert!(crate::experimental::is_enabled(&c, key), "{key}");
        assert!(c.set(key, "sometimes").is_err(), "{key}");
    }
    assert_eq!(
        c.get(&EXPERIMENTAL_TEMPORAL_JOIN)
            .and_then(ConfigValue::as_bool),
        Some(true)
    );
    assert_eq!(
        c.get(&EXPERIMENTAL_LOOKUP_JOIN)
            .and_then(ConfigValue::as_bool),
        Some(true)
    );
}

#[test]
fn the_progress_interval_defaults_to_ten_seconds() {
    let entry = &EVENTS_PROGRESS_INTERVAL;
    let config = Config::default();
    assert_eq!(
        config.get(entry).and_then(ConfigValue::as_duration),
        Some(std::time::Duration::from_secs(10))
    );
    for (raw, secs) in [("0", 0), ("1s", 1), ("2m", 120)] {
        assert_eq!(
            entry.parse(entry.key, raw).unwrap().as_duration(),
            Some(std::time::Duration::from_secs(secs))
        );
    }
    assert!(entry.parse(entry.key, "often").is_err());
}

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

/// Unset, the starter of the query decides: a pipeline says on, `writeStream` off.
#[test]
fn stream_sink_auto_compact_has_no_default() {
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&STREAM_SINK_AUTO_COMPACT_ENABLED)
            .and_then(ConfigValue::as_bool)
    };
    assert_eq!(get(&c), None);
    c.set("krishiv.iceberg.autoCompact.enabled", "true")
        .unwrap();
    assert_eq!(get(&c), None);
    for (value, parsed) in [("true", true), ("FALSE", false)] {
        c.set("krishiv.stream.sink.autoCompact.enabled", value)
            .unwrap();
        assert_eq!(get(&c), Some(parsed));
    }
    assert!(
        c.set("krishiv.stream.sink.autoCompact.enabled", "auto")
            .is_err()
    );
}
