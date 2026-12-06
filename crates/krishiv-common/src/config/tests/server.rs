// SPDX-License-Identifier: Apache-2.0
//! Server, access, path-confinement and egress config entries: defaults, parsing and who may set them.

use super::*;

#[test]
fn access_provider_is_unset_and_startup_only() {
    let mut c = Config::new();
    assert_eq!(c.get(&ACCESS_PROVIDER), None);
    assert_eq!(ACCESS_PROVIDER.scope, Scope::Cluster);
    assert_eq!(ACCESS_PROVIDER.settable_by, SettableBy::Startup);
    c.set("krishiv.access.provider", "grants").unwrap();
    assert_eq!(
        c.get(&ACCESS_PROVIDER).and_then(ConfigValue::as_str),
        Some("grants")
    );
}

#[test]
fn path_confinement_entries_default_to_empty_and_are_startup_only() {
    let mut c = Config::new();
    for entry in [&IO_LOCAL_ALLOWED_ROOTS, &IO_OBJECT_STORE_ALLOWED_PREFIXES] {
        assert_eq!(c.get(entry), None, "{}", entry.key);
        assert_eq!(entry.scope, Scope::Cluster, "{}", entry.key);
        assert_eq!(entry.settable_by, SettableBy::Startup, "{}", entry.key);
    }
    c.set(
        "krishiv.io.objectStore.allowedPrefixes",
        "s3://lake/data, gs://shared",
    )
    .unwrap();
    assert_eq!(
        c.get(&IO_OBJECT_STORE_ALLOWED_PREFIXES)
            .and_then(ConfigValue::as_str),
        Some("s3://lake/data, gs://shared")
    );
}

#[test]
fn egress_entries_are_startup_only_and_parse() {
    let mut c = Config::new();
    for entry in [
        &IO_EGRESS_PRIVATE_ADDRESSES,
        &IO_EGRESS_ALLOWED_CIDRS,
        &IO_EGRESS_PROXY,
    ] {
        assert_eq!(c.get(entry), None, "{}", entry.key);
        assert_eq!(entry.scope, Scope::Cluster, "{}", entry.key);
        assert_eq!(entry.settable_by, SettableBy::Startup, "{}", entry.key);
    }
    // `deny` keeps certificate verification on, embedded too (review #803 n1).
    assert!(
        IO_EGRESS_PRIVATE_ADDRESSES
            .doc
            .contains("certificate verification stays on"),
        "{}",
        IO_EGRESS_PRIVATE_ADDRESSES.doc
    );
    c.set("krishiv.io.egress.privateAddresses", "deny").unwrap();
    assert!(
        c.set("krishiv.io.egress.privateAddresses", "maybe")
            .is_err()
    );
    c.set("krishiv.io.egress.allowedCidrs", "10.0.0.0/8")
        .unwrap();
    assert_eq!(
        c.get(&IO_EGRESS_ALLOWED_CIDRS)
            .and_then(ConfigValue::as_str),
        Some("10.0.0.0/8")
    );
}

#[test]
fn connect_max_plan_depth_defaults_and_rejects_non_positive() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&CONNECT_MAX_PLAN_DEPTH).and_then(ConfigValue::as_int),
        Some(1024)
    );
    c.set("krishiv.connect.maxPlanDepth", "2048").unwrap();
    assert_eq!(
        c.get(&CONNECT_MAX_PLAN_DEPTH).and_then(ConfigValue::as_int),
        Some(2048)
    );
    assert!(c.set("krishiv.connect.maxPlanDepth", "0").is_err());
    assert!(c.set("krishiv.connect.maxPlanDepth", "abc").is_err());
}

#[test]
fn server_entries_parse_default_and_take_sparks_names() {
    let mut c = Config::new();
    assert_eq!(
        c.get(&CONNECT_PORT).and_then(ConfigValue::as_int),
        Some(15002)
    );
    assert_eq!(
        c.get(&CONNECT_ADDRESS).and_then(ConfigValue::as_str),
        Some("127.0.0.1")
    );
    assert_eq!(
        c.get(&CONNECT_MAX_INBOUND_MESSAGE_SIZE)
            .and_then(ConfigValue::as_size),
        Some(128 << 20)
    );
    assert_eq!(
        c.get(&CONNECT_SESSION_IDLE_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(3600))
    );
    assert_eq!(
        c.get(&SERVER_SHUTDOWN_TIMEOUT)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(30))
    );
    c.set("spark.connect.grpc.binding.port", "16000").unwrap();
    c.set("spark.connect.session.manager.maintenanceInterval", "5s")
        .unwrap();
    // Spark's timeConf(MILLISECONDS): a bare number is milliseconds.
    let mut ms = Config::new();
    ms.set("spark.connect.session.manager.maintenanceInterval", "30000")
        .unwrap();
    assert_eq!(
        ms.get(&CONNECT_SESSION_MAINTENANCE_INTERVAL)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(30))
    );
    // keepAlive.* is timeConf(SECONDS) in Spark 4.3.0: a bare number is seconds.
    ms.set("spark.connect.grpc.keepAlive.time", "45").unwrap();
    assert_eq!(
        ms.get(&CONNECT_KEEPALIVE_TIME)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(45))
    );
    c.set("krishiv.connect.maxSessions", "7").unwrap();
    assert_eq!(
        c.get(&CONNECT_PORT).and_then(ConfigValue::as_int),
        Some(16000)
    );
    assert_eq!(
        c.get(&CONNECT_SESSION_MAINTENANCE_INTERVAL)
            .and_then(ConfigValue::as_duration),
        Some(Duration::from_secs(5))
    );
    assert_eq!(
        c.get(&CONNECT_MAX_SESSIONS).and_then(ConfigValue::as_int),
        Some(7)
    );
    assert!(c.set("krishiv.connect.maxSessions", "0").is_err());
    assert!(c.set("krishiv.connect.port", "-1").is_err());
    assert_eq!(
        Config::new()
            .get(&CONNECT_MAX_OPERATIONS_PER_SESSION)
            .and_then(ConfigValue::as_int),
        Some(100)
    );
    assert_eq!(
        Config::new()
            .get(&CONNECT_EXECUTE_AHEAD_BYTES)
            .and_then(ConfigValue::as_size),
        Some(64 << 20)
    );
    c.set("krishiv.connect.maxOperationsPerSession", "3")
        .unwrap();
    c.set("krishiv.connect.execute.aheadBytes", "1m").unwrap();
    assert_eq!(
        c.get(&CONNECT_MAX_OPERATIONS_PER_SESSION)
            .and_then(ConfigValue::as_int),
        Some(3)
    );
    assert_eq!(
        c.get(&CONNECT_EXECUTE_AHEAD_BYTES)
            .and_then(ConfigValue::as_size),
        Some(1 << 20)
    );
    assert!(
        c.set("krishiv.connect.maxOperationsPerSession", "0")
            .is_err()
    );
    assert_eq!(
        CONNECT_MAX_OPERATIONS_PER_SESSION.settable_by,
        SettableBy::Startup
    );
    assert_eq!(CONNECT_PORT.settable_by, SettableBy::Startup);
}

/// P3-T020b: one catalog request is bounded, 30 s by default, fixed at startup.
#[test]
fn the_catalog_request_timeout_defaults_parses_and_rejects() {
    use std::time::Duration;
    let mut c = Config::new();
    let get = |c: &Config| {
        c.get(&CATALOG_REQUEST_TIMEOUT)
            .and_then(ConfigValue::as_duration)
    };
    assert_eq!(get(&c), Some(Duration::from_secs(30)));
    c.set("krishiv.catalog.requestTimeout", "5s").unwrap();
    assert_eq!(get(&c), Some(Duration::from_secs(5)));
    assert!(c.set("krishiv.catalog.requestTimeout", "soon").is_err());
    assert_eq!(CATALOG_REQUEST_TIMEOUT.scope, Scope::Cluster);
    assert_eq!(CATALOG_REQUEST_TIMEOUT.settable_by, SettableBy::Startup);
}
