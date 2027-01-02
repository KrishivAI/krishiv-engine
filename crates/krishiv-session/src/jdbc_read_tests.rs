// SPDX-License-Identifier: Apache-2.0
//! What a JDBC read holds and names, seen from inside the crate.

use std::net::TcpListener;

use futures::executor::block_on;
use krishiv_common::config::EXPERIMENTAL_JDBC;
use krishiv_common::principal::PrincipalKind;
use krishiv_connectors_jdbc::url::SslMode;

use super::*;
use crate::{EngineRuntime, Session};

fn session() -> Session {
    let runtime = EngineRuntime::builder()
        .config(EXPERIMENTAL_JDBC.key, "true")
        .build()
        .unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

fn options(url: &str) -> BTreeMap<String, OptionValue> {
    [("url", url), ("dbtable", "t")]
        .into_iter()
        .map(|(name, value)| {
            (
                name.to_owned(),
                OptionValue::from_user(name, value.to_owned()),
            )
        })
        .collect()
}

#[test]
fn a_load_leaves_no_memory_consumer_behind() {
    // Bound and dropped, so nothing listens on the port.
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let s = session();
    let reads = JdbcReads::for_session(&s.state, &Arc::new(Config::default()));
    let mut config = Config::default();
    config.set(EXPERIMENTAL_JDBC.key, "true").unwrap();
    let reads = Arc::new(JdbcReads {
        config: Arc::new(config),
        ..Arc::into_inner(reads).unwrap()
    });
    let url = format!("jdbc:postgresql://127.0.0.1:{port}/d?user=u");
    block_on(reads.columns(&options(&url))).unwrap_err();
    let held = s.state.memory.snapshot();
    assert!(
        !held.entries.iter().any(|e| e.path.contains("jdbc table")),
        "{:?}",
        held.entries
    );
}

#[test]
fn an_ipv6_host_is_bracketed_in_the_place_the_policy_is_asked_about() {
    let target = Target {
        host: "2001:DB8::1".to_owned(),
        port: 5432,
        database: Some("d".to_owned()),
        user: "u".to_owned(),
        password: None,
        settings: Vec::new(),
        ssl_mode: SslMode::Disable,
        roots: Vec::new(),
        system_roots: false,
        scram_only: false,
        max_message: MAX_MESSAGE,
        timeout: std::time::Duration::from_secs(1),
    };
    assert_eq!(place(&target), "postgresql://[2001:db8::1]:5432/d");
}

#[test]
fn only_the_process_user_borrows_its_name() {
    assert!(is_local_user(&Principal::local_user()));
    assert!(!is_local_user(&Principal::new("ana", PrincipalKind::User)));
    assert_eq!(os_user(false), "");
}

#[test]
#[ignore = "needs KRISHIV_TEST_POSTGRES_URL, an empty PostgreSQL server"]
fn a_jdbc_scan_is_not_dealt_to_a_distributed_stage() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let url = std::env::var("KRISHIV_TEST_POSTGRES_URL").unwrap();
    let df = session()
        .read()
        .format("jdbc")
        .option("url", &url)
        .option("query", "SELECT 1 AS a")
        .load(Vec::<String>::new());
    let analysis = rt.block_on(df.analysis()).unwrap();
    let (_, physical) = rt
        .block_on(df.session.physical(&analysis.analyzed, &analysis.env))
        .unwrap();
    let error = analysis
        .env
        .catalog
        .task_specs(&physical, 2, 2)
        .unwrap_err();
    assert!(
        error.to_string().contains("distributed JDBC scan"),
        "{error}"
    );
}

#[test]
fn the_address_rule_does_not_depend_on_the_hosts_name() {
    use krishiv_io::egress::{PrivateAddresses, ProviderEndpoints};

    // The names the policy pins to an address of the machine's provider or of the machine itself.
    let pinned = |name: &str| match name {
        "IDENTITY_ENDPOINT" => Some("http://identity.internal:42356/token".to_owned()),
        _ => None,
    };
    let policy = EgressPolicy::new(
        PrivateAddresses::Deny,
        Vec::new(),
        ProviderEndpoints::from_env(pinned),
    );
    let by_name = policy.scope(std::iter::empty::<&str>());
    let allowed = address_rule(&policy);
    for (host, address) in [
        ("metadata.google.internal", "169.254.169.254"),
        ("identity.internal", "127.0.0.1"),
    ] {
        let address = address.parse().unwrap();
        assert!(by_name.permits(Some(host), address), "{host}");
        assert!(!allowed(address), "{host}");
    }
    assert!(allowed("8.8.8.8".parse().unwrap()));
}
