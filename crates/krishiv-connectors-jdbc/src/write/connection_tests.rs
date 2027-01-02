// SPDX-License-Identifier: Apache-2.0
use std::time::Duration;

use super::{PropertyError, place, root_file, target};
use crate::url::{Properties, SslMode, resolve};

fn props(url: &str, given: &[(&str, &str)]) -> Properties {
    let given = given
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    resolve(url, &given, "os").unwrap()
}

#[test]
fn a_url_and_its_options_become_a_target() {
    let props = props(
        "jdbc:postgresql://DB.example:5433/sales?currentSchema=a,b",
        &[("user", "u"), ("password", "secret")],
    );
    let target = target(&props, Vec::new()).unwrap();
    assert_eq!((target.host.as_str(), target.port), ("DB.example", 5433));
    assert_eq!(target.database.as_deref(), Some("sales"));
    assert_eq!(target.user, "u");
    assert_eq!(target.password.as_deref(), Some("secret"));
    assert_eq!(
        target.settings,
        [("search_path".to_owned(), "a,b".to_owned())]
    );
    assert_eq!(target.ssl_mode, SslMode::Prefer);
    assert_eq!(target.timeout, Duration::from_secs(30));
    assert_eq!(place(&props).unwrap(), "postgresql://db.example:5433/sales");
}

#[test]
fn a_place_holds_no_secret_and_escapes_the_database() {
    let props = props("jdbc:postgresql://h/a%2F..%2Fb?user=u&password=secret", &[]);
    assert_eq!(place(&props).unwrap(), "postgresql://h:5432/a%2F%2E%2E%2Fb");
}

#[test]
fn what_is_not_honoured_is_refused_by_name() {
    let refused = |url: &str| target(&props(url, &[]), Vec::new()).unwrap_err();
    for name in ["stringtype=unspecified", "options=-c%20a=b", "sslcert=x"] {
        let expected = name.split('=').next().unwrap().to_owned();
        assert_eq!(
            refused(&format!("jdbc:postgresql://h/d?{name}")),
            PropertyError::Unsupported(expected)
        );
    }
    assert_eq!(refused("jdbc:postgresql://a,b/d"), PropertyError::HostList);
    assert_eq!(
        refused("jdbc:postgresql://h/d?sslmode=maybe"),
        PropertyError::Invalid("sslmode")
    );
    assert_eq!(
        refused("jdbc:postgresql://h/d?connectTimeout=-1"),
        PropertyError::Invalid("connectTimeout")
    );
    assert_eq!(
        refused("jdbc:postgresql://u@h/d"),
        PropertyError::Invalid("PGHOST")
    );
}

#[test]
fn login_timeout_is_the_whole_limit() {
    let limit = |url: &str| target(&props(url, &[]), Vec::new()).unwrap().timeout;
    assert_eq!(
        limit("jdbc:postgresql://h/d?loginTimeout=7&connectTimeout=90"),
        Duration::from_secs(7)
    );
    assert_eq!(
        limit("jdbc:postgresql://h/d?connectTimeout=0"),
        Duration::from_secs(300)
    );
}

#[test]
fn the_root_file_counts_only_when_the_certificate_is_checked() {
    let url = |mode: &str| format!("jdbc:postgresql://h/d?sslrootcert=/r.pem&sslmode={mode}");
    let trusts_machine = |url: &str| target(&props(url, &[]), Vec::new()).unwrap().system_roots;
    assert!(!trusts_machine(&url("verify-full")));
    assert!(trusts_machine("jdbc:postgresql://h/d?sslmode=verify-full"));
    assert!(trusts_machine("jdbc:postgresql://h/d?ssl=true"));
    assert_eq!(root_file(&props(&url("require"), &[])), None);
    assert_eq!(root_file(&props(&url("verify-full"), &[])), Some("/r.pem"));
}
