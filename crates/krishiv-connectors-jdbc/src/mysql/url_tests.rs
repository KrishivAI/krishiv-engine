// SPDX-License-Identifier: Apache-2.0
//! Tests of the MySQL URL reader. The rules are read from Connector/J 9.4.0's source.

use super::*;

fn given(options: &[(&str, &str)]) -> Properties {
    options
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

fn target(url: &str) -> Target {
    resolve(url, &given(&[])).expect(url)
}

fn error(url: &str) -> UrlError {
    resolve(url, &given(&[])).expect_err(url)
}

#[test]
fn a_plain_url_names_host_port_and_database() {
    let read = target("jdbc:mysql://db.example:3307/shop");
    assert_eq!((read.host.as_str(), read.port), ("db.example", 3307));
    assert_eq!(read.database.as_deref(), Some("shop"));
    assert_eq!(read.ssl_mode, SslMode::Unchecked);
    assert!(read.strict);
}

#[test]
fn what_is_left_out_has_connector_js_defaults() {
    for url in [
        "jdbc:mysql:",
        "jdbc:mysql://",
        "jdbc:mysql:///",
        "JDBC:MySQL://:3306",
    ] {
        let read = target(url);
        assert_eq!(
            (read.host.as_str(), read.port),
            ("localhost", 3306),
            "{url}"
        );
        assert_eq!(read.database, None, "{url}");
    }
}

#[test]
fn options_win_over_the_query_whatever_their_case() {
    let read = resolve(
        "jdbc:mysql://h/d?user=url&SSLMODE=VERIFY_CA&connectTimeout=5",
        &given(&[
            ("user", "option"),
            ("sslMode", "VERIFY_IDENTITY"),
            ("password", "p"),
        ]),
    )
    .expect("resolves");
    assert_eq!(read.user, "option");
    assert_eq!(read.ssl_mode, SslMode::VerifyIdentity);
    assert_eq!(read.connect_timeout, Some(Duration::from_millis(5)));
}

#[test]
fn the_address_wins_over_options() {
    let read = resolve(
        "jdbc:mysql://me:s%40t@h:1/d",
        &given(&[
            ("user", "o"),
            ("password", "o"),
            ("host", "o"),
            ("port", "9"),
        ]),
    )
    .expect("resolves");
    assert_eq!((read.host.as_str(), read.port), ("h", 1));
    assert_eq!(
        (read.user.as_str(), read.password.as_deref()),
        ("me", Some("s@t"))
    );
}

#[test]
fn an_ipv6_address_loses_its_brackets() {
    let read = target("jdbc:mysql://[::1]:3307/d");
    assert_eq!((read.host.as_str(), read.port), ("::1", 3307));
    assert_eq!(target("jdbc:mysql://[::1]/d").port, 3306);
}

#[test]
fn several_hosts_are_refused() {
    for url in [
        "jdbc:mysql://a,b/d",
        "jdbc:mysql://address=(host=a)/d",
        "jdbc:mysql://(host=a,port=1)/d",
        "jdbc:mysql://u:p@[a:1,b:2]/d",
        "jdbc:mysql://[a]/d",
        "jdbc:mysql:loadbalance://a/d",
        "jdbc:mysql:replication://a/d",
    ] {
        assert_eq!(error(url), UrlError::Hosts, "{url}");
    }
}

#[test]
fn other_urls_are_not_accepted() {
    assert_eq!(error("jdbc:postgresql://h/d"), UrlError::NotAccepted);
    assert_eq!(error("jdbc:mysql+srv://h/d"), UrlError::NotAccepted);
}

#[test]
fn malformed_urls_are_refused() {
    for url in ["jdbc:mysql:db", "jdbc:mysql://h/%zz", "jdbc:mysql://h/d?=v"] {
        assert_eq!(error(url), UrlError::Malformed, "{url}");
    }
    for port in ["0", "65536", "x"] {
        let url = format!("jdbc:mysql://h:{port}/d");
        assert_eq!(error(&url), UrlError::Invalid("port"), "{url}");
    }
    assert_eq!(error("jdbc:mysql://a%2Fb/d"), UrlError::Invalid("host"));
}

#[test]
fn the_older_tls_switches_still_count() {
    let mode = |query: &str| {
        resolve(&format!("jdbc:mysql://h/d?{query}"), &given(&[])).map(|read| read.ssl_mode)
    };
    assert_eq!(mode("useSSL=false"), Ok(SslMode::Disabled));
    assert_eq!(mode("useSSL=true"), Ok(SslMode::Unchecked));
    assert_eq!(mode("verifyServerCertificate=true"), Ok(SslMode::VerifyCa));
    assert_eq!(
        mode("useSSL=false&requireSSL=true"),
        Err(UrlError::Invalid("useSSL"))
    );
    assert_eq!(mode("useSSL=maybe"), Err(UrlError::Invalid("useSSL")));
    assert_eq!(
        mode("sslMode=REQUIRED&useSSL=false"),
        Ok(SslMode::Unchecked)
    );
    assert_eq!(mode("sslMode=none"), Err(UrlError::Invalid("sslMode")));
}

#[test]
fn a_password_needs_tls_or_the_callers_word() {
    let read = |query: &str| {
        resolve(
            &format!("jdbc:mysql://h/d?sslMode=DISABLED{query}"),
            &given(&[("password", "p")]),
        )
    };
    assert_eq!(read(""), Err(UrlError::PlainPassword));
    assert!(read("&allowPublicKeyRetrieval=true").is_ok());
    // Nothing to steal.
    assert!(resolve("jdbc:mysql://h/d?sslMode=DISABLED", &given(&[])).is_ok());
}

#[test]
fn properties_that_change_the_outcome_are_refused_by_name() {
    assert_eq!(
        error("jdbc:mysql://h/d?sessionVariables=sql_mode=''"),
        UrlError::Unsupported("sessionVariables")
    );
    assert_eq!(
        error("jdbc:mysql://h/d?serverTimezone=UTC"),
        UrlError::Unsupported("connectionTimeZone")
    );
    assert!(resolve("jdbc:mysql://h/d?characterEncoding=UTF-8&x=1", &given(&[])).is_ok());
}

#[test]
fn neither_the_place_nor_debug_holds_a_secret() {
    let read = target("jdbc:mysql://me:hush@DB:3306/a%2Fb?connectionAttributes=k:hush");
    assert_eq!(read.place(), "mysql://db:3306/a%2Fb");
    assert!(!format!("{read:?}").contains("hush"));
}
