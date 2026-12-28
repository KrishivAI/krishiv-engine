// SPDX-License-Identifier: Apache-2.0
//! Tests of the SQL Server URL reader. The rules are read from mssql-jdbc 13.2.1's `Util.parseUrl`.

use super::*;

fn resolved(url: &str, options: &[(&str, &str)]) -> Result<Target, UrlError> {
    let given = options
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    resolve(url, &given)
}

fn target(url: &str) -> Target {
    resolved(url, &[]).expect(url)
}

fn error(url: &str) -> UrlError {
    resolved(url, &[]).expect_err(url)
}

#[test]
fn a_url_names_the_server_the_port_and_properties() {
    let read =
        target("jdbc:sqlserver:// db.example :1444;DatabaseName= shop ;userName=ann;password=p w;");
    assert_eq!((read.host.as_str(), read.port), ("db.example", 1444));
    assert_eq!(read.database.as_deref(), Some("shop"));
    assert_eq!((read.user.as_str(), read.password.as_str()), ("ann", "p w"));
    assert_eq!(read.encrypt, Encrypt::Verified);
    assert_eq!(read.login_timeout, Duration::from_secs(30));
    assert_eq!(read.socket_timeout, None);
    assert_eq!(read.place(), "sqlserver://db.example:1444/shop");
}

#[test]
fn the_server_may_be_a_property_or_left_out() {
    let read = target("jdbc:sqlserver://;serverName=db;portNumber=9");
    assert_eq!((read.host.as_str(), read.port), ("db", 9));
    let read = target("jdbc:sqlserver://");
    assert_eq!((read.host.as_str(), read.port), ("localhost", 1433));
}

#[test]
fn a_value_in_braces_keeps_its_blanks_and_separators() {
    let read = target("jdbc:sqlserver://db;password={ a;b=}}c } ;user=ann");
    assert_eq!(read.password, " a;b=}c ");
    assert_eq!(read.user, "ann");
}

#[test]
fn a_badly_formed_url_is_refused() {
    for url in [
        "jdbc:sqlserver://a=b;user=c",
        "jdbc:sqlserver://db;user",
        "jdbc:sqlserver://db;=c",
        "jdbc:sqlserver://db;password={abc",
        "jdbc:sqlserver://db;password=x{abc}",
        "jdbc:sqlserver://db;password={abc}x",
        "jdbc:sqlserver://[::1",
    ] {
        assert_eq!(error(url), UrlError::Malformed, "{url}");
    }
    assert_eq!(error("jdbc:SQLServer://db"), UrlError::NotAccepted);
}

#[test]
fn an_instance_needs_a_port() {
    assert_eq!(error("jdbc:sqlserver://db\\main"), UrlError::Instance);
    assert_eq!(target("jdbc:sqlserver://db\\main:1500").port, 1500);
}

#[test]
fn the_options_win_over_the_url() {
    let read = resolved(
        "jdbc:sqlserver://db;user=ann;encrypt=false",
        &[("USER", "bob"), ("Encrypt", "true"), ("dbtable", "t")],
    )
    .expect("accepted");
    assert_eq!(read.user, "bob");
    assert_eq!(read.encrypt, Encrypt::Verified);
}

#[test]
fn encryption_follows_both_properties() {
    for (text, encrypt) in [
        ("encrypt=no", Encrypt::SignIn),
        ("encrypt=false;trustServerCertificate=true", Encrypt::SignIn),
        ("trustServerCertificate=TRUE", Encrypt::Unchecked),
        ("encrypt=Mandatory", Encrypt::Verified),
    ] {
        assert_eq!(
            target(&format!("jdbc:sqlserver://db;{text}")).encrypt,
            encrypt
        );
    }
    assert_eq!(
        error("jdbc:sqlserver://db;encrypt=maybe"),
        UrlError::Invalid("encrypt")
    );
}

#[test]
fn what_is_not_followed_is_refused_unless_it_is_the_default() {
    assert_eq!(
        error("jdbc:sqlserver://db;integratedSecurity=true"),
        UrlError::Unsupported("integratedSecurity")
    );
    assert_eq!(
        error("jdbc:sqlserver://db;encrypt=strict"),
        UrlError::Unsupported("encrypt=strict")
    );
    target("jdbc:sqlserver://db;integratedSecurity=false;unknownName=1");
}

#[test]
fn a_host_that_could_pass_for_another_place_is_refused() {
    assert_eq!(
        error("jdbc:sqlserver://a/b"),
        UrlError::Invalid("serverName")
    );
}

#[test]
fn debug_shows_neither_user_nor_password() {
    let shown = format!(
        "{:?}",
        target("jdbc:sqlserver://db;user=ann;password=secret")
    );
    assert!(
        !shown.contains("ann") && !shown.contains("secret"),
        "{shown}"
    );
}

#[test]
fn a_query_timeout_option_is_the_writes_but_one_in_the_url_is_refused() {
    let url = "jdbc:sqlserver://h;databaseName=d";
    assert!(resolved(url, &[("queryTimeout", "30")]).is_ok());
    assert!(resolved("jdbc:sqlserver://h;queryTimeout=30", &[]).is_err());
}

#[test]
fn a_bracketed_ipv6_address_is_the_server() {
    for url in [
        "jdbc:sqlserver://[::1];user=u",
        "jdbc:sqlserver://[::1]:1433;user=u",
        "jdbc:sqlserver://;serverName=[::1];user=u",
    ] {
        assert_eq!(target(url).host, "::1", "{url}");
    }
    for url in [
        "jdbc:sqlserver://[db];user=u",
        "jdbc:sqlserver://[::1]x;user=u",
    ] {
        assert!(
            matches!(error(url), UrlError::Invalid(_) | UrlError::Malformed),
            "{url}"
        );
    }
}
