// SPDX-License-Identifier: Apache-2.0
use super::*;

fn answer(number: u32, state: &str) -> ServerError {
    ServerError::new("no".to_owned(), Some(state.to_owned()), Some(number), "no")
}

#[test]
fn only_a_rollback_of_the_server_makes_a_failed_commit_known() {
    assert!(rolled_back(&answer(1213, "40001")));
    assert!(rolled_back(&answer(3101, "HY000")));
    assert!(!rolled_back(&answer(1180, "HY000")));
    assert!(!rolled_back(&answer(1053, "08S01")));
    assert!(!rolled_back(&answer(1, "40003")));
    assert!(!rolled_back(&ServerError::new(
        "gone".to_owned(),
        None,
        None,
        "gone"
    )));
}

#[test]
fn numbers_are_sent_as_the_text_that_reads_back_the_same() {
    let sent = |p: &Parameter<'_>| value(p).ok();
    assert_eq!(
        sent(&Parameter::Float(0.1)),
        Some(Value::Bytes(b"0.1".to_vec()))
    );
    assert_eq!(
        sent(&Parameter::Double(1.0)),
        Some(Value::Bytes(b"1.0".to_vec()))
    );
    assert_eq!(sent(&Parameter::Boolean(true)), Some(Value::Int(1)));
    assert_eq!(sent(&Parameter::Null), Some(Value::NULL));
    let error = value(&Parameter::Double(f64::NAN)).map_err(|e| e.to_string());
    assert!(error.is_err_and(|e| e.contains("NaN")));
}

#[test]
fn strict_mode_is_added_once() {
    assert_eq!(strict_mode("").as_deref(), Some("STRICT_TRANS_TABLES"));
    assert_eq!(
        strict_mode("ANSI_QUOTES").as_deref(),
        Some("ANSI_QUOTES,STRICT_TRANS_TABLES")
    );
    assert_eq!(strict_mode("NO_ZERO_DATE,STRICT_TRANS_TABLES"), None);
}

#[test]
fn an_error_that_could_carry_a_packet_or_a_value_does_not_show_it() {
    let error = failed(Error::Driver(DriverError::UnexpectedPacket {
        payload: b"hunter2".to_vec(),
    }));
    assert!(!format!("{error} {error:?}").contains("hunter2"));
    assert_eq!(error.state(), None);
}

#[test]
fn the_driver_dials_only_the_given_address_and_never_a_socket() {
    let target = crate::mysql::url::resolve(
        "jdbc:mysql://db.example/shop?user=u&password=p",
        &crate::url::Properties::default(),
    );
    let Ok(target) = target else {
        panic!("the URL is right");
    };
    let address = IpAddr::from([192, 0, 2, 7]);
    let opts = options(&target, address, &[], 4096);
    assert_eq!(opts.resolved_ips().as_deref(), Some(&[address][..]));
    assert!(!opts.prefer_socket());
    assert!(!opts.enable_cleartext_plugin());
    assert!(opts.local_infile_handler().is_none());
    assert_eq!(opts.ip_or_hostname(), "db.example");
    assert!(
        opts.ssl_opts()
            .is_some_and(mysql_async::SslOpts::accept_invalid_certs)
    );
}
