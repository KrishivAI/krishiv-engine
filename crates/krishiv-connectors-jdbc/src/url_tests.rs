// SPDX-License-Identifier: Apache-2.0
//! Every URL case recorded from Spark 4.2.0 and its pgjdbc driver (`testdata/url-spark-4.2.0.txt`).

use std::collections::BTreeMap;

use serde_json::Value;

use super::*;

const CASES: &str = include_str!("testdata/url-spark-4.2.0.txt");

/// The recorded value of `=ssl`, which the generator leaves out when parsing failed.
fn ssl(props: &Properties) -> String {
    match ssl_mode(props) {
        Ok(SslMode::Disable) => "DISABLE".to_owned(),
        Ok(SslMode::Allow) => "ALLOW".to_owned(),
        Ok(SslMode::Prefer) => "PREFER".to_owned(),
        Ok(SslMode::Require) => "REQUIRE".to_owned(),
        Ok(SslMode::VerifyCa) => "VERIFY_CA".to_owned(),
        Ok(SslMode::VerifyFull) => "VERIFY_FULL".to_owned(),
        // The error leaves the value out; pgjdbc's message has it.
        Err(UnknownSslMode) => format!(
            "! Invalid sslmode value: {}",
            props.get("sslmode").unwrap_or_default()
        ),
    }
}

#[test]
fn every_recorded_url_resolves_as_pgjdbc_does() {
    let mut wrong = Vec::new();
    for line in CASES.lines() {
        // `[url, options] {"ok": props} | {"ok": null} | {"err": [class, message]}`
        let mut parts = serde_json::Deserializer::from_str(line).into_iter::<Value>();
        let (input, outcome) = (parts.next(), parts.next());
        let (Some(Ok(input)), Some(Ok(outcome))) = (input, outcome) else {
            panic!("unreadable case: {line}");
        };
        let url = input[0].as_str().expect("url");
        let given: Properties =
            serde_json::from_value::<BTreeMap<String, String>>(input[1].clone())
                .expect("options")
                .into_iter()
                .collect();
        let got = resolve(url, &given, "osuser");
        let same = if outcome.get("err").is_some() {
            got == Err(UrlError::EmptyAddressList)
        } else if outcome["ok"].is_null() {
            // pgjdbc gives up on a URL naming an unknown service; this reader refuses `service` itself.
            got == Err(UrlError::NotAccepted)
                || got
                    .as_ref()
                    .is_ok_and(|p| unsupported(p) == Some("service"))
        } else {
            got.as_ref().is_ok_and(|props| {
                let mut recorded: BTreeMap<String, String> =
                    serde_json::from_value(outcome["ok"].clone()).expect("properties");
                let mode = recorded.remove("=ssl");
                let found: BTreeMap<_, _> = props
                    .iter()
                    .map(|(k, v)| (k.to_owned(), v.to_owned()))
                    .collect();
                found == recorded && mode.is_none_or(|mode| mode == ssl(props))
            })
        };
        if !same {
            wrong.push(format!("{line}\n    got {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_property_that_cannot_be_ignored_is_named() {
    let one = |name: &str, value: &str| -> Properties {
        [(name.to_owned(), value.to_owned())].into_iter().collect()
    };
    for (name, value) in [
        ("sslkey", "k"),
        ("sslfactory", "x.Y"),
        ("targetServerType", "primary"),
        ("gssEncMode", "REQUIRE"),
        ("sslNegotiation", "direct"),
        ("convertBooleanToNumeric", "true"),
    ] {
        assert_eq!(unsupported(&one(name, value)), Some(name));
    }
    for (name, value) in [
        ("sslfactory", "org.postgresql.ssl.LibPQFactory"),
        ("targetServerType", "any"),
        ("channelBinding", "prefer"),
        ("currentSchema", "s"),
    ] {
        assert_eq!(unsupported(&one(name, value)), None);
    }
}

#[test]
fn debug_output_holds_no_value() {
    let props = resolve(
        "jdbc:postgresql://h/d?password=hunter2",
        &Properties::default(),
        "u",
    )
    .expect("accepted");
    assert!(!format!("{props:?}").contains("hunter2"));
}
