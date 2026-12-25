// SPDX-License-Identifier: Apache-2.0
//! Tests of the program role lists and the certificate classifier.

use super::*;

const TRUSTED: &str = "spiffe://acme/platformd/statements";
const CONFIRMED: &str = "spiffe://acme/krishiv-dataplane/platform-mcp";

fn roles() -> ProgramRoles {
    let mut roles = ProgramRoles::default();
    assert!(
        roles
            .apply("program.trustedRoles", " platformd/statements , ")
            .unwrap()
    );
    assert!(
        roles
            .apply("program.confirmedRoles", "krishiv-dataplane/platform-mcp")
            .unwrap()
    );
    roles
}

fn classify(uris: &[&str]) -> ProgramClass {
    let uris: Vec<String> = uris.iter().map(|&uri| uri.to_owned()).collect();
    roles().classify_uris(&uris, b"abc")
}

#[test]
fn the_role_decides_the_class_and_the_full_uri_is_the_name() {
    assert_eq!(
        classify(&[TRUSTED]),
        ProgramClass::Trusted(TRUSTED.to_owned())
    );
    let ProgramClass::Confirmed(program) = classify(&[CONFIRMED]) else {
        panic!("a confirmed role");
    };
    assert_eq!(program.name, CONFIRMED);
    // SHA-256 of "abc" (FIPS 180-2, appendix B.1).
    assert_eq!(
        program.sha256,
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn another_install_name_is_not_compared() {
    assert!(matches!(
        classify(&["spiffe://other/platformd/statements"]),
        ProgramClass::Trusted(_)
    ));
}

#[test]
fn anything_but_one_exact_listed_uri_is_refused() {
    for uris in [
        &[][..],
        &[TRUSTED, CONFIRMED],
        &[TRUSTED, "https://example.com"],
        &["spiffe://acme/platformd/other"],
        &["spiffe://acme/platformd"],
        &["spiffe://acme/platformd/statements/"],
        &["spiffe://acme/platformd/statements/x"],
        &["spiffe://acme/platformd/statements?x=1"],
        &["spiffe://acme/platformd/statements#x"],
        &["spiffe://acme/Platformd/statements"],
        &["SPIFFE://acme/platformd/statements"],
        &["spiffe:///platformd/statements"],
        &["spiffe://acme:443/platformd/statements"],
        &["spiffe://-acme/platformd/statements"],
        &["https://acme/platformd/statements"],
        &["platformd/statements"],
    ] {
        assert_eq!(classify(uris), ProgramClass::Refused, "{uris:?}");
    }
}

#[test]
fn an_unreadable_certificate_is_refused_only_when_a_list_is_set() {
    assert_eq!(roles().classify(b"not der"), ProgramClass::Refused);
    assert_eq!(
        ProgramRoles::default().classify(b"not der"),
        ProgramClass::Unset
    );
}

#[test]
fn labels_have_a_length_limit() {
    assert!(is_label(&"a".repeat(63)));
    assert!(!is_label(&"a".repeat(64)));
    assert!(!is_label(""));
}

#[test]
fn a_malformed_role_is_a_startup_error() {
    for raw in ["platformd", "a/b/c", "A/b", "/b", "a/", "a/b c", "a/-b"] {
        for key in ["program.trustedRoles", "program.confirmedRoles"] {
            let error = ProgramRoles::default().apply(key, raw).unwrap_err();
            assert!(error.to_string().contains(key), "{raw}: {error}");
        }
    }
    assert!(
        !ProgramRoles::default()
            .apply("program.other", "a/b")
            .unwrap()
    );
}

#[test]
fn the_lists_need_certificates_and_must_not_overlap() {
    assert!(ProgramRoles::default().validate(false).is_ok());
    assert!(roles().validate(true).is_ok());
    assert!(roles().validate(false).is_err());
    let mut both = roles();
    both.confirmed.insert("platformd/statements".to_owned());
    let error = both.validate(true).unwrap_err().to_string();
    assert!(error.contains("confirmedRoles"), "{error}");
}
