// SPDX-License-Identifier: Apache-2.0
use super::*;

fn read(raw: &str) -> PlatformTagRequest {
    PlatformTagRequest::from_headers([raw.as_bytes()])
}

fn space(id: &str) -> PlatformTagRequest {
    PlatformTagRequest::Tag(PlatformTags::space(id).expect("a tag"))
}

#[test]
fn a_header_names_one_space() {
    assert_eq!(read("space_id=sales"), space("sales"));
    assert_eq!(read("space_id=sales%20%C3%A9u%2Cx"), space("sales éu,x"));
    let id = "x".repeat(256);
    assert_eq!(read(&format!("space_id={id}")), space(&id));
    assert_eq!(
        PlatformTagRequest::from_headers([]),
        PlatformTagRequest::None
    );
}

#[test]
fn anything_else_is_malformed() {
    let too_long = format!("space_id={}", "x".repeat(257));
    for raw in [
        "",
        "space_id",
        "space_id=",
        "=sales",
        "org_id=7",
        "SPACE_ID=sales",
        " space_id=sales",
        "space_id =sales",
        "space_id= sales",
        "space_id=sales ",
        "space_id=%20sales",
        "space_id=sales%20",
        "space_id=a,space_id=b",
        "space_id=a%2",
        "space_id=a%zz",
        "space_id=a%+1",
        "space_id=%ff",
        "space_id=a%0Ab",
        "space_id=a%E2%80%8Bb",
        "space_id=é",
        &too_long,
    ] {
        assert_eq!(read(raw), PlatformTagRequest::Malformed, "{raw:?}");
    }
    assert_eq!(
        PlatformTagRequest::from_headers([&b"space_id=\xff"[..]]),
        PlatformTagRequest::Malformed
    );
    let twice = [&b"space_id=a"[..], &b"space_id=a"[..]];
    assert_eq!(
        PlatformTagRequest::from_headers(twice),
        PlatformTagRequest::Malformed
    );
}

#[test]
fn the_audit_key_is_never_the_callers_text() {
    assert_eq!(read("evil=1").audit_key(), Some("unknown"));
    assert_eq!(read("space_id=secret").audit_key(), Some("space_id"));
    assert_eq!(PlatformTagRequest::None.audit_key(), None);
}

#[test]
fn the_prefix_is_reserved_in_any_case() {
    for name in [
        "krishiv.platform.space_id",
        "  KRISHIV.Platform.x",
        "krishiv.platform.",
    ] {
        assert!(is_platform_reserved(name), "{name}");
    }
    for name in ["krishiv.platform", "krishiv.platforms.x", "é", "", "team"] {
        assert!(!is_platform_reserved(name), "{name}");
    }
}

#[test]
fn a_principals_list_holds_known_keys_only() {
    assert_eq!(
        parse_keys(" space_id , space_id"),
        Ok(vec!["space_id".to_owned()])
    );
    assert_eq!(parse_keys(""), Ok(Vec::new()));
    assert_eq!(parse_keys("space_id,org_id"), Err("org_id".to_owned()));
}
