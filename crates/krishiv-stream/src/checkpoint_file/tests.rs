// SPDX-License-Identifier: Apache-2.0
//! Tests of the checkpoint file form: the checksum covers the header (S0 r28), the version error
//! is apart from damage (design D5), and a create is its own only with its own `writer` (D6).

use krishiv_common::error::ErrorClass;

use super::*;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Body {
    a: u32,
}

const W: WriterId = WriterId([7; 16]);

fn file(version: u16) -> Vec<u8> {
    encode("test", version, W, &Body { a: 7 }).unwrap_or_default()
}

/// Replaces the first `from` in the header line with `to`, keeping the body.
fn edit_header(bytes: &[u8], from: &str, to: &str) -> Vec<u8> {
    let newline = bytes.iter().position(|&b| b == b'\n').unwrap_or_default();
    let (head, body) = bytes.split_at(newline);
    let head = String::from_utf8_lossy(head).replacen(from, to, 1);
    let mut out = head.into_bytes();
    out.extend_from_slice(body);
    out
}

#[test]
fn round_trip_and_refusals() {
    let bytes = file(2);
    assert_eq!(
        decode::<Body>("test", 1..=2, &bytes),
        Ok((2, Body { a: 7 }))
    );
    assert!(matches!(
        decode::<Body>("other", 1..=2, &bytes),
        Err(CheckpointFileError::Kind { .. })
    ));
    let mut torn = bytes.clone();
    torn.pop();
    assert_eq!(
        decode::<Body>("test", 1..=2, &torn),
        Err(CheckpointFileError::Checksum("test"))
    );
    let mut flipped = bytes;
    if let Some(b) = flipped.iter_mut().rev().find(|b| **b == b'7') {
        *b = b'8';
    }
    assert_eq!(
        decode::<Body>("test", 1..=2, &flipped),
        Err(CheckpointFileError::Checksum("test"))
    );
    assert!(matches!(
        decode::<Body>("test", 1..=2, b"no newline"),
        Err(CheckpointFileError::Header(_))
    ));
}

/// D5: a version digit flipped in the header is damage (it falls back); an intact file of a newer
/// format is the hard version error, Spark's `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION`.
#[test]
fn a_flipped_version_is_damage_and_a_newer_one_is_the_version_error() {
    let flipped = edit_header(&file(1), "\"format_version\":1", "\"format_version\":3");
    let e = decode::<Body>("test", 1..=1, &flipped).err();
    assert_eq!(e, Some(CheckpointFileError::Checksum("test")));
    assert!(e.is_some_and(|e| e.is_corrupt()));

    let e = decode::<Body>("test", 1..=1, &file(3)).err();
    assert!(matches!(
        e,
        Some(CheckpointFileError::Version {
            found: 3,
            max: 1,
            ..
        })
    ));
    let Some(e) = e else { return };
    assert!(!e.is_corrupt());
    let k = KrishivError::from(e);
    assert_eq!(
        k.error_class(),
        ErrorClass::InvalidLogVersionMaxSupportedVersion
    );
    assert!(k.to_string().contains("v1"), "{k}");

    // The kind and the length are under the checksum too.
    let renamed = edit_header(&file(1), "\"kind\":\"test\"", "\"kind\":\"tess\"");
    assert_eq!(
        decode::<Body>("tess", 1..=1, &renamed),
        Err(CheckpointFileError::Checksum("tess"))
    );
}

/// Fable r1 P1: after a passing checksum the file was written as it reads, so another kind and a
/// body that does not decode are hard errors, not damage; only the header and the checksum are.
#[test]
fn only_a_bad_header_or_checksum_is_damage() {
    let kind = decode::<Body>("other", 1..=1, &file(1)).err();
    assert!(matches!(kind, Some(CheckpointFileError::Kind { .. })));
    assert!(kind.is_some_and(|e| !e.is_corrupt()));
    let body = encode("test", 1, W, &serde_json::json!({"b": 1})).unwrap_or_default();
    let e = decode::<Body>("test", 1..=1, &body).err();
    assert!(matches!(
        e,
        Some(CheckpointFileError::Body {
            written_by: None,
            ..
        })
    ));
    assert!(e.is_some_and(|e| !e.is_corrupt()));
    assert!(CheckpointFileError::Header(String::new()).is_corrupt());
    assert!(CheckpointFileError::Checksum("test").is_corrupt());
}

/// D6: the writer is in the header and under the checksum; a read-back is the writer's own create
/// only with identical bytes, so another generation writing the same body is a concurrent update.
#[test]
fn a_create_is_its_own_only_with_its_own_writer() {
    let mine = file(1);
    let theirs = encode("test", 1, WriterId([8; 16]), &Body { a: 7 }).unwrap_or_default();
    assert!(is_own_create(&mine, &mine));
    assert!(!is_own_create(&mine, &theirs));
    assert_eq!(
        decode::<Body>("test", 1..=1, &theirs),
        Ok((1, Body { a: 7 }))
    );
    let other_writer = edit_header(&mine, &"07".repeat(16), &"08".repeat(16));
    assert_eq!(
        decode::<Body>("test", 1..=1, &other_writer),
        Err(CheckpointFileError::Checksum("test"))
    );
    let bad_writer = edit_header(&mine, &"07".repeat(16), "zz");
    assert!(matches!(
        decode::<Body>("test", 1..=1, &bad_writer),
        Err(CheckpointFileError::Header(_))
    ));
    assert_ne!(WriterId::random(), WriterId::random());
    assert_eq!(
        concurrent_update("epochs/3.json").error_class(),
        ErrorClass::ConcurrentStreamLogUpdate
    );
}

/// The header's five fields and the digest's input are frozen for every format version (module
/// doc; Fable delta P2): a change here makes every older build fall back past the newer build's
/// files. A format change goes in the body under a higher `format_version`, never here.
#[test]
fn the_header_and_the_digest_are_frozen() {
    let bytes = encode("manifest", 3, W, &Body { a: 7 }).unwrap_or_default();
    assert_eq!(
        String::from_utf8_lossy(&bytes),
        concat!(
            r#"{"kind":"manifest","format_version":3,"length":7,"#,
            r#""writer":"07070707070707070707070707070707","crc32c":"c0e1ba65"}"#,
            "\n",
            r#"{"a":7}"#
        )
    );
    let (version, body) = decode::<Body>("manifest", 1..=3, &bytes).unwrap();
    assert_eq!((version, body), (3, Body { a: 7 }));
}

/// `unhex` takes two hex digits per byte, nothing else (`from_str_radix` alone would take `+f`).
#[test]
fn unhex_takes_hex_digits_only() {
    assert_eq!(&*super::unhex("00ff").unwrap(), &[0, 255]);
    for bad in ["+f", "0+", "-1", "0g", "f"] {
        assert!(super::unhex(bad).is_err(), "{bad}");
    }
}
