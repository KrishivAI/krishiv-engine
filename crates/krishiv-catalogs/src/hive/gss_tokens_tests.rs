// SPDX-License-Identifier: Apache-2.0
#![expect(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    reason = "a failed step or a missing byte is the test's failure"
)]

use super::*;

fn channel(acceptor_key: bool) -> Channel {
    Channel {
        key: Key::new(18, vec![7; 32]).unwrap(),
        acceptor_key,
    }
}

#[test]
fn a_message_comes_back_signed_or_sealed() {
    for acceptor_key in [false, true] {
        let c = channel(acceptor_key);
        for seal in [false, true] {
            for data in [&b""[..], b"x", &[3; 1000]] {
                for from in [Side::Initiator, Side::Acceptor] {
                    let token = c.wrap(from, 9, data, seal).unwrap();
                    let got = c.unwrap(from, 9, &token).unwrap();
                    assert_eq!((got.data.as_slice(), got.sealed), (data, seal));
                    assert!(token.len() <= data.len() + SEALED_OVERHEAD);
                }
            }
        }
    }
}

#[test]
fn a_rotated_token_reads_the_same() {
    let c = channel(false);
    for seal in [false, true] {
        for by in [1_u16, 12, 28, 500] {
            let mut token = c.wrap(Side::Acceptor, 1, b"rotated", seal).unwrap();
            let length = token.len() - HEADER;
            token[HEADER..].rotate_right(usize::from(by) % length);
            token[6..8].copy_from_slice(&by.to_be_bytes());
            assert_eq!(
                c.unwrap(Side::Acceptor, 1, &token).unwrap().data,
                b"rotated"
            );
        }
    }
}

#[test]
fn any_changed_byte_is_refused() {
    let c = channel(false);
    for seal in [false, true] {
        let token = c.wrap(Side::Acceptor, 1, b"payload", seal).unwrap();
        for i in 0..token.len() {
            // The rotation is not signed (RFC 4121): changing it moves the body, which then fails.
            let mut changed = token.clone();
            changed[i] ^= 1;
            assert!(c.unwrap(Side::Acceptor, 1, &changed).is_err(), "byte {i}");
        }
        for cut in 0..token.len() {
            assert!(c.unwrap(Side::Acceptor, 1, &token[..cut]).is_err());
        }
    }
}

#[test]
fn a_repeated_reflected_or_foreign_message_is_refused() {
    let c = channel(false);
    for seal in [false, true] {
        let token = c.wrap(Side::Acceptor, 5, b"m", seal).unwrap();
        assert!(c.unwrap(Side::Acceptor, 6, &token).is_err());
        assert!(c.unwrap(Side::Acceptor, 4, &token).is_err());
        let ours = c.wrap(Side::Initiator, 5, b"m", seal).unwrap();
        assert!(c.unwrap(Side::Acceptor, 5, &ours).is_err());
        let other = channel(true).wrap(Side::Acceptor, 5, b"m", seal).unwrap();
        assert!(c.unwrap(Side::Acceptor, 5, &other).is_err());
    }
}

#[test]
fn a_key_has_a_known_type_and_its_length_and_is_not_shown() {
    assert!(Key::new(17, vec![1; 16]).is_ok());
    assert!(Key::new(18, vec![1; 16]).is_err());
    assert!(Key::new(19, vec![1; 16]).is_err());
    assert!(Key::new(23, vec![1; 16]).is_err());
    let key = Key::new(17, vec![77; 16]).unwrap();
    assert!(!format!("{key:?}").contains("77"));
    let fresh = key.fresh().unwrap();
    assert_eq!((fresh.kind(), fresh.bytes().len()), (17, 16));
    assert_ne!(fresh.bytes(), key.bytes());
}
