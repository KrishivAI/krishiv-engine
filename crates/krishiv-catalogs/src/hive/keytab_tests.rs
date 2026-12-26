// SPDX-License-Identifier: Apache-2.0
//! Keytabs built field by field after MIT's format description; the container test reads one that `kadmin` wrote.

use super::{KeyType, KeytabError, key_of};

fn counted(bytes: &[u8]) -> Vec<u8> {
    let n = u16::try_from(bytes.len()).unwrap();
    [&n.to_be_bytes()[..], bytes].concat()
}

/// An entry of `names@EXAMPLE.TEST` with its size in front.
fn entry(
    names: &[&str],
    version: u8,
    long_version: Option<u32>,
    etype: u16,
    key: &[u8],
) -> Vec<u8> {
    let mut e = u16::try_from(names.len()).unwrap().to_be_bytes().to_vec();
    e.extend(counted(b"EXAMPLE.TEST"));
    for n in names {
        e.extend(counted(n.as_bytes()));
    }
    e.extend([0, 0, 0, 1, 0, 0, 0, 0, version]);
    e.extend(etype.to_be_bytes());
    e.extend(counted(key));
    e.extend(long_version.iter().flat_map(|v| v.to_be_bytes()));
    let size = i32::try_from(e.len()).unwrap();
    [&size.to_be_bytes()[..], &e].concat()
}

fn file(entries: &[Vec<u8>]) -> Vec<u8> {
    [&[5, 2][..], &entries.concat()].concat()
}

const HIVE: &str = "hive/hms.example.test@EXAMPLE.TEST";
const NAMES: [&str; 2] = ["hive", "hms.example.test"];

#[test]
fn the_newest_version_wins_and_then_the_strongest_type() {
    let f = file(&[
        entry(&NAMES, 1, None, 18, &[1; 32]),
        entry(&NAMES, 2, None, 17, &[2; 16]),
        entry(&NAMES, 2, None, 18, &[3; 32]),
        entry(&["other"], 9, None, 18, &[4; 32]),
    ]);
    let k = key_of(&f, HIVE, |_| true).unwrap();
    assert_eq!(
        (k.version, k.key_type, k.key),
        (2, KeyType::Aes256Sha1, vec![3; 32])
    );
    let weaker = key_of(&f, HIVE, |t| t == KeyType::Aes128Sha1).unwrap();
    assert_eq!(weaker.key, vec![2; 16]);
}

#[test]
fn a_long_version_replaces_the_short_one_unless_it_is_zero() {
    let f = file(&[entry(&NAMES, 1, Some(257), 18, &[1; 32])]);
    assert_eq!(key_of(&f, HIVE, |_| true).unwrap().version, 257);
    let f = file(&[entry(&NAMES, 7, Some(0), 18, &[1; 32])]);
    assert_eq!(key_of(&f, HIVE, |_| true).unwrap().version, 7);
}

#[test]
fn holes_and_old_ciphers_are_skipped() {
    let hole = [&(-6_i32).to_be_bytes()[..], &[0xff; 6]].concat();
    let rc4 = entry(&NAMES, 3, None, 23, &[9; 16]);
    let f = file(&[
        hole.clone(),
        rc4.clone(),
        entry(&NAMES, 1, None, 18, &[1; 32]),
    ]);
    assert_eq!(key_of(&f, HIVE, |_| true).unwrap().version, 1);
    assert_eq!(
        key_of(&file(&[hole, rc4]), HIVE, |_| true),
        Err(KeytabError::NoKey)
    );
}

#[test]
fn a_file_cut_off_anywhere_is_malformed_and_never_a_panic() {
    let f = file(&[entry(&NAMES, 1, None, 18, &[1; 32])]);
    for n in 0..f.len() {
        let expected = if n == 2 {
            KeytabError::NoKey
        } else {
            KeytabError::Malformed
        };
        assert_eq!(key_of(&f[..n], HIVE, |_| true), Err(expected), "{n} bytes");
    }
    let short_key = file(&[entry(&NAMES, 1, None, 18, &[1; 16])]);
    assert_eq!(
        key_of(&short_key, HIVE, |_| true),
        Err(KeytabError::Malformed)
    );
    let least = [&[5, 2][..], &i32::MIN.to_be_bytes()].concat();
    assert_eq!(key_of(&least, HIVE, |_| true), Err(KeytabError::Malformed));
}

#[test]
fn debug_does_not_show_the_key() {
    let f = file(&[entry(&NAMES, 1, None, 18, &[0xab; 32])]);
    let shown = format!("{:?}", key_of(&f, HIVE, |_| true).unwrap());
    assert!(shown.contains(HIVE) && !shown.contains("171"), "{shown}");
}
