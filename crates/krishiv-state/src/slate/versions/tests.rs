// SPDX-License-Identifier: Apache-2.0
//! Tests of the version fields. Those of a whole snapshot are with the snapshot check.

use super::*;

#[test]
fn a_manifest_starts_with_its_version() {
    for version in MANIFEST_VERSIONS {
        assert_eq!(check_manifest(&version.to_be_bytes()), Ok(()));
    }
    let unknown = |version| {
        Err(Unknown {
            kind: "manifest",
            version,
        })
    };
    assert_eq!(check_manifest(&[0, 0, 9]), unknown(0));
    assert_eq!(check_manifest(&[0, 3, 0, 1]), unknown(3));
    assert_eq!(check_manifest(&[1, 2]), unknown(0x0102));
    // Too short for a version: damage, not an unknown version.
    assert_eq!(check_manifest(&[]), Ok(()));
    assert_eq!(check_manifest(&[7]), Ok(()));
}

#[test]
fn a_data_file_ends_with_its_version() {
    let file = |version: u16| {
        let mut bytes = vec![0xff; 20];
        bytes.extend(version.to_be_bytes());
        bytes
    };
    for version in FILE_VERSIONS {
        assert_eq!(check_file(&file(version), None), Ok(()));
    }
    let unknown = Unknown {
        kind: "data file",
        version: 3,
    };
    assert_eq!(check_file(&file(3), None), Err(unknown));
    // Shorter than the end of any file.
    assert_eq!(check_file(&[0, 3], None), Ok(()));
    assert_eq!(check_file(&[], None), Ok(()));
}
