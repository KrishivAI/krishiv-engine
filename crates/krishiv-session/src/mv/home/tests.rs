// SPDX-License-Identifier: Apache-2.0
//! Versions of a view's table in the two formats.

use super::*;
use crate::mv::store::{ENTRY_FORMAT_VERSION, MvDefinition, MvOwner, MvState};

fn entry(format: MvFormat) -> MvEntry {
    MvEntry {
        entry_format_version: ENTRY_FORMAT_VERSION,
        id: "i".to_owned(),
        name: vec!["c".to_owned(), "s".to_owned(), "v".to_owned()],
        owner: MvOwner {
            name: "ann".to_owned(),
            tenant: None,
            service: false,
        },
        definition: MvDefinition {
            query: "SELECT 1".to_owned(),
            current_catalog: String::new(),
            current_namespace: Vec::new(),
            primary_key: Vec::new(),
            every: None,
            incremental: "AUTO".to_owned(),
        },
        storage: MvStorage::Lake {
            format,
            location: "file:///lake/v".to_owned(),
            table_ident: None,
        },
        table_id: Some("t".to_owned()),
        state: MvState::default(),
    }
}

#[test]
fn a_recorded_version_reads_back_as_the_same_version_of_its_format() {
    for format in [MvFormat::Delta, MvFormat::Iceberg] {
        let entry = entry(format);
        let version = table_version(&entry, 7).unwrap();
        assert_eq!(recorded_version(&version).unwrap(), 7);
        assert_eq!(
            matches!(version, TableVersion::Delta { version: 7 }),
            format == MvFormat::Delta
        );
    }
    let TableVersion::Iceberg {
        table_uuid,
        ref_name,
        ..
    } = table_version(&entry(MvFormat::Iceberg), 7).unwrap()
    else {
        panic!("another format");
    };
    assert_eq!(
        (table_uuid.as_str(), ref_name.as_str()),
        ("t", "main"),
        "the version names the recorded table"
    );
}

#[test]
fn versions_no_table_of_the_format_has_are_errors() {
    assert!(table_version(&entry(MvFormat::Delta), -1).is_err());
    assert!(recorded_version(&TableVersion::Absent).is_err());
    let mut without = entry(MvFormat::Iceberg);
    without.table_id = None;
    assert!(table_version(&without, 7).is_err());
}

#[test]
fn a_smaller_snapshot_id_can_be_the_newer_one_and_a_smaller_delta_version_cannot() {
    let (delta, iceberg) = (entry(MvFormat::Delta), entry(MvFormat::Iceberg));
    for (found, recorded, in_delta, in_iceberg) in [
        (5, None, true, true),
        (5, Some(5), false, false),
        (6, Some(5), true, true),
        (4, Some(5), false, true),
    ] {
        assert_eq!(is_newer(&delta, found, recorded), in_delta, "{found}");
        assert_eq!(is_newer(&iceberg, found, recorded), in_iceberg, "{found}");
    }
}
