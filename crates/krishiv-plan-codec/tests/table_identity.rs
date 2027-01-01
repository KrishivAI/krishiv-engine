// SPDX-License-Identifier: Apache-2.0
//! The identity of the table a scan reads or a write changes (feature `table_identity`, design 0.4-scan-version):
//! what a reader without the feature does, what every identity keeps over the wire, the damaged plans both sides
//! refuse, and the locations that never enter a plan.
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

#[path = "common/inventory.rs"]
mod inventory;

use std::sync::Arc;

use krishiv_common::secret::{OptionValue, SecretUrl, SecretValue};
use krishiv_exec::physical::{PhysNode, PhysicalPlan, ScanNode};
use krishiv_plan::{ReadSource, TableFormatIdentity, TableIdentity, TableStorage, TableVersion};
use krishiv_plan_codec::features::{Construct, feature_of};
use krishiv_plan_codec::proto as pb;
use krishiv_plan_codec::{
    CodecError, Feature, FeatureKind, Limits, ReaderFeatures, decode, decode_with, encode,
    to_message,
};
use prost::Message as _;

use inventory::{
    ICEBERG_UUID, cases, delta_identity, file_scan, iceberg_identity, identified_scan, plan_of,
};

/// The inventory cases that hold an identity.
const IDENTIFIED: [&str; 7] = [
    "identity_delta",
    "identity_iceberg_branch",
    "identity_iceberg_no_snapshot",
    "identity_iceberg_no_uuid",
    "identity_iceberg_snapshot",
    "identity_merge",
    "identity_vended",
];

fn case(name: &str) -> PhysicalPlan {
    let found = cases().into_iter().find(|(n, _)| n == name);
    found.unwrap().1
}

fn message(name: &str) -> pb::PhysicalPlan {
    to_message(&case(name)).unwrap()
}

/// Decoding `m` fails with exactly `text`.
#[track_caller]
fn corrupt(m: &pb::PhysicalPlan, text: &str) {
    match decode(&m.encode_to_vec()) {
        Err(CodecError::Corrupt(msg)) => assert_eq!(msg, text),
        other => panic!("expected corrupt `{text}`, got {other:?}"),
    }
}

/// Decoding `m` succeeds and keeps every identity and base as `m` has it.
#[track_caller]
fn accepted(m: &pb::PhysicalPlan) {
    let plan = decode(&m.encode_to_vec()).unwrap();
    assert_eq!(&to_message(&plan).unwrap(), m);
}

/// The only scan of `m`.
fn scan_of(m: &mut pb::PhysicalPlan) -> &mut pb::ScanNode {
    let mut scans = m.nodes.iter_mut().filter_map(|n| match &mut n.kind {
        Some(pb::node::Kind::Scan(s)) => Some(s),
        _ => None,
    });
    let scan = scans.next().unwrap();
    assert!(scans.next().is_none(), "one scan");
    scan
}

/// The table `m` writes.
fn target_of(m: &mut pb::PhysicalPlan) -> &mut pb::TableRef {
    let target = m.nodes.iter_mut().find_map(|n| match &mut n.kind {
        Some(pb::node::Kind::TableWrite(t)) => t.table.as_mut(),
        _ => None,
    });
    target.unwrap()
}

/// The table UUID in the pinned base of the write of `m`.
fn base_uuid(m: &mut pb::PhysicalPlan) -> &mut String {
    let base = m.nodes.iter_mut().find_map(|n| match &mut n.kind {
        Some(pb::node::Kind::TableWrite(t)) => match t.request.as_mut() {
            Some(pb::table_write_node::Request::RowLevel(r)) => r.base.as_mut(),
            Some(pb::table_write_node::Request::Write(w)) => w.base.as_mut(),
            None => None,
        },
        _ => None,
    });
    match base.unwrap().version.as_mut().unwrap() {
        pb::table_base::Version::Iceberg(v) => &mut v.table_uuid,
        pb::table_base::Version::Delta(d) => panic!("{d:?}"),
    }
}

fn iceberg(identity: &mut Option<pb::TableIdentity>) -> &mut pb::IcebergIdentity {
    match identity.as_mut().unwrap().format.as_mut().unwrap() {
        pb::table_identity::Format::Iceberg(i) => i,
        pb::table_identity::Format::Delta(d) => panic!("{d:?}"),
    }
}

fn delta(identity: &mut Option<pb::TableIdentity>) -> &mut pb::DeltaIdentity {
    match identity.as_mut().unwrap().format.as_mut().unwrap() {
        pb::table_identity::Format::Delta(d) => d,
        pb::table_identity::Format::Iceberg(i) => panic!("{i:?}"),
    }
}

fn plain(s: &str) -> OptionValue {
    OptionValue::Plain(s.to_owned())
}

#[test]
fn an_identity_needs_its_feature() {
    assert_eq!(Feature::TableIdentity.kind(), FeatureKind::Semantic);
    assert_eq!(
        feature_of(Construct::TableIdentity),
        Some(Feature::TableIdentity)
    );
    let older = ReaderFeatures::only(
        Feature::ALL
            .iter()
            .copied()
            .filter(|f| *f != Feature::TableIdentity),
    );
    for (name, plan) in cases() {
        let listed = to_message(&plan)
            .unwrap()
            .features
            .contains(&"table_identity".to_owned());
        assert_eq!(listed, IDENTIFIED.contains(&name.as_str()), "{name}");
        if listed {
            let bytes = encode(&plan).unwrap();
            assert_eq!(
                decode_with(&bytes, &Limits::default(), &older).unwrap_err(),
                CodecError::UnsupportedFeatures {
                    missing: vec!["table_identity".to_owned()]
                },
                "{name}"
            );
            assert_eq!(decode(&bytes).unwrap(), plan, "{name}");
        }
    }
}

#[test]
fn an_identity_the_header_does_not_list_is_corrupt() {
    for name in IDENTIFIED {
        let mut m = message(name);
        m.features.retain(|f| f != "table_identity");
        corrupt(
            &m,
            "the feature header does not match the plan's constructs",
        );
    }
}

/// Every combination of the values an identity can hold comes back as it was, read by name and by path.
#[test]
fn every_identity_round_trips() {
    let locations = [
        plain("s3://b/t"),
        plain("/data/t"),
        // Without a scheme these are characters of a name.
        plain("/data/what?/t#1"),
        plain("file:///data/a b/t"),
        OptionValue::reference("prod", "location"),
    ];
    let mut formats = Vec::new();
    for location in &locations {
        for uuid in [
            None,
            Some(ICEBERG_UUID.to_owned()),
            Some(ICEBERG_UUID.to_uppercase()),
        ] {
            for ref_name in [None, Some("main"), Some("prüfung/1")] {
                formats.push(TableFormatIdentity::Iceberg {
                    table_uuid: uuid.clone(),
                    ref_name: ref_name.map(str::to_owned),
                    metadata_file: location.clone(),
                });
            }
        }
        for metadata_id in ["a1b2c3", "not a uuid"] {
            formats.push(TableFormatIdentity::Delta {
                metadata_id: metadata_id.to_owned(),
                root: location.clone(),
            });
        }
    }
    let mut tried = 0;
    for format in formats {
        let (name, needs_version) = match &format {
            TableFormatIdentity::Iceberg { ref_name, .. } => ("iceberg", ref_name.is_none()),
            _ => ("delta", true),
        };
        for version in [None, Some(0), Some(i64::MAX)] {
            if version.is_none() && needs_version {
                continue;
            }
            for storage in [TableStorage::Node, TableStorage::Vended] {
                let by_name = identified_scan(TableIdentity::new(format.clone(), storage), version);
                let mut by_path = by_name.clone();
                by_path.scan.source = path_source(name);
                for node in [by_name, by_path] {
                    let plan = plan_of(PhysNode::Scan(node));
                    assert_eq!(decode(&encode(&plan).unwrap()).unwrap(), plan);
                    tried += 1;
                }
            }
        }
    }
    // Iceberg: 5 locations, 3 UUIDs, a ref with 3 versions twice and none with 2; Delta: 5, 2, 2.
    assert_eq!(tried, (5 * 3 * (2 * 3 + 2) + 5 * 2 * 2) * 2 * 2);
}

/// The source of a read by path of a `format` table.
fn path_source(format: &str) -> ReadSource {
    let mut source = file_scan().scan.source;
    match &mut source {
        ReadSource::Files { format: f, .. } => format.clone_into(f),
        other => panic!("{other:?}"),
    }
    source
}

#[test]
fn a_damaged_identity_is_corrupt() {
    type Damage = fn(&mut pb::ScanNode);
    let damages: [(&str, Damage, &str); 17] = [
        (
            "identity_delta",
            |s| s.identity.as_mut().unwrap().format = None,
            "a table identity's format is missing",
        ),
        (
            "identity_delta",
            |s| s.identity.as_mut().unwrap().storage = 0,
            "a table identity without its storage",
        ),
        (
            "identity_delta",
            |s| s.identity.as_mut().unwrap().storage = 99,
            "an unknown table storage",
        ),
        (
            "identity_delta",
            |s| s.version = None,
            "a table identity: a Delta table without a version",
        ),
        (
            "identity_delta",
            |s| delta(&mut s.identity).metadata_id.clear(),
            "a table identity: an empty `metadata_id`",
        ),
        (
            "identity_delta",
            |s| delta(&mut s.identity).root = None,
            "a table identity's root is missing",
        ),
        (
            "identity_delta",
            |s| delta(&mut s.identity).root = Some(wire("")),
            "a table identity: an empty `root`",
        ),
        (
            "identity_iceberg_snapshot",
            |s| s.version = None,
            "a table identity: neither a version nor a `ref_name`",
        ),
        (
            "identity_iceberg_branch",
            |s| iceberg(&mut s.identity).ref_name = Some(String::new()),
            "a table identity: an empty `ref_name`",
        ),
        (
            "identity_iceberg_branch",
            |s| iceberg(&mut s.identity).metadata_file = None,
            "a table identity's metadata file is missing",
        ),
        (
            "identity_iceberg_branch",
            |s| iceberg(&mut s.identity).metadata_file = Some(wire("")),
            "a table identity: an empty `metadata_file`",
        ),
        (
            "identity_iceberg_branch",
            |s| iceberg(&mut s.identity).metadata_file = Some(wire("s3://u:pw@b/t")),
            "a table identity: a location with credentials in it",
        ),
        (
            "identity_iceberg_branch",
            |s| iceberg(&mut s.identity).metadata_file = Some(wire("s3://b/t?v=1")),
            "a table identity: a location with a query string or fragment",
        ),
        (
            "identity_iceberg_branch",
            |s| iceberg(&mut s.identity).table_uuid = Some(String::new()),
            "a table identity: `table_uuid` is not a UUID, or is the nil one",
        ),
        (
            "identity_iceberg_branch",
            |s| {
                iceberg(&mut s.identity).table_uuid =
                    Some("00000000-0000-0000-0000-000000000000".to_owned());
            },
            "a table identity: `table_uuid` is not a UUID, or is the nil one",
        ),
        (
            "identity_iceberg_branch",
            // The right length and characters, a hyphen in the wrong place.
            |s| {
                iceberg(&mut s.identity).table_uuid =
                    Some("6c1f1f0e3-a5b-4f2d-9e1c-0a1b2c3d4e5f".to_owned());
            },
            "a table identity: `table_uuid` is not a UUID, or is the nil one",
        ),
        (
            "identity_iceberg_branch",
            |s| {
                s.source = Some(pb::ReadSource {
                    kind: Some(pb::read_source::Kind::Files(pb::FilesSource {
                        format: "parquet".to_owned(),
                        paths: vec![wire("/data/t")],
                        ..Default::default()
                    })),
                });
            },
            "a table identity: the source is not a table of its format",
        ),
    ];
    for (name, damage, text) in damages {
        let mut m = message(name);
        damage(scan_of(&mut m));
        corrupt(&m, text);
    }
}

fn wire(s: &str) -> pb::OptionValue {
    pb::OptionValue {
        kind: Some(pb::option_value::Kind::Plain(s.to_owned())),
    }
}

/// The table a write changes is the one its base was read from.
#[test]
fn a_write_whose_identity_is_not_its_bases_is_corrupt() {
    let mut m = message("identity_merge");
    iceberg(&mut target_of(&mut m).identity).table_uuid =
        Some("11111111-1111-4111-8111-111111111111".to_owned());
    corrupt(
        &m,
        "a table identity: `table_uuid` is not the one of the write's base",
    );

    // UUIDs compare without case.
    let mut m = message("identity_merge");
    iceberg(&mut target_of(&mut m).identity).table_uuid = Some(ICEBERG_UUID.to_uppercase());
    accepted(&m);

    // The base of a format v1 table without a UUID has the nil one, which is no other table's.
    for own in [None, Some(ICEBERG_UUID.to_owned())] {
        let mut m = message("identity_merge");
        *base_uuid(&mut m) = "00000000-0000-0000-0000-000000000000".to_owned();
        iceberg(&mut target_of(&mut m).identity).table_uuid = own;
        accepted(&m);
    }

    let mut m = message("identity_merge");
    let source = scan_of(&mut m).identity.clone();
    target_of(&mut m).identity = source;
    corrupt(
        &m,
        "a table identity: the write's base is of another format",
    );
}

/// The writer refuses what a reader would, and names the table.
#[test]
fn the_encoder_refuses_an_identity_that_does_not_fit() {
    let refused = |node: ScanNode, text: &str| match encode(&plan_of(PhysNode::Scan(node))) {
        Err(CodecError::Unsupported(msg)) => assert_eq!(msg, text),
        other => panic!("expected unsupported `{text}`, got {other:?}"),
    };
    refused(
        identified_scan(delta_identity(TableStorage::Node), None),
        "the identity of the table `spark_catalog.default.t`: a Delta table without a version",
    );
    refused(
        identified_scan(iceberg_identity(None), None),
        "the identity of the table `spark_catalog.default.t`: neither a version nor a `ref_name`",
    );
    let mut by_path = identified_scan(iceberg_identity(None), Some(1));
    by_path.scan.source = path_source("delta");
    refused(
        by_path,
        "the identity of a delta table read by path: the source is not a table of its format",
    );
}

/// No credential of a location reaches the bytes or an error message.
#[test]
fn a_location_with_a_secret_never_enters_a_plan() {
    const CANARY: &str = "canary-8d1f";
    let url = format!("https://user:{CANARY}@h/t");
    let locations = [
        plain(&url),
        OptionValue::Url(SecretUrl::parse(&url).unwrap()),
        OptionValue::Secret(SecretValue::Inline(CANARY.to_owned().into())),
        plain(&format!("https://h/t?X-Amz-Signature={CANARY}")),
        plain(&format!("https://h/t?harmless={CANARY}")),
        plain(&format!("abfss://c@h/t#{CANARY}")),
    ];
    for (i, location) in locations.into_iter().enumerate() {
        let formats = [
            TableFormatIdentity::Iceberg {
                table_uuid: None,
                ref_name: None,
                metadata_file: location.clone(),
            },
            TableFormatIdentity::Delta {
                metadata_id: "a1b2c3".to_owned(),
                root: location,
            },
        ];
        for format in formats {
            let mut node = identified_scan(delta_identity(TableStorage::Node), Some(1));
            node.scan.identity = Some(Arc::new(TableIdentity::new(format, TableStorage::Node)));
            assert_eq!(node.scan.version, Some(TableVersion(1).into()));
            let err = encode(&plan_of(PhysNode::Scan(node))).unwrap_err();
            let text = format!("{err} {err:?}");
            assert!(
                matches!(err, CodecError::Unsupported(_)),
                "location {i}: another error"
            );
            assert!(
                !text.contains(CANARY),
                "location {i}: the secret is in the error"
            );
        }
    }
}
