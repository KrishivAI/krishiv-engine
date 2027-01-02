// SPDX-License-Identifier: Apache-2.0
//! Reads and writes of SDK connectors, and the secrets that travel beside a plan (features `connector_scan`,
//! `connector_write` and `task_secret`, design 0.4-gap13-connector-plans): what a reader without the features does,
//! what a plan keeps over the wire, the damaged plans the decoder refuses, and the values that never enter the bytes.
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

#[path = "common/inventory.rs"]
mod inventory;
#[path = "common/secrets.rs"]
mod secrets;

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::secret::OptionValue;
use krishiv_exec::physical::{PhysNode, PhysicalPlan, SharedId, SharedPlan};
use krishiv_exec::planner::ExplainNode;
use krishiv_plan::{ReadSource, TableStorage};
use krishiv_plan_codec::features::{Construct, feature_of};
use krishiv_plan_codec::proto as pb;
use krishiv_plan_codec::{
    CodecError, FORMAT_VERSION, Feature, FeatureKind, Limits, ReaderFeatures, TaskSecrets, decode,
    decode_with, decode_with_secrets, encode, encode_with_secrets, to_message,
};
use prost::Message as _;

use inventory::{
    cases, connector_options, connector_scan, connector_source, connector_write, delta_identity,
    file_scan, plan_of, scan_columns,
};
use secrets::{secret_cases, secret_options};

const MISMATCH: &str = "the feature header does not match the plan's constructs";

fn case(name: &str) -> PhysicalPlan {
    let mut all = cases().into_iter().chain(secret_cases());
    all.find(|(n, _)| n == name).unwrap().1
}

#[expect(
    clippy::disallowed_methods,
    reason = "test code over bytes the codec just wrote"
)]
fn parsed(bytes: &[u8]) -> pb::PhysicalPlan {
    pb::PhysicalPlan::decode(bytes).unwrap()
}

/// The message of a case and the secrets beside it.
fn message(name: &str) -> (pb::PhysicalPlan, TaskSecrets) {
    let (bytes, secrets) = encode_with_secrets(&case(name)).unwrap();
    (parsed(&bytes), secrets)
}

fn read(m: &pb::PhysicalPlan, secrets: &TaskSecrets) -> Result<PhysicalPlan, CodecError> {
    let bytes = m.encode_to_vec();
    decode_with_secrets(&bytes, &Limits::default(), &ReaderFeatures::all(), secrets)
}

/// Decoding `m` fails with exactly `text`.
#[track_caller]
fn corrupt(m: &pb::PhysicalPlan, secrets: &TaskSecrets, text: &str) {
    match read(m, secrets) {
        Err(CodecError::Corrupt(msg)) => assert_eq!(msg, text),
        Err(other) => panic!("expected corrupt `{text}`, got {other}"),
        // Not the plan: it holds the secret values.
        Ok(_) => panic!("expected corrupt `{text}`, but the plan decoded"),
    }
}

/// The source of the only scan or table write of `m`.
fn source_of(m: &mut pb::PhysicalPlan) -> &mut Option<pb::ReadSource> {
    let mut found = m.nodes.iter_mut().filter_map(|n| match &mut n.kind {
        Some(pb::node::Kind::TableWrite(t)) => Some(&mut t.table.as_mut().unwrap().source),
        Some(pb::node::Kind::Scan(s))
            if matches!(
                s.source.as_ref().and_then(|s| s.kind.as_ref()),
                Some(pb::read_source::Kind::Connector(_))
            ) =>
        {
            Some(&mut s.source)
        }
        _ => None,
    });
    let source = found.next().unwrap();
    assert!(found.next().is_none(), "one connector");
    source
}

fn connector_of(m: &mut pb::PhysicalPlan) -> &mut pb::ConnectorSource {
    match source_of(m).as_mut().unwrap().kind.as_mut().unwrap() {
        pb::read_source::Kind::Connector(c) => c,
        other => panic!("{other:?}"),
    }
}

fn slot(n: u32) -> pb::OptionValue {
    pb::OptionValue {
        kind: Some(pb::option_value::Kind::TaskSecret(n)),
    }
}

fn none() -> TaskSecrets {
    TaskSecrets::default()
}

/// The secrets as a list, to build damaged ones.
fn values(secrets: &TaskSecrets) -> Vec<OptionValue> {
    secrets.iter().cloned().collect()
}

/// Writes share the scan's messages but not its feature, and the other way round.
#[test]
fn a_connector_scan_and_a_connector_write_need_only_their_own_feature() {
    for (name, other) in [
        ("connector_write", Feature::ConnectorScan),
        ("connector_scan", Feature::ConnectorWrite),
    ] {
        let (m, secrets) = message(name);
        let reader = ReaderFeatures::only(Feature::ALL.iter().copied().filter(|f| *f != other));
        decode_with_secrets(&m.encode_to_vec(), &Limits::default(), &reader, &secrets).unwrap();
    }
}

/// Slots are numbered over the one node table: a shared plan's come before the root's.
#[test]
fn a_shared_plan_and_the_root_number_their_secrets_in_node_order() {
    let scan = |tag| PhysNode::Scan(connector_scan(connector_source(secret_options(tag))));
    let plan = plan_of(PhysNode::Union {
        inputs: vec![
            PhysNode::SharedRead {
                id: SharedId(2),
                layout: scan_columns().iter().map(|c| c.id).collect(),
            },
            scan("root"),
        ],
    })
    .with_shared(vec![SharedPlan {
        id: SharedId(2),
        plan: scan("shared"),
        explain: ExplainNode::leaf("Scan", "t"),
        deterministic: true,
        ordered: false,
    }])
    .unwrap();
    let (bytes, secrets) = encode_with_secrets(&plan).unwrap();
    let expected: Vec<OptionValue> = ["shared", "root"]
        .into_iter()
        .flat_map(|tag| {
            let options = secret_options(tag);
            ["password", "url"].map(|k| options[k].clone())
        })
        .collect();
    assert!(values(&secrets) == expected, "wrong order");
    assert!(read(&parsed(&bytes), &secrets).unwrap() == plan);
}

#[test]
fn a_reader_without_a_feature_names_it() {
    for (name, features) in [
        ("connector_scan", vec![Feature::ConnectorScan]),
        (
            "connector_write",
            vec![Feature::ConnectorWrite, Feature::TableWrite],
        ),
        (
            "connector_scan_secrets",
            vec![Feature::ConnectorScan, Feature::TaskSecret],
        ),
        (
            "connector_write_secrets",
            vec![
                Feature::ConnectorWrite,
                Feature::TableWrite,
                Feature::TaskSecret,
            ],
        ),
    ] {
        let (m, secrets) = message(name);
        let ids: Vec<&str> = features.iter().map(|f| f.id()).collect();
        assert_eq!(m.features, ids, "{name}");
        for f in features {
            let older = ReaderFeatures::only(Feature::ALL.iter().copied().filter(|o| *o != f));
            let bytes = m.encode_to_vec();
            assert_eq!(
                decode_with_secrets(&bytes, &Limits::default(), &older, &secrets).unwrap_err(),
                CodecError::UnsupportedFeatures {
                    missing: vec![f.id().to_owned()]
                },
                "{name}"
            );
        }
    }
    for (construct, feature) in [
        (Construct::ConnectorScan, Feature::ConnectorScan),
        (Construct::ConnectorWrite, Feature::ConnectorWrite),
        (Construct::TaskSecret, Feature::TaskSecret),
    ] {
        assert_eq!(feature_of(construct), Some(feature));
        assert_eq!(feature.kind(), FeatureKind::Semantic);
    }
}

#[test]
fn a_plan_without_a_connector_uses_none_of_the_features() {
    let new = ["connector_scan", "connector_write", "task_secret"];
    for (name, plan) in cases() {
        if name.starts_with("connector_") {
            continue;
        }
        let (bytes, secrets) = encode_with_secrets(&plan).unwrap();
        assert!(secrets.is_empty(), "{name}");
        assert_eq!(bytes, encode(&plan).unwrap(), "{name}");
        let features = parsed(&bytes).features;
        assert!(
            !features.iter().any(|f| new.contains(&f.as_str())),
            "{name}"
        );
    }
}

#[test]
fn a_connector_keeps_everything_over_the_wire() {
    for snapshot in [None, Some(0), Some(u64::MAX)] {
        for declared in [false, true] {
            for options in [
                BTreeMap::new(),
                connector_options(),
                secret_options("canary"),
            ] {
                let mut source = connector_source(options).with_connector_snapshot(snapshot);
                if declared {
                    source = source.with_schema(inventory::connector_schema());
                }
                // A write neither declares a schema nor pins a snapshot.
                let mut roots = vec![PhysNode::Scan(connector_scan(source.clone()))];
                if snapshot.is_none() && !declared {
                    roots.push(connector_write(source.clone()));
                }
                for root in roots {
                    let plan = plan_of(root);
                    let (bytes, secrets) = encode_with_secrets(&plan).unwrap();
                    assert!(read(&parsed(&bytes), &secrets).unwrap() == plan);
                }
            }
        }
    }
}

#[test]
fn secrets_travel_beside_the_plan_only() {
    // The messages name a case by its number: no value of a secret plan is printed.
    for (case, (_, plan)) in secret_cases().into_iter().enumerate() {
        let (bytes, secrets) = encode_with_secrets(&plan).unwrap();
        // `password`, then `url`: options in byte order.
        let expected = secret_options("golden");
        let expected = ["password", "url"].map(|k| expected[k].clone());
        assert!(values(&secrets) == expected, "case {case}: wrong secrets");
        assert_eq!(secrets.len(), 2);
        assert_eq!(format!("{secrets:?}"), "TaskSecrets(2 slots)");
        for part in ["golden-inline", "golden-user", "golden-pass"] {
            let found = bytes.windows(part.len()).any(|w| w == part.as_bytes());
            assert!(!found, "case {case}: a secret is in the bytes");
        }
        let mut m = parsed(&bytes);
        let options = &connector_of(&mut m).options;
        assert!(options["password"] == slot(0), "case {case}: password");
        assert!(options["url"] == slot(1), "case {case}: url");
    }
}

/// A `secret(scope, key)` reference is no task secret: the plan itself holds it, and the run side
/// resolves it.
#[test]
fn a_secret_reference_of_a_connector_stays_in_the_plan() {
    let reference = OptionValue::reference("prod-scope", "db-password-key");
    let source = connector_source(BTreeMap::from([("password".to_owned(), reference)]));
    for root in [
        PhysNode::Scan(connector_scan(source.clone())),
        connector_write(source),
    ] {
        let plan = plan_of(root);
        let (bytes, secrets) = encode_with_secrets(&plan).unwrap();
        assert_eq!(secrets.len(), 0);
        for needle in [&b"prod-scope"[..], b"db-password-key"] {
            assert!(bytes.windows(needle.len()).any(|w| w == needle));
        }
        // Without secrets beside it: nothing is missing.
        assert!(read(&parsed(&bytes), &none()).unwrap() == plan);
        assert!(encode(&plan).unwrap() == bytes);
    }
}

#[test]
fn the_bytes_do_not_depend_on_the_secrets() {
    let bytes = |mark: &str| {
        let source = connector_source(secret_options(mark));
        let plan = plan_of(PhysNode::Scan(connector_scan(source)));
        encode_with_secrets(&plan).unwrap().0
    };
    assert_eq!(bytes("one"), bytes("one"));
    assert_eq!(bytes("one"), bytes("another"));
}

/// Two connectors in one plan: the slots go on counting, one per occurrence
/// of a value.
#[test]
fn slots_are_numbered_through_the_plan() {
    let target = connector_source(secret_options("target"));
    let PhysNode::TableWrite { table, request, .. } = connector_write(target) else {
        panic!("not a table write");
    };
    let source = connector_source(secret_options("source"));
    let plan = plan_of(PhysNode::TableWrite {
        input: Box::new(PhysNode::Scan(connector_scan(source))),
        table,
        request,
    });
    let (bytes, secrets) = encode_with_secrets(&plan).unwrap();
    let secret = |mark: &str| {
        let options = secret_options(mark);
        [options["password"].clone(), options["url"].clone()]
    };
    assert!(values(&secrets) == [secret("source"), secret("target")].concat());
    assert!(read(&parsed(&bytes), &secrets).unwrap() == plan);
}

#[test]
fn encode_alone_refuses_a_secret_and_names_only_its_option() {
    for (key, value, what) in [
        ("password", "canary-value", "an inline secret"),
        (
            "url",
            "https://canary:value@host/x",
            "a URL with credentials",
        ),
    ] {
        let options = BTreeMap::from([(key.to_owned(), OptionValue::from_user(key, value))]);
        let source = connector_source(options);
        for root in [
            PhysNode::Scan(connector_scan(source.clone())),
            connector_write(source),
        ] {
            let plan = plan_of(root);
            let expected = CodecError::Unsupported(format!(
                "the option `{key}` is {what} (use a secret reference)"
            ));
            assert_eq!(encode(&plan).unwrap_err(), expected);
            assert_eq!(to_message(&plan).unwrap_err(), expected);
            encode_with_secrets(&plan).unwrap();
        }
    }
}

/// Slots are for connectors: a file read keeps its refusal.
#[test]
fn a_file_read_takes_no_slot() {
    let mut scan = file_scan();
    let ReadSource::Files { options, .. } = &mut scan.scan.source else {
        panic!("not a file read");
    };
    options.insert(
        "password".to_owned(),
        OptionValue::from_user("password", "canary-value"),
    );
    let err = encode_with_secrets(&plan_of(PhysNode::Scan(scan))).unwrap_err();
    assert_eq!(
        err,
        CodecError::Unsupported(
            "the option `password` is an inline secret (use a secret reference)".to_owned()
        )
    );
}

/// A slot anywhere but a connector's options is damage: nothing else writes one.
#[test]
fn a_file_read_with_a_slot_is_corrupt() {
    let bytes = encode(&plan_of(PhysNode::Scan(file_scan()))).unwrap();
    let text = "a task secret outside a connector's options";
    for in_path in [true, false] {
        let mut m = parsed(&bytes);
        let files = m.nodes.iter_mut().find_map(|n| match &mut n.kind {
            Some(pb::node::Kind::Scan(s)) => match s.source.as_mut()?.kind.as_mut()? {
                pb::read_source::Kind::Files(f) => Some(f),
                _ => None,
            },
            _ => None,
        });
        let files = files.unwrap();
        if in_path {
            files.paths[0] = slot(0);
        } else {
            files.options.insert("password".to_owned(), slot(0));
        }
        corrupt(&m, &none(), text);
    }
}

#[test]
fn an_unfinished_connector_is_refused_at_encode() {
    let refused = |source: ReadSource, text: &str| {
        let plan = plan_of(PhysNode::Scan(connector_scan(source)));
        assert_eq!(
            encode(&plan).unwrap_err(),
            CodecError::Unsupported(text.to_owned())
        );
    };
    // Without a version (a registered stream source) a read is local only.
    let plan = plan_of(PhysNode::Scan(connector_scan(ReadSource::connector(
        "range",
        BTreeMap::new(),
    ))));
    assert_eq!(
        encode(&plan).unwrap_err(),
        CodecError::ConnectorUnavailable {
            connector: "range".to_owned()
        }
    );
    for name in ["", "Range"] {
        refused(
            ReadSource::connector(name, BTreeMap::new()),
            "a connector name that is not one lower case word (an engine bug)",
        );
    }
}

#[test]
fn a_connector_source_takes_no_table_version_and_a_write_no_pin() {
    let text = "a table version on a connector source";
    let (mut scan, _) = message("connector_scan");
    scan.nodes
        .iter_mut()
        .find_map(|n| match &mut n.kind {
            Some(pb::node::Kind::Scan(s)) => Some(s),
            _ => None,
        })
        .unwrap()
        .version = Some(5);
    corrupt(&scan, &none(), text);

    let (mut write, _) = message("connector_write");
    write
        .nodes
        .iter_mut()
        .find_map(|n| match &mut n.kind {
            Some(pb::node::Kind::TableWrite(t)) => t.table.as_mut(),
            _ => None,
        })
        .unwrap()
        .version = Some(5);
    corrupt(&write, &none(), text);

    let text = "a schema or snapshot on a connector's write target";
    let (mut pinned, _) = message("connector_write");
    connector_of(&mut pinned).snapshot = Some(7);
    corrupt(&pinned, &none(), text);
}

#[test]
fn a_damaged_connector_is_corrupt() {
    for name in ["connector_scan", "connector_write"] {
        let (m, _) = message(name);
        let edited = |edit: &dyn Fn(&mut pb::ConnectorSource), text: &str| {
            let mut m = m.clone();
            edit(connector_of(&mut m));
            corrupt(&m, &none(), text);
        };
        let bad_name = "a connector name that is not one lower case word";
        edited(&|c| c.name.clear(), bad_name);
        for wrong in ["Range", " ", "a range", "range\t", "range\0"] {
            edited(&|c| wrong.clone_into(&mut c.name), bad_name);
        }
        edited(&|c| c.version = None, "a connector's version is missing");
        let wide = "a connector version part beyond 16 bits";
        edited(&|c| c.version.as_mut().unwrap().major = 65_536, wide);
        edited(&|c| c.version.as_mut().unwrap().minor = u32::MAX, wide);
        edited(
            &|c| {
                c.user_schema = Some(pb::DataType {
                    kind: pb::data_type::Kind::Integer.into(),
                    ..pb::DataType::default()
                });
            },
            "a declared connector schema that is not a struct",
        );
        edited(
            &|c| {
                let empty = pb::OptionValue { kind: None };
                c.options.insert("start".to_owned(), empty);
            },
            "an option value is missing",
        );
    }
}

#[test]
fn an_identity_on_a_connector_is_corrupt() {
    let mut scan = connector_scan(connector_source(BTreeMap::new()));
    scan.scan.identity = Some(Arc::new(delta_identity(TableStorage::Node)));
    assert_eq!(
        encode(&plan_of(PhysNode::Scan(scan))).unwrap_err(),
        CodecError::Unsupported(
            "the identity of a source that is not a table: the source is not a table of its format"
                .to_owned()
        )
    );

    // The same plan from a writer that does not check: a table read with an
    // identity whose source became a connector.
    let (_, plan) = cases()
        .into_iter()
        .find(|(_, plan)| {
            let (bytes, _) = encode_with_secrets(plan).unwrap();
            let m = parsed(&bytes);
            m.nodes
                .iter()
                .any(|n| matches!(&n.kind, Some(pb::node::Kind::Scan(s)) if s.identity.is_some()))
        })
        .unwrap();
    let mut m = parsed(&encode(&plan).unwrap());
    let (mut with_connector, _) = message("connector_scan");
    let connector = source_of(&mut with_connector).clone();
    for node in &mut m.nodes {
        if let Some(pb::node::Kind::Scan(s)) = &mut node.kind {
            s.source.clone_from(&connector);
            s.version = None;
        }
    }
    corrupt(
        &m,
        &none(),
        "a table identity: the source is not a table of its format",
    );
}

#[test]
fn a_hidden_or_invented_feature_is_corrupt() {
    for name in ["connector_scan_secrets", "connector_write_secrets"] {
        let (m, secrets) = message(name);
        for id in ["connector_scan", "connector_write", "task_secret"] {
            let mut e = m.clone();
            if e.features.iter().any(|f| f == id) {
                e.features.retain(|f| f != id);
            } else {
                e.features.push(id.to_owned());
                e.features.sort();
            }
            corrupt(&e, &secrets, MISMATCH);
        }
    }
}

#[test]
fn a_slot_without_its_value_is_named_and_never_shown() {
    let (m, secrets) = message("connector_scan_secrets");
    let missing = |option: &str, slot| CodecError::MissingSecret {
        option: option.to_owned(),
        slot,
    };
    assert_eq!(read(&m, &none()).unwrap_err(), missing("password", 0));
    let bytes = m.encode_to_vec();
    assert_eq!(decode(&bytes).unwrap_err(), missing("password", 0));
    let with = decode_with(&bytes, &Limits::default(), &ReaderFeatures::all());
    assert_eq!(with.unwrap_err(), missing("password", 0));
    let first: TaskSecrets = values(&secrets).into_iter().take(1).collect();
    let err = read(&m, &first).unwrap_err();
    assert_eq!(err, missing("url", 1));
    assert!(!err.to_string().contains("golden"), "{err}");
}

#[test]
fn slots_and_secrets_must_match() {
    let (m, secrets) = message("connector_scan_secrets");
    let order = "a task secret out of order";
    for (password, url) in [(1, 0), (0, 0), (0, 2), (1, 2), (u32::MAX, 1)] {
        let mut e = m.clone();
        let options = &mut connector_of(&mut e).options;
        options.insert("password".to_owned(), slot(password));
        options.insert("url".to_owned(), slot(url));
        corrupt(&e, &secrets, order);
        // The order is checked before the lookup.
        if password != 0 {
            corrupt(&e, &none(), order);
        }
    }

    let mut longer = values(&secrets);
    longer.push(longer[0].clone());
    let longer: TaskSecrets = longer.into_iter().collect();
    let left = "more task secrets than the plan has slots";
    corrupt(&m, &longer, left);
    // A plan without slots takes no secrets.
    corrupt(&message("connector_scan").0, &secrets, left);
    corrupt(&message("table_write").0, &secrets, left);

    // A slot takes only a secret or a URL with credentials, also beside one
    // that does.
    let no_secret = "a task secret slot with a value that is no secret";
    let plain = OptionValue::Plain("a".to_owned());
    for i in 0..2 {
        let mut mixed = values(&secrets);
        mixed[i] = plain.clone();
        corrupt(&m, &mixed.into_iter().collect(), no_secret);
    }

    // A plan from before the feature header has no slots.
    let mut legacy = m;
    legacy.epoch = 0;
    legacy.features.clear();
    legacy.min_reader_version = FORMAT_VERSION;
    corrupt(
        &legacy,
        &secrets,
        "a construct newer than the plan's reader version",
    );
}

/// A pushdown decision travels with the task's splits, never with the plan: encoding one would
/// drop it, and with it a predicate the engine no longer evaluates.
#[test]
fn a_connector_scan_with_its_decision_is_refused() {
    let mut scan = connector_scan(connector_source(connector_options()));
    scan.decided = Some(Box::new(krishiv_exec::DecidedScan::undecided()));
    let refused = encode_with_secrets(&plan_of(PhysNode::Scan(scan)));
    assert!(
        matches!(&refused, Err(CodecError::Unsupported(what)) if what.contains("without its splits")),
        "{:?}",
        refused.map(|_| ())
    );
}
