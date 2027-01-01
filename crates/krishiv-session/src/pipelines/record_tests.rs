// SPDX-License-Identifier: Apache-2.0
//! Tests of the deployment record and its codec.

use krishiv_common::error::ErrorClass;

use super::*;

/// Version 1 as the first build wrote it. Never regenerate it: a build must keep reading it.
const GOLDEN_V1: &str = include_str!("golden/deployment-v1.json");

pub(crate) fn name(text: &str) -> DatasetName {
    text.split('.').map(str::to_owned).collect()
}

pub(crate) fn ann() -> OwnerIdentity {
    OwnerIdentity {
        kind: OwnerKind::User,
        tenant: Some("acme".to_owned()),
        name: "ann".to_owned(),
    }
}

fn def_fp(n: u8) -> DefFp {
    DefFp {
        version: 1,
        plan_fp: Fp128([n; 16]),
        key_fp: Fp128([0xa0 | n; 16]),
    }
}

fn analysis() -> StoredAnalysis {
    StoredAnalysis {
        default_catalog: Some("spark_catalog".to_owned()),
        default_database: Some("sales".to_owned()),
        conf: BTreeMap::from([("spark.sql.ansi.enabled".to_owned(), "false".to_owned())]),
    }
}

pub(crate) fn view() -> Member {
    Member {
        ident: name("spark_catalog.sales.daily"),
        kind: StoredKind::MaterializedView,
        source: Some(StoredDefinition::Sql("SELECT 'hunter2' AS a".to_owned())),
        analysis: None,
        flows: Vec::new(),
        primary_key: vec!["a".to_owned()],
        schema: Some(r#"{"type":"struct","fields":[]}"#.to_owned()),
        partition_columns: vec!["a".to_owned()],
        clustering_columns: Vec::new(),
        def_fp: def_fp(1),
        state: Vec::new(),
        options: MemberOptions {
            refresh: Some("EVERY 1 HOUR".to_owned()),
            table_properties: BTreeMap::from([("p".to_owned(), "hunter2".to_owned())]),
            sink_options: BTreeMap::new(),
            comment: Some("per day".to_owned()),
        },
        format: Some(StoredFormat::Delta),
        sink_format: None,
        artifacts: vec![ArtifactRef {
            name: "udf.zip".to_owned(),
            sha256: Sha256([7; 32]),
        }],
        decision: Some(StoredDecision::FullRefresh),
        code_set_by: Some(ann()),
        client_code: vec![ClientCode {
            kind: ClientCodeKind::Inline,
            ident: "clean".to_owned(),
            sha256: Sha256([8; 32]),
        }],
    }
}

fn streaming_table() -> Member {
    Member {
        ident: name("spark_catalog.sales.raw"),
        kind: StoredKind::StreamingTable,
        source: None,
        analysis: None,
        flows: vec![StoredFlow {
            name: name("spark_catalog.sales.raw"),
            once: false,
            source: StoredDefinition::Connect {
                relation: b"hunter2".to_vec(),
                spark_version: "4.2.0".to_owned(),
            },
            analysis: Some(analysis()),
            def_fp: def_fp(2),
        }],
        primary_key: Vec::new(),
        schema: None,
        partition_columns: Vec::new(),
        clustering_columns: vec!["b".to_owned()],
        def_fp: def_fp(3),
        state: vec![OperatorState {
            operator_id: 4,
            schema_fp: Fp128([5; 16]),
        }],
        options: MemberOptions::default(),
        format: Some(StoredFormat::Iceberg),
        sink_format: None,
        artifacts: Vec::new(),
        decision: None,
        code_set_by: None,
        client_code: Vec::new(),
    }
}

pub(crate) fn sample() -> PipelineDeployment {
    PipelineDeployment {
        pipeline_id: "0199f0c2-7c00-7000-8000-000000000001".to_owned(),
        version: 2,
        parent_version: Some(1),
        graph_fingerprint: Fp128([9; 16]),
        analysis: analysis(),
        members: vec![view(), streaming_table()],
        owner: ann(),
        deployed_by: OwnerIdentity {
            kind: OwnerKind::Service,
            tenant: None,
            name: "ci".to_owned(),
        },
        deployed_at: 1_766_400_000_000_000,
        surface: StoredSurface::Sdp,
        engine_version: "0.4.0".to_owned(),
        source_locations: vec![StoredLocation {
            member: name("spark_catalog.sales.daily"),
            flow: None,
            file: Some("daily.sql".to_owned()),
            line: Some(3),
        }],
        deploy_id: None,
        request_id: None,
        expected_parent_version: None,
    }
}

/// The reason of a refused document.
fn refused(document: &str) -> String {
    let error = PipelineDeployment::decode(document.as_bytes()).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivPipelineRecordUnreadable
    );
    error.to_string()
}

#[test]
fn the_golden_reads_and_writes_the_same_bytes() {
    let golden = GOLDEN_V1.trim_end();
    assert_eq!(
        PipelineDeployment::decode(golden.as_bytes()).unwrap(),
        sample()
    );
    assert_eq!(
        String::from_utf8(sample().encode().unwrap()).unwrap(),
        golden
    );
}

#[test]
fn an_unknown_version_is_refused_before_the_rest_is_read() {
    let text = refused(r#"{"entry_format_version":2,"something":"new"}"#);
    assert!(text.contains("format version is 2"), "{text}");
    refused(r#"{"entry_format_version":0}"#);
    refused(r#"{"deployment":{}}"#);
}

#[test]
fn a_malformed_document_is_refused_without_its_content() {
    let golden = GOLDEN_V1.trim_end();
    for (from, to) in [
        // An unknown field, a wrong type, an unknown word, a short and an odd fingerprint.
        (r#""surface":"#, r#""hunter2":1,"surface":"#),
        (r#""version":2"#, r#""version":"hunter2""#),
        (r#""surface":"sdp""#, r#""surface":"hunter2""#),
        ("09090909", "0909"),
        ("09090909", "0909090"),
        ("09090909", "0909090G"),
    ] {
        let changed = golden.replacen(from, to, 1);
        assert_ne!(changed, golden, "{from}");
        let text = refused(&changed);
        assert!(!text.contains("hunter2"), "{text}");
    }
    refused(&golden[..golden.len() - 1]);
}

#[test]
fn debug_of_a_record_writes_no_query_or_value() {
    let text = format!("{:?}", sample());
    assert!(!text.contains("hunter2"), "{text}");
    assert!(!text.contains("104, 117"), "{text}");
    assert!(!text.contains("\"false\""), "{text}");
    assert!(text.contains("spark.sql.ansi.enabled"), "{text}");
}

#[test]
fn an_owner_is_who_not_which_groups_and_never_a_definer() {
    let mut principal = Principal::new("ann", PrincipalKind::User);
    principal.tenant = Some("acme".to_owned());
    let before = OwnerIdentity::of(&principal);
    principal.groups = vec!["eng".to_owned()];
    assert_eq!(before, Some(ann()));
    assert_eq!(OwnerIdentity::of(&principal), before);
    principal.definer_for = Some("bob".to_owned());
    assert_eq!(OwnerIdentity::of(&principal), None);

    let service = Principal::new("ann", PrincipalKind::Service);
    assert_eq!(
        OwnerIdentity::of(&service).map(|o| o.kind),
        Some(OwnerKind::Service)
    );
}

#[test]
fn a_full_refresh_is_stronger_than_a_keep() {
    assert!(StoredDecision::FullRefresh > StoredDecision::Keep);
}

/// An Auto CDC flow is stored in full and read back the same; `Debug` shows none of its expressions.
#[test]
fn an_auto_cdc_flow_is_stored_in_full() {
    use crate::pipeline_graph::{AutoCdcSpec, CdcColumns, CdcExpr, ScdType};

    let spec = AutoCdcSpec {
        source: "STREAM changes".to_owned(),
        keys: vec!["id".to_owned(), "Region".to_owned()],
        sequence_by: CdcExpr::Sql("struct(ts, 'hunter2')".to_owned()),
        delete_when: Some(CdcExpr::Connect {
            expression: b"hunter2".to_vec(),
            spark_version: "4.3".to_owned(),
        }),
        columns: Some(CdcColumns::Except(vec!["op".to_owned()])),
        scd_type: ScdType::Type2,
        track_history: Some(CdcColumns::Only(vec!["v".to_owned()])),
        case_sensitive: true,
    };
    let stored = StoredDefinition::from(Definition::AutoCdc(Box::new(spec.clone())));
    assert!(!format!("{stored:?}").contains("hunter2"), "{stored:?}");

    let mut deployment = sample();
    deployment.members[1].flows[0].source = stored;
    let bytes = deployment.encode().unwrap();
    let read = PipelineDeployment::decode(&bytes).unwrap();
    assert_eq!(read, deployment);
    let Definition::AutoCdc(back) = Definition::from(read.members[1].flows[0].source.clone())
    else {
        panic!("another kind of definition");
    };
    assert!(*back == spec);
}
