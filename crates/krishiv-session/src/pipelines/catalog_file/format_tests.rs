// SPDX-License-Identifier: Apache-2.0
//! The stored form of the catalog's documents.

use super::*;
use crate::pipelines::record::tests::{ann, name};
use crate::pipelines::run_record::tests::finished;

const HEAD: &str = include_str!("../golden/catalog-head-v1.json");
const PIPELINE: &str = include_str!("../golden/catalog-pipeline-v1.json");
const RUNS: &str = include_str!("../golden/catalog-runs-v1.json");

fn file(name: &str, byte: u8) -> FileRef {
    FileRef {
        name: name.to_owned(),
        sha256: Sha256([byte; 32]),
    }
}

fn head() -> Head {
    Head {
        catalog_id: "c-1".to_owned(),
        instance: "i-1".to_owned(),
        commit: "k-1".to_owned(),
        pipelines: BTreeMap::from([("p-1".to_owned(), file("r-1.json", 1))]),
    }
}

fn runs() -> RunFile {
    RunFile {
        pipeline_id: "p-1".to_owned(),
        runs: vec![NumberedRun {
            seq: 4,
            run: finished(),
        }],
    }
}

fn pipeline() -> PipelineRecord {
    let member = || name("db.daily");
    PipelineRecord {
        pipeline_id: "p-1".to_owned(),
        current_version: 3,
        created_at: 1_766_000_000_000_000,
        owner: ann(),
        state: PipelineState::Paused,
        awaiting_owner: Some(ann()),
        name: None,
        aliases: BTreeSet::from(["nightly".to_owned(), "orders".to_owned()]),
        storage: Some(StorageEntry {
            uri: "s3://bucket/p".to_owned(),
            adopted_marker: Some("m-1".to_owned()),
        }),
        members: BTreeSet::from([member()]),
        untag_pending: BTreeSet::from([member()]),
        carried_decisions: vec![CarriedEntry {
            member: member(),
            decision: StoredDecision::Keep,
            version: 2,
        }],
        deployments: BTreeMap::from([(3, file("3-d.json", 2))]),
        refreshed: vec![VersionEntry {
            member: member(),
            version: 2,
        }],
        refreshed_definitions: vec![DefinitionEntry {
            member: member(),
            definition: crate::pipelines::record::tests::view().def_fp,
        }],
        epoch: Some(5),
        out_of_step: BTreeSet::from([member()]),
        removed_at: vec![VersionEntry {
            member: name("db.gone"),
            version: 3,
        }],
        unchanged_deploys: vec![UnchangedDeploy {
            deploy_id: Some("d-1".to_owned()),
            writer: Some(RunWriter {
                token: 4,
                scope: "p-1".to_owned(),
                request_id: "q-1".to_owned(),
            }),
            version: 3,
        }],
        dropped_requests: vec!["q-0".to_owned()],
        forgotten_requests: 2,
        forgotten_but_named: BTreeSet::from(["q-1".to_owned()]),
        runs: runs().runs,
        run_files: vec![KeptRuns {
            file: file("f-1.json", 3),
            seqs: BTreeSet::from([2, 4]),
        }],
    }
}

fn refused<T: Document + std::fmt::Debug>(text: &str) -> String {
    let error = decode::<T>("dir/file.json", text.as_bytes()).unwrap_err();
    let text = error.to_string();
    assert!(text.contains("dir/file.json"), "{text}");
    text
}

fn check<T: Document + PartialEq + std::fmt::Debug>(golden: &str, value: &T) {
    let golden = golden.trim_end();
    assert_eq!(String::from_utf8(encode(value).unwrap()).unwrap(), golden);
    assert_eq!(&decode::<T>("f", golden.as_bytes()).unwrap(), value);
    for (from, to) in [
        ("\"content\":{", "\"content\":{\"hunter2\":1,"),
        ("{\"format\"", "{\"hunter2\":1,\"format\""),
        ("\"content\":{", "\"content\":[{"),
        (T::FORMAT, "hunter2"),
    ] {
        let changed = golden.replacen(from, to, 1);
        assert_ne!(changed, golden, "{from}");
        let text = refused::<T>(&changed);
        assert!(!text.contains("hunter2"), "{text}");
    }
    refused::<T>(&golden[..golden.len() - 1]);
}

#[test]
fn the_goldens_read_and_write_the_same_bytes() {
    check(HEAD, &head());
    check(PIPELINE, &pipeline());
    check(RUNS, &runs());
}

#[test]
fn an_unknown_version_is_refused_before_the_rest_is_read() {
    let text = r#"{"format":"krishiv.pipeline-catalog.head","version":2,"content":"new"}"#;
    assert!(refused::<Head>(text).contains("is 2"));
}
