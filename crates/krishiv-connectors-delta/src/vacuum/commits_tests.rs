// SPDX-License-Identifier: Apache-2.0
//! The logging rule and the parameters of VACUUM's two commits.

use url::Url;

use super::{StartInfo, logs_vacuum, start};

#[test]
fn logging_follows_the_conf_then_the_store() {
    let on = [
        "file:///t/",
        "gs://b/t/",
        "abfs://c@a/t/",
        "abfss://c@a/t/",
        "az://c/t/",
    ];
    let off = ["s3://b/t/", "s3a://b/t/", "memory:///t/"];
    for u in on {
        let u = Url::parse(u).unwrap();
        assert!(logs_vacuum(None, &u), "{u}");
        assert!(!logs_vacuum(Some(false), &u), "{u}");
    }
    for u in off {
        let u = Url::parse(u).unwrap();
        assert!(!logs_vacuum(None, &u), "{u}");
        assert!(logs_vacuum(Some(true), &u), "{u}");
    }
}

#[test]
fn start_records_a_given_retention_and_distinct_write_ids() {
    let info = StartInfo {
        retention_check: false,
        default_retention_ms: 3_600_000,
        specified_retention_ms: Some(0),
        files_to_delete: 2,
        size_to_delete: 10,
    };
    let s = start("t", "r", &info);
    assert!(
        s.operation_parameters
            .contains(&("specifiedRetentionMillis".to_owned(), Some("0".to_owned())))
    );
    assert!(
        s.operation_parameters
            .contains(&("retentionCheckEnabled".to_owned(), Some("false".to_owned())))
    );
    assert_ne!(s.write_id, super::end("t", "r", None).write_id);
    assert!(s.adds.is_empty() && !s.read_set.reads_table());
}
