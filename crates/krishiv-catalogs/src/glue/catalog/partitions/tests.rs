// SPDX-License-Identifier: Apache-2.0
use std::sync::Arc;
use std::time::{Duration, Instant};

use krishiv_common::error::ErrorClass;
use krishiv_common::secret::SecretString;
use serde_json::{Value, json};
use url::Url;

use super::*;
use crate::glue::GlueConfig;
use crate::http_test_server::{Reply, Server, serve};
use crate::location::RemoteLocationPolicy;

fn catalog(server: &Server, max_pages: usize) -> GlueCatalog {
    catalog_with(server, max_pages, None)
}

fn catalog_with(server: &Server, max_pages: usize, timeout: Option<Duration>) -> GlueCatalog {
    let mut c = GlueConfig::new("eu-west-1", "AKIDEXAMPLE", SecretString::new("s")).unwrap();
    c.endpoint = Url::parse(&server.base).unwrap();
    c.allow_http = true;
    c.limits.max_pages = max_pages;
    if let Some(timeout) = timeout {
        c.limits.request_timeout = timeout;
    }
    GlueCatalog::new("glue", c, Arc::new(RemoteLocationPolicy::default())).unwrap()
}

fn partition(values: &[&str], location: &str) -> Value {
    json!({
        "Values": values,
        "StorageDescriptor": {
            "Location": location,
            "InputFormat": "TextInputFormat",
            "SerdeInfo": {
                "SerializationLibrary": "LazySimpleSerDe",
                "Parameters": {"field.delim": "|"},
            },
        },
    })
}

/// What loading a table of one partition key gives when Glue answers with `page`.
fn one_page(page: &Value, max: usize) -> Result<Vec<CatalogPartition>, KrishivError> {
    let page = page.to_string();
    let server = serve(move |_| Reply::Json(200, page.clone()));
    catalog(&server, 5).load_partitions("web", "events", 1, max)
}

#[test]
fn partitions_come_from_every_page_an_empty_one_included() {
    let server = serve(|r| {
        assert_eq!(r.header("x-amz-target"), Some("AWSGlue.GetPartitions"));
        let body: Value = serde_json::from_str(&r.body).unwrap();
        assert_eq!(body["DatabaseName"], "web");
        assert_eq!(body["TableName"], "events");
        assert_eq!(body["MaxResults"], 1000);
        assert_eq!(body["ExcludeColumnSchema"], true);
        let page = match body.get("NextToken").and_then(Value::as_str) {
            None => {
                json!({"Partitions": [partition(&["a"], "s3://bucket/a")], "NextToken": "2"})
            }
            Some("2") => json!({"Partitions": [], "NextToken": "3"}),
            _ => json!({"Partitions": [partition(&["b"], "s3://other/b")]}),
        };
        Reply::Json(200, page.to_string())
    });
    let got = catalog(&server, 5)
        .load_partitions("web", "events", 1, 2)
        .unwrap();
    let seen: Vec<_> = got
        .iter()
        .map(|p| (p.values[0].as_str(), p.location.as_str()))
        .collect();
    assert_eq!(seen, [("a", "s3://bucket/a"), ("b", "s3://other/b")]);
    assert_eq!(got[0].input_format.as_deref(), Some("TextInputFormat"));
    assert_eq!(got[0].serde.as_deref(), Some("LazySimpleSerDe"));
    assert_eq!(got[0].serde_parameters["field.delim"], "|");
    assert_eq!(server.seen().len(), 3);
}

#[test]
fn more_partitions_than_the_limit_is_an_error_that_names_the_table_and_the_setting() {
    let page = json!({"Partitions": [
        partition(&["a"], "s3://bucket/a"),
        partition(&["b"], "s3://bucket/b"),
    ]});
    assert_eq!(one_page(&page, 2).unwrap().len(), 2);
    let e = one_page(&page, 1).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
    let text = e.to_string();
    for part in [
        "`glue`.`web`.`events`",
        "more than 1 partitions",
        "krishiv.catalog.maxPartitions",
    ] {
        assert!(text.contains(part), "{part} is not in {text}");
    }
}

#[test]
fn a_listing_that_never_ends_is_stopped() {
    let n = std::sync::atomic::AtomicU64::new(0);
    let server = serve(move |_| {
        let i = n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Reply::Json(200, json!({"NextToken": format!("t{i}")}).to_string())
    });
    let e = catalog(&server, 3)
        .load_partitions("web", "events", 1, 10)
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
    assert_eq!(server.seen().len(), 3);
}

/// The three pages together take longer than `request_timeout`, each alone does not.
#[test]
fn each_page_has_the_request_timeout_to_itself() {
    let timeout = Duration::from_secs(2);
    let server = serve(|r| {
        let body: Value = serde_json::from_str(&r.body).unwrap();
        let page = match body.get("NextToken").and_then(Value::as_str) {
            None => json!({"Partitions": [partition(&["a"], "s3://bucket/a")], "NextToken": "2"}),
            Some("2") => {
                json!({"Partitions": [partition(&["b"], "s3://bucket/b")], "NextToken": "3"})
            }
            _ => json!({"Partitions": [partition(&["c"], "s3://bucket/c")]}),
        };
        Reply::Late(page.to_string(), Duration::from_millis(800))
    });
    let started = Instant::now();
    let got = catalog_with(&server, 5, Some(timeout))
        .load_partitions("web", "events", 1, 10)
        .unwrap();
    assert_eq!(got.len(), 3);
    assert!(started.elapsed() > timeout);
}

#[test]
fn a_later_page_that_stalls_fails_the_listing_at_the_request_timeout() {
    let server = serve(|r| {
        if r.body.contains("NextToken") {
            return Reply::Stall(Duration::from_secs(20));
        }
        let page = json!({"Partitions": [partition(&["a"], "s3://bucket/a")], "NextToken": "2"});
        Reply::Json(200, page.to_string())
    });
    let started = Instant::now();
    let e = catalog_with(&server, 5, Some(Duration::from_secs(1)))
        .load_partitions("web", "events", 1, 10)
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(server.seen().len(), 2);
}

#[test]
fn a_partition_that_does_not_fit_the_table_is_a_catalog_fault() {
    let mut odd_delimiter = partition(&["a"], "s3://bucket/a");
    odd_delimiter["StorageDescriptor"]["SerdeInfo"]["Parameters"]["field.delim"] = json!(7);
    for sent in [
        partition(&["a", "b"], "s3://bucket/a"),
        partition(&[], "s3://bucket/a"),
        json!({"Values": ["a"]}),
        json!({"Values": [null], "StorageDescriptor": {"Location": "s3://bucket/a"}}),
        json!({"StorageDescriptor": {"Location": "s3://bucket/a"}}),
        odd_delimiter,
    ] {
        let e = one_page(&json!({"Partitions": [sent]}), 10).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure, "{sent}");
    }
}

/// A table dropped after it was read is a failure, not a table without rows.
#[test]
fn a_missing_table_is_a_failure_not_an_empty_list() {
    let server = serve(|_| {
        Reply::Json(
            400,
            r#"{"__type": "EntityNotFoundException", "Message": "gone"}"#.into(),
        )
    });
    let e = catalog(&server, 5)
        .load_partitions("web", "events", 1, 10)
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
}

#[test]
fn a_partition_location_the_rules_refuse_is_refused_without_naming_it() {
    for location in ["file:///etc/secret", ""] {
        let page = json!({"Partitions": [partition(&["a"], location)]});
        let e = one_page(&page, 10).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogLocationRefused,
            "{location}"
        );
        assert!(!e.to_string().contains("secret"));
    }
}
