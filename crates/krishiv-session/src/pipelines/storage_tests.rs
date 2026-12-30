// SPDX-License-Identifier: Apache-2.0
//! Tests of the canonical form of a storage location.

use krishiv_common::error::ErrorClass;

use super::{canonical_storage, located};

fn canonical(uri: &str) -> String {
    canonical_storage(uri).unwrap_or_else(|error| panic!("{uri}: {error}"))
}

#[test]
fn storage_canonical_forms_equal() {
    // (canonical, another way to write it, a different place)
    let rows = [
        ("s3://bucket/a", "s3a://bucket/a", "s3://bucket/b"),
        ("s3://bucket/a", "S3N://BUCKET/a", "s3://bucket/A"),
        ("s3://bucket/a", "s3://bucket/a/", "s3://bucket/a/b"),
        ("s3://bucket", "s3://bucket/", "s3://bucket2"),
        ("gs://bucket/a", "GS://Bucket/a", "s3://bucket/a"),
        ("s3://b/a-z", "s3://b/a%2dz", "s3://b/a%2Bz"),
        ("s3://b/a+z", "s3://b/a%2bz", "s3://b/a%252Bz"),
        ("s3://b/a(1)", "s3://b/a%281%29", "s3://b/a1"),
        ("s3://b/a%20b", "s3://b/a b", "s3://b/ab"),
        ("s3://b/%C3%A9", "s3://b/é", "s3://b/e"),
        ("file:///data/p", "file:/data/p/", "file:///data/q"),
        (
            "abfss://c@acc.dfs.core.windows.net/p",
            "wasbs://c@acc.blob.core.windows.net/p",
            "abfss://d@acc.dfs.core.windows.net/p",
        ),
        (
            "abfss://c@acc.dfs.core.windows.net/p",
            "wasb://c@acc.dfs.core.windows.net/p",
            "abfss://c@other.dfs.core.windows.net/p",
        ),
        (
            "abfss://c@acc.dfs.core.windows.net/p",
            "abfss://C@Acc.blob.core.windows.net/p",
            "abfss://c@acc.dfs.core.windows.net/P",
        ),
        (
            "abfss://c@acc.dfs.core.chinacloudapi.cn/p",
            "abfs://c@acc.blob.core.chinacloudapi.cn/p",
            "abfss://c@acc.dfs.core.windows.net/p",
        ),
    ];
    for (form, same, other) in rows {
        assert_eq!(canonical(form), form, "the canonical form is stable");
        assert_eq!(canonical(same), form, "{same}");
        assert_ne!(canonical(other), form, "{other}");
    }
}

fn refused(uri: &str) -> String {
    let error = canonical_storage(uri).expect_err(uri);
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivPipelineStorageInvalid,
        "{uri}"
    );
    error.to_string()
}

#[test]
fn storage_dot_segments_refused() {
    for uri in [
        "s3://b/a/../c",
        "s3://b/a/./c",
        "s3://b/..",
        "s3://b/a/%2e%2E/c",
        "s3://b/a//b",
        "s3://b/a//",
        "s3://b//",
        "s3://b/a%2Fb",
        "s3://b/a%5cb",
        "s3://b/a\\b",
    ] {
        refused(uri);
    }
}

#[test]
fn storage_without_one_meaning_is_refused() {
    for uri in [
        "",
        "/data/p",
        "data/p",
        "s3:/b/a",
        "s3:///a",
        "s3://b/a?versionId=1",
        "s3://b/a#x",
        "s3://b/a%2",
        "s3://b/a%zz",
        "s3://b/a%00",
        "s3://b%61/a",
        "file://host/a",
        "file:///",
    ] {
        refused(uri);
    }
    for uri in [
        "az://container/p",
        "abfss://container/p",
        "abfss://@acc.dfs.core.windows.net/p",
    ] {
        assert!(
            refused(uri).contains("Azure") || uri.contains("//@"),
            "{uri}"
        );
    }
}

#[test]
fn credentials_are_refused_and_not_repeated() {
    for uri in [
        "s3://user:hunter2@bucket/a",
        "s3://hunter2@bucket/a",
        "abfss://c:hunter2@acc.dfs.core.windows.net/p",
        "abfss://c@hunter2@acc.dfs.core.windows.net/p",
        "s3://b/a?X-Amz-Signature=hunter2",
    ] {
        assert!(!refused(uri).contains("hunter2"), "{uri}");
    }
}

#[test]
fn a_storage_uri_names_the_path_it_decodes_to() {
    for (uri, path) in [
        ("file:///tmp/a%20b", "file:///tmp/a b"),
        ("file:///tmp/a b", "file:///tmp/a b"),
        ("file:///tmp/a%2Fb", "file:///tmp/a%2Fb"),
        ("file:///tmp/a%FF", "file:///tmp/a%FF"),
        ("s3://bucket/a%20b", "s3://bucket/a b"),
        ("s3://bucket/%C3%A9", "s3://bucket/é"),
    ] {
        assert_eq!(located(uri), path, "{uri}");
    }
}
