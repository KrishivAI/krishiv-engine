// SPDX-License-Identifier: Apache-2.0
//! Tests of the HDFS store that need no cluster; `tests/hdfs_live.rs` has the rest.

use super::*;
use crate::egress::{EgressPolicy, PrivateAddresses, ProviderEndpoints};
use crate::{ObjectScheme, PolicyConnector, Redirects, StoreRegistry, parse_object_url};

fn settings(pairs: &[(&str, &str)]) -> Arc<BTreeMap<String, String>> {
    Arc::new(
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
    )
}

fn embedded(pairs: &[(&str, &str)]) -> StoreRegistry {
    StoreRegistry::new(settings(pairs)).with_local_hdfs()
}

fn egress(mode: PrivateAddresses) -> SharedHttpClients {
    let policy = EgressPolicy::new(mode, Vec::new(), ProviderEndpoints::default());
    SharedHttpClients::with_egress(PolicyConnector::new(
        policy.scope::<_, &str>([]),
        Redirects::Checked,
        None,
    ))
}

#[test]
fn urls_name_a_namenode_or_a_name_service() {
    let url = parse_object_url("hdfs://nn:8020/warehouse/./t/a%20b.parquet").unwrap();
    assert_eq!(url.scheme, ObjectScheme::Hdfs);
    assert_eq!(url.bucket, "nn:8020");
    assert_eq!(url.key.as_ref(), "warehouse/t/a%20b.parquet");
    assert_eq!(url.store_id.key(), "hdfs://nn:8020");
    assert_eq!(url.spark_root().as_deref(), Some("hdfs://nn:8020"));
    assert!(url.store_id.is_remote());

    let missing = parse_object_url("hdfs:///warehouse/t").unwrap_err();
    assert!(missing.to_string().contains("without a namenode"));
    assert!(parse_object_url("hdfs://user@nn/t").is_err());
}

#[test]
fn only_an_embedded_registry_builds_a_store() {
    // Fails closed: neither no policy nor one that allows everything opens it.
    let bare = StoreRegistry::new(settings(&[]));
    let allowing =
        StoreRegistry::new(settings(&[])).with_http_clients(egress(PrivateAddresses::Allow));
    // An enforcing policy wins over the owner's word.
    let enforcing = embedded(&[]).with_http_clients(egress(PrivateAddresses::Deny));
    for registry in [bare, allowing, enforcing] {
        let error = registry.open("hdfs://nn/t").unwrap_err().to_string();
        assert!(error.contains("outside an embedded session"), "{error}");
    }
    assert!(embedded(&[(HDFS_USER, "ada")]).open("hdfs://nn/t").is_ok());
}

#[test]
fn kerberos_is_refused_by_name() {
    let error = embedded(&[("Hadoop.Security.Authentication", "kerberos")])
        .open("hdfs://nn/t")
        .unwrap_err()
        .to_string();
    assert!(error.contains("Kerberos"), "{error}");
    assert!(
        embedded(&[(AUTHENTICATION, "SIMPLE")])
            .open("hdfs://nn/t")
            .is_ok()
    );
}

#[test]
fn stores_of_different_client_settings_have_different_ids() {
    let id = |pairs: &[(&str, &str)]| embedded(pairs).open("hdfs://ns/t").unwrap().id;
    let one = id(&[("dfs.namenode.rpc-address.ns.nn1", "a:8020")]);
    let two = id(&[("dfs.namenode.rpc-address.ns.nn1", "b:8020")]);
    assert_ne!(one, two);
    assert_ne!(one, id(&[]));
    assert_eq!(one, id(&[("dfs.namenode.rpc-address.ns.nn1", "a:8020")]));
    assert_eq!(one.to_string(), "hdfs://ns");

    // Settings HDFS does not read, and other stores, are untouched.
    assert_eq!(id(&[]), id(&[("krishiv.some.key", "1")]));
    let s3 = |pairs: &[(&str, &str)]| embedded(pairs).open("s3://b/k").unwrap().id;
    assert_eq!(s3(&[]), s3(&[("dfs.replication", "1")]));
}

#[test]
fn printing_a_store_shows_only_its_location() {
    let store = embedded(&[(HDFS_USER, "ada"), ("dfs.replication", "7")])
        .open("hdfs://nn/t")
        .unwrap()
        .store;
    assert_eq!(store.to_string(), "HdfsStore(hdfs://nn)");
    let debug = format!("{store:?}");
    assert!(
        !debug.contains("ada") && !debug.contains("replication"),
        "{debug}"
    );
}

#[test]
fn a_temporary_file_is_a_hidden_sibling() {
    for (path, dir) in [("/a/b/c.parquet", "/a/b"), ("/c.parquet", "")] {
        let temp = temporary_beside(path);
        assert_eq!(parent(&temp), dir);
        assert!(is_temporary(&temp), "{temp}");
        // Spark skips names that start with a dot too.
        assert!(temp[dir.len()..].starts_with("/."));
        assert_ne!(temp, temporary_beside(path));
    }
    assert!(!is_temporary("/a/.krishiv-x.tmp/part-0"));
    assert!(!is_temporary("/a/.hidden.tmp"));
}

#[tokio::test]
async fn a_read_delivers_exactly_the_bytes_asked_for() {
    let read = |expected| {
        let chunks = [&b"ab"[..], b"cd"].map(|c| Ok(Bytes::from_static(c)));
        exactly(stream::iter(chunks).boxed(), expected).try_collect::<Vec<_>>()
    };
    assert_eq!(read(4).await.unwrap().concat(), b"abcd");
    assert!(
        read(5)
            .await
            .unwrap_err()
            .to_string()
            .contains("1 bytes early")
    );
    assert!(
        read(3)
            .await
            .unwrap_err()
            .to_string()
            .contains("more bytes")
    );
}
