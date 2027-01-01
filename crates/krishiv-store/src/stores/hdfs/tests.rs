// SPDX-License-Identifier: Apache-2.0
//! Tests of the HDFS store that need no cluster; `tests/hdfs_live.rs` has the rest.

use object_store::ObjectStoreExt;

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

/// The login and the client settings of a session.
fn login(
    pairs: &[(&str, &str)],
) -> crate::Result<(Option<KerberosCredentials>, BTreeMap<String, String>)> {
    let config = settings(pairs);
    let mut client: BTreeMap<String, String> = config
        .iter()
        .filter(|(key, _)| is_client_setting(key))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let login = kerberos_login(&config, &BTreeMap::new(), &mut client)?;
    Ok((login, client))
}

const KERBEROS: (&str, &str) = (AUTHENTICATION, "kerberos");
const ADA: (&str, &str) = (HDFS_KERBEROS_PRINCIPAL, "ada@EXAMPLE.TEST");

#[test]
fn a_kerberos_login_comes_from_the_session() {
    let keytab = (HDFS_KERBEROS_KEYTAB, "/etc/ada.keytab");
    let (ada, client) = login(&[
        ("Hadoop.Security.Authentication", " Kerberos "),
        ADA,
        keytab,
    ])
    .unwrap();
    let ada = ada.unwrap();
    assert_eq!(ada.principal.as_deref(), Some(ADA.1));
    assert_eq!(ada.keytab.as_deref(), Some(keytab.1));
    assert_eq!(ada.cache, None);
    assert_eq!(client[AUTHENTICATION], "kerberos");
    assert!(!client.contains_key("Hadoop.Security.Authentication"));

    let (none, client) = login(&[(AUTHENTICATION, "SIMPLE")]).unwrap();
    assert!(none.is_none());
    assert_eq!(client[AUTHENTICATION], "simple");
    // Said even when nothing is set, so that a site file does not decide.
    assert_eq!(login(&[]).unwrap().1[AUTHENTICATION], "simple");
}

#[test]
fn kerberos_trusts_no_unnamed_namenode_and_no_connection_without_it() {
    let (_, client) = login(&[KERBEROS, ADA]).unwrap();
    assert_eq!(client[NAMENODE_PATTERN], "");
    assert_eq!(client[FALLBACK], "false");
    // Another spelling is not one the client reads.
    let odd = (
        "Dfs.Namenode.Kerberos.Principal.Pattern",
        "nn/*@EXAMPLE.TEST",
    );
    assert_eq!(
        login(&[KERBEROS, ADA, odd]).unwrap().1[NAMENODE_PATTERN],
        ""
    );
    let own = (NAMENODE_PATTERN, "nn/*@EXAMPLE.TEST");
    assert_eq!(
        login(&[KERBEROS, ADA, own]).unwrap().1[NAMENODE_PATTERN],
        own.1
    );
}

#[test]
fn a_login_that_would_not_happen_is_an_error() {
    for (pairs, key) in [
        (vec![KERBEROS], HDFS_KERBEROS_PRINCIPAL),
        (vec![ADA], HDFS_KERBEROS_PRINCIPAL),
        (vec![(HDFS_KERBEROS_KEYTAB, "/k")], HDFS_KERBEROS_KEYTAB),
        (vec![(HDFS_KERBEROS_CACHE, "FILE:/c")], HDFS_KERBEROS_CACHE),
        (vec![(AUTHENTICATION, "token")], AUTHENTICATION),
    ] {
        let error = embedded(&pairs).open("hdfs://nn/t").unwrap_err();
        assert!(error.to_string().contains(key), "{pairs:?}: {error}");
    }
    assert!(refuse_proxy_user(false).is_ok());
    let error = refuse_proxy_user(true).unwrap_err().to_string();
    assert!(error.contains(PROXY_USER_VARIABLE), "{error}");
}

#[test]
fn a_missing_kerberos_library_is_named_with_its_package() {
    let missing = HadoopError::OperationFailed("Failed to load libgssapi_krb".to_owned());
    let error = login_failure(&missing);
    assert!(error.contains("libgssapi_krb5"), "{error}");
    assert!(error.contains("libgssapi-krb5-2"), "{error}");
    let other = login_failure(&HadoopError::OperationFailed("else".to_owned()));
    assert!(
        other.contains("else") && !other.contains("Install"),
        "{other}"
    );
}

/// With the system's library or without it, before anything connects.
#[tokio::test]
async fn a_login_without_its_keytab_fails_before_it_connects() {
    let store = embedded(&[
        KERBEROS,
        ADA,
        (HDFS_KERBEROS_KEYTAB, "/nonexistent/ada.keytab"),
        (HDFS_USER, "bob"),
    ])
    .open("hdfs://127.0.0.1:1/t")
    .unwrap()
    .store;
    let error = store.head(&Path::from("t")).await.unwrap_err().to_string();
    assert!(error.contains("Kerberos"), "{error}");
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
