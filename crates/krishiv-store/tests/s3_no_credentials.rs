// SPDX-License-Identifier: Apache-2.0
//! An S3 read with no credentials fails without the scheduler's retries and names the missing
//! settings (acceptance R1-Q-2).
#![cfg(feature = "cloud")]

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_store::StoreRegistry;
use object_store::ObjectStoreExt;

/// The child half of [`a_read_without_credentials_names_the_settings`], in an environment with no
/// `AWS_*` variable but the metadata endpoint.
#[tokio::test]
async fn child_read_without_credentials() {
    if std::env::var("KRISHIV_TEST_S3_CHILD").is_err() {
        return;
    }
    let opened = StoreRegistry::new(Arc::new(BTreeMap::<String, String>::new()))
        .open("s3a://no-such-bucket/x")
        .unwrap();
    let started = std::time::Instant::now();
    let e = opened.store.head(&opened.key).await.unwrap_err();
    // object_store's own budget against a missing service is over a minute; the short one is two
    // retries with backoff under a second each.
    let took = started.elapsed();
    assert!(took < std::time::Duration::from_secs(20), "{took:?}");
    assert!(
        matches!(e, object_store::Error::Unauthenticated { .. }),
        "{e}"
    );
    let text = e.to_string();
    assert!(text.contains("fs.s3a.access.key"), "{text}");
}

#[test]
fn a_read_without_credentials_names_the_settings() {
    if std::env::var("KRISHIV_TEST_S3_CHILD").is_ok() {
        return;
    }
    // A port nothing listens on stands in for a machine without a metadata service.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
        child.env_remove(name);
    }
    let status = child
        .args(["--exact", "child_read_without_credentials", "--nocapture"])
        .env("KRISHIV_TEST_S3_CHILD", "1")
        .env("AWS_METADATA_ENDPOINT", &endpoint)
        .status()
        .unwrap();
    assert!(status.success());
}
