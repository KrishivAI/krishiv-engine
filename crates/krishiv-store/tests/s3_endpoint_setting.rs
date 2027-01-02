// SPDX-License-Identifier: Apache-2.0
//! `fs.s3a.endpoint` is where an S3 request goes, also when the process has `AWS_ENDPOINT*` variables.
#![cfg(feature = "cloud")]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::Arc;

use krishiv_store::StoreRegistry;
use object_store::ObjectStoreExt;

const CHILD: &str = "KRISHIV_TEST_S3_ENDPOINT_CHILD";

/// The child half of [`the_endpoint_setting_wins_over_the_environment`]: every `AWS_ENDPOINT*` variable names a dead
/// port.
#[tokio::test]
async fn child_read_at_the_endpoint_setting() {
    if std::env::var(CHILD).is_err() {
        return;
    }
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = Vec::new();
        let mut buf = [0; 4096];
        while !request.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = stream.read(&mut buf).unwrap();
            assert!(n > 0, "the request ended early");
            request.extend_from_slice(&buf[..n]);
        }
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nETag: \"e\"\r\n\
                  Last-Modified: Fri, 01 Jan 2027 00:00:00 GMT\r\nConnection: close\r\n\r\n",
            )
            .unwrap();
    });
    let settings = [
        ("fs.s3a.endpoint", endpoint.as_str()),
        ("fs.s3a.access.key", "AKIA"),
        ("fs.s3a.secret.key", "s"),
        ("fs.s3a.path.style.access", "true"),
    ]
    .map(|(k, v)| (k.to_owned(), v.to_owned()));
    let opened = StoreRegistry::new(Arc::new(BTreeMap::from(settings)))
        .open("s3a://bucket/x")
        .unwrap();
    assert_eq!(opened.store.head(&opened.key).await.unwrap().size, 7);
    server.join().unwrap();
}

#[test]
fn the_endpoint_setting_wins_over_the_environment() {
    if std::env::var(CHILD).is_ok() {
        return;
    }
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "--exact",
            "child_read_at_the_endpoint_setting",
            "--nocapture",
        ])
        .env(CHILD, "1");
    for name in ["AWS_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3"] {
        child.env(name, "http://127.0.0.1:1");
    }
    assert!(child.status().unwrap().success());
}
