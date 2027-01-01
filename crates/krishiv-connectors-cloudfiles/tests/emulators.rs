// SPDX-License-Identifier: Apache-2.0
//! The queues against emulators: events that LocalStack's S3 sends to its SQS, and Azurite, which checks signatures.
//! `tests/scripts/cloudfiles_queue_emulators.sh` starts both, makes the S3 bucket and its queue, and runs these tests.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::HashSet;
use std::env;
use std::sync::Arc;
use std::time::Duration;

use arrow_cast::base64::{BASE64_STANDARD, Engine as _};
use aws_lc_rs::hmac;
use krishiv_common::secret::SecretString;
use krishiv_connectors_cloudfiles::client::Credentials;
use krishiv_connectors_cloudfiles::{
    AzureCredentials, AzureQueue, AzureSettings, SqsQueue, SqsSettings,
};
use krishiv_store::egress::{EgressPolicy, PrivateAddresses, ProviderEndpoints};
use krishiv_store::{PolicyConnector, Redirects};
use krishiv_stream::sources::notifications::{
    Notice, NoticeBody, NotificationOptions, NotificationQueue, NotifiedFile, QueueAddress,
    QueueUrl,
};
use serde_json::json;
use url::Url;

/// Azurite's published development account (public, fixed by Microsoft; not a secret).
const ACCOUNT: &str = "devstoreaccount1";
const ACCOUNT_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

fn variable(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| {
        panic!("{name} is not set: run tests/scripts/cloudfiles_queue_emulators.sh")
    })
}

fn connector() -> PolicyConnector {
    let policy = EgressPolicy::new(
        PrivateAddresses::Allow,
        Vec::new(),
        ProviderEndpoints::default(),
    );
    PolicyConnector::new(policy.scope(Vec::<String>::new()), Redirects::None, None)
        .without_provider_literals()
}

fn options(queue: QueueAddress) -> NotificationOptions {
    NotificationOptions {
        queue,
        backfill_interval_ms: 1,
        fetch_parallelism: 2,
    }
}

/// Receives until `files` files are there or nothing came for a while.
async fn receive_files(queue: &dyn NotificationQueue, files: usize) -> Vec<Notice> {
    let mut notices = Vec::new();
    let mut idle = 0;
    while idle < 20 && names(&notices).len() < files {
        let some = queue.receive(20).await.unwrap();
        if some.is_empty() {
            idle += 1;
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        notices.extend(some);
    }
    notices
}

fn names(notices: &[Notice]) -> Vec<NotifiedFile> {
    notices
        .iter()
        .flat_map(|notice| match &notice.body {
            NoticeBody::Files(files) | NoticeBody::Mixed(files) => files.clone(),
            NoticeBody::Nothing => Vec::new(),
            other => panic!("a message was not understood: {other:?}"),
        })
        .collect()
}

fn receipts(notices: &[Notice]) -> Vec<String> {
    notices.iter().map(|n| n.receipt.clone()).collect()
}

/// More than one request's worth of files, with keys that S3 encodes in its events.
#[tokio::test]
#[ignore = "needs LocalStack: tests/scripts/cloudfiles_queue_emulators.sh"]
async fn events_of_an_s3_bucket_arrive_through_sqs() {
    let endpoint = variable("KRISHIV_TEST_SQS_ENDPOINT");
    let bucket = variable("KRISHIV_TEST_SQS_BUCKET");
    let settings = SqsSettings {
        endpoint: Some(endpoint.clone()),
        region: Some("us-east-1".to_owned()),
        allow_http: true,
        ..SqsSettings::default()
    };
    let address = QueueAddress::Url(QueueUrl::new(variable("KRISHIV_TEST_SQS_QUEUE_URL")));
    let credentials = Credentials {
        access_key_id: "test".to_owned(),
        secret_access_key: SecretString::new("test"),
        session_token: None,
    };
    let queue = SqsQueue::new(
        &options(address),
        &settings,
        &connector(),
        Arc::new(credentials),
    )
    .unwrap();

    let mut keys: HashSet<String> = (0..12).map(|i| format!("in/part-{i}.json")).collect();
    keys.extend(["in/a b+c.json", "in/ü%20=&.json"].map(str::to_owned));
    let http = reqwest::Client::new();
    for key in &keys {
        let mut url = Url::parse(&endpoint).unwrap();
        url.path_segments_mut()
            .unwrap()
            .pop_if_empty()
            .push(&bucket)
            .extend(key.split('/'));
        // `+` is a plain character in a path, but not every server reads it as one.
        let url = url.as_str().replace('+', "%2B");
        let answer = http.put(url).body("{}").send().await.unwrap();
        assert!(answer.status().is_success(), "{key}: {}", answer.status());
    }

    let notices = receive_files(&queue, keys.len()).await;
    let found = names(&notices);
    assert_eq!(found.len(), keys.len());
    assert!(found.iter().all(|file| file.bucket == bucket));
    assert_eq!(
        found.into_iter().map(|f| f.key).collect::<HashSet<_>>(),
        keys
    );

    assert_eq!(queue.acknowledge(&receipts(&notices)).await.unwrap(), 0);
    assert_eq!(queue.receive(10).await.unwrap(), []);
}

/// A shared access signature of the account for its queues, by
/// <https://learn.microsoft.com/en-us/rest/api/storageservices/create-account-sas>, version 2018-11-09.
fn account_sas() -> String {
    let (version, permissions, expiry) = ("2018-11-09", "rwdlacup", "2099-01-01T00:00:00Z");
    let text = format!("{ACCOUNT}\n{permissions}\nq\nsco\n\n{expiry}\n\nhttps,http\n{version}\n");
    let key = BASE64_STANDARD.decode(ACCOUNT_KEY).unwrap();
    let tag = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &key), text.as_bytes());
    url::form_urlencoded::Serializer::new(String::new())
        .append_pair("sv", version)
        .append_pair("ss", "q")
        .append_pair("srt", "sco")
        .append_pair("sp", permissions)
        .append_pair("se", expiry)
        .append_pair("spr", "https,http")
        .append_pair("sig", &BASE64_STANDARD.encode(tag.as_ref()))
        .finish()
}

fn azure_queue(endpoint: &str, name: &str, credentials: AzureCredentials) -> AzureQueue {
    let settings = AzureSettings {
        endpoint: Some(endpoint.to_owned()),
        allow_http: true,
        attempts: 1,
        ..AzureSettings::default()
    };
    let address = QueueAddress::Azure {
        name: name.to_owned(),
        connection_string: None,
    };
    AzureQueue::new(
        &options(address),
        &format!("abfss://in@{ACCOUNT}.dfs.core.windows.net/a"),
        &settings,
        &connector(),
        Arc::new(credentials),
    )
    .unwrap()
}

/// Azurite sends no Event Grid events, so the test writes them; it does check what a request is signed with.
#[tokio::test]
#[ignore = "needs Azurite: tests/scripts/cloudfiles_queue_emulators.sh"]
async fn a_storage_queue_is_read_with_a_key_and_with_a_signature() {
    let endpoint = variable("KRISHIV_TEST_AZURE_QUEUE_ENDPOINT");
    let sas = account_sas();
    let http = reqwest::Client::new();
    let methods = [
        (
            "with-a-key",
            AzureCredentials::SharedKey(SecretString::new(ACCOUNT_KEY)),
        ),
        (
            "with-a-signature",
            AzureCredentials::Sas(SecretString::new(sas.as_str())),
        ),
    ];
    for (name, credentials) in methods {
        let made = http.put(format!("{endpoint}/{name}?{sas}")).send().await;
        assert_eq!(made.unwrap().status(), 201, "{name}");
        for i in 0..40 {
            let event = json!({
                "eventType": "Microsoft.Storage.BlobCreated",
                "data": {
                    "api": "PutBlob",
                    "url": format!("https://{ACCOUNT}.blob.core.windows.net/in/a/{i}.json"),
                },
            });
            let text = BASE64_STANDARD.encode(event.to_string());
            let sent = http
                .post(format!("{endpoint}/{name}/messages?{sas}"))
                .body(format!(
                    "<QueueMessage><MessageText>{text}</MessageText></QueueMessage>"
                ))
                .send()
                .await;
            assert_eq!(sent.unwrap().status(), 201, "{name}");
        }

        let queue = azure_queue(&endpoint, name, credentials);
        let notices = receive_files(&queue, 40).await;
        let found: HashSet<String> = names(&notices).into_iter().map(|f| f.key).collect();
        let expected: HashSet<String> = (0..40).map(|i| format!("a/{i}.json")).collect();
        assert_eq!(found, expected, "{name}");
        assert_eq!(
            queue.acknowledge(&receipts(&notices)).await.unwrap(),
            0,
            "{name}"
        );
        assert_eq!(queue.receive(10).await.unwrap(), [], "{name}");
    }

    let other_key = AzureCredentials::SharedKey(SecretString::new("bm90IHRoZSBrZXk="));
    let refused = azure_queue(&endpoint, "with-a-key", other_key);
    assert!(refused.receive(1).await.is_err());
}
