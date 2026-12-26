// SPDX-License-Identifier: Apache-2.0
//! Lance tables in S3, Google Cloud Storage and Azure (feature `cloud`): the same writes, changes and
//! maintenance as on local files, through our stores.
//!
//! The round trips need an emulator, named by `KRISHIV_TEST_S3_ENDPOINT`, `KRISHIV_TEST_GCS_ENDPOINT`
//! or `KRISHIV_TEST_AZURE_ENDPOINT` with a bucket or container `krishiv-test`;
//! `tests/scripts/object_store_emulators.sh` starts them. The refusals of folders outside the
//! table send no request, so they are checked without one too.

use krishiv_common::config::Config;
use krishiv_io::{IoConfig, IoScheduler};

use super::*;
use crate::{LanceSession, LanceVacuumOptions};

/// Nothing listens here.
const NO_SERVER: &str = "http://127.0.0.1:1";
/// Azurite's published development key (fixed by Microsoft, not a secret).
const AZURITE_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

/// A bucket or container.
struct Cloud {
    config: Arc<Config>,
    /// `scheme://bucket`.
    bucket: &'static str,
    /// Whether an emulator serves it.
    live: bool,
}

impl Cloud {
    /// The store whose emulator the variable `name` gives; `config` makes its settings.
    fn new(
        name: &str,
        bucket: &'static str,
        settings: impl FnOnce(&str) -> Vec<(&'static str, String)>,
    ) -> Self {
        let endpoint = std::env::var(name).ok().filter(|v| !v.is_empty());
        let mut pairs = settings(endpoint.as_deref().unwrap_or(NO_SERVER));
        pairs.push(("krishiv.io.requestTimeout", "10s".to_owned()));
        let pairs = pairs.iter().map(|(k, v)| (*k, v.as_str()));
        let (config, _) = Config::from_pairs(pairs).unwrap();
        Self {
            config: Arc::new(config),
            bucket,
            live: endpoint.is_some(),
        }
    }

    fn s3() -> Self {
        Self::new("KRISHIV_TEST_S3_ENDPOINT", "s3a://krishiv-test", |url| {
            vec![
                ("fs.s3a.endpoint", url.to_owned()),
                ("fs.s3a.access.key", "minioadmin".to_owned()),
                ("fs.s3a.secret.key", "minioadmin".to_owned()),
                ("fs.s3a.path.style.access", "true".to_owned()),
                ("fs.s3a.endpoint.region", "us-east-1".to_owned()),
            ]
        })
    }

    fn gcs() -> Self {
        let account = r#"{"private_key": "key", "private_key_id": "id", "client_email": "test@example.com", "disable_oauth": true}"#;
        Self::new("KRISHIV_TEST_GCS_ENDPOINT", "gs://krishiv-test", |url| {
            vec![
                ("fs.gs.storage.root.url", url.to_owned()),
                ("fs.gs.auth.service.account.json", account.to_owned()),
            ]
        })
    }

    fn azure() -> Self {
        let bucket = "abfss://krishiv-test@devstoreaccount1.dfs.core.windows.net";
        Self::new("KRISHIV_TEST_AZURE_ENDPOINT", bucket, |url| {
            vec![
                ("fs.azure.endpoint", url.to_owned()),
                ("fs.azure.account.name", "devstoreaccount1".to_owned()),
                (
                    "fs.azure.account.key.devstoreaccount1",
                    AZURITE_KEY.to_owned(),
                ),
            ]
        })
    }

    /// A folder that no other run uses.
    fn folder(&self) -> String {
        format!("{}/lance-{}", self.bucket, uuid::Uuid::new_v4())
    }

    fn io(&self) -> IoContext {
        Arc::new(IoScheduler::new(IoConfig::from_config(&self.config))).context()
    }

    fn registry(&self) -> Arc<StoreRegistry> {
        Arc::new(StoreRegistry::new(Arc::clone(&self.config)))
    }

    /// The table at `url`, with nothing kept from an earlier use: no store, block or manifest.
    fn location(&self, url: &str) -> LanceLocation {
        LanceLocation::new(
            self.io(),
            self.registry(),
            BTreeMap::new(),
            LanceCaches::with_capacity(1 << 20, 1 << 20),
            url.parse().unwrap(),
            nowhere(),
        )
    }

    fn create(&self, url: &str) -> NewLanceTable {
        NewLanceTable::new(self.location(url), columns(), Handle::current()).unwrap()
    }

    async fn at(&self, url: &str, at: LanceRef) -> Result<LanceTable, KrishivError> {
        let read = LanceReadOptions {
            at,
            batch_size: None,
        };
        LanceTable::open(self.location(url), &read).await
    }

    async fn latest(&self, url: &str) -> LanceTable {
        self.at(url, LanceRef::Latest).await.unwrap()
    }

    /// Lance's own session for the table at `url`, reading through `io`.
    fn session(&self, io: &IoContext, url: &str) -> Arc<TableSession> {
        let caches = LanceCaches::with_capacity(1 << 20, 1 << 20);
        let root = url.parse().unwrap();
        LanceSession::new(
            io.clone(),
            self.registry(),
            BTreeMap::new(),
            root,
            nowhere(),
            &caches,
        )
        .unwrap()
        .inner
    }
}

/// Appends `values` to `table`.
async fn add(table: &LanceTable, values: std::ops::Range<i64>) -> Result<(), KrishivError> {
    let target = table.clone().writable(Handle::current());
    store(&target, WriteMode::Append, &columns(), vec![rows(values)]).await
}

/// A table's life, each step on what the store holds and not on what an earlier step cached.
async fn a_table_lives_in(cloud: &Cloud) {
    let url = format!("{}/t/", cloud.folder());
    let missing = cloud.at(&url, LanceRef::Latest).await.unwrap_err();
    assert_eq!(missing.error_class(), ErrorClass::PathNotFound);

    // Of two creates at once one makes the table: the store refuses the other's version 1.
    let (one, two) = (cloud.create(&url), cloud.create(&url));
    let schema = columns();
    let (left, right) = tokio::join!(
        store(&one, WriteMode::Append, &schema, vec![rows(0..6)]),
        store(&two, WriteMode::Append, &schema, vec![rows(0..6)]),
    );
    assert!(left.is_ok() != right.is_ok(), "{left:?} {right:?}");
    let table = cloud.latest(&url).await;
    assert_eq!(table.version(), 1);
    assert_eq!(numbers(&table).await.unwrap(), [0, 1, 2, 3, 4, 5]);

    // Two appends to one version: the later one commits again, past the first.
    let (left, right) = tokio::join!(add(&table, 6..8), add(&table, 8..10));
    left.unwrap();
    right.unwrap();
    let table = cloud.latest(&url).await;
    assert_eq!(table.version(), 3);
    let expected: Vec<i64> = (0..10).collect();
    assert_eq!(numbers(&table).await.unwrap(), expected);

    // Two deletes in one file: their deletion files are merged.
    let (left, right) = tokio::join!(delete(&table, &[1]), delete(&table, &[3]));
    left.unwrap();
    right.unwrap();
    let table = cloud.latest(&url).await;
    assert_eq!(table.version(), 5);
    update(&table, &[0]).await.unwrap();
    // The same row, planned on the version before that update.
    update(&table, &[0]).await.unwrap_err();
    let table = cloud.latest(&url).await;
    assert_eq!(table.version(), 6);
    let expected = [2, 4, 5, 6, 7, 8, 9, 10];
    assert_eq!(numbers(&table).await.unwrap(), expected);

    let first = cloud.at(&url, LanceRef::Version(1)).await.unwrap();
    assert_eq!(numbers(&first).await.unwrap(), [0, 1, 2, 3, 4, 5]);
    let options = BTreeMap::from([("before_version".to_owned(), "6".to_owned())]);
    let options = LanceVacuumOptions::parse(&options).unwrap();
    let removed = table.writable(Handle::current()).vacuum(options).await;
    let removed = removed.unwrap();
    assert_eq!((removed.old_versions, removed.failed_deletes), (5, 0));
    assert!(cloud.at(&url, LanceRef::Version(1)).await.is_err());
    let table = cloud.latest(&url).await;
    assert_eq!(numbers(&table).await.unwrap(), expected);
}

/// A data file larger than one part goes up as a multipart upload and reads back whole.
async fn a_large_file_goes_up_in_parts(cloud: &Cloud) {
    let url = format!("{}/t/", cloud.folder());
    let count = 7_000_000;
    let io = cloud.io();
    append(&cloud.session(&io, &url), &url, batch(0..count))
        .await
        .unwrap();
    assert_eq!(IoCounters::get(&io.counters().uploads_completed), 1);

    let table = open(cloud.session(&cloud.io(), &url), &url).await.unwrap();
    assert!(values(&table).await.into_iter().eq(0..count));
}

/// A table's session writes to no other folder, whatever the store would allow.
async fn other_folders_are_refused(cloud: &Cloud) {
    let base = cloud.folder();
    let session = cloud.session(&cloud.io(), &format!("{base}/t/"));
    // Beside the table, the start of its name, and above it.
    for other in ["other/", "t2/", ""] {
        let other = format!("{base}/{other}");
        let written = append(&session, &other, batch(0..3)).await;
        assert!(is_refusal(&written.unwrap_err()), "{other}");
        if cloud.live {
            let read = cloud.at(&other, LanceRef::Latest).await.unwrap_err();
            assert_eq!(read.error_class(), ErrorClass::PathNotFound, "{other}");
        }
    }
}

async fn check(cloud: Cloud) {
    other_folders_are_refused(&cloud).await;
    if cloud.live {
        a_table_lives_in(&cloud).await;
        a_large_file_goes_up_in_parts(&cloud).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn lance_tables_in_s3() {
    check(Cloud::s3()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lance_tables_in_gcs() {
    check(Cloud::gcs()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lance_tables_in_azure() {
    check(Cloud::azure()).await;
}

/// Another bucket is another store, which the table's credentials must not open.
#[tokio::test(flavor = "multi_thread")]
async fn another_bucket_is_refused() {
    let cloud = Cloud::s3();
    let session = cloud.session(&cloud.io(), &format!("{}/t/", cloud.folder()));
    let written = append(&session, "s3a://krishiv-other/t/", batch(0..3)).await;
    assert!(is_refusal(&written.unwrap_err()));
}
