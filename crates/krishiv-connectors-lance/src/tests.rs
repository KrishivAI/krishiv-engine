// SPDX-License-Identifier: Apache-2.0
//! Lance writes and reads tables through our stores, and only through them.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array_59::cast::AsArray;
use arrow_array_59::types::Int64Type;
use arrow_array_59::{Int64Array, RecordBatch, RecordBatchIterator};
use arrow_schema_59::{DataType, Field, Schema};
use futures::TryStreamExt;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_io::{
    IoConfig, IoContext, IoCounters, IoScheduler, SettledLocalFileSystem, StoreId, StoreRegistry,
};
use lance_file::version::LanceFileVersion;
use lance_table_runtime::fragment::FragReadConfig;
use lance_table_runtime::session::TableSession;
use lance_table_runtime::{InsertBuilder, Table, TableBuilder, WriteMode, WriteParams};

use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::places::Places;
use crate::store::IoStore;
use crate::{ElsewhereCheck, LanceCaches, LanceSession};

mod scans;

/// A query's context whose local store is `local`.
fn context(local: impl ObjectStore) -> IoContext {
    let sched = Arc::new(IoScheduler::new(IoConfig::default()));
    sched.register_store(StoreId::new("file"), Arc::new(local));
    sched.context()
}

/// A session for the table in `root` that may use nothing else.
fn lance_session(ctx: &IoContext, root: &Path) -> Arc<TableSession> {
    session_allowing(ctx, root, Arc::new(|_, _| false))
}

fn session_allowing(ctx: &IoContext, root: &Path, elsewhere: ElsewhereCheck) -> Arc<TableSession> {
    let caches = LanceCaches::with_capacity(1 << 20, 1 << 20);
    session_with(ctx, root, elsewhere, &caches)
}

fn session_with(
    ctx: &IoContext,
    root: &Path,
    elsewhere: ElsewhereCheck,
    caches: &LanceCaches,
) -> Arc<TableSession> {
    let registry = Arc::new(StoreRegistry::new(Arc::new(Config::default())));
    let root = url(root).parse().unwrap();
    LanceSession::new(
        ctx.clone(),
        registry,
        BTreeMap::new(),
        root,
        elsewhere,
        caches,
    )
    .unwrap()
    .inner
}

fn url(folder: &Path) -> String {
    url::Url::from_directory_path(folder).unwrap().to_string()
}

fn batch(values: std::ops::Range<i64>) -> RecordBatch {
    let schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
    let column = Int64Array::from_iter_values(values);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(column)]).unwrap()
}

async fn append(
    session: &Arc<TableSession>,
    url: &str,
    batch: RecordBatch,
) -> lance_core::Result<Table> {
    let params = WriteParams {
        mode: WriteMode::Append,
        // One file for each append.
        max_rows_per_file: 10_000_000,
        data_storage_version: Some(LanceFileVersion::V2_3),
        // Not `with_default_session`: Lance would then write the files with a
        // store of its own, past ours.
        session: Some(Arc::clone(session)),
        ..Default::default()
    };
    let schema = batch.schema();
    InsertBuilder::new(url)
        .with_params(&params)
        .execute_stream(RecordBatchIterator::new([Ok(batch)], schema))
        .await
}

async fn open(session: Arc<TableSession>, url: &str) -> lance_core::Result<Table> {
    TableBuilder::from_uri(url)
        .with_session(session)
        .load()
        .await
}

async fn values(table: &Table) -> Vec<i64> {
    let mut all = Vec::new();
    for fragment in table.get_fragments() {
        let rows = fragment.count_rows().await.unwrap();
        let reader = fragment
            .open(table.schema(), FragReadConfig::default())
            .await
            .unwrap();
        let read = reader.read_range_as_batch(0..rows).await.unwrap();
        all.extend(read.column(0).as_primitive::<Int64Type>().values());
    }
    all
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_and_reads_a_table_through_the_io_context() {
    let dir = tempfile::tempdir().unwrap();
    // A space: the URL encodes it, the file name does not.
    let folder = dir.path().join("my table");
    let ctx = context(SettledLocalFileSystem::new());
    let writer = lance_session(&ctx, &folder);
    // Large enough for a multipart upload (parts are 16 MiB).
    let rows = 7_000_000;
    append(&writer, &url(&folder), batch(0..rows))
        .await
        .unwrap();
    append(&writer, &url(&folder), batch(rows..rows + 10))
        .await
        .unwrap();
    assert!(folder.join("_versions").is_dir());
    assert_eq!(IoCounters::get(&ctx.counters().uploads_completed), 1);

    let ctx = context(SettledLocalFileSystem::new());
    let table = open(lance_session(&ctx, &folder), &url(&folder))
        .await
        .unwrap();
    assert_eq!(table.count_fragments(), 2);
    assert_eq!(
        table.count_rows().await.unwrap(),
        usize::try_from(rows).unwrap() + 10
    );
    assert!(values(&table).await.into_iter().eq(0..rows + 10));
}

/// Whether `error` or one of its causes is the engine's refusal.
fn is_refusal(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut cause = Some(error);
    while let Some(e) = cause {
        if let Some(e) = e.downcast_ref::<KrishivError>() {
            return e.error_class() == ErrorClass::KrishivInsufficientPermissions;
        }
        cause = match e.downcast_ref() {
            // Its `source` leaves out the error it shares.
            Some(lance_core::Error::Shared { source, .. }) => Some(&**source),
            _ => e.source(),
        };
    }
    false
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_outside_the_table_needs_permission() {
    let (own, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let ctx = context(SettledLocalFileSystem::new());
    append(
        &lance_session(&ctx, other.path()),
        &url(other.path()),
        batch(0..3),
    )
    .await
    .unwrap();

    let session = lance_session(&ctx, own.path());
    append(&session, &url(own.path()), batch(0..3))
        .await
        .unwrap();
    let read = open(Arc::clone(&session), &url(other.path())).await;
    assert!(is_refusal(&read.unwrap_err()));
    let new = other.path().join("new");
    let written = append(&session, &url(&new), batch(0..3)).await;
    assert!(is_refusal(&written.unwrap_err()));
    assert!(!new.exists());

    let prefix = format!("file:{}/", other.path().display());
    let allowed: ElsewhereCheck =
        Arc::new(move |place, _| format!("{place}/").starts_with(&prefix));
    let session = session_allowing(&ctx, own.path(), allowed);
    let table = open(session, &url(other.path())).await.unwrap();
    assert_eq!(values(&table).await, [0, 1, 2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_tables_own_folder_is_listed_or_read() {
    let base = tempfile::tempdir().unwrap();
    for folder in ["t", "t2"] {
        std::fs::create_dir(base.path().join(folder)).unwrap();
        std::fs::write(base.path().join(folder).join("f"), "abc").unwrap();
    }
    let at = |folder: &str| ObjectPath::from_absolute_path(base.path().join(folder)).unwrap();
    let root = url(&base.path().join("t")).parse().unwrap();
    let places = Places::new(&root, Some(at("t")), Arc::new(|_, _| false));
    let ctx = context(SettledLocalFileSystem::new());
    let store = IoStore::new(ctx, StoreId::new("file"), places);

    let own: Vec<_> = store.list(Some(&at("t"))).try_collect().await.unwrap();
    assert_eq!(own.len(), 1);
    assert_eq!(store.get_range(&at("t/f"), 1..3).await.unwrap(), "bc");
    let listed = store.list_with_delimiter(Some(&at("t"))).await.unwrap();
    assert_eq!(listed.objects.len(), 1);

    let refused = |e: object_store::Error| is_refusal(&e);
    assert!(refused(
        store.get_range(&at("t2/f"), 1..3).await.unwrap_err()
    ));
    // A folder with the same start of its name, the one above, and the whole store.
    for outside in [Some(at("t2")), Some(at("")), None] {
        let listed = store.list(outside.as_ref()).try_collect::<Vec<_>>().await;
        assert!(refused(listed.unwrap_err()), "{outside:?}");
        let listed = store.list_with_delimiter(outside.as_ref()).await;
        assert!(refused(listed.unwrap_err()), "{outside:?}");
    }
}

/// Files of the table that are links: to a folder the session does not allow, then to one it does.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn files_behind_a_link_need_permission() {
    for linked in ["data", "_versions"] {
        let base = tempfile::tempdir().unwrap();
        let base = base.path().canonicalize().unwrap();
        let (table, other) = (base.join("t"), base.join("other"));
        std::fs::create_dir(&table).unwrap();
        let ctx = context(SettledLocalFileSystem::new());
        append(&lance_session(&ctx, &table), &url(&table), batch(0..3))
            .await
            .unwrap();
        std::fs::rename(table.join(linked), &other).unwrap();
        std::os::unix::fs::symlink(&other, table.join(linked)).unwrap();

        // A context of its own, so nothing is remembered from the write.
        let ctx = context(SettledLocalFileSystem::new());
        let session = lance_session(&ctx, &table);
        let before = std::fs::read_dir(&other).unwrap().count();
        let written = append(&session, &url(&table), batch(3..5)).await;
        assert!(is_refusal(&written.unwrap_err()), "{linked}");
        assert_eq!(std::fs::read_dir(&other).unwrap().count(), before);

        let allowed: ElsewhereCheck = Arc::new(move |place, _| {
            let file = Path::new(place.strip_prefix("file:").unwrap());
            file.canonicalize().is_ok_and(|f| f.starts_with(&other))
        });
        let session = session_allowing(&ctx, &table, allowed);
        let read = open(session, &url(&table)).await.unwrap();
        assert_eq!(values(&read).await, [0, 1, 2], "{linked}");
    }
}

/// A cached entry is served without asking the store, so it must not reach another principal.
#[tokio::test(flavor = "multi_thread")]
async fn principals_do_not_share_cache_entries() {
    let folder = tempfile::tempdir().unwrap();
    let root = url(folder.path());
    let ctx = context(SettledLocalFileSystem::new());
    append(&lance_session(&ctx, folder.path()), &root, batch(0..3))
        .await
        .unwrap();

    let caches = LanceCaches::with_capacity(1 << 20, 1 << 20);
    let mut bytes_read = Vec::new();
    for name in ["ada", "bo", "ada"] {
        let principal = Principal::new(name, PrincipalKind::User);
        // A context of its own, so its counters start at 0.
        let ctx = context(SettledLocalFileSystem::new()).with_principal(Arc::new(principal));
        let session = session_with(&ctx, folder.path(), Arc::new(|_, _| false), &caches);
        let table = open(session, &root).await.unwrap();
        assert_eq!(values(&table).await, [0, 1, 2]);
        bytes_read.push(IoCounters::get(&ctx.counters().bytes_read));
    }
    // The second read by ada shows that the cache does save reads.
    assert!(bytes_read[2] < bytes_read[0], "{bytes_read:?}");
    assert_eq!(bytes_read[1], bytes_read[0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scheme_we_do_not_serve_is_refused() {
    let session = lance_session(&context(SettledLocalFileSystem::new()), Path::new("/t"));
    for url in ["memory://t", "file-object-store:///tmp/t", "oss://b/t"] {
        let error = open(Arc::clone(&session), url)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("No object store provider"), "{url}: {error}");
    }
}
