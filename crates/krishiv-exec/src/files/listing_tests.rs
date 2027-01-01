// SPDX-License-Identifier: Apache-2.0
//! Which requests a listing makes, and how many at a time.
use std::time::Duration;

use krishiv_io::io::FaultStore;
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};

use super::*;

const LATENCY: Duration = Duration::from_millis(20);

/// Reads over a store in memory that holds `files` and counts its requests.
async fn reads_over(files: &[String]) -> (FileReads, Arc<FaultStore>) {
    reads_over_store(StoreId::new("file"), files).await
}

/// [`reads_over`] a store named `id`: a local one or a bucket.
async fn reads_over_store(id: StoreId, files: &[String]) -> (FileReads, Arc<FaultStore>) {
    let inner = Arc::new(InMemory::new());
    for f in files {
        inner
            .put(&Path::from(f.as_str()), PutPayload::from_static(b"1\n"))
            .await
            .unwrap();
    }
    let store = FaultStore::new(inner);
    let config = Config::new();
    let sched = IoScheduler::new(krishiv_io::IoConfig::from_config(&config));
    sched.register_store(id.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let reads = FileReads::new(
        sched.context(),
        Arc::new(FormatRegistry::with_defaults()),
        Arc::new(LocalPaths::new(id, "/")),
        Arc::new(config),
    );
    (reads, store)
}

async fn list(reads: &FileReads, paths: &[String]) -> Result<Vec<String>> {
    let paths: Vec<_> = paths.iter().cloned().map(OptionValue::Plain).collect();
    let schema = StructType::new(vec![krishiv_types::StructField::new(
        "a",
        DataType::Integer,
        true,
    )]);
    let listing = reads
        .listing_with_schema("csv", &paths, &BTreeMap::new(), Some(&schema))
        .await?;
    Ok(listing
        .files
        .iter()
        .map(|f| f.path.as_ref().to_owned())
        .collect())
}

/// The listing a glob expands over already says what each file is: asking
/// the store about every one again is a request a file, one after another.
#[tokio::test]
async fn a_glob_asks_nothing_more_about_the_files_it_lists() {
    let files: Vec<_> = (0..50).map(|i| format!("d/f{i:02}.csv")).collect();
    let (reads, store) = reads_over(&files).await;
    let one = list(&reads, &["/d/f00*.csv".to_owned()]).await.unwrap();
    assert_eq!(one, files[..1]);
    let for_one = store.stats().gets;
    let all = list(&reads, &["/d/*.csv".to_owned()]).await.unwrap();
    assert_eq!(all, files);
    assert_eq!(store.stats().gets - for_one, for_one);
}

/// A file named like a directory beside it is read as the file, as when it
/// is named without a glob.
#[tokio::test]
async fn a_glob_reads_an_object_that_is_also_a_prefix_as_the_file() {
    let files = ["d/a".to_owned(), "d/a/x.csv".to_owned()];
    let (reads, _) = reads_over(&files).await;
    let named = list(&reads, &["/d/a".to_owned()]).await.unwrap();
    assert_eq!(named, files[..1]);
    assert_eq!(list(&reads, &["/d/*".to_owned()]).await.unwrap(), named);
}

/// The time 40 roots take is that of a few, not 40 times that of one.
#[tokio::test(start_paused = true)]
async fn the_paths_of_a_read_are_listed_at_once() {
    let files: Vec<_> = (0..40).map(|i| format!("d{i:02}/f.csv")).collect();
    let dirs: Vec<_> = (0..40).map(|i| format!("/d{i:02}")).collect();
    for paths in [dirs, vec!["/d*".to_owned()]] {
        let (reads, store) = reads_over(&files).await;
        store.set_latency(LATENCY);
        store.set_list_latency(LATENCY);
        let start = tokio::time::Instant::now();
        assert_eq!(list(&reads, &paths).await.unwrap(), files);
        let took = start.elapsed();
        assert!(took < LATENCY * 40, "{paths:?} took {took:?}");
    }
}

/// The empty object a tool leaves for a directory (`d/p=1/`) is not a file a glob matches: the
/// rows below it are read, with and without one.
#[tokio::test]
async fn a_glob_reads_the_directories_of_a_bucket_that_have_markers() {
    let files = ["d/p=1/a.csv".to_owned(), "d/p=2/b.csv".to_owned()];
    let (reads, store) = reads_over_store(StoreId::new("s3://b"), &files).await;
    let marker = Path::from("d/p=1");
    store.put(&marker, PutPayload::new()).await.unwrap();
    store.set_directory_marker(marker);
    assert_eq!(list(&reads, &["/d/*".to_owned()]).await.unwrap(), files);
    assert_eq!(
        list(&reads, &["/d/*/*.csv".to_owned()]).await.unwrap(),
        files
    );
}

/// The marker of an empty `_spark_metadata` directory in a bucket is a streaming sink that has
/// committed no batch: the read has no files, whatever lies beside the log.
#[tokio::test]
async fn an_empty_sink_log_marker_in_a_bucket_hides_the_files() {
    let files = ["d/a.csv".to_owned()];
    let (reads, store) = reads_over_store(StoreId::new("s3://b"), &files).await;
    let marker = Path::from("d/_spark_metadata");
    store.put(&marker, PutPayload::new()).await.unwrap();
    store.set_directory_marker(marker);
    let read = list(&reads, &["/d".to_owned()]).await.unwrap();
    assert!(read.is_empty(), "{read:?}");
}

/// A streaming sink's compaction may delete a log batch that the read has already listed: the
/// read lists again and takes its files from the compacted log.
#[tokio::test(start_paused = true)]
async fn a_log_batch_compacted_away_during_the_read_is_listed_again() {
    let files = ["d/a.csv".to_owned(), "d/b.csv".to_owned()];
    let (reads, store) = reads_over(&files).await;
    let entry = |name: &str| format!(r#"{{"path":"file:///d/{name}","size":2,"isDir":false}}"#);
    let batch = Path::from("d/_spark_metadata/0");
    let first = format!("v1\n{}", entry("a.csv"));
    store.put(&batch, first.into()).await.unwrap();

    // The clock moves only in the loop below, in steps shorter than the latency: the requests
    // before the batch's finish, and the batch's stays open until the compaction is done.
    store.set_latency(LATENCY);
    let read = tokio::spawn(async move { list(&reads, &["/d".to_owned()]).await });
    while !store.take_get_log().iter().any(|get| get.path == batch) {
        assert!(!read.is_finished(), "the read never asked for the batch");
        tokio::time::advance(Duration::from_millis(1)).await;
    }
    store.set_latency(Duration::ZERO);
    let compacted = format!("v1\n{}\n{}", entry("a.csv"), entry("b.csv"));
    let compaction = Path::from("d/_spark_metadata/9.compact");
    store.put(&compaction, compacted.into()).await.unwrap();
    store.delete(&batch).await.unwrap();

    assert_eq!(read.await.unwrap().unwrap(), files);
}

/// What lies beside a table in a bucket is not asked about: neither its name nor its number
/// changes the requests of a read, and a path that is not there is still not found.
#[tokio::test]
async fn a_bucket_read_lists_only_its_own_path() {
    let mut files = vec!["w/t/f.csv".to_owned()];
    files.extend((0..50).map(|i| format!("w/t{i}/f.csv")));
    let (reads, store) = reads_over_store(StoreId::new("s3://b"), &files).await;
    let one = list(&reads, &["/w/t".to_owned()]).await.unwrap();
    assert_eq!(one, files[..1]);
    let stats = store.stats();
    // The commit log before and after the listing, and the listing itself.
    assert_eq!((stats.lists, stats.level_lists), (3, 0));
    let e = list(&reads, &["/w/no".to_owned()]).await.unwrap_err();
    assert_eq!(e.error_class().name(), "PATH_NOT_FOUND");
    assert_eq!(store.stats().level_lists, 0);
}

/// Of several paths that are not there the first one is named, whichever
/// answer comes first.
#[tokio::test]
async fn the_first_missing_path_is_the_one_reported() {
    let (reads, _) = reads_over(&["d/f.csv".to_owned()]).await;
    let paths = ["/d", "/no1", "ftp://no2/x", "/no3"].map(str::to_owned);
    let e = list(&reads, &paths).await.unwrap_err();
    assert_eq!(e.error_class().name(), "PATH_NOT_FOUND");
    assert!(e.to_string().contains("no1"), "{e}");
}

/// With `basePath` a file a read names, itself or by a glob, has the partition values of the
/// directories between the two.
#[tokio::test]
async fn a_named_file_takes_its_partitions_from_the_base_path() {
    let files = ["d/p=1/f.csv".to_owned(), "d/p=2/f.csv".to_owned()];
    let (reads, _) = reads_over(&files).await;
    let options = BTreeMap::from([("basePath".to_owned(), OptionValue::Plain("/d".to_owned()))]);
    let schema = StructType::new(vec![krishiv_types::StructField::new(
        "a",
        DataType::Integer,
        true,
    )]);
    for (path, found) in [("/d/p=1/f.csv", 1), ("/d/*/f.csv", 2)] {
        let paths = [OptionValue::Plain(path.to_owned())];
        let listing = reads
            .listing_with_schema("csv", &paths, &options, Some(&schema))
            .await
            .unwrap();
        assert_eq!(listing.files.len(), found, "{path}");
        assert_eq!(listing.schema.field(1).name(), "p", "{path}");
    }
}
