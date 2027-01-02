// SPDX-License-Identifier: Apache-2.0
//! A table of files reads the files it was opened with. Spark 4.2 keeps a
//! file-backed temporary view's listing from the view's creation, so a
//! query after the files were overwritten fails with
//! `FAILED_READ_FILE.FILE_NOT_EXIST`; Krishiv lists a view's paths again
//! for each query (ADR 0023), so it reads the files as they are. This test
//! pins both halves at the planner: a plan over a stale listing fails as
//! Spark does, a plan over a fresh listing reads the new files.

use std::path::Path;

use krishiv_common::error::ErrorClass;

use super::tpch::{parquet_files, rows};

#[test]
fn a_fresh_listing_reads_overwritten_files() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/planner/t.parquet");
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("v")).unwrap();
    std::fs::copy(&fixture, dir.path().join("v/part-0.parquet")).unwrap();
    let list = || -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(dir.path().join("v"))
            .unwrap()
            .map(|e| format!("v/{}", e.unwrap().file_name().to_string_lossy()))
            .collect();
        v.sort();
        v
    };
    let sql = "SELECT count(*) FROM v";
    let stale = parquet_files(dir.path(), &[("v", list())], true, &rt);
    let plan = stale.plan_sql(sql).unwrap();
    assert_eq!(rows(&super::run(&plan).unwrap()), ["8"]);

    // Overwrite: the old file goes, two new ones come.
    std::fs::remove_file(dir.path().join("v/part-0.parquet")).unwrap();
    for f in ["v/part-1.parquet", "v/part-2.parquet"] {
        std::fs::copy(&fixture, dir.path().join(f)).unwrap();
    }
    let e = super::run(&stale.plan_sql(sql).unwrap()).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::FailedReadFileFileNotExist,
        "{e}"
    );
    let fresh = parquet_files(dir.path(), &[("v", list())], true, &rt);
    assert_eq!(
        rows(&super::run(&fresh.plan_sql(sql).unwrap()).unwrap()),
        ["16"]
    );
}

/// A table of many files opens on a multi-threaded runtime's task (the
/// future is `Send`), reading the footers in bounded chunks at a small
/// request limit; the statistics cover every file.
#[test]
fn a_table_of_many_files_opens_in_chunks() {
    use krishiv_exec::planner::{FileTable, TableProvider as _};
    use krishiv_io::parquet::ParquetFormat;
    use krishiv_io::{FileFormat, FileRef, FormatOptions, IoConfig, IoScheduler, StoreId};
    use krishiv_plan::Literal;
    use object_store::ObjectStore;
    use std::sync::Arc;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/planner");
    let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&dir).unwrap());
    let sched = IoScheduler::new(IoConfig {
        max_concurrent_requests: 3,
        ..IoConfig::default()
    });
    let id = StoreId::new("file://");
    sched.register_store(id.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let meta = rt
        .block_on(object_store::ObjectStoreExt::head(
            store.as_ref(),
            &object_store::path::Path::from("t.parquet"),
        ))
        .unwrap();
    // 301 files: 25 full chunks of 12 pending reads and one of 1.
    let files: Vec<FileRef> = (0..301)
        .map(|_| FileRef::from_meta(id.clone(), &meta))
        .collect();
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "id",
        arrow_schema::DataType::Int32,
        true,
    )]));
    let format: Arc<dyn FileFormat> = Arc::new(ParquetFormat);
    let options = FormatOptions::defaults(ParquetFormat.options());
    let io = sched.context();
    let table = rt
        .block_on(rt.spawn(async move {
            let config = krishiv_common::config::Config::new();
            FileTable::open(format, io, schema, files, options, &config, 4).await
        }))
        .unwrap()
        .unwrap();
    let stats = table.statistics().unwrap();
    assert_eq!(stats.rows, 301 * 8);
    let id = &stats.columns["id"];
    assert_eq!(id.min, Some(Literal::Integer(1)));
    assert_eq!(id.max, Some(Literal::Integer(8)));
    assert_eq!(id.nulls, Some(0));
}

/// A table opened again over other files has their statistics and keeps its columns.
#[test]
fn a_reopened_table_describes_its_new_files() {
    use krishiv_common::config::Config;
    use krishiv_exec::planner::{FileTable, ListedFile, TableProvider as _};
    use krishiv_io::parquet::ParquetFormat;
    use krishiv_io::{FileFormat, FileRef, FormatOptions, IoConfig, IoScheduler, StoreId};
    use object_store::ObjectStore;
    use std::sync::Arc;

    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/planner");
    let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&dir).unwrap());
    let sched = IoScheduler::new(IoConfig::default());
    let id = StoreId::new("file://");
    sched.register_store(id.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let at = object_store::path::Path::from("t.parquet");
    let meta = rt
        .block_on(object_store::ObjectStoreExt::head(store.as_ref(), &at))
        .unwrap();
    let file = FileRef::from_meta(id, &meta);
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "id",
        arrow_schema::DataType::Int32,
        true,
    )]));
    let format: Arc<dyn FileFormat> = Arc::new(ParquetFormat);
    let options = FormatOptions::defaults(ParquetFormat.options());
    let config = Config::new();
    rt.block_on(async {
        let files = vec![file];
        let open = FileTable::open(format, sched.context(), schema, files, options, &config, 2);
        let old = open.await.unwrap();
        let there = old.listed()[0].clone();
        assert!(!there.gone);
        let gone = ListedFile {
            gone: true,
            ..there.clone()
        };
        let listed = vec![there.clone(), gone, there];
        let new = old.reopened(listed.clone(), &config, 2).await.unwrap();
        assert_eq!(new.listed(), listed);
        assert_eq!(old.statistics().unwrap().rows, 8);
        assert_eq!(new.statistics().unwrap().rows, 16);
        assert_eq!(new.files().len(), 2);
    });
}

/// A table's footers are decoded on several threads of the I/O runtime, and
/// no more of them are in progress than the request limit allows.
#[test]
fn a_table_decodes_its_footers_on_several_threads() {
    use futures::future::BoxFuture;
    use krishiv_exec::planner::{FileTable, TableProvider as _};
    use krishiv_io::parquet::ParquetFormat;
    use krishiv_io::{
        ByteRange, Capabilities, Decoder, Encoder, FileFormat, FileMetadata, FileRef,
        FormatOptions, FormatResult, IoConfig, IoContext, IoScheduler, MetadataNeeds, OptionSchema,
        ScanRequest, StoreId, UnitPlan,
    };
    use object_store::ObjectStore;
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::Duration;

    const FILES: usize = 40;
    const LIMIT: usize = 3;

    #[derive(Default)]
    struct Seen {
        /// Reads begun and not ended, and the most there were.
        reading: usize,
        most_reading: usize,
        /// Reads that hold their thread now.
        holding: usize,
        /// Two reads held a thread each at the same time.
        met: bool,
        /// A read waited for a second one in vain; the others do not wait.
        alone: bool,
    }

    /// Parquet whose footer reads hold their thread, as decoding does, until
    /// a second one holds another.
    #[derive(Default)]
    struct Meeting(Mutex<Seen>, Condvar);

    impl Meeting {
        fn hold_thread(&self) {
            let mut seen = self.0.lock().unwrap();
            seen.holding += 1;
            if seen.holding > 1 {
                seen.met = true;
                self.1.notify_all();
            }
            let (mut seen, waited) = self
                .1
                .wait_timeout_while(seen, Duration::from_secs(20), |s| !s.met && !s.alone)
                .unwrap();
            seen.alone |= waited.timed_out();
            seen.holding -= 1;
        }
    }

    impl FileFormat for Meeting {
        fn name(&self) -> &'static str {
            ParquetFormat.name()
        }
        fn options(&self) -> &'static OptionSchema {
            ParquetFormat.options()
        }
        fn capabilities(&self, o: &FormatOptions) -> Capabilities {
            ParquetFormat.capabilities(o)
        }
        fn file_suffix(&self, o: &FormatOptions) -> String {
            ParquetFormat.file_suffix(o)
        }
        fn read_metadata<'a>(
            &'a self,
            io: &'a IoContext,
            file: &'a FileRef,
            needs: MetadataNeeds,
            o: &'a FormatOptions,
        ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
            Box::pin(async move {
                {
                    let mut seen = self.0.lock().unwrap();
                    seen.reading += 1;
                    seen.most_reading = seen.most_reading.max(seen.reading);
                }
                let read = ParquetFormat.read_metadata(io, file, needs, o).await;
                self.hold_thread();
                self.0.lock().unwrap().reading -= 1;
                read
            })
        }
        fn plan_units(
            &self,
            m: &dyn FileMetadata,
            split: &ByteRange,
            req: &ScanRequest,
        ) -> FormatResult<UnitPlan> {
            ParquetFormat.plan_units(m, split, req)
        }
        fn open<'a>(
            &'a self,
            io: &'a IoContext,
            m: Arc<dyn FileMetadata>,
            units: UnitPlan,
            req: &'a ScanRequest,
            o: &'a FormatOptions,
        ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
            ParquetFormat.open(io, m, units, req, o)
        }
        fn writer<'a>(
            &'a self,
            io: &'a IoContext,
            schema: arrow_schema::SchemaRef,
            o: &'a FormatOptions,
        ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
            ParquetFormat.writer(io, schema, o)
        }
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/planner/t.parquet");
    let dir = tempfile::tempdir().unwrap();
    let store =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let sched = IoScheduler::with_runtime(
        IoConfig {
            max_concurrent_requests: LIMIT,
            ..IoConfig::default()
        },
        rt.handle().clone(),
    );
    let id = StoreId::new("file://");
    sched.register_store(id.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    // Files of their own: reads of one file share one footer read.
    let files: Vec<FileRef> = (0..FILES)
        .map(|i| {
            let name = format!("part-{i:03}.parquet");
            std::fs::copy(&fixture, dir.path().join(&name)).unwrap();
            let path = object_store::path::Path::from(name);
            let meta = rt
                .block_on(object_store::ObjectStoreExt::head(store.as_ref(), &path))
                .unwrap();
            FileRef::from_meta(id.clone(), &meta)
        })
        .collect();
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "id",
        arrow_schema::DataType::Int32,
        true,
    )]));
    let meeting = Arc::new(Meeting::default());
    let format: Arc<dyn FileFormat> = Arc::clone(&meeting) as Arc<dyn FileFormat>;
    let options = FormatOptions::defaults(ParquetFormat.options());
    let io = sched.context();
    let table = rt
        .block_on(rt.spawn(async move {
            let config = krishiv_common::config::Config::new();
            FileTable::open(format, io, schema, files, options, &config, 4).await
        }))
        .unwrap()
        .unwrap();
    assert_eq!(table.statistics().unwrap().rows, FILES as u64 * 8);
    let seen = meeting.0.lock().unwrap();
    assert!(seen.met, "one thread decoded every footer");
    assert!(
        seen.most_reading <= LIMIT,
        "{} footers read at once at a limit of {LIMIT}",
        seen.most_reading
    );
}

/// A query reads each file's footer once, however small the metadata cache:
/// the footers the table was opened with are the ones its scan uses (R-SMALL1
/// SF-1; many small files outgrow the cache).
#[test]
fn a_query_reads_each_footer_once_when_the_cache_is_too_small() {
    use std::sync::atomic::Ordering;

    const FILES: usize = 60;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/planner/t.parquet");
    let dir = tempfile::tempdir().unwrap();
    let names: Vec<String> = (0..FILES).map(|i| format!("part-{i:03}.parquet")).collect();
    for n in &names {
        std::fs::copy(&fixture, dir.path().join(n)).unwrap();
    }
    // Room for a few footers, not for sixty.
    let io_config = krishiv_io::IoConfig {
        metadata_cache_bytes: 32 << 10,
        ..krishiv_io::IoConfig::default()
    };
    let (tables, io) =
        super::tpch::parquet_files_io(dir.path(), &[("v", names)], true, &[], io_config, &rt);
    assert!(
        io.scheduler().cache().stats().evictions > 0,
        "the footers must outgrow the cache"
    );
    let plan = tables.plan_sql("SELECT sum(id) FROM v").unwrap();
    assert_eq!(
        rows(&super::run(&plan).unwrap()),
        [(36 * FILES).to_string()]
    );
    // The helper reads the first file's footer for the schema; it may be
    // evicted before the table is opened.
    let reads = io.counters().cache_misses.load(Ordering::Relaxed);
    assert!(
        reads <= FILES as u64 + 1,
        "{reads} footer reads for {FILES} files"
    );
}

/// A driver that reads several files reads each footer once even when neither the cache nor the
/// table keeps it: the footer read ahead of the next file is held until that file is opened.
#[test]
fn a_footer_read_ahead_is_not_read_again() {
    use krishiv_exec::ExecutorConfig;
    use krishiv_memory::{MemoryConfig, TreePool};
    use std::sync::atomic::Ordering;

    // Enough for several files in each of the table's partitions: a file is read ahead only of
    // another one of its morsel.
    const FILES: usize = 60;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/planner/t.parquet");
    let dir = tempfile::tempdir().unwrap();
    let names: Vec<String> = (0..FILES).map(|i| format!("part-{i:03}.parquet")).collect();
    for n in &names {
        std::fs::copy(&fixture, dir.path().join(n)).unwrap();
    }
    // On, but with room for no footer.
    let io_config = krishiv_io::IoConfig {
        metadata_cache_bytes: 1,
        ..krishiv_io::IoConfig::default()
    };
    let (tables, io) =
        super::tpch::parquet_files_io(dir.path(), &[("v", names)], true, &[], io_config, &rt);
    let plan = tables.plan_sql("SELECT sum(id) FROM v").unwrap();
    drop(tables.files[0].take_footers());
    assert_eq!(
        io.scheduler().pinned_metadata_bytes(),
        0,
        "no one holds the footers"
    );

    let misses = || io.counters().cache_misses.load(Ordering::Relaxed);
    let before = misses();
    // One driver, so it reads all the files.
    let one = ExecutorConfig {
        compute_threads: 1,
        ..ExecutorConfig::default()
    };
    let out = super::run_on(&plan, &TreePool::new(&MemoryConfig::default()), &one).0;
    assert_eq!(rows(&out.unwrap()), [(36 * FILES).to_string()]);
    assert_eq!(misses() - before, FILES as u64);
}
