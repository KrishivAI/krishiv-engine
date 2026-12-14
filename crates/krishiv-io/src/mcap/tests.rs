// SPDX-License-Identifier: Apache-2.0
//! The MCAP reader's tests: the foxglove/mcap conformance files, chunks in
//! every codec with and without a summary, topic and time pushdown,
//! `count(*)` from the statistics, and damaged files.
//!
//! Ground truth: the conformance files of foxglove/mcap
//! (`tests/conformance/data`, MIT, vendored under
//! `crates/krishiv-io/tests/fixtures/mcap`) and the records each one holds,
//! listed by the MCAP project in the JSON file beside it. Spark has no MCAP
//! source, so there is no Spark oracle for this format. Other files are
//! written here byte by byte from the specification
//! (`website/docs/spec/index.md` of foxglove/mcap), so that chunk codecs,
//! indexes and damage can be chosen freely.

mod build;
mod conformance;
mod damage;
mod pushdown;
mod typed;

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use krishiv_common::error::KrishivError;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;

use super::McapFormat;
use crate::format::{FileFormat, UnitPlan};
use crate::io::{ByteRange, FileRef, IoConfig, IoContext, IoScheduler, StoreId};
use crate::options::FormatOptions;
use crate::request::ScanRequest;
use crate::{MetadataNeeds, ScanOptions, ScanStream};

const STORE: &str = "memory://mcap";

/// The local store of the vendored conformance files.
const LOCAL: &str = "file:///mcap-fixtures";

/// The directory of the vendored conformance files.
const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/mcap");

struct Env {
    rt: tokio::runtime::Runtime,
    io: IoContext,
    store: Arc<InMemory>,
}

impl Env {
    fn new() -> Self {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let store = Arc::new(InMemory::new());
        let sched = IoScheduler::new(IoConfig::default());
        sched.register_store(
            StoreId::new(STORE),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let fs = object_store::local::LocalFileSystem::new_with_prefix(FIXTURES).unwrap();
        sched.register_store(StoreId::new(LOCAL), Arc::new(fs) as Arc<dyn ObjectStore>);
        Self {
            rt,
            io: sched.context(),
            store,
        }
    }

    /// `bytes` as a file of the object store.
    fn put(&self, name: &str, bytes: Vec<u8>) -> FileRef {
        self.rt.block_on(async {
            let path = Path::from(name);
            object_store::ObjectStoreExt::put(self.store.as_ref(), &path, bytes.into())
                .await
                .unwrap();
            let meta = object_store::ObjectStoreExt::head(self.store.as_ref(), &path)
                .await
                .unwrap();
            FileRef::from_meta(StoreId::new(STORE), &meta)
        })
    }

    /// A conformance file, read from the local file system.
    fn local(&self, name: &str) -> FileRef {
        self.rt.block_on(async {
            let fs = object_store::local::LocalFileSystem::new_with_prefix(FIXTURES).unwrap();
            let meta = object_store::ObjectStoreExt::head(&fs, &Path::from(name))
                .await
                .unwrap();
            FileRef::from_meta(StoreId::new(LOCAL), &meta)
        })
    }

    fn try_options(&self, kv: &[(&str, &str)]) -> Result<FormatOptions, KrishivError> {
        let user = kv
            .iter()
            .map(|(k, v)| {
                (
                    (*k).to_owned(),
                    krishiv_common::secret::OptionValue::from_user(k, (*v).to_owned()),
                )
            })
            .collect();
        McapFormat
            .options()
            .parse(&user, &krishiv_common::config::Config::new())
            .map(|(o, _)| o)
    }

    fn options(&self, kv: &[(&str, &str)]) -> FormatOptions {
        self.try_options(kv).unwrap()
    }

    fn try_schema(&self, o: &FormatOptions) -> Result<SchemaRef, KrishivError> {
        self.try_schema_of(&[], o)
    }

    /// The schema of `files`: a typed read needs one to type its messages.
    fn try_schema_of(
        &self,
        files: &[FileRef],
        o: &FormatOptions,
    ) -> Result<SchemaRef, KrishivError> {
        self.rt
            .block_on(McapFormat.infer_schema(&self.io, files, o))
            .map_err(|e| e.into_error("(inferred)"))
    }

    fn schema(&self, o: &FormatOptions) -> SchemaRef {
        self.try_schema(o).unwrap()
    }

    fn scan(
        &self,
        file: &FileRef,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> Result<Vec<RecordBatch>, KrishivError> {
        self.scan_split(file, req, o, ByteRange::whole(file.size))
    }

    fn scan_split(
        &self,
        file: &FileRef,
        req: &ScanRequest,
        o: &FormatOptions,
        split: ByteRange,
    ) -> Result<Vec<RecordBatch>, KrishivError> {
        self.scan_in(file, req, o, split, None)
    }

    /// A scan under a memory pool of at most `limit` bytes.
    fn scan_in(
        &self,
        file: &FileRef,
        req: &ScanRequest,
        o: &FormatOptions,
        split: ByteRange,
        limit: Option<usize>,
    ) -> Result<Vec<RecordBatch>, KrishivError> {
        self.rt.block_on(async {
            let pool: Arc<dyn krishiv_memory::MemoryPool> =
                krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig {
                    limit,
                    ..krishiv_memory::MemoryConfig::default()
                });
            let id = pool.register("scan", None);
            let mut s = ScanStream::open(
                &self.io,
                &McapFormat,
                file.clone(),
                split,
                req,
                o,
                krishiv_memory::Reservation::new(pool, id),
                ScanOptions::default(),
            )
            .await?;
            let mut out = Vec::new();
            while let Some(b) = s.next_batch().await? {
                out.push(b);
            }
            Ok(out)
        })
    }

    /// Every column of the table `o` names, in one batch.
    #[expect(
        clippy::unwrap_in_result,
        reason = "a test helper: batches of one schema always concatenate"
    )]
    fn read(&self, file: &FileRef, o: &FormatOptions) -> Result<RecordBatch, KrishivError> {
        let schema = self.try_schema_of(std::slice::from_ref(file), o)?;
        let batches = self.scan(file, &ScanRequest::all(Arc::clone(&schema)), o)?;
        // A scan relaxes nested fields to nullable, as Spark's file sources do.
        let out = batches.first().map_or(schema, RecordBatch::schema);
        Ok(arrow_select::concat::concat_batches(&out, &batches).unwrap())
    }

    /// The decoder's own error reading every message of `bytes` (stored as
    /// `file`), fed whatever it asks for: the reason a scan reports only in
    /// its log. `None` if it reads through.
    fn decode_error(&self, file: &FileRef, bytes: &[u8], o: &FormatOptions) -> Option<String> {
        use crate::format::Step;

        let req = ScanRequest::all(self.schema(o));
        self.rt.block_on(async {
            let run = async {
                let m = self
                    .io
                    .read_metadata(&McapFormat, file, MetadataNeeds::default(), o)
                    .await
                    .map_err(|e| e.to_string())?;
                let units = McapFormat
                    .plan_units(m.as_ref(), &ByteRange::whole(file.size), &req)
                    .map_err(|e| e.to_string())?;
                let mut d = McapFormat
                    .open(&self.io, m, units, &req, o)
                    .await
                    .map_err(|e| e.to_string())?;
                loop {
                    match d.step().map_err(|e| e.to_string())? {
                        Step::NeedData(ranges) => {
                            let data = ranges
                                .into_iter()
                                .map(|r| {
                                    let at = |o: u64| usize::try_from(o).unwrap_or(usize::MAX);
                                    let b = bytes::Bytes::copy_from_slice(
                                        &bytes[at(r.start)..at(r.end)],
                                    );
                                    (r, b)
                                })
                                .collect();
                            d.push(data).map_err(|e| e.to_string())?;
                        }
                        Step::Batch(_) => {}
                        _ => return Ok::<(), String>(()),
                    }
                }
            };
            run.await.err()
        })
    }

    /// The units a whole-file read of `file` plans.
    fn units(&self, file: &FileRef, req: &ScanRequest, o: &FormatOptions) -> UnitPlan {
        self.rt.block_on(async {
            let m = self
                .io
                .read_metadata(&McapFormat, file, MetadataNeeds::default(), o)
                .await
                .unwrap();
            McapFormat
                .plan_units(m.as_ref(), &ByteRange::whole(file.size), req)
                .unwrap()
        })
    }
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}
