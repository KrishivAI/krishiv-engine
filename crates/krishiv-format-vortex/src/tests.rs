// SPDX-License-Identifier: Apache-2.0
//! `read_metadata` over files Vortex wrote at the pin, through a real
//! `IoContext` on an in-memory store. Built only with the `vortex` feature.
#![cfg(feature = "vortex")]

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_io::{FileMetadata, FileRef, FormatError, IoConfig, IoContext, IoScheduler, StoreId};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use vortex_edition::EditionSessionExt;
use vortex_edition::declarations::core::CORE_2026_08_2;
use vortex_file::WriteOptionsSessionExt;
use vortex_io::runtime::BlockingRuntime;
use vortex_io::runtime::current::CurrentThreadRuntime;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

use crate::read_metadata;

const STORE: &str = "mem";

pub(crate) struct Env {
    pub(crate) rt: tokio::runtime::Runtime,
    pub(crate) io: IoContext,
    store: Arc<InMemory>,
}

impl Env {
    pub(crate) fn new() -> Self {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let store = Arc::new(InMemory::new());
        let sched = IoScheduler::new(IoConfig::default());
        sched.register_store(
            StoreId::new(STORE),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        Self {
            rt,
            io: sched.context(),
            store,
        }
    }

    pub(crate) fn put(&self, name: &str, bytes: Vec<u8>) -> FileRef {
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

    pub(crate) fn read(&self, file: &FileRef) -> Result<Arc<crate::VortexMetadata>, FormatError> {
        self.rt.block_on(read_metadata(&self.io, file))
    }
}

pub(crate) fn batch(rows: i64) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
    let names: ArrayRef = Arc::new(StringArray::from_iter(
        (0..rows).map(|i| (i % 3 != 0).then(|| format!("name {i}"))),
    ));
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]);
    RecordBatch::try_new(Arc::new(schema), vec![ids, names]).unwrap()
}

/// A file Vortex writes from `batch` at the edition the note proposes.
pub(crate) fn vortex_file(batch: &RecordBatch) -> Vec<u8> {
    let rt = CurrentThreadRuntime::new();
    let session = VortexSession::empty()
        .with::<vortex_edition::EditionSession>()
        .with::<LayoutSession>()
        .with::<RuntimeSession>()
        .with_handle(rt.handle());
    vortex_file::register_default_encodings(&session);
    for declaration in vortex_edition::EDITION_DECLARATIONS {
        session.register_edition(declaration).unwrap();
    }
    session.enable_edition(CORE_2026_08_2).unwrap();
    let array = vortex_arrow::convert::from_arrow_batch(
        &krishiv_arrow_bridge::record_batch_60_to_59(batch).unwrap(),
        false,
    )
    .unwrap();
    let mut out = Vec::new();
    session
        .write_options()
        .blocking(&rt)
        .write(&mut out, array.to_array_iterator())
        .unwrap();
    out
}

#[test]
fn reads_the_schema_and_row_count_of_a_vortex_file() {
    let env = Env::new();
    let file = env.put("a.vortex", vortex_file(&batch(1000)));
    let m = env.read(&file).unwrap();
    assert_eq!(m.rows(), 1000);
    let schema = m.schema();
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.is_nullable()))
        .collect();
    assert_eq!(fields, [("id", false), ("name", true)]);
    assert_eq!(schema.field(0).data_type(), &DataType::Int64);
    let stats = m.statistics();
    assert_eq!(stats.rows, krishiv_io::Precision::Exact(1000));
    assert_eq!(stats.bytes, krishiv_io::Precision::Exact(file.size));
}

#[test]
fn a_file_with_no_rows_reads() {
    let env = Env::new();
    let file = env.put("empty.vortex", vortex_file(&batch(0)));
    assert_eq!(env.read(&file).unwrap().rows(), 0);
}

#[test]
fn a_file_that_is_not_vortex_is_a_corrupt_footer() {
    let env = Env::new();
    let file = env.put("x.vortex", b"PAR1 not a vortex file PAR1".to_vec());
    assert!(matches!(
        env.read(&file),
        Err(FormatError::CorruptFooter(_))
    ));
}

/// Every 7th truncation of a real file is a corrupt footer, and every single
/// bit flipped in its last 64 bytes (the postscript and the end marker) ends
/// in a corrupt footer or a footer; never a panic out of `read_metadata`.
#[test]
fn every_footer_read_is_reserved_from_the_query_pool() {
    let env = Env::new();
    // Enough long column names that the footer outgrows the first tail read.
    let fields: Vec<_> = (0..3000)
        .map(|i| Field::new(format!("column_{i:0>40}"), DataType::Int64, false))
        .collect();
    let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1));
    let columns = vec![values; fields.len()];
    let wide = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let file = env.put("wide.vortex", vortex_file(&wide));
    let pool = TreePool::new(&MemoryConfig::default()).child("query", None);
    let io = env.io.clone().with_memory(Arc::clone(&pool));
    let meta = env.rt.block_on(read_metadata(&io, &file)).unwrap();
    let footer_bytes = meta.footer_bytes();
    assert!(footer_bytes > (64 << 10) + 8, "one read was enough");
    assert!(
        pool.peak_reserved() >= footer_bytes,
        "reserved {} of {footer_bytes} footer bytes",
        pool.peak_reserved()
    );
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn truncated_and_bit_flipped_footers_fail_typed() {
    let env = Env::new();
    let bytes = vortex_file(&batch(100));
    for cut in (0..bytes.len()).step_by(7) {
        let file = env.put("cut.vortex", bytes[..cut].to_vec());
        match env.read(&file) {
            Err(FormatError::CorruptFooter(_)) => {}
            other => panic!("cut at {cut}: {other:?}"),
        }
    }
    let from = bytes.len().saturating_sub(64);
    for byte in from..bytes.len() {
        for bit in 0..8 {
            let mut flipped = bytes.clone();
            flipped[byte] ^= 1 << bit;
            let file = env.put("flip.vortex", flipped);
            match env.read(&file) {
                // `Failed`: the flip renamed an encoding in the footer.
                Ok(_) | Err(FormatError::CorruptFooter(_) | FormatError::Failed(_)) => {}
                Err(e) => panic!("bit {bit} of byte {byte}: {e:?}"),
            }
        }
    }
}
