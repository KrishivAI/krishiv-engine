// SPDX-License-Identifier: Apache-2.0
//! The conformance suite over the Vortex format.
//!
//! The suite writes its files through the format under test. Some tests need
//! blocks of a set number of rows, which `VortexFormat` has no option for:
//! for those [`Written`] holds the rows back and lets Vortex write them when
//! the file ends. Every other call goes to `VortexFormat` unchanged.
#![cfg(feature = "vortex")]

use std::sync::{Arc, LazyLock};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_format_vortex::VortexFormat;
use krishiv_io::{
    ByteRange, Capabilities, Decoder, Encoder, FileFormat, FileMetadata, FileRef, FileStatistics,
    FormatError, FormatOptions, FormatResult, IoContext, MetadataNeeds, OptionDefault, OptionKind,
    OptionSchema, OptionSpec, Precision, ScanRequest, UnitPlan, WrittenFile,
};
use krishiv_testkit::file_format::FormatFixture;
use vortex_edition::EditionSessionExt;
use vortex_edition::declarations::core::CORE_2026_08_2;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::runtime::BlockingRuntime;
use vortex_io::runtime::current::CurrentThreadRuntime;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

const UNIT_ROWS: &str = "unitRows";

static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "vortex",
    options: &[OptionSpec {
        name: UNIT_ROWS,
        kind: OptionKind::Int {
            min: 1,
            max: 1 << 20,
        },
        default: OptionDefault::None,
        conf_fallback: None,
        metadata_key: false,
        doc: "Rows of a row block, for the tests.",
    }],
});

/// `VortexFormat`, whose files have blocks of [`UNIT_ROWS`] rows when a test
/// asks for them.
#[derive(Debug, Clone, Copy)]
struct Written;

impl FileFormat for Written {
    fn name(&self) -> &'static str {
        VortexFormat.name()
    }

    fn options(&self) -> &'static OptionSchema {
        &OPTIONS
    }

    fn capabilities(&self, o: &FormatOptions) -> Capabilities {
        VortexFormat.capabilities(o)
    }

    fn file_suffix(&self, o: &FormatOptions) -> String {
        VortexFormat.file_suffix(o)
    }

    fn read_metadata<'a>(
        &'a self,
        io: &'a IoContext,
        file: &'a FileRef,
        needs: MetadataNeeds,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        VortexFormat.read_metadata(io, file, needs, o)
    }

    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        VortexFormat.plan_units(m, split, req)
    }

    fn open<'a>(
        &'a self,
        io: &'a IoContext,
        m: Arc<dyn FileMetadata>,
        units: UnitPlan,
        req: &'a ScanRequest,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        VortexFormat.open(io, m, units, req, o)
    }

    fn writer<'a>(
        &'a self,
        io: &'a IoContext,
        schema: SchemaRef,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        let unit_rows = o.int(UNIT_ROWS).and_then(|n| usize::try_from(n).ok());
        if unit_rows.is_none() {
            return VortexFormat.writer(io, schema, o);
        }
        Box::pin(std::future::ready(Ok(Box::new(HeldRows {
            schema,
            unit_rows,
            batches: Vec::new(),
        }) as Box<dyn Encoder>)))
    }

    fn check_write(&self, schema: &SchemaRef, o: &FormatOptions) -> FormatResult<()> {
        VortexFormat.check_write(schema, o)
    }
}

/// The rows of a file with blocks of a set size, written at the end.
struct HeldRows {
    schema: SchemaRef,
    unit_rows: Option<usize>,
    batches: Vec<RecordBatch>,
}

impl HeldRows {
    fn held(&self) -> usize {
        self.batches
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .sum()
    }
}

impl Encoder for HeldRows {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        self.batches.push(batch.clone());
        Ok(())
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        None
    }

    fn finish(self: Box<Self>) -> FormatResult<WrittenFile> {
        let rows = arrow_select::concat::concat_batches(&self.schema, &self.batches)
            .map_err(|e| FormatError::WriteFailed(e.to_string()))?;
        let file = write(&rows, self.unit_rows)?;
        let mut statistics = FileStatistics::with_rows(Precision::Exact(rows.num_rows() as u64));
        statistics.bytes = Precision::Exact(file.len() as u64);
        Ok(WrittenFile::new(file.into(), statistics))
    }

    fn buffered_bytes(&self) -> usize {
        self.held()
    }

    fn written_bytes(&self) -> u64 {
        self.held() as u64
    }
}

fn write(rows: &RecordBatch, unit_rows: Option<usize>) -> FormatResult<Vec<u8>> {
    let failed = |e: &dyn std::fmt::Display| FormatError::WriteFailed(e.to_string());
    let rt = CurrentThreadRuntime::new();
    let session = VortexSession::empty()
        .with::<vortex_edition::EditionSession>()
        .with::<LayoutSession>()
        .with::<RuntimeSession>()
        .with_handle(rt.handle());
    vortex_file::register_default_encodings(&session);
    for declaration in vortex_edition::EDITION_DECLARATIONS {
        session
            .register_edition(declaration)
            .map_err(|e| failed(&e))?;
    }
    session
        .enable_edition(CORE_2026_08_2)
        .map_err(|e| failed(&e))?;
    let array = vortex_arrow::convert::from_arrow_batch(
        &krishiv_arrow_bridge::record_batch_60_to_59(rows).map_err(|e| failed(&e))?,
        false,
    )
    .map_err(|e| failed(&e))?;
    let mut strategy = WriteStrategyBuilder::from_session(&session);
    if let Some(n) = unit_rows {
        // Without the byte target a block keeps exactly its rows.
        strategy = strategy
            .with_row_block_size(n)
            .with_data_block_target_bytes(None);
    }
    let mut out = Vec::new();
    session
        .write_options()
        .with_strategy(strategy.build())
        .blocking(&rt)
        .write(&mut out, array.to_array_iterator())
        .map_err(|e| failed(&e))?;
    Ok(out)
}

#[derive(Debug, Clone, Copy)]
struct VortexFixture;

impl FormatFixture for VortexFixture {
    fn format(&self) -> Arc<dyn FileFormat> {
        Arc::new(Written)
    }

    fn unit_rows(&self, rows: usize) -> Vec<(String, String)> {
        vec![(UNIT_ROWS.to_owned(), rows.to_string())]
    }

    fn supports_field_ids(&self) -> bool {
        // A Vortex type has names and no field metadata.
        false
    }

    fn supports(&self, dt: &DataType) -> bool {
        // vortex-spark refuses a VOID column, and so does the writer
        // (`writer_tests.rs` checks the refusal). The Variant placeholder is
        // told from a plain struct by its field's extension tag, which a
        // Vortex file does not keep.
        !matches!(dt, DataType::Null)
            && !matches!(dt, DataType::Struct(fields)
            if fields.len() == 2
                && fields.iter().all(|f| {
                    matches!(f.name().as_str(), "metadata" | "value")
                        && matches!(f.data_type(), DataType::BinaryView)
                }))
    }
}

krishiv_testkit::file_format_conformance!(vortex, VortexFixture);
