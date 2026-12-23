// SPDX-License-Identifier: Apache-2.0
//! [`VortexFormat`]: the [`FileFormat`] of Vortex files, read only.

use std::sync::{Arc, LazyLock};

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_io::{
    ByteRange, Capabilities, Decoder, Encoder, FileFormat, FileMetadata, FileRef, FormatError,
    FormatOptions, FormatResult, IoContext, MetadataNeeds, OptionSchema, OptionSpec, ScanRequest,
    ScanUnit, Splittable, UnitPlan,
};

use crate::metadata::{VortexMetadata, read_metadata};
use crate::reader::VortexDecoder;

static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "vortex",
    options: &[] as &[OptionSpec],
});

/// The Vortex file format: reads whole columns of a file's natural row
/// splits. Filters stay with the engine and nothing is pruned yet; writing is
/// refused.
#[derive(Debug, Clone, Copy, Default)]
pub struct VortexFormat;

impl FileFormat for VortexFormat {
    fn name(&self) -> &'static str {
        "vortex"
    }

    fn options(&self) -> &'static OptionSchema {
        &OPTIONS
    }

    fn capabilities(&self, _o: &FormatOptions) -> Capabilities {
        let mut c = Capabilities::new(Splittable::Yes);
        c.self_describing = true;
        c.row_index = true;
        c.selection = true;
        c
    }

    fn file_suffix(&self, _o: &FormatOptions) -> String {
        ".vortex".to_owned()
    }

    fn read_metadata<'a>(
        &'a self,
        io: &'a IoContext,
        file: &'a FileRef,
        _needs: MetadataNeeds,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        Box::pin(async move {
            let m = read_metadata(io, file).await?;
            Ok(m as Arc<dyn FileMetadata>)
        })
    }

    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        _req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        let any: &dyn std::any::Any = m;
        let m = any
            .downcast_ref::<VortexMetadata>()
            .ok_or_else(not_vortex)?;
        let mut plan = UnitPlan::default();
        for (index, rows) in m.splits.iter().enumerate() {
            let bytes = m.offset_of(rows.start)..m.offset_of(rows.end);
            if !split.owns(&bytes) {
                continue;
            }
            plan.owned += 1;
            plan.units.push(ScanUnit {
                index,
                first_row: rows.start,
                rows: rows.end - rows.start,
                bytes,
            });
        }
        Ok(plan)
    }

    fn open<'a>(
        &'a self,
        _io: &'a IoContext,
        m: Arc<dyn FileMetadata>,
        units: UnitPlan,
        req: &'a ScanRequest,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        Box::pin(async move {
            let any: Arc<dyn std::any::Any + Send + Sync> = m;
            let m = any.downcast::<VortexMetadata>().map_err(|_| not_vortex())?;
            Ok(Box::new(VortexDecoder::new(&m, units, req)?) as Box<dyn Decoder>)
        })
    }

    fn writer<'a>(
        &'a self,
        _io: &'a IoContext,
        _schema: SchemaRef,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        Box::pin(std::future::ready(Err(no_writer())))
    }

    fn check_write(&self, _schema: &SchemaRef, _o: &FormatOptions) -> FormatResult<()> {
        Err(no_writer())
    }
}

fn not_vortex() -> FormatError {
    FormatError::Corrupt("not Vortex metadata".to_owned())
}

fn no_writer() -> FormatError {
    FormatError::Other(
        KrishivUnsupportedFeature {
            feature: "writing the vortex format".to_owned(),
        }
        .into(),
    )
}
