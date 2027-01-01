// SPDX-License-Identifier: Apache-2.0
//! [`VortexFormat`]: the [`FileFormat`] of Vortex files.

use std::sync::{Arc, LazyLock};

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::InternalError;
use krishiv_io::{
    ByteRange, Capabilities, Decoder, Encoder, FileFormat, FileMetadata, FileRef, FormatError,
    FormatOptions, FormatResult, IoContext, MetadataNeeds, OptionDefault, OptionKind, OptionSchema,
    OptionSpec, ScanRequest, ScanUnit, Splittable, UnitPlan,
};

use crate::declared::check_declared;
use crate::metadata::{VortexMetadata, check_readable, read_metadata};
use crate::reader::VortexDecoder;
use crate::writer::{VortexEncoder, check_types};

/// Writes the smaller, slower layout (vortex-spark's name).
const COMPACT: &str = "vortex.write.compact";

static SPECS: [OptionSpec; 2] = [
    OptionSpec {
        name: "vortex.mergeSchema",
        kind: OptionKind::ToBoolean,
        default: OptionDefault::Bool(true),
        conf_fallback: None,
        metadata_key: false,
        doc: "Read: whether the columns are those of every file together; when false, those of one file.",
    },
    OptionSpec {
        name: COMPACT,
        kind: OptionKind::ToBoolean,
        default: OptionDefault::Bool(false),
        conf_fallback: None,
        metadata_key: false,
        doc: "Write: smaller files that take longer to write and to read (Zstd for strings and binary, Pco for numbers).",
    },
];

static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "vortex",
    options: &SPECS,
});

/// The Vortex file format: reads whole columns of a file's natural row
/// splits, and writes files of one frozen edition. Filters stay with the engine
/// and nothing is pruned yet.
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
        c.write = true;
        c.dates_as_numbers = true;
        c
    }

    fn file_suffix(&self, _o: &FormatOptions) -> String {
        ".vortex".to_owned()
    }

    /// The first file's columns; a type vortex-spark cannot read fails here,
    /// so a schema the user declares without that column still reads.
    fn infer_schema<'a>(
        &'a self,
        io: &'a IoContext,
        files: &'a [FileRef],
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<SchemaRef>> {
        Box::pin(async move {
            let Some(first) = files.first() else {
                return Err(FormatError::Other(
                    InternalError {
                        message: "schema inference without files".to_owned(),
                    }
                    .into(),
                ));
            };
            let m = io
                .read_metadata(self, first, MetadataNeeds::default(), o)
                .await?;
            let schema = m.schema();
            for field in schema.fields() {
                check_readable(field).map_err(FormatError::Other)?;
            }
            Ok(schema)
        })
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

    fn check_read(
        &self,
        m: &dyn FileMetadata,
        req: &ScanRequest,
        _o: &FormatOptions,
    ) -> FormatResult<()> {
        check_declared(&m.schema(), req)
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
        schema: SchemaRef,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        let compact = o.bool(COMPACT).unwrap_or(false);
        let encoder = VortexEncoder::new(&schema, compact).map(|e| Box::new(e) as Box<dyn Encoder>);
        Box::pin(std::future::ready(encoder))
    }

    fn check_write(&self, schema: &SchemaRef, _o: &FormatOptions) -> FormatResult<()> {
        check_types(schema)
    }
}

fn not_vortex() -> FormatError {
    FormatError::Corrupt("not Vortex metadata".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `cargo xtask docs-io` renders the formats of a default build only.
    #[test]
    fn the_docs_page_lists_every_option() {
        let page = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/io/vortex.md");
        let page = std::fs::read_to_string(page).unwrap();
        let rows = page.lines().filter(|l| l.starts_with("| `")).count();
        assert_eq!(rows, SPECS.len());
        for spec in &SPECS {
            let OptionDefault::Bool(default) = spec.default else {
                panic!("{}: add its default to this test", spec.name);
            };
            let row = format!(
                "| `{}` | boolean | `{default}` | — | {} |",
                spec.name, spec.doc
            );
            assert!(page.contains(&row), "docs/io/vortex.md lacks: {row}");
        }
    }
}
