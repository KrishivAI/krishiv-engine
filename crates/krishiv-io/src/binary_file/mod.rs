// SPDX-License-Identifier: Apache-2.0
//! Spark's `binaryFile` data source: [`BinaryFileFormat`], one row per file with
//! the columns `path`, `modificationTime`, `length` and `content`.
//!
//! A file is never split. Everything but `content` comes from the listing's
//! [`FileRef`], so a scan that does not project `content` reads no byte of the
//! file. Goldens: `krishiv-session/tests/binary_file_goldens.rs` over Spark
//! 4.2.1 and 4.3.0 runs.

mod decode;
mod filter;

use std::sync::{Arc, LazyLock};

use arrow_schema::{Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivUnsupportedFeature, UnsupportedFeatureWriteForBinarySource};
use krishiv_types::DataType;

use crate::error::{FormatError, FormatResult};
use crate::format::{
    Capabilities, Decoder, Encoder, FileFormat, FileMetadata, MetadataNeeds, ScanUnit, Splittable,
    UnitPlan,
};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::{FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec};
use crate::request::ScanRequest;
use crate::stats::{FileStatistics, Precision};

pub(crate) const PATH: &str = "path";
pub(crate) const MODIFICATION_TIME: &str = "modificationTime";
pub(crate) const LENGTH: &str = "length";
pub(crate) const CONTENT: &str = "content";

/// The session's `spark.sql.sources.binaryFile.maxLength`, read as a
/// session-only conf option.
const MAX_LENGTH_CONF: &str = "krishiv.io.binaryFile.maxLength";

static SPECS: [OptionSpec; 1] = [OptionSpec {
    name: MAX_LENGTH_CONF,
    kind: OptionKind::Int {
        min: i32::MIN as i64,
        max: i32::MAX as i64,
    },
    default: OptionDefault::Int(i32::MAX as i64),
    conf_fallback: Some(MAX_LENGTH_CONF),
    metadata_key: false,
    doc: "The session's `krishiv.io.binaryFile.maxLength` (`spark.sql.sources.binaryFile.maxLength`): a file longer than this many bytes fails a scan that reads its `content`.",
}];

static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "binaryFile",
    options: &SPECS,
});

/// The source's four columns, all nullable as Spark's file sources report them.
fn data_schema() -> SchemaRef {
    let field = |name: &str, t: DataType| Field::new(name, t.to_arrow(), true);
    Arc::new(Schema::new(vec![
        field(PATH, DataType::String),
        field(MODIFICATION_TIME, DataType::Timestamp),
        field(LENGTH, DataType::Long),
        field(CONTENT, DataType::Binary),
    ]))
}

/// Spark's `binaryFile` format (see the module docs).
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct BinaryFileFormat;

/// What the listing says of one file.
#[derive(Debug)]
struct BinaryMetadata {
    /// The path as Hadoop prints it (`file:/dir/a b`), the `path` column.
    path: String,
    size: u64,
    /// The modification time in microseconds, truncated to milliseconds as
    /// Hadoop's `FileStatus` holds it.
    modified_micros: Option<i64>,
}

impl BinaryMetadata {
    fn of(file: &FileRef) -> Self {
        Self {
            path: file.display_path(),
            size: file.size,
            modified_micros: file.modified_micros.map(|t| t.div_euclid(1000) * 1000),
        }
    }
}

impl FileMetadata for BinaryMetadata {
    fn schema(&self) -> SchemaRef {
        data_schema()
    }

    fn statistics(&self) -> FileStatistics {
        FileStatistics {
            bytes: Precision::Exact(self.size),
            ..FileStatistics::default()
        }
    }

    fn heap_size(&self) -> usize {
        std::mem::size_of::<Self>() + self.path.capacity()
    }
}

fn metadata(m: &dyn FileMetadata) -> FormatResult<&BinaryMetadata> {
    let any: &dyn std::any::Any = m;
    any.downcast_ref::<BinaryMetadata>()
        .ok_or_else(|| FormatError::Corrupt("not binaryFile metadata".to_owned()))
}

/// Spark's `require(dataSchema == fileSchema)`: a user schema must name the four
/// columns in order with their types (names compared ignoring case). A column
/// that is a partition column is not a data column here and is not asked for.
fn check_data_schema(req: &ScanRequest) -> FormatResult<()> {
    let expected: Vec<Arc<Field>> = data_schema()
        .fields()
        .iter()
        .filter(|f| {
            !req.partition_columns
                .iter()
                .any(|p| p.eq_ignore_ascii_case(f.name()))
        })
        .cloned()
        .collect();
    let given = req.table_schema.fields();
    let same = given.len() == expected.len()
        && given.iter().zip(&expected).all(|(g, e)| {
            g.name().eq_ignore_ascii_case(e.name()) && g.data_type() == e.data_type()
        });
    if same {
        return Ok(());
    }
    let columns = |fields: &mut dyn Iterator<Item = &Arc<Field>>| {
        fields
            .map(|f| {
                let t = DataType::from_arrow_field(f)
                    .map_or_else(|_| f.data_type().to_string(), |t| t.sql());
                format!("{} {t}", f.name())
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    Err(FormatError::Other(
        KrishivUnsupportedFeature {
            feature: format!(
                "another schema for the binary file data source (Binary file data source expects dataSchema: {}, but got: {})",
                columns(&mut expected.iter()),
                columns(&mut given.iter()),
            ),
        }
        .into(),
    ))
}

impl FileFormat for BinaryFileFormat {
    fn name(&self) -> &'static str {
        "binaryFile"
    }

    fn options(&self) -> &'static OptionSchema {
        &OPTIONS
    }

    fn capabilities(&self, _o: &FormatOptions) -> Capabilities {
        let mut c = Capabilities::new(Splittable::No);
        c.fixed_schema = true;
        c
    }

    fn file_suffix(&self, _o: &FormatOptions) -> String {
        String::new()
    }

    fn infer_schema<'a>(
        &'a self,
        _io: &'a IoContext,
        _files: &'a [FileRef],
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<SchemaRef>> {
        Box::pin(std::future::ready(Ok(data_schema())))
    }

    fn read_metadata<'a>(
        &'a self,
        _io: &'a IoContext,
        file: &'a FileRef,
        _needs: MetadataNeeds,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        let m: Arc<dyn FileMetadata> = Arc::new(BinaryMetadata::of(file));
        Box::pin(std::future::ready(Ok(m)))
    }

    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        let m = metadata(m)?;
        let mut plan = UnitPlan::default();
        // The file is one unit, of the split that starts at byte 0.
        if split.start > 0 {
            return Ok(plan);
        }
        plan.owned = 1;
        if filter::keeps(req.predicate.as_ref(), m.size, m.modified_micros) {
            plan.units.push(ScanUnit {
                index: 0,
                first_row: 0,
                rows: 1,
                bytes: 0..m.size,
            });
        } else {
            plan.pruned_by_statistics = 1;
        }
        Ok(plan)
    }

    fn check_read(
        &self,
        _m: &dyn FileMetadata,
        req: &ScanRequest,
        _o: &FormatOptions,
    ) -> FormatResult<()> {
        check_data_schema(req)
    }

    fn open<'a>(
        &'a self,
        _io: &'a IoContext,
        m: Arc<dyn FileMetadata>,
        units: UnitPlan,
        req: &'a ScanRequest,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        let max_length = o.int(MAX_LENGTH_CONF).unwrap_or(i64::from(i32::MAX));
        let decoder = metadata(m.as_ref())
            .and_then(|m| decode::BinaryDecoder::new(m, &units, req, max_length))
            .map(|d| Box::new(d) as Box<dyn Decoder>);
        Box::pin(std::future::ready(decoder))
    }

    fn writer<'a>(
        &'a self,
        _io: &'a IoContext,
        _schema: SchemaRef,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        Box::pin(std::future::ready(Err(write_refused())))
    }

    fn check_write(&self, _schema: &SchemaRef, _o: &FormatOptions) -> FormatResult<()> {
        Err(write_refused())
    }
}

fn write_refused() -> FormatError {
    FormatError::Other(UnsupportedFeatureWriteForBinarySource {}.into())
}

#[cfg(test)]
mod tests;
