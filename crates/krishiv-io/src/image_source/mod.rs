// SPDX-License-Identifier: Apache-2.0
//! Spark's `image` data source: [`ImageFormat`], one row per file with a struct column `image`
//! (`origin, height, width, nChannels, mode, data`). A file is never split and is read whole, unless the scan neither
//! projects `image` nor drops invalid files. Goldens: `krishiv-session/tests/image_source_goldens.rs`.

mod decode;
#[cfg(test)]
mod memory_tests;
mod pixels;
mod spliced;
mod thumbnail;

pub use thumbnail::{MAX_THUMBNAIL_SIDE, ThumbnailFormat, Thumbnailer};

use std::sync::{Arc, LazyLock};

use arrow_schema::{Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_types::{DataType, StructField, StructType};

use crate::error::{FormatError, FormatResult};
use crate::format::{
    Capabilities, Decoder, Encoder, FileFormat, FileMetadata, MetadataNeeds, ScanUnit, Splittable,
    UnitPlan,
};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::{FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec};
use crate::request::ScanRequest;
use crate::stats::{FileStatistics, Precision};

const IMAGE: &str = "image";
const DROP_INVALID: &str = "dropInvalid";

/// The session's `krishiv.io.image.maxPixels`, read as a session-only conf option: the most pixels of one image
/// that is decoded; a larger one is an invalid image.
const MAX_PIXELS_CONF: &str = "krishiv.io.image.maxPixels";
/// Its default (64 Mi pixels).
const MAX_PIXELS: i64 = 1 << 26;
/// Most bytes the decoder of one image may allocate; past it the file is an invalid image.
const MAX_DECODED_BYTES: u64 = 512 << 20;

static SPECS: [OptionSpec; 2] = [
    OptionSpec {
        name: MAX_PIXELS_CONF,
        kind: OptionKind::Int {
            min: 1,
            max: i64::MAX,
        },
        default: OptionDefault::Int(MAX_PIXELS),
        conf_fallback: Some(MAX_PIXELS_CONF),
        metadata_key: false,
        doc: "The session's `krishiv.io.image.maxPixels`: an image of more pixels is a row with -1 sizes and empty data (Spark decodes it). Decoding reserves what the decoder reports for the image (a TIFF twice), plus the 8-bit output.",
    },
    OptionSpec {
        name: DROP_INVALID,
        kind: OptionKind::Bool,
        default: OptionDefault::Bool(false),
        conf_fallback: None,
        metadata_key: false,
        doc: "Leave out the files that do not decode as an image. Without it they are rows with -1 sizes and empty data.",
    },
];

static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: IMAGE,
    options: &SPECS,
});

fn fields() -> Vec<StructField> {
    let f = |name: &str, t: DataType| StructField::new(name, t, true);
    vec![
        f("origin", DataType::String),
        f("height", DataType::Integer),
        f("width", DataType::Integer),
        f("nChannels", DataType::Integer),
        f("mode", DataType::Integer),
        f("data", DataType::Binary),
    ]
}

fn data_schema() -> SchemaRef {
    let image = DataType::Struct(StructType::new(fields())).to_arrow();
    Arc::new(Schema::new(vec![Field::new(IMAGE, image, true)]))
}

/// Spark's `image` format (see the module docs).
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct ImageFormat;

#[derive(Debug)]
struct ImageMetadata {
    /// The file's URI as Spark prints it (`file:///dir/a.png`).
    origin: String,
    size: u64,
}

impl FileMetadata for ImageMetadata {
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
        std::mem::size_of::<Self>() + self.origin.capacity()
    }
}

fn metadata(m: &dyn FileMetadata) -> FormatResult<&ImageMetadata> {
    let any: &dyn std::any::Any = m;
    any.downcast_ref::<ImageMetadata>()
        .ok_or_else(|| FormatError::Corrupt("not image metadata".to_owned()))
}

fn origin(path: &str) -> String {
    match path.strip_prefix("file:/") {
        Some(rest) if !rest.starts_with('/') => format!("file:///{rest}"),
        _ => path.to_owned(),
    }
}

impl FileFormat for ImageFormat {
    fn name(&self) -> &'static str {
        IMAGE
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
        let m: Arc<dyn FileMetadata> = Arc::new(ImageMetadata {
            origin: origin(&file.display_path()),
            size: file.size,
        });
        Box::pin(std::future::ready(Ok(m)))
    }

    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        _req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        let m = metadata(m)?;
        let mut plan = UnitPlan::default();
        if split.start == 0 {
            plan.owned = 1;
            plan.units.push(ScanUnit {
                index: 0,
                first_row: 0,
                rows: 1,
                bytes: 0..m.size,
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
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        let drop_invalid = o.bool(DROP_INVALID).unwrap_or(false);
        let max_pixels = u64::try_from(o.int(MAX_PIXELS_CONF).unwrap_or(MAX_PIXELS)).unwrap_or(1);
        let decoder = metadata(m.as_ref())
            .and_then(|m| decode::ImageDecoder::new(m, &units, req, drop_invalid, max_pixels))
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
    FormatError::Other(
        KrishivUnsupportedFeature {
            feature: "writing with the image data source".to_owned(),
        }
        .into(),
    )
}
