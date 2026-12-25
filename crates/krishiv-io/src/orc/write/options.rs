// SPDX-License-Identifier: Apache-2.0
//! The options of ORC writes: the codec, named as Spark's `OrcOptions` names it.

use std::sync::LazyLock;

use krishiv_common::error::CodecNotAvailableWithAvailableCodecsSuggestion;

use crate::error::{FormatError, FormatResult, unsupported};
use crate::options::{FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec};
use crate::orc::compression::CompressionType;

/// Spark's names of the codecs and the file name extension of each (Spark 4.2 `OrcOptions` and
/// `OrcUtils.extensionsForCompressionCodecNames`).
const CODECS: &[(&str, &str)] = &[
    ("brotli", ".brotli"),
    ("lz4", ".lz4"),
    ("lzo", ".lzo"),
    ("none", ""),
    ("snappy", ".snappy"),
    ("uncompressed", ""),
    ("zlib", ".zlib"),
    ("zstd", ".zstd"),
];

/// Spark's default of `spark.sql.orc.compression.codec` since 4.0.
const DEFAULT_CODEC: &str = "zstd";

/// The options of the format.
pub(in crate::orc) static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "orc",
    options: &SPECS,
});

static SPECS: [OptionSpec; 2] = [
    OptionSpec {
        name: "compression",
        kind: OptionKind::String,
        default: OptionDefault::None,
        conf_fallback: None,
        metadata_key: false,
        doc: "Write codec: none, uncompressed, snappy, zlib, lz4, zstd (before orc.compress). \
              lzo and brotli are refused.",
    },
    OptionSpec {
        name: "orc.compress",
        kind: OptionKind::String,
        default: OptionDefault::Str(DEFAULT_CODEC),
        conf_fallback: Some("spark.sql.orc.compression.codec"),
        metadata_key: false,
        doc: "Write codec when `compression` is not set.",
    },
];

/// The name and extension of the codec that `o` asks for.
fn codec_of(o: &FormatOptions) -> FormatResult<(&'static str, &'static str)> {
    let name = o
        .str("compression")
        .or_else(|| o.str("orc.compress"))
        .unwrap_or(DEFAULT_CODEC)
        .to_ascii_lowercase();
    CODECS.iter().find(|c| c.0 == name).copied().ok_or_else(|| {
        let names: Vec<&str> = CODECS.iter().map(|c| c.0).collect();
        FormatError::Other(
            CodecNotAvailableWithAvailableCodecsSuggestion {
                codec_name: name.clone(),
                available_codecs: names.join(", "),
            }
            .into(),
        )
    })
}

/// The codec of a write with `o` (`None`: uncompressed).
///
/// # Errors
/// `CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION` for an unknown name;
/// `KRISHIV_UNSUPPORTED_FEATURE` for `lzo` and `brotli`.
pub(super) fn compression(o: &FormatOptions) -> FormatResult<Option<CompressionType>> {
    Ok(match codec_of(o)?.0 {
        "none" | "uncompressed" => None,
        "snappy" => Some(CompressionType::Snappy),
        "zlib" => Some(CompressionType::Zlib),
        "lz4" => Some(CompressionType::Lz4),
        "zstd" => Some(CompressionType::Zstd),
        other => {
            return Err(FormatError::Other(unsupported(format!(
                "writing ORC with the {other} codec"
            ))));
        }
    })
}

/// The suffix of the files written with `o`, such as `.zstd.orc`. An unknown codec has none:
/// the write is refused before a file is named.
pub(in crate::orc) fn file_suffix(o: &FormatOptions) -> String {
    let extension = codec_of(o).map_or("", |c| c.1);
    format!("{extension}.orc")
}
