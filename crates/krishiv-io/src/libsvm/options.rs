// SPDX-License-Identifier: Apache-2.0

//! Options of the `libsvm` data source.

use std::sync::LazyLock;

use crate::error::FormatResult;
use crate::options::{FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec};

fn string(name: &'static str, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::String,
        default: OptionDefault::None,
        conf_fallback: None,
        metadata_key: false,
        doc,
    }
}

fn int(name: &'static str, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::Int {
            min: i64::from(i32::MIN),
            max: i64::from(i32::MAX),
        },
        default: OptionDefault::None,
        conf_fallback: None,
        metadata_key: false,
        doc,
    }
}

static SPECS: LazyLock<Vec<OptionSpec>> = LazyLock::new(|| {
    vec![
        int(
            "numFeatures",
            "Size of the feature vectors; computed from the data when not positive.",
        ),
        string(
            "vectorType",
            "Vector layout of `features`: sparse (default) or dense.",
        ),
        string(
            "compression",
            "Write codec: none, uncompressed, bzip2, deflate, gzip, lz4 or snappy.",
        ),
        string("codec", "Alias of `compression`."),
        crate::text::compression_suffixes_spec(),
    ]
});

pub(super) static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "libsvm",
    options: SPECS.as_slice(),
});

/// `numFeatures`, when positive.
pub(super) fn num_features(o: &FormatOptions) -> Option<i64> {
    o.int("numFeatures").filter(|n| *n > 0)
}

/// Whether `vectorType` asks for dense vectors. The value is case-sensitive, as in Spark.
pub(super) fn dense(o: &FormatOptions) -> FormatResult<bool> {
    match o.str("vectorType") {
        None | Some("sparse") => Ok(false),
        Some("dense") => Ok(true),
        Some(other) => Err(crate::text::invalid_option(
            "libsvm",
            "vectorType",
            other,
            // Spark's message; the error class adds the final period.
            &format!(
                "Invalid value `{other}` for parameter `vectorType`. Expected types are `sparse` and `dense`"
            ),
        )
        .into()),
    }
}
