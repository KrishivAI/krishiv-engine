// SPDX-License-Identifier: Apache-2.0
//! The options of the `hive_text` format: the serde, and its properties under the names the metastore
//! keeps them by. The catalog passes them on; no user writes them on a read.

use std::sync::LazyLock;

use super::opencsv::Csv;
use crate::error::{Result, unsupported};
use crate::options::{FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec};
use crate::text::Charset;

/// The levels of separators `LazySimpleSerDe` has.
pub(super) const LEVELS: usize = 8;

const fn string(name: &'static str, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::String,
        default: OptionDefault::None,
        conf_fallback: None,
        metadata_key: false,
        doc,
    }
}

static SPECS: LazyLock<Vec<OptionSpec>> = LazyLock::new(|| {
    vec![
        OptionSpec {
            kind: OptionKind::Enum(&["lazy", "csv"]),
            default: OptionDefault::Str("lazy"),
            ..string(
                "serde",
                "`lazy` for LazySimpleSerDe, `csv` for OpenCSVSerde.",
            )
        },
        string("field.delim", "Between columns (default \\u0001)."),
        string(
            "serialization.format",
            "Between columns when `field.delim` is not set.",
        ),
        string(
            "colelction.delim",
            "Between items (default \\u0002); Hive's own spelling.",
        ),
        string(
            "mapkey.delim",
            "Between a map's key and value (default \\u0003).",
        ),
        string(
            "escape.delim",
            "`ESCAPED BY`: takes the meaning from the byte after it.",
        ),
        string(
            "serialization.null.format",
            "The text of NULL (default \\N).",
        ),
        string(
            "serialization.last.column.takes.rest",
            "`true`: the last column holds the rest of the line.",
        ),
        string(
            "serialization.encoding",
            "The files' charset (default UTF-8).",
        ),
        string("timestamp.formats", "Refused with a timestamp column."),
        string(
            "separatorChar",
            "OpenCSVSerde: between columns (default a comma).",
        ),
        string(
            "quoteChar",
            "OpenCSVSerde: around a column (default a double quote).",
        ),
        string(
            "escapeChar",
            "OpenCSVSerde: before a quote (default a backslash).",
        ),
        crate::text::compression_suffixes_spec(),
    ]
});

pub(super) static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "hive_text",
    options: SPECS.as_slice(),
});

/// How `LazySimpleSerDe` splits and reads a line.
#[derive(Debug, Clone)]
pub(super) struct Lazy {
    /// The separator of each level; the columns' first.
    pub(super) separators: [u8; LEVELS],
    pub(super) escape: Option<u8>,
    pub(super) null: Vec<u8>,
    pub(super) last_takes_rest: bool,
    pub(super) charset: Charset,
    /// Whether `timestamp.formats` is set.
    pub(super) timestamp_formats: bool,
}

/// The parsed options.
#[derive(Debug, Clone)]
pub(super) enum Serde {
    Lazy(Lazy),
    Csv(Csv),
}

/// Hive's `LazyUtils.getByte`: a number is the byte's value, other text gives the low byte of its first
/// character, and empty text the default.
fn byte(value: Option<&str>, default: u8) -> u8 {
    let Some(value) = value.filter(|v| !v.is_empty()) else {
        return default;
    };
    if let Some(v) = krishiv_kernels::text::java_parse_integral(value, 8) {
        return v.to_le_bytes()[0];
    }
    value
        .encode_utf16()
        .next()
        .map_or(default, |u| u.to_le_bytes()[0])
}

impl Serde {
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a charset or a set of characters that cannot be honoured.
    pub(super) fn new(o: &FormatOptions) -> Result<Self> {
        if o.str("serde") == Some("csv") {
            return Self::csv(o).map(Self::Csv);
        }
        let mut separators = [1, 2, 3, 4, 5, 6, 7, 8];
        let columns = o
            .str("field.delim")
            .or_else(|| o.str("serialization.format"));
        separators[0] = byte(columns, 1);
        separators[1] = byte(o.str("colelction.delim"), 2);
        separators[2] = byte(o.str("mapkey.delim"), 3);
        let charset = Charset::parse(o.str("serialization.encoding"))?;
        if !charset.ascii_compatible() {
            return Err(unsupported(
                "a Hive text table with a serialization.encoding of UTF-16 or UTF-32",
            ));
        }
        Ok(Self::Lazy(Lazy {
            separators,
            escape: o.str("escape.delim").map(|e| byte(Some(e), b'\\')),
            null: o
                .str("serialization.null.format")
                .unwrap_or("\\N")
                .as_bytes()
                .to_vec(),
            last_takes_rest: o
                .str("serialization.last.column.takes.rest")
                .is_some_and(|v| v.eq_ignore_ascii_case("true")),
            charset,
            timestamp_formats: o.str("timestamp.formats").is_some(),
        }))
    }

    fn csv(o: &FormatOptions) -> Result<Csv> {
        let first = |name: &str, default: char| match o.str(name) {
            None => Ok(default),
            Some(v) => v
                .chars()
                .next()
                .ok_or_else(|| unsupported(format!("an OpenCSVSerde table with an empty {name}"))),
        };
        let csv = Csv {
            separator: first("separatorChar", ',')?,
            quote: first("quoteChar", '"')?,
            // The serde's own default is the quote, which it takes to mean the parser's default.
            escape: match first("escapeChar", '"')? {
                '"' => '\\',
                c => c,
            },
        };
        if csv.separator == csv.quote || csv.separator == csv.escape || csv.quote == csv.escape {
            return Err(unsupported(
                "an OpenCSVSerde table whose separator, quote and escape characters are not all different",
            ));
        }
        Ok(csv)
    }
}
