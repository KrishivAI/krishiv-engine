// SPDX-License-Identifier: Apache-2.0
//! The options of the `text` format (Spark's names and defaults) and the
//! parsed [`TextOptions`] the decoder and encoder use.

use std::sync::LazyLock;

use crate::error::Result;
use crate::options::{FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec};
use crate::text::{Charset, LineSep, write_codec};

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

/// A flag as Spark's `TextOptions` reads it (`toBoolean`: not trimmed).
fn flag(name: &'static str, default: bool, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::ToBoolean,
        default: OptionDefault::Bool(default),
        conf_fallback: None,
        metadata_key: false,
        doc,
    }
}

/// The options as one list (a brace-delimited macro: `rustfmt` leaves the
/// table one option per line).
macro_rules! options {
    ($($spec:expr;)*) => { vec![$($spec),*] };
}

static SPECS: LazyLock<Vec<OptionSpec>> = LazyLock::new(|| {
    options! {
        flag("wholetext", false, "Each file is a single row holding its whole content.");
        string("lineSep", "The line separator (read: \\r, \\r\\n, \\n; write: \\n).");
        string("encoding", "The charset that encodes `lineSep` (UTF-8, ISO-8859-1 or US-ASCII). Files are read and written as UTF-8, as in Spark.");
        string("charset", "Accepted and ignored, as by Spark's text source: set `encoding`.");
        string("compression", "Write codec: none, uncompressed, bzip2, deflate, gzip, lz4 or snappy.");
        string("codec", "Alias of `compression`.");
        crate::text::compression_suffixes_spec();
    }
});

pub(super) static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "text",
    options: SPECS.as_slice(),
});

/// The parsed options of a read or write.
#[derive(Debug, Clone)]
pub(crate) struct TextOptions {
    pub wholetext: bool,
    pub line_sep: LineSep,
}

impl TextOptions {
    /// The options of a read (`writing` false) or a write.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` / `KRISHIV_UNSUPPORTED_FEATURE`
    /// for a value that cannot be honoured.
    pub(crate) fn new(o: &FormatOptions, writing: bool) -> Result<Self> {
        if writing {
            write_codec(o)?;
        }
        // As Spark's `TextOptions`: `encoding` is looked up only to encode a `lineSep`.
        let line_sep = match o.str("lineSep") {
            None => LineSep::Default,
            Some(sep) => LineSep::parse(Some(sep), Charset::parse(o.str("encoding"))?, "text")?,
        };
        Ok(Self {
            wholetext: o.bool("wholetext").unwrap_or(false),
            line_sep,
        })
    }
}
