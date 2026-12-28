// SPDX-License-Identifier: Apache-2.0
//! The options of the JSON format (Spark's names and defaults) and the
//! parsed [`JsonOptions`] the tokenizer, decoder and encoder use.

use std::sync::LazyLock;

use crate::error::Result;
use crate::options::{
    FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec, on_bad_record_spec,
};
use crate::text::{Charset, LineSep, file_charset, invalid_option, parse_mode, write_codec};
use krishiv_kernels::csv::ParseMode;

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

/// A boolean option: `JSONOptions` reads every one with Scala's `toBoolean`.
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

/// An option read from the session conf `conf` when not given.
fn conf(
    name: &'static str,
    kind: OptionKind,
    default: OptionDefault,
    conf: &'static str,
    doc: &'static str,
) -> OptionSpec {
    OptionSpec {
        name,
        kind,
        default,
        conf_fallback: Some(conf),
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
        flag("multiLine", false, "Records may span lines (the file is read whole).");
        flag("primitivesAsString", false, "Read every primitive value as a string.");
        flag("prefersDecimal", false, "Infer decimals instead of doubles.");
        flag("allowComments", false, "Allow `//` and `/* */` comments in records.");
        flag("allowUnquotedFieldNames", false, "Allow unquoted field names.");
        flag("allowSingleQuotes", true, "Allow single-quoted strings (Spark's default: on).");
        flag("allowNumericLeadingZeros", false, "Allow numbers like `007`.");
        flag("allowBackslashEscapingAnyCharacter", false, "Allow `\\` before any character.");
        flag("allowUnquotedControlChars", false, "Allow raw control characters in strings.");
        flag("allowNonNumericNumbers", true, "Accept `NaN` and `Infinity` as numbers, and `NaN`, `Infinity`, `+INF`, `-INF` strings in float and double columns.");
        mode_spec();
        on_bad_record_spec();
        conf("columnNameOfCorruptRecord", OptionKind::String, OptionDefault::Str("_corrupt_record"), "spark.sql.columnNameOfCorruptRecord", "The column that receives malformed records in PERMISSIVE mode.");
        string("dateFormat", "The pattern of DATE values (default: Spark's lenient grammar).");
        string("timestampFormat", "The pattern of TIMESTAMP values.");
        string("timestampNTZFormat", "The pattern of TIMESTAMP_NTZ values.");
        crate::text::compression_suffixes_spec();
        crate::text::java_charsets_spec(crate::text::JAVA_CHARSETS_CONF);
        crate::text::java_charsets_spec(crate::text::LEGACY_JAVA_CHARSETS_CONF);
        conf(EXACT_STRINGS_CONF, OptionKind::Bool, OptionDefault::Bool(true), EXACT_STRINGS_CONF, "The session's `krishiv.io.json.exactStrings` (`spark.sql.json.enableExactStringParsing`, off under the 3.5 profile): without an `encoding`, a string column takes an object, array or number as written.");
        conf(SORT_KEYS_CONF, OptionKind::Bool, OptionDefault::Bool(true), SORT_KEYS_CONF, "The session's `krishiv.io.json.sortKeys` (from its Spark profile): whether `sortKeys` takes effect (Spark 4.2 and later).");
        conf(SURROGATES_CONF, OptionKind::Bool, OptionDefault::Bool(false), SURROGATES_CONF, "The session's `krishiv.io.json.surrogates` (from its Spark profile): without an `encoding` (or `charset`), UTF-8 bytes that encode a surrogate are read; so is a field name with a lone one (Spark before 4.2).");
        conf(crate::text::TIME_TYPE_CONF, OptionKind::Bool, OptionDefault::Bool(false), crate::text::TIME_TYPE_CONF, "The session's `spark.sql.timeType.enabled`: inference may give `TIME`.");
        string("timeFormat", "The pattern of TIME values (default: Spark's TIME grammar to read, the value's own digits to write).");
        conf(crate::text::TIME_NANOS_CONF, OptionKind::Bool, OptionDefault::Bool(true), crate::text::TIME_NANOS_CONF, "The session's `krishiv.io.text.timeNanos` (from its Spark profile): a `TIME` read keeps nine fraction digits, else six.");
        conf(crate::text::SECOND_OFFSETS_CONF, OptionKind::Bool, OptionDefault::Bool(true), crate::text::SECOND_OFFSETS_CONF, "The session's `krishiv.io.text.secondOffsets` (`spark.sql.files.supportSecondOffsetFormat`, from its Spark profile): the default `timestampFormat` of a write keeps the seconds of a zone offset.");
        conf(crate::text::TIME_INFER_CONF, OptionKind::Bool, OptionDefault::Bool(true), crate::text::TIME_INFER_CONF, "The session's `krishiv.io.text.inferTime` (from its Spark profile): inference may give `TIME` (Spark 4.3), never under 4.2.");
        conf(crate::text::TIMESTAMP_TYPE_CONF, OptionKind::String, OptionDefault::Str("TIMESTAMP_LTZ"), crate::text::TIMESTAMP_TYPE_CONF, "The session's `spark.sql.timestampType`: with `TIMESTAMP_NTZ`, `inferTimestamp` infers a zone-less timestamp text as `TIMESTAMP_NTZ`.");
        conf(crate::text::PARSER_POLICY_CONF, OptionKind::String, OptionDefault::Str("CORRECTED"), crate::text::PARSER_POLICY_CONF, "The session's `spark.sql.legacy.timeParserPolicy`: `LEGACY` reads dates and timestamps with `FastDateFormat` patterns and the lenient fallback.");
        conf("ignoreCorruptFiles", OptionKind::Bool, OptionDefault::Bool(false), "spark.sql.files.ignoreCorruptFiles", "Inference: a compressed file that breaks counts the lines decoded before the break, as the scan does (`spark.sql.files.ignoreCorruptFiles`).");
        conf("timeZone", OptionKind::String, OptionDefault::Str("UTC"), "spark.sql.session.timeZone", "The time zone of timestamps without an offset.");
        string("locale", "The locale of decimals and dates (only en-US).");
        string("encoding", "The charset: UTF-8, ISO-8859-1, US-ASCII; reads with multiLine also take UTF-16, UTF-16LE, UTF-16BE, UTF-32 (writes in those are refused).");
        string("charset", "Alias of `encoding`.");
        string("lineSep", "The line separator (read: \\r, \\r\\n, \\n; write: \\n).");
        string("samplingRatio", "The fraction of records inference reads (default 1.0).");
        flag("dropFieldIfAllNull", false, "Inference drops columns that are null in every record.");
        conf("ignoreNullFields", OptionKind::ToBoolean, OptionDefault::Bool(true), "spark.sql.jsonGenerator.ignoreNullFields", "Write: omit fields whose value is null (default: the session conf, true).");
        flag("inferTimestamp", false, "Inference reads timestamp-like strings as timestamps.");
        // No default: unset turns the fallback on under LEGACY (`JacksonParser`).
        OptionSpec { default: OptionDefault::None, ..flag("enableDateTimeParsingFallback", false, "Parse with the lenient grammar when the pattern fails (default: on under `timeParserPolicy=LEGACY`, else off).") };
        flag("sortKeys", false, "Write: sort columns, struct fields and map keys by name (ignored under Spark profiles before 4.2).");
        flag("pretty", false, "Write: indent records over several lines.");
        flag("writeNonAsciiCharacterAsCodePoint", false, "Write: escape non-ASCII characters as `\\uXXXX`.");
        flag("useUnsafeRow", false, "Accepted, no effect (a Spark-internal read path).");
        string("compression", "Write codec: none, uncompressed, bzip2, deflate, gzip, lz4 or snappy.");
        string("codec", "Alias of `compression`.");
        conf("inferenceMaxPartitionBytes", OptionKind::String, OptionDefault::None, "spark.sql.files.maxPartitionBytes", "Sampling: the split planning conf.");
        conf("inferenceOpenCostInBytes", OptionKind::String, OptionDefault::None, "spark.sql.files.openCostInBytes", "Sampling: the split planning conf.");
        conf("inferenceMinPartitionNum", OptionKind::String, OptionDefault::None, "spark.sql.files.minPartitionNum", "Sampling: the split planning conf.");
        conf("inferenceMaxPartitionNum", OptionKind::String, OptionDefault::None, "spark.sql.files.maxPartitionNum", "Sampling: the split planning conf.");
        conf("inferenceParallelism", OptionKind::String, OptionDefault::None, "spark.sql.leafNodeDefaultParallelism", "Sampling: the split planning conf.");
    }
});

pub(super) static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "json",
    options: SPECS.as_slice(),
});

fn mode_spec() -> OptionSpec {
    OptionSpec {
        name: "mode",
        kind: OptionKind::String,
        default: OptionDefault::Str("PERMISSIVE"),
        conf_fallback: None,
        metadata_key: false,
        doc: "How malformed records are handled.",
    }
}

/// The session's `krishiv.io.json.exactStrings`.
pub(super) const EXACT_STRINGS_CONF: &str = "krishiv.io.json.exactStrings";

/// The session's `krishiv.io.json.sortKeys`.
pub(super) const SORT_KEYS_CONF: &str = "krishiv.io.json.sortKeys";

/// The session's `krishiv.io.json.surrogates`.
pub(super) const SURROGATES_CONF: &str = "krishiv.io.json.surrogates";

/// How malformed records are handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Permissive,
    DropMalformed,
    FailFast,
}

/// The syntax switches of the JSON tokenizer.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Syntax {
    /// `//` and `/* */` comments are skipped.
    pub comments: bool,
    /// Bare `name:` field names are accepted.
    pub unquoted_names: bool,
    /// `'...'` strings are accepted.
    pub single_quotes: bool,
    /// `007` numbers are accepted.
    pub leading_zeros: bool,
    /// `\<any>` is the character itself.
    pub backslash_any: bool,
    /// Raw bytes below `0x20` are accepted in strings.
    pub unquoted_controls: bool,
    /// `NaN` and `Infinity` are numbers (`allowNonNumericNumbers`).
    pub non_numeric: bool,
    /// An `encoding` is named: Jackson parses characters, else bytes.
    pub named: bool,
    /// Bytes that encode a surrogate are read, and so is a field name with a
    /// lone one ([`SURROGATES_CONF`]).
    pub surrogates: bool,
}

impl Syntax {
    /// A member name may hold a lone surrogate, read as Jackson reads it
    /// (bytes that encode one under [`SURROGATES_CONF`], an escaped one
    /// then or with an `encoding` named): its names are keyed
    /// ([`super::decode::lone_unit`]). Otherwise the stand-in range is
    /// plain characters.
    pub(crate) fn keyed_names(&self) -> bool {
        self.named || self.surrogates
    }
}

impl From<&JsonOptions> for Syntax {
    fn from(o: &JsonOptions) -> Self {
        Self {
            comments: o.syntax.comments,
            unquoted_names: o.syntax.unquoted_names,
            single_quotes: o.syntax.single_quotes,
            leading_zeros: o.syntax.leading_zeros,
            backslash_any: o.syntax.backslash_any,
            unquoted_controls: o.syntax.unquoted_controls,
            non_numeric: o.syntax.non_numeric,
            named: o.syntax.named,
            surrogates: o.syntax.surrogates,
        }
    }
}

/// The parsed options of a read or write.
#[derive(Debug, Clone)]
pub(crate) struct JsonOptions {
    pub multi_line: bool,
    pub primitives_as_string: bool,
    pub prefers_decimal: bool,
    /// Inference reads timestamp-like strings as timestamps.
    pub infer_timestamp: bool,
    pub syntax: Syntax,
    pub mode: Mode,
    pub corrupt_column: String,
    pub charset: Charset,
    /// `encoding` (or `charset`) is set.
    pub charset_named: bool,
    /// Without an `encoding`, a string column takes the text of a value that
    /// is not a string as written ([`EXACT_STRINGS_CONF`]).
    pub exact_strings: bool,
    pub line_sep: LineSep,
    /// Write: indent records over several lines.
    pub pretty: bool,
    /// Write: sort fields and map keys by name (`sortKeys`, under [`SORT_KEYS_CONF`]).
    pub sort_keys: bool,
    /// Write: non-ASCII characters as `\uXXXX`.
    pub escape_non_ascii: bool,
    pub drop_field_if_all_null: bool,
    pub ignore_null_fields: bool,
    /// `ignoreCorruptFiles` (or `spark.sql.files.ignoreCorruptFiles`): inference keeps the lines of a broken
    /// compressed file.
    pub ignore_corrupt_files: bool,
    /// Which file suffixes name a compression codec.
    pub suffixes: crate::text::codec::CompressionSuffixes,
    /// A record may be read a second time (`moved.rs`): `timeParserPolicy=EXCEPTION` and a date or timestamp
    /// among the columns read. The decoder sets it.
    pub replays: bool,
}

impl JsonOptions {
    /// The options of a read (`writing` false) or a write.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` / `KRISHIV_UNSUPPORTED_FEATURE`
    /// for a value that cannot be honoured.
    pub(crate) fn new(o: &FormatOptions, writing: bool) -> Result<Self> {
        if writing {
            write_codec(o)?;
        }
        if let Some(l) = o.str("locale") {
            krishiv_kernels::json::check_locale(l)?;
        }
        let class = if writing {
            "JSONOptions"
        } else {
            "JSONOptionsInRead"
        };
        let charset = file_charset(o, class)?;
        charset.check_scan(
            "json",
            o.str("encoding").or_else(|| o.str("charset")),
            o.bool("multiLine").unwrap_or(false),
            writing,
            o.str("lineSep").is_some(),
        )?;
        let line_sep = LineSep::parse(o.str("lineSep"), charset, "json")?;
        let mode = match parse_mode("json", o.str("mode")) {
            ParseMode::DropMalformed => Mode::DropMalformed,
            ParseMode::FailFast => Mode::FailFast,
            ParseMode::Permissive => Mode::Permissive,
        };
        Ok(Self {
            multi_line: o.bool("multiLine").unwrap_or(false),
            primitives_as_string: o.bool("primitivesAsString").unwrap_or(false),
            prefers_decimal: o.bool("prefersDecimal").unwrap_or(false),
            infer_timestamp: o.bool("inferTimestamp").unwrap_or(false),
            syntax: Syntax {
                comments: o.bool("allowComments").unwrap_or(false),
                unquoted_names: o.bool("allowUnquotedFieldNames").unwrap_or(false),
                single_quotes: o.bool("allowSingleQuotes").unwrap_or(true),
                leading_zeros: o.bool("allowNumericLeadingZeros").unwrap_or(false),
                backslash_any: o
                    .bool("allowBackslashEscapingAnyCharacter")
                    .unwrap_or(false),
                unquoted_controls: o.bool("allowUnquotedControlChars").unwrap_or(false),
                non_numeric: o.bool("allowNonNumericNumbers").unwrap_or(true),
                named: o.str("encoding").or_else(|| o.str("charset")).is_some(),
                surrogates: o.bool(SURROGATES_CONF).unwrap_or(false),
            },
            mode,
            corrupt_column: o
                .str("columnNameOfCorruptRecord")
                .unwrap_or("_corrupt_record")
                .to_owned(),
            charset,
            charset_named: o.str("encoding").or_else(|| o.str("charset")).is_some(),
            exact_strings: o.bool(EXACT_STRINGS_CONF).unwrap_or(true),
            line_sep,
            pretty: o.bool("pretty").unwrap_or(false),
            sort_keys: o.bool("sortKeys").unwrap_or(false)
                && o.bool(SORT_KEYS_CONF).unwrap_or(true),
            escape_non_ascii: o.bool("writeNonAsciiCharacterAsCodePoint").unwrap_or(false),
            drop_field_if_all_null: o.bool("dropFieldIfAllNull").unwrap_or(false),
            ignore_null_fields: o.bool("ignoreNullFields").unwrap_or(true),
            ignore_corrupt_files: o.bool("ignoreCorruptFiles").unwrap_or(false),
            suffixes: crate::text::codec::CompressionSuffixes::of(o),
            replays: false,
        })
    }

    /// The charset of a file read whole and what is decoded of it: as named,
    /// every byte; without an `encoding`, as Spark's parser detects it.
    pub(crate) fn whole_file<'a>(&self, bytes: &'a [u8]) -> (Charset, &'a [u8]) {
        if self.charset_named {
            return (self.charset, bytes);
        }
        Charset::of_json(bytes)
    }
}

/// A sampling ratio: a number greater than 0.
pub(crate) fn sampling_ratio(o: &FormatOptions) -> crate::error::FormatResult<f64> {
    let Some(v) = o.str("samplingRatio") else {
        return Ok(1.0);
    };
    v.trim()
        .parse::<f64>()
        .ok()
        .filter(|r| *r > 0.0 && r.is_finite())
        .ok_or_else(|| {
            crate::error::FormatError::Other(invalid_option(
                "json",
                "samplingRatio",
                v,
                "expected a number greater than 0",
            ))
        })
}
