// SPDX-License-Identifier: Apache-2.0
//! The options of the CSV format (Spark's names and defaults) and the
//! parsed [`CsvOptions`] the tokenizer, decoder and encoder use.

use std::sync::LazyLock;

use crate::error::Result;
use crate::options::{
    FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec, on_bad_record_spec,
};
use crate::text::{Charset, LineSep, file_charset, invalid_option, parse_mode, write_codec};
use krishiv_kernels::csv::{Eol, Unescaped};
pub(crate) use krishiv_kernels::csv::{ParseMode as Mode, Syntax};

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

/// `flag` read with Scala's `toBoolean` (`multiLine`,
/// `enableDateTimeParsingFallback`).
fn to_boolean(name: &'static str, default: Option<bool>, doc: &'static str) -> OptionSpec {
    OptionSpec {
        kind: OptionKind::ToBoolean,
        ..flag(name, default, doc)
    }
}

/// A boolean option `CSVOptions` reads with `getBool` (`_LEGACY_ERROR_TEMP_2147`
/// for anything but `true` / `false`); [`to_boolean`] for the two it reads
/// with Scala's `toBoolean`.
fn flag(name: &'static str, default: Option<bool>, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::GetBool,
        default: match default {
            Some(b) => OptionDefault::Bool(b),
            None => OptionDefault::None,
        },
        conf_fallback: None,
        metadata_key: false,
        doc,
    }
}

/// The `unescapedQuoteHandling` values.
const UNESCAPED: &[&str] = &[
    "STOP_AT_CLOSING_QUOTE",
    "BACK_TO_DELIMITER",
    "STOP_AT_DELIMITER",
    "SKIP_VALUE",
    "RAISE_ERROR",
];

fn int(name: &'static str, min: i64, max: i64, default: i64, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::Int { min, max },
        default: OptionDefault::Int(default),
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

const NONE: OptionDefault = OptionDefault::None;

/// The session conf of CSV column pruning. Spark 4.2's `CSVOptions` reads
/// `getBool(columnPruning, !multiLine && conf)`, so the conf counts only
/// without `multiLine` while the read option counts always. It is its own
/// option, named as the conf, so a plan carrying it to a worker
/// (`OptionSchema::with_conf_fallbacks`) keeps it apart from the option.
/// Given as a read option it is ignored, as Spark ignores a conf key among
/// read options (`OptionSchema::without_session_confs`).
const COLUMN_PRUNING_CONF: &str = "spark.sql.csv.parser.columnPruning.enabled";

/// The options as one list (a brace-delimited macro: `rustfmt` leaves the
/// table one option per line).
macro_rules! options {
    ($($spec:expr;)*) => { vec![$($spec),*] };
}

static SPECS: LazyLock<Vec<OptionSpec>> = LazyLock::new(|| {
    options! {
        flag("header", Some(false), "Read: the first line names the columns; write: a header line.");
        string("sep", "The field separator (default `,`, may be several characters).");
        string("delimiter", "Alias of `sep`.");
        string("quote", "The quote character (default `\"`, empty disables quoting).");
        string("escape", "The escape character in quoted values (default `\\`).");
        string("charToEscapeQuoteEscaping", "The character that escapes the escape character.");
        string("comment", "Lines starting with this character are skipped.");
        to_boolean("multiLine", Some(false), "Records may span lines (the file is read whole).");
        mode_spec();
        on_bad_record_spec();
        conf("columnNameOfCorruptRecord", OptionKind::String, OptionDefault::Str("_corrupt_record"), "spark.sql.columnNameOfCorruptRecord", "The column that receives malformed records in PERMISSIVE mode.");
        string("nullValue", "The text that reads and writes as NULL (default empty).");
        string("nanValue", "The text of NaN (default `NaN`).");
        string("positiveInf", "The text of +Infinity (default `Inf`).");
        string("negativeInf", "The text of -Infinity (default `-Inf`).");
        string("emptyValue", "The text of an empty string (read: empty, write: `\"\"`).");
        string("dateFormat", "The pattern of DATE values (default: Spark's lenient grammar).");
        string("timestampFormat", "The pattern of TIMESTAMP values.");
        string("timestampNTZFormat", "The pattern of TIMESTAMP_NTZ values.");
        // A string: under `LEGACY` Spark never reads it, so any value goes; `text::prefer_date` reads it with `getBool` otherwise.
        string("preferDate", "Inference: try a DATE (and a TIME) before a TIMESTAMP (default true; always off under `timeParserPolicy=LEGACY`, where any value is accepted).");
        crate::text::compression_suffixes_spec();
        crate::text::java_charsets_spec(crate::text::JAVA_CHARSETS_CONF);
        crate::text::java_charsets_spec(crate::text::LEGACY_JAVA_CHARSETS_CONF);
        conf(crate::text::TIME_TYPE_CONF, OptionKind::Bool, OptionDefault::Bool(false), crate::text::TIME_TYPE_CONF, "The session's `spark.sql.timeType.enabled`: inference may give `TIME`.");
        string("timeFormat", "The pattern of TIME values (default: Spark's TIME grammar to read, the value's own digits to write).");
        conf(crate::text::TIME_NANOS_CONF, OptionKind::Bool, OptionDefault::Bool(true), crate::text::TIME_NANOS_CONF, "The session's `krishiv.io.text.timeNanos` (from its Spark profile): a `TIME` read keeps nine fraction digits, else six.");
        conf(crate::text::SECOND_OFFSETS_CONF, OptionKind::Bool, OptionDefault::Bool(true), crate::text::SECOND_OFFSETS_CONF, "The session's `krishiv.io.text.secondOffsets` (`spark.sql.files.supportSecondOffsetFormat`, from its Spark profile): the default `timestampFormat` of a write keeps the seconds of a zone offset.");
        conf(crate::text::TIME_INFER_CONF, OptionKind::Bool, OptionDefault::Bool(true), crate::text::TIME_INFER_CONF, "The session's `krishiv.io.text.inferTime` (from its Spark profile): inference may give `TIME` (Spark 4.3), never under 4.2.");
        conf("timeZone", OptionKind::String, OptionDefault::Str("UTC"), "spark.sql.session.timeZone", "The time zone of timestamps without an offset.");
        conf(crate::text::PARSER_POLICY_CONF, OptionKind::String, OptionDefault::Str("CORRECTED"), crate::text::PARSER_POLICY_CONF, "The session's `spark.sql.legacy.timeParserPolicy`: `LEGACY` reads dates and timestamps with `FastDateFormat` patterns and the lenient fallback, and inference never gives a DATE.");
        conf("binaryOutputStyle", OptionKind::String, OptionDefault::Str("HEX_DISCRETE"), "spark.sql.binaryOutputStyle", "Write: how a BINARY value prints (UTF-8, BASIC, BASE64, HEX or HEX_DISCRETE).");
        string("encoding", "The charset: UTF-8, ISO-8859-1, US-ASCII; reads with multiLine also take UTF-16, UTF-16LE, UTF-16BE, UTF-32 (and so do writes).");
        string("charset", "Alias of `encoding`.");
        flag("inferSchema", Some(false), "Infer column types from the data.");
        string("samplingRatio", "The fraction of lines inference reads (default 1.0).");
        string("prefersDate", "Accepted, any value, no effect: not a `CSVOptions` name.");
        string("prefersDecimal", "Accepted, any value, no effect: not a `CSVOptions` name.");
        flag("enforceSchema", Some(true), "Use the given schema by position; the header is not checked.");
        flag("ignoreLeadingWhiteSpace", None, "Trim leading white space (read: false, write: true).");
        flag("ignoreTrailingWhiteSpace", None, "Trim trailing white space (read: false, write: true).");
        flag("quoteAll", Some(false), "Write: quote every value.");
        flag("escapeQuotes", Some(true), "Write: quote values that hold a quote.");
        string("lineSep", "The line separator (read: \\r, \\r\\n, \\n; write: \\n).");
        int("maxColumns", 1, i64::from(i32::MAX), 20480, "Most columns of a record.");
        int("maxCharsPerColumn", -1, i64::from(i32::MAX), -1, "Most characters of a value (-1: any).");
        unescaped_spec();
        to_boolean("enableDateTimeParsingFallback", None, "Parse with the lenient grammar when the pattern fails (default: on under `timeParserPolicy=LEGACY` or with no pattern, else off).");
        conf("ignoreCorruptFiles", OptionKind::Bool, OptionDefault::Bool(false), "spark.sql.files.ignoreCorruptFiles", "Inference: a compressed file that breaks counts the lines decoded before the break, as the scan does (`spark.sql.files.ignoreCorruptFiles`).");
        flag("columnPruning", None, "Parse only the requested columns (default: `spark.sql.csv.parser.columnPruning.enabled`, off under `multiLine`).");
        conf(COLUMN_PRUNING_CONF, OptionKind::Bool, OptionDefault::None, COLUMN_PRUNING_CONF, "The session's `spark.sql.csv.parser.columnPruning.enabled`, carried apart from `columnPruning` (Spark ANDs it with `!multiLine`).");
        string("compression", "Write codec: none, uncompressed, bzip2, deflate, gzip, lz4 or snappy.");
        string("codec", "Alias of `compression`.");
        string("locale", "The locale of numbers (only en-US).");
        conf("inferenceMaxPartitionBytes", OptionKind::String, NONE, "spark.sql.files.maxPartitionBytes", "Sampling: the split planning conf.");
        conf("inferenceOpenCostInBytes", OptionKind::String, NONE, "spark.sql.files.openCostInBytes", "Sampling: the split planning conf.");
        conf("inferenceMinPartitionNum", OptionKind::String, NONE, "spark.sql.files.minPartitionNum", "Sampling: the split planning conf.");
        conf("inferenceMaxPartitionNum", OptionKind::String, NONE, "spark.sql.files.maxPartitionNum", "Sampling: the split planning conf.");
        conf("inferenceParallelism", OptionKind::String, NONE, "spark.sql.leafNodeDefaultParallelism", "Sampling: the split planning conf.");
    }
});

pub(super) static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "csv",
    options: SPECS.as_slice(),
});

fn unescaped_spec() -> OptionSpec {
    OptionSpec {
        name: "unescapedQuoteHandling",
        kind: OptionKind::Enum(UNESCAPED),
        default: OptionDefault::Str("STOP_AT_DELIMITER"),
        conf_fallback: None,
        metadata_key: false,
        doc: "How a quote inside a value is handled.",
    }
}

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

/// The parsed options of a read or write.
#[derive(Debug, Clone)]
pub(crate) struct CsvOptions {
    pub header: bool,
    pub syntax: Syntax,
    pub multi_line: bool,
    pub mode: Mode,
    pub corrupt_column: String,
    pub null_value: String,
    pub nan: String,
    pub pos_inf: String,
    pub neg_inf: String,
    pub charset: Charset,
    pub line_sep: LineSep,
    /// `lineSep` as text: a write encodes it with the row (`line_sep` holds
    /// the file's bytes, with a byte order mark in `UTF-16`).
    pub line_sep_text: Option<String>,
    pub enforce_schema: bool,
    /// `preferDate` (default true): inference tries a `TIME`, then a `DATE`,
    /// after a number; when false it goes straight to a `TIMESTAMP`. Always
    /// false under `timeParserPolicy=LEGACY` (Spark's `CSVOptions.preferDate`).
    pub prefer_date: bool,
    /// Inference may give `TIME`: the session's `spark.sql.timeType.enabled`
    /// under the Spark 4.3 profile (`krishiv.io.text.inferTime`).
    pub time_type: bool,
    pub quote_all: bool,
    pub escape_quotes: bool,
    pub column_pruning: bool,
    /// `ignoreCorruptFiles` (or `spark.sql.files.ignoreCorruptFiles`): inference keeps the lines of a broken
    /// compressed file.
    pub ignore_corrupt_files: bool,
    /// Which file suffixes name a compression codec.
    pub suffixes: crate::text::codec::CompressionSuffixes,
}

/// A single character option (`quote`, `escape`, `comment`): `None` when
/// empty (disabled).
fn one_char(o: &FormatOptions, name: &str) -> Result<Option<Option<char>>> {
    let Some(v) = o.str(name) else {
        return Ok(None);
    };
    let mut chars = v.chars();
    match (chars.next(), chars.next()) {
        (None, _) => Ok(Some(None)),
        (Some(c), None) => Ok(Some(Some(c))),
        _ => Err(invalid_option(
            "csv",
            name,
            v,
            "the value must be a single character",
        )),
    }
}

/// Spark's `CSVExprUtils.toDelimiterStr`: backslash escapes of the
/// separator.
fn separator(raw: &str) -> Result<String> {
    if raw.is_empty() {
        return Err(invalid_option(
            "csv",
            "sep",
            raw,
            "the separator cannot be empty",
        ));
    }
    let mut out = String::new();
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        let bad = || invalid_option("csv", "sep", raw, "unsupported escape sequence");
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('b') => out.push('\u{8}'),
            Some('f') => out.push('\u{c}'),
            Some('"') => out.push('"'),
            Some('\'') => out.push('\''),
            Some('\\') => out.push('\\'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                let c = u32::from_str_radix(&hex, 16)
                    .ok()
                    .filter(|_| hex.len() == 4)
                    .and_then(char::from_u32)
                    .ok_or_else(bad)?;
                out.push(c);
            }
            _ => return Err(bad()),
        }
    }
    Ok(out)
}

impl CsvOptions {
    /// The options of a read (`writing` false) or a write.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` / `KRISHIV_UNSUPPORTED_FEATURE`
    /// for a value that cannot be honoured.
    pub(crate) fn new(o: &FormatOptions, writing: bool) -> Result<Self> {
        if writing {
            write_codec(o)?;
        }
        let charset = file_charset(o, "CSVOptions")?;
        if let Some(l) = o.str("locale")
            && !l.trim().eq_ignore_ascii_case("en-US")
            && !l.trim().eq_ignore_ascii_case("en_US")
        {
            return Err(crate::error::unsupported(format!(
                "the locale {l} (only en-US is supported)"
            )));
        }
        let line_sep = LineSep::parse(o.str("lineSep"), charset, "csv")?;
        let multi_line = o.bool("multiLine").unwrap_or(false);
        charset.check_scan("csv", None, multi_line, writing, o.str("lineSep").is_some())?;
        let quote = one_char(o, "quote")?.unwrap_or(Some('"'));
        let escape = one_char(o, "escape")?.unwrap_or(Some('\\'));
        let escape_escape = match one_char(o, "charToEscapeQuoteEscaping")? {
            Some(c) => c,
            None if escape != quote => escape,
            None => None,
        };
        let sep = separator(o.str("sep").or_else(|| o.str("delimiter")).unwrap_or(","))?;
        let trim_default = writing;
        let eol = match (&line_sep, multi_line) {
            (LineSep::Custom(_), true) => Eol::Custom(o.str("lineSep").unwrap_or("\n").to_owned()),
            (LineSep::Default, true) => Eol::Default,
            (_, false) => Eol::EndOfText,
        };
        let max_chars = o
            .int("maxCharsPerColumn")
            .filter(|n| *n >= 0)
            .and_then(|n| usize::try_from(n).ok());
        let empty_default = if writing { "\"\"" } else { "" };
        let mode = parse_mode("csv", o.str("mode"));
        Ok(Self {
            header: o.bool("header").unwrap_or(false),
            syntax: Syntax {
                sep,
                quote,
                escape,
                escape_escape,
                comment: one_char(o, "comment")?.flatten(),
                ltrim: o.bool("ignoreLeadingWhiteSpace").unwrap_or(trim_default),
                rtrim: o.bool("ignoreTrailingWhiteSpace").unwrap_or(trim_default),
                empty_value: o.str("emptyValue").unwrap_or(empty_default).to_owned(),
                unescaped: match o.str("unescapedQuoteHandling") {
                    Some("STOP_AT_CLOSING_QUOTE") => Unescaped::StopAtClosingQuote,
                    Some("BACK_TO_DELIMITER") => Unescaped::BackToDelimiter,
                    Some("SKIP_VALUE") => Unescaped::SkipValue,
                    Some("RAISE_ERROR") => Unescaped::RaiseError,
                    _ => Unescaped::StopAtDelimiter,
                },
                max_columns: o
                    .int("maxColumns")
                    .and_then(|n| usize::try_from(n).ok())
                    .unwrap_or(20480),
                max_chars,
                eol,
            },
            multi_line,
            mode,
            corrupt_column: o
                .str("columnNameOfCorruptRecord")
                .unwrap_or("_corrupt_record")
                .to_owned(),
            null_value: o.str("nullValue").unwrap_or("").to_owned(),
            nan: o.str("nanValue").unwrap_or("NaN").to_owned(),
            pos_inf: o.str("positiveInf").unwrap_or("Inf").to_owned(),
            neg_inf: o.str("negativeInf").unwrap_or("-Inf").to_owned(),
            charset,
            line_sep,
            line_sep_text: o.str("lineSep").map(str::to_owned),
            enforce_schema: o.bool("enforceSchema").unwrap_or(true),
            prefer_date: crate::text::prefer_date(o)?,
            time_type: crate::text::infers_time(o),
            quote_all: o.bool("quoteAll").unwrap_or(false),
            escape_quotes: o.bool("escapeQuotes").unwrap_or(true),
            // Spark 4.2's `CSVOptions`: `getBool(COLUMN_PRUNING, !multiLine
            // && columnPruning)`: the option as given, else the conf (on by
            // default) only without `multiLine`.
            column_pruning: o
                .bool("columnPruning")
                .unwrap_or_else(|| !multi_line && o.bool(COLUMN_PRUNING_CONF).unwrap_or(true)),
            ignore_corrupt_files: o.bool("ignoreCorruptFiles").unwrap_or(false),
            suffixes: crate::text::codec::CompressionSuffixes::of(o),
        })
    }
}
