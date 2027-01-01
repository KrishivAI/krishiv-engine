// SPDX-License-Identifier: Apache-2.0
//! What the line-oriented text formats share (CSV, JSON lines, `text`):
//!
//! - `LineReader`: a sans-IO reader of the lines of one split, with
//!   Hadoop's `LineRecordReader` split rule (a split that does not start at
//!   byte 0 skips its first, partial line; a split reads every line that
//!   starts at or before its end), so any split boundaries read each line
//!   exactly once.
//! - `WholeReader`: a whole file, for formats whose records may span lines
//!   (`multiLine`) or files that cannot be split (compressed).
//! - `Charset`: the `encoding` option; decoding replaces invalid bytes
//!   with U+FFFD, as Java's decoders do in Spark.
//! - `Datetimes`: dates and timestamps as text, with the session time
//!   zone, Spark's default grammars and the `dateFormat` / `timestampFormat`
//!   / `timestampNTZFormat` patterns.
//! - [`TextMetadata`]: these formats have no footer; their metadata is the
//!   file size.

pub(crate) mod codec;
mod datetime;
pub(crate) mod drive;
pub(crate) mod reader;
#[cfg(test)]
pub(crate) mod time_golden;

use std::borrow::Cow;
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};

pub(crate) use self::datetime::{Datetimes, Parsed, cast_invalid_input, sql_text};

/// The session's `TIME` gate, carried to the CSV and JSON readers as an
/// option named as the conf (`OptionSchema::with_conf_fallbacks`): schema
/// inference gives `TIME` only while it is on, as Spark 4.3.0's
/// `CSVInferSchema` / `JsonInferSchema` read `SQLConf.isTimeTypeEnabled`.
pub(crate) const TIME_TYPE_CONF: &str = krishiv_common::config::TIME_TYPE_ENABLED;

/// The session's `krishiv.io.text.timeNanos`, read as an option named as the
/// conf: a `TIME` read keeps nine fraction digits (Spark 4.3.0) or six (Spark
/// 4.2, whose default `TIME` grammar reads microseconds; a `timeFormat` pattern
/// keeps every digit in both).
pub(crate) const TIME_NANOS_CONF: &str = "krishiv.io.text.timeNanos";

/// The session's `krishiv.io.text.secondOffsets`
/// (`spark.sql.files.supportSecondOffsetFormat`), read as an option named as
/// the conf: the default `timestampFormat` of a write keeps an offset's
/// seconds (`[XXXXX]`, Spark 4.0 on) or drops them (`[XXX]`, Spark 3.5;
/// `FileSourceOptions.commonTimestampFormat`).
pub(crate) const SECOND_OFFSETS_CONF: &str = "krishiv.io.text.secondOffsets";

/// The session's `krishiv.io.text.inferTime`, read as an option named as the
/// conf: schema inference may give `TIME` (with [`TIME_TYPE_CONF`] on) only
/// under the Spark 4.3 profile; Spark 4.2's `CSVInferSchema` /
/// `JsonInferSchema` never give `TIME` (Spark 4.2.1 run, gate on:
/// `tests/fixtures/spark-4.2.1/time-text-profiles.json`).
pub(crate) const TIME_INFER_CONF: &str = "krishiv.io.text.inferTime";

/// The session's `spark.sql.timestampType`, read as a session-only conf
/// option (JSON): inference gives `TIMESTAMP_NTZ` only when it is
/// `TIMESTAMP_NTZ` (Spark's `JsonInferSchema.isDefaultNTZ`).
pub(crate) const TIMESTAMP_TYPE_CONF: &str = "spark.sql.timestampType";

/// The session's `spark.sql.legacy.timeParserPolicy`, read as a
/// session-only conf option (JSON): `LEGACY` reads dates and timestamps
/// with `FastDateFormat` patterns and the lenient fallback (`JSONOptions`,
/// `JacksonParser`), and inference takes a zone-less timestamp text as
/// `TIMESTAMP` (SPARK-46769).
pub(crate) const PARSER_POLICY_CONF: &str = "spark.sql.legacy.timeParserPolicy";

/// Whether the session's default timestamp type is `TIMESTAMP_NTZ`
/// ([`TIMESTAMP_TYPE_CONF`]).
pub(crate) fn default_ntz(o: &crate::options::FormatOptions) -> bool {
    o.str(TIMESTAMP_TYPE_CONF)
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("TIMESTAMP_NTZ"))
}

/// CSV's `preferDate` (`CSVOptions.preferDate`): always off under
/// `timeParserPolicy=LEGACY`, where Spark never reads the option (any value
/// goes), else the option read with `getBool`, on by default.
///
/// # Errors
/// `_LEGACY_ERROR_TEMP_2147` for a value other than `true` / `false` outside
/// `LEGACY`.
pub(crate) fn prefer_date(
    o: &crate::options::FormatOptions,
) -> Result<bool, krishiv_common::error::KrishivError> {
    if legacy_parser(o) {
        return Ok(false);
    }
    o.str("preferDate").map_or(Ok(true), |v| {
        krishiv_kernels::text::option_get_bool("preferDate", v)
    })
}

/// Whether the session's parser policy is `LEGACY` ([`PARSER_POLICY_CONF`]).
pub(crate) fn legacy_parser(o: &crate::options::FormatOptions) -> bool {
    o.str(PARSER_POLICY_CONF)
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("LEGACY"))
}

/// Whether the session's parser policy is `EXCEPTION` ([`PARSER_POLICY_CONF`]).
pub(crate) fn exception_parser(o: &crate::options::FormatOptions) -> bool {
    o.str(PARSER_POLICY_CONF)
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("EXCEPTION"))
}

/// Whether schema inference may give `TIME`: the session's gate and its
/// Spark 4.3 profile ([`TIME_INFER_CONF`]).
pub(crate) fn infers_time(o: &crate::options::FormatOptions) -> bool {
    o.bool(TIME_TYPE_CONF).unwrap_or(false) && o.bool(TIME_INFER_CONF).unwrap_or(true)
}

/// Spark 4.3.0 refuses to write a `TIME` column (at any depth) to a text
/// file while [`TIME_TYPE_CONF`] is off: `UNSUPPORTED_TIME_TYPE`.
///
/// # Errors
/// `UNSUPPORTED_TIME_TYPE`.
pub(crate) fn refuse_time_without_gate(
    schema: &arrow_schema::Schema,
    o: &crate::options::FormatOptions,
) -> Result<(), krishiv_common::error::KrishivError> {
    fn has_time(t: &arrow_schema::DataType) -> bool {
        use arrow_schema::DataType as A;
        match t {
            A::Time32(_) | A::Time64(_) => true,
            A::List(f)
            | A::LargeList(f)
            | A::ListView(f)
            | A::FixedSizeList(f, _)
            | A::Map(f, _) => has_time(f.data_type()),
            A::Struct(fs) => fs.iter().any(|f| has_time(f.data_type())),
            _ => false,
        }
    }
    if !o.bool(TIME_TYPE_CONF).unwrap_or(false)
        && schema.fields().iter().any(|f| has_time(f.data_type()))
    {
        return Err(krishiv_common::error::UnsupportedTimeType {}.into());
    }
    Ok(())
}
use crate::error::unsupported;
use crate::format::FileMetadata;
use crate::stats::{FileStatistics, Precision};

/// Bytes a text decoder asks for at a time.
pub(crate) const CHUNK_BYTES: u64 = 1 << 20;

/// Rows per batch a text decoder returns.
pub(crate) const BATCH_ROWS: usize = 4096;

/// The metadata of a file without a footer: its size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextMetadata {
    /// The file size (compressed, for a compressed file).
    pub size: u64,
    /// The file's compression codec, by its suffix.
    pub(crate) codec: Option<codec::Codec>,
}

impl FileMetadata for TextMetadata {
    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::empty())
    }

    fn statistics(&self) -> FileStatistics {
        FileStatistics {
            bytes: Precision::Exact(self.size),
            ..FileStatistics::default()
        }
    }

    fn heap_size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl TextMetadata {
    /// The metadata of the listed `file` under the read's suffix rules (the
    /// metadata cache keys on them: [`compression_suffixes_spec`]).
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a zstd file under the rules of a
    /// Spark line before 4.1.
    pub(crate) fn of(
        file: &crate::io::FileRef,
        o: &crate::options::FormatOptions,
    ) -> crate::error::Result<Self> {
        let rules = codec::CompressionSuffixes::of(o);
        check_plain(file.path.as_ref(), rules)?;
        Ok(Self {
            size: file.size,
            codec: codec::Codec::of_path(file.path.as_ref(), rules),
        })
    }

    /// The unit a split reads: the split's bytes, if it owns any line.
    /// `whole` files (`multiLine`) belong to the
    /// split that starts at byte 0.
    pub(crate) fn plan(
        &self,
        split: &crate::io::ByteRange,
        whole: bool,
    ) -> crate::format::UnitPlan {
        // A compressed file is read whole by the split at byte 0.
        let whole = whole || self.codec.is_some();
        let owns = if whole {
            split.start == 0
        } else {
            split.start < self.size
        };
        let mut plan = crate::format::UnitPlan::default();
        if owns && self.size > 0 {
            plan.owned = 1;
            plan.units.push(crate::format::ScanUnit {
                index: 0,
                first_row: 0,
                rows: 0,
                bytes: split.start..split.end.min(self.size),
            });
        }
        plan
    }
}

/// The metadata of `m` as a text file's.
pub(crate) fn downcast(
    m: &std::sync::Arc<dyn FileMetadata>,
) -> crate::error::FormatResult<TextMetadata> {
    let any: &dyn std::any::Any = m.as_ref();
    any.downcast_ref::<TextMetadata>()
        .cloned()
        .ok_or_else(|| crate::error::FormatError::Corrupt("not text metadata".to_owned()))
}

/// The `encoding` (`charset`) of a text file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Charset {
    Utf8,
    /// ISO-8859-1: one byte per character.
    Latin1,
    /// US-ASCII: bytes above 0x7F are malformed.
    Ascii,
    /// UTF-16 as Java's `UTF-16` decodes it: a byte order mark decides the
    /// byte order and is dropped; without one, big endian.
    Utf16,
    /// UTF-16LE; a byte order mark stays as U+FEFF.
    Utf16Le,
    /// UTF-16BE; a byte order mark stays as U+FEFF.
    Utf16Be,
    /// UTF-32 as Java's `UTF-32` decodes it: a byte order mark decides the
    /// byte order and is dropped; without one, big endian.
    Utf32,
    /// UTF-32 in one byte order, found in a JSON file's bytes
    /// ([`Self::of_json`]); no option names these.
    Utf32Le,
    Utf32Be,
}

/// The valid pieces of UTF-8 `bytes`, each with whether a malformed sequence
/// follows it. An encoded surrogate, cut short or not, is one such sequence,
/// as in Java's decoder.
fn utf8_pieces(bytes: &[u8]) -> impl Iterator<Item = (&str, bool)> {
    let mut chunks = bytes.utf8_chunks().peekable();
    std::iter::from_fn(move || {
        let chunk = chunks.next()?;
        if chunk.invalid() == [0xED] {
            let mut lone = |first: u8| {
                chunks
                    .next_if(|c| {
                        c.valid().is_empty()
                            && matches!(c.invalid(), [b] if (first..=0xBF).contains(b))
                    })
                    .is_some()
            };
            if lone(0xA0) {
                lone(0x80);
            }
        }
        Some((chunk.valid(), !chunk.invalid().is_empty()))
    })
}

impl Charset {
    /// The charset named by the option (Java names and aliases,
    /// case-insensitive).
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for any other charset.
    pub(crate) fn parse(name: Option<&str>) -> crate::error::Result<Self> {
        let Some(name) = name else {
            return Ok(Self::Utf8);
        };
        let norm = name.trim().to_ascii_uppercase().replace('_', "-");
        match norm.as_str() {
            "UTF-8" | "UTF8" => Ok(Self::Utf8),
            "ISO-8859-1" | "ISO8859-1" | "LATIN1" | "ISO-LATIN-1" | "L1" | "8859-1" | "CP819"
            | "IBM819" => Ok(Self::Latin1),
            "US-ASCII" | "ASCII" | "ASCII7" | "646" | "ISO646-US" => Ok(Self::Ascii),
            "UTF-16" | "UTF16" => Ok(Self::Utf16),
            "UTF-16LE" => Ok(Self::Utf16Le),
            "UTF-16BE" => Ok(Self::Utf16Be),
            "UTF-32" | "UTF32" => Ok(Self::Utf32),
            _ => Err(unsupported(format!(
                "the file encoding {name} (UTF-8, ISO-8859-1, US-ASCII, UTF-16, UTF-16LE, UTF-16BE \
                 and UTF-32 are supported)"
            ))),
        }
    }

    /// Whether ASCII characters are single bytes of the same value, so lines
    /// can be found in the bytes. UTF-16 and UTF-32 files are read whole.
    pub(crate) fn ascii_compatible(self) -> bool {
        matches!(self, Self::Utf8 | Self::Latin1 | Self::Ascii)
    }

    /// Refuses what a CSV or JSON scan cannot read in this charset: a
    /// UTF-16 or UTF-32 file is read only with `multiLine` (as a whole) and
    /// written only as CSV. JSON lines in any charset but UTF-8 need a `lineSep`, as
    /// in Spark, whose message names the charset as `given`. JSON keeps Spark's messages; Spark's CSV reader splits
    /// such a file on `\n` bytes and returns damaged rows, refused here.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` / `KRISHIV_UNSUPPORTED_FEATURE`.
    pub(crate) fn check_scan(
        self,
        format: &str,
        given: Option<&str>,
        multi_line: bool,
        writing: bool,
        line_sep: bool,
    ) -> crate::error::Result<()> {
        let name = self.name();
        let needs_line_sep = || {
            let given = given.unwrap_or(name);
            invalid_option(
                format,
                "encoding",
                given,
                &format!("The lineSep option must be specified for the {given} encoding"),
            )
        };
        if self.ascii_compatible() {
            let refused =
                format == "json" && self != Self::Utf8 && !(writing || multi_line || line_sep);
            return if refused {
                Err(needs_line_sep())
            } else {
                Ok(())
            };
        }
        if writing {
            // Only the CSV writer keeps the byte order mark to the file's start.
            return if format == "csv" {
                Ok(())
            } else {
                Err(unsupported(format!("writing {format} files in {name}")))
            };
        }
        if multi_line {
            return Ok(());
        }
        Err(match (format, self) {
            ("json", Self::Utf16 | Self::Utf32) => invalid_option(
                format,
                "encoding",
                name,
                &format!(
                    "The {name} encoding must not be included in the denyList when multiLine is \
                     disabled: UTF-16, UTF-32"
                ),
            ),
            ("json", _) if !line_sep => needs_line_sep(),
            _ => unsupported(format!(
                "reading {format} files in {name} without multiLine (set multiLine to true)"
            )),
        })
    }

    /// The Java name of the charset.
    fn name(self) -> &'static str {
        match self {
            Self::Utf8 => "UTF-8",
            Self::Latin1 => "ISO-8859-1",
            Self::Ascii => "US-ASCII",
            Self::Utf16 => "UTF-16",
            Self::Utf16Le => "UTF-16LE",
            Self::Utf16Be => "UTF-16BE",
            Self::Utf32 => "UTF-32",
            Self::Utf32Le => "UTF-32LE",
            Self::Utf32Be => "UTF-32BE",
        }
    }

    /// `bytes` as text; malformed input becomes U+FFFD. A text that has to be
    /// built is built at its length ([`Self::decoded_len`]), so it never holds
    /// more than that.
    pub(crate) fn decode<'a>(self, bytes: &'a [u8]) -> Cow<'a, str> {
        if let Some(chars) = self.wide_chars(bytes) {
            let mut text = String::with_capacity(chars.clone().map(char::len_utf8).sum());
            text.extend(chars);
            return Cow::Owned(text);
        }
        if let Ok(s) = std::str::from_utf8(bytes)
            && (matches!(self, Self::Utf8) || s.is_ascii())
        {
            return Cow::Borrowed(s);
        }
        let mut text = String::with_capacity(self.decoded_len(bytes));
        let replacement = char::REPLACEMENT_CHARACTER;
        match self {
            Self::Utf8 => {
                for (valid, malformed) in utf8_pieces(bytes) {
                    text.push_str(valid);
                    if malformed {
                        text.push(replacement);
                    }
                }
            }
            Self::Latin1 => text.extend(bytes.iter().map(|&b| char::from(b))),
            Self::Ascii => text.extend(bytes.iter().map(|&b| {
                if b.is_ascii() {
                    char::from(b)
                } else {
                    replacement
                }
            })),
            // Decoded by `wide_chars` above.
            Self::Utf16
            | Self::Utf16Le
            | Self::Utf16Be
            | Self::Utf32
            | Self::Utf32Le
            | Self::Utf32Be => {}
        }
        Cow::Owned(text)
    }

    /// The charset of a JSON file read whole without an `encoding`, and the
    /// bytes after its byte order mark, as jackson-core 2.21.2's
    /// `ByteSourceJsonBootstrapper.detectEncoding` finds them: the mark, else
    /// the zero bytes of the first four (two in a shorter file), else UTF-8.
    /// Where Jackson fails (the unusual UCS-4 orders, a UTF-32 value above
    /// U+10FFFF) the file stays UTF-8 text, whose NULs and stray bytes are
    /// malformed. Jackson reads such a value only as far as its buffer goes;
    /// here one anywhere in the file counts.
    pub(crate) fn of_json(bytes: &[u8]) -> (Self, &[u8]) {
        let as_is = (Self::Utf8, bytes);
        let (charset, body) = match bytes {
            [0, 0, 0xFE, 0xFF, rest @ ..] => (Self::Utf32Be, rest),
            [0xFF, 0xFE, 0, 0, rest @ ..] => (Self::Utf32Le, rest),
            [0, 0, 0xFF, 0xFE, ..] | [0xFE, 0xFF, 0, 0, ..] => return as_is,
            [0xFE, 0xFF, rest @ ..] if rest.len() >= 2 => (Self::Utf16Be, rest),
            [0xFF, 0xFE, rest @ ..] if rest.len() >= 2 => (Self::Utf16Le, rest),
            [0xEF, 0xBB, 0xBF, rest @ ..] if !rest.is_empty() => (Self::Utf8, rest),
            [0, 0, 0, _, ..] => (Self::Utf32Be, bytes),
            [_, 0, 0, 0, ..] => (Self::Utf32Le, bytes),
            [0, _, 0, 0, ..] | [0, 0, _, 0, ..] => return as_is,
            [0, _, ..] => (Self::Utf16Be, bytes),
            [_, 0, ..] => (Self::Utf16Le, bytes),
            _ => return as_is,
        };
        let code = match charset {
            Self::Utf32Be => u32::from_be_bytes,
            Self::Utf32Le => u32::from_le_bytes,
            _ => return (charset, body),
        };
        let (units, _) = body.as_chunks::<4>();
        if units.iter().any(|&unit| code(unit) > u32::from(char::MAX)) {
            return as_is;
        }
        (charset, body)
    }

    /// A CSV file read whole, as text: like Spark's parser, one U+FEFF at the
    /// start of the decoded text is dropped, whatever the charset.
    pub(crate) fn decode_csv_file(self, bytes: &[u8]) -> String {
        let mut text = self.decode(bytes).into_owned();
        if text.starts_with('\u{feff}') {
            text.drain(..'\u{feff}'.len_utf8());
        }
        text
    }

    /// The length of [`Self::decode`]'s text for `bytes`: more than the
    /// bytes' for ISO-8859-1's high bytes and for malformed input.
    pub(crate) fn decoded_len(self, bytes: &[u8]) -> usize {
        let replacement = char::REPLACEMENT_CHARACTER.len_utf8();
        let high = || bytes.iter().filter(|b| !b.is_ascii()).count();
        let extra = |per_byte: usize| bytes.len().saturating_add(high().saturating_mul(per_byte));
        match self {
            Self::Utf8 => utf8_pieces(bytes)
                .map(|(valid, malformed)| {
                    let bad = if malformed { replacement } else { 0 };
                    valid.len().saturating_add(bad)
                })
                .sum(),
            Self::Latin1 => extra(1),
            Self::Ascii => extra(replacement.saturating_sub(1)),
            Self::Utf16
            | Self::Utf16Le
            | Self::Utf16Be
            | Self::Utf32
            | Self::Utf32Le
            | Self::Utf32Be => self
                .wide_chars(bytes)
                .map_or(0, |chars| chars.map(char::len_utf8).sum()),
        }
    }

    /// The characters of `bytes` in a UTF-16 or UTF-32 charset (`UTF-16` and
    /// `UTF-32` without the byte order mark that decides their order); `None` for the other charsets.
    fn wide_chars(self, bytes: &[u8]) -> Option<impl Iterator<Item = char> + Clone + '_> {
        let (wide, big_endian, rest) = match (self, bytes) {
            (Self::Utf8 | Self::Latin1 | Self::Ascii, _) => return None,
            (Self::Utf16, [0xFF, 0xFE, rest @ ..]) => (false, false, rest),
            (Self::Utf16, [0xFE, 0xFF, rest @ ..]) => (false, true, rest),
            (Self::Utf16Le, _) => (false, false, bytes),
            (Self::Utf16 | Self::Utf16Be, _) => (false, true, bytes),
            (Self::Utf32, [0xFF, 0xFE, 0, 0, rest @ ..]) => (true, false, rest),
            (Self::Utf32, [0, 0, 0xFE, 0xFF, rest @ ..]) => (true, true, rest),
            (Self::Utf32Le, _) => (true, false, bytes),
            (Self::Utf32 | Self::Utf32Be, _) => (true, true, bytes),
        };
        let (two, four) = if wide {
            (&[][..], rest)
        } else {
            (rest, &[][..])
        };
        Some(utf16_chars(two, big_endian).chain(utf32_chars(four, big_endian)))
    }

    /// `text` in this charset as Java's `getBytes` gives it: characters it
    /// cannot hold become `?`; `UTF-16` starts with a byte order mark, big
    /// endian.
    pub(crate) fn encode(self, text: &str, out: &mut Vec<u8>) {
        match self {
            Self::Utf8 => out.extend_from_slice(text.as_bytes()),
            Self::Latin1 => out.extend(text.chars().map(|c| u8::try_from(c).unwrap_or(b'?'))),
            Self::Ascii => out.extend(
                text.chars()
                    .map(|c| u8::try_from(c).ok().filter(u8::is_ascii).unwrap_or(b'?')),
            ),
            Self::Utf16 => {
                out.extend([0xFE, 0xFF]);
                out.extend(text.encode_utf16().flat_map(u16::to_be_bytes));
            }
            Self::Utf16Be => out.extend(text.encode_utf16().flat_map(u16::to_be_bytes)),
            Self::Utf16Le => out.extend(text.encode_utf16().flat_map(u16::to_le_bytes)),
            Self::Utf32 | Self::Utf32Be => {
                out.extend(text.chars().flat_map(|c| u32::from(c).to_be_bytes()));
            }
            Self::Utf32Le => out.extend(text.chars().flat_map(|c| u32::from(c).to_le_bytes())),
        }
    }
}

/// UTF-16 code units in one byte order, as Java's decoder reads them: a high
/// surrogate without its low one is one U+FFFD together with the unit (or the
/// odd byte) after it; a lone low surrogate and an odd last byte are one each.
fn utf16_chars(bytes: &[u8], big_endian: bool) -> impl Iterator<Item = char> + Clone + '_ {
    let unit = move |pair: [u8; 2]| {
        if big_endian {
            u16::from_be_bytes(pair)
        } else {
            u16::from_le_bytes(pair)
        }
    };
    let mut rest = bytes;
    std::iter::from_fn(move || {
        let Some((&pair, tail)) = rest.split_first_chunk::<2>() else {
            let odd = !rest.is_empty();
            rest = &[];
            return odd.then_some(char::REPLACEMENT_CHARACTER);
        };
        rest = tail;
        let first = unit(pair);
        let mut units = [first, 0];
        let mut len = 1;
        if (0xD800..0xDC00).contains(&first) {
            if let Some((&pair, tail)) = rest.split_first_chunk::<2>() {
                rest = tail;
                units = [first, unit(pair)];
                len = 2;
            } else {
                rest = &[];
            }
        }
        let decoded = char::decode_utf16(units.into_iter().take(len)).next();
        Some(
            decoded
                .and_then(Result::ok)
                .unwrap_or(char::REPLACEMENT_CHARACTER),
        )
    })
}

/// UTF-32 code points in one byte order, as Java's decoder and Spark's UTF-8
/// strings give them: surrogates pair up and a lone one is `?` (Spark's becomes
/// `?` after parsing, so a `?` as `sep`, `quote`, `escape` or `comment`
/// differs); a value above U+10FFFF and a partial last unit are U+FFFD.
fn utf32_chars(bytes: &[u8], big_endian: bool) -> impl Iterator<Item = char> + Clone + '_ {
    let code = move |unit: [u8; 4]| {
        if big_endian {
            u32::from_be_bytes(unit)
        } else {
            u32::from_le_bytes(unit)
        }
    };
    let mut rest = bytes;
    std::iter::from_fn(move || {
        let Some((&unit, tail)) = rest.split_first_chunk::<4>() else {
            let partial = !rest.is_empty();
            rest = &[];
            return partial.then_some(char::REPLACEMENT_CHARACTER);
        };
        rest = tail;
        let v = code(unit);
        if !(0xD800..0xE000).contains(&v) {
            return Some(char::from_u32(v).unwrap_or(char::REPLACEMENT_CHARACTER));
        }
        if v < 0xDC00
            && let Some((&unit, tail)) = rest.split_first_chunk::<4>()
            && (0xDC00..0xE000).contains(&code(unit))
        {
            rest = tail;
            let pair = 0x1_0000 + ((v - 0xD800) << 10) + (code(unit) - 0xDC00);
            return Some(char::from_u32(pair).unwrap_or('?'));
        }
        Some('?')
    })
}

/// Spark's `ParseMode.fromString` over a source's `mode` option: the three names in any case, and
/// PERMISSIVE, with a warning, for any other text (not trimmed).
pub(crate) fn parse_mode(format: &str, value: Option<&str>) -> krishiv_kernels::csv::ParseMode {
    use krishiv_kernels::csv::ParseMode;
    match value {
        Some(m) if m.eq_ignore_ascii_case("DROPMALFORMED") => ParseMode::DropMalformed,
        Some(m) if m.eq_ignore_ascii_case("FAILFAST") => ParseMode::FailFast,
        Some(m) if !m.eq_ignore_ascii_case("PERMISSIVE") => {
            tracing::warn!(
                format,
                "unknown parse mode {m:?}: reading in PERMISSIVE mode"
            );
            ParseMode::Permissive
        }
        _ => ParseMode::Permissive,
    }
}

/// The charset names Spark 4 takes for CSV and JSON files (any case), as its error lists them.
const SPARK_CHARSETS: [&str; 7] = [
    "iso-8859-1",
    "us-ascii",
    "utf-16",
    "utf-16be",
    "utf-16le",
    "utf-32",
    "utf-8",
];

/// The `encoding` (`charset`) of a CSV or JSON read or write by `class` (Spark's options class, named
/// in the error). Spark 4 takes only [`SPARK_CHARSETS`]; with Java's names on
/// (`krishiv.io.text.javaCharsets` when set, else `spark.sql.legacy.javaCharsets`;
/// [`java_charsets_spec`]) any alias Krishiv has a decoder for is taken.
///
/// # Errors
/// `INVALID_PARAMETER_VALUE.CHARSET` for another name; `KRISHIV_UNSUPPORTED_FEATURE` for a charset
/// without a decoder (with Java's names on).
pub(crate) fn file_charset(
    o: &crate::options::FormatOptions,
    class: &str,
) -> crate::error::Result<Charset> {
    let name = o.str("encoding").or_else(|| o.str("charset"));
    // The Krishiv key decides when set (its Spark 3.5 profile default counts as set); else Spark's.
    let java = o
        .bool(JAVA_CHARSETS_CONF)
        .unwrap_or_else(|| o.bool(LEGACY_JAVA_CHARSETS_CONF) == Some(true));
    if let Some(n) = name
        && !java
        && !SPARK_CHARSETS.iter().any(|s| s.eq_ignore_ascii_case(n))
    {
        return Err(krishiv_common::error::InvalidParameterValueCharset {
            parameter: "`charset`".to_owned(),
            function_name: format!("`{class}`"),
            charsets: SPARK_CHARSETS.join(", "),
            charset: n.to_owned(),
        }
        .into());
    }
    Charset::parse(name)
}

pub(crate) const JAVA_CHARSETS_CONF: &str = "krishiv.io.text.javaCharsets";
pub(crate) const LEGACY_JAVA_CHARSETS_CONF: &str = "spark.sql.legacy.javaCharsets";

/// One of the session's two switches for Java charset names in CSV and JSON files
/// ([`JAVA_CHARSETS_CONF`], [`LEGACY_JAVA_CHARSETS_CONF`]), as a conf option.
pub(crate) fn java_charsets_spec(conf: &'static str) -> crate::options::OptionSpec {
    crate::options::OptionSpec {
        name: conf,
        kind: crate::options::OptionKind::Bool,
        // The Krishiv key is read only when set, so that it decides then (`file_charset`).
        default: if conf == JAVA_CHARSETS_CONF {
            crate::options::OptionDefault::WhenSet {
                otherwise: LEGACY_JAVA_CHARSETS_CONF,
            }
        } else {
            crate::options::OptionDefault::Bool(false)
        },
        conf_fallback: Some(conf),
        metadata_key: false,
        doc: "The session's switch for Java charset names (`spark.sql.legacy.javaCharsets`, or `krishiv.io.text.javaCharsets` from its Spark profile): `encoding` takes any alias, as Spark 3.5 does.",
    }
}

/// How lines end: `\n`, `\r` or `\r\n` (the default), or the `lineSep`
/// option's bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LineSep {
    Default,
    Custom(Vec<u8>),
}

impl LineSep {
    /// The separator of the `lineSep` option.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for an empty separator.
    pub(crate) fn parse(
        sep: Option<&str>,
        charset: Charset,
        format: &str,
    ) -> crate::error::Result<Self> {
        match sep {
            None => Ok(Self::Default),
            Some("") => Err(invalid_option(
                format,
                "lineSep",
                "",
                "the line separator cannot be empty",
            )),
            Some(s) => {
                let mut bytes = Vec::new();
                charset.encode(s, &mut bytes);
                Ok(Self::Custom(bytes))
            }
        }
    }
}

/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE`.
pub(crate) fn invalid_option(
    format: &str,
    option: &str,
    value: &str,
    reason: &str,
) -> krishiv_common::error::KrishivError {
    krishiv_common::error::KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{option}\""),
        format: format!("\"{format}\""),
        reason: reason.to_owned(),
    }
    .into()
}

/// A type as Spark prints it (`int`, `array<int>`).
pub(crate) fn spark_type_name(dt: &arrow_schema::DataType) -> String {
    krishiv_types::DataType::from_arrow(dt).map_or_else(|_| dt.to_string(), |t| t.simple_string())
}

#[cfg(test)]
mod codec_tests;
#[cfg(test)]
mod format_codec_tests;
#[cfg(test)]
mod reader_tests;
#[cfg(test)]
mod tests;

/// Zstandard's suffixes, which the rules of Spark 3.5 and 4.0 do not name.
const ZSTD_SUFFIXES: &[&str] = &[".zst", ".zstd"];

/// Checks that the file at `path` is not a zstd file the `rules` have no codec
/// for: stock Spark 3.5 and 4.0 fail on `.zst`, and reading either suffix as
/// text would give the compressed bytes.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for such a file.
pub(crate) fn check_plain(
    path: &str,
    rules: codec::CompressionSuffixes,
) -> crate::error::Result<()> {
    if rules != codec::CompressionSuffixes::Extended
        && ZSTD_SUFFIXES.iter().any(|s| rules.matches(path, s))
    {
        return Err(unsupported(format!(
            "reading zstd-compressed files such as {path} under this Spark profile (Spark reads \
             them from 4.1: {})",
            codec::SUFFIXES_CONF
        )));
    }
    Ok(())
}

/// The session's [`codec::SUFFIXES_CONF`] as a conf option of the line
/// formats. The codec it gives a file is part of the file's metadata, so it
/// joins the metadata cache key.
pub(crate) fn compression_suffixes_spec() -> crate::options::OptionSpec {
    crate::options::OptionSpec {
        name: codec::SUFFIXES_CONF,
        kind: crate::options::OptionKind::Enum(codec::SUFFIXES_VALUES),
        default: crate::options::OptionDefault::Str("extended"),
        conf_fallback: Some(codec::SUFFIXES_CONF),
        metadata_key: true,
        doc: "The session's `krishiv.io.text.compressionSuffixes` (from its Spark profile): which file suffixes name a compression codec.",
    }
}

/// The codec the write options ask for.
///
/// # Errors
/// `CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION` for an unknown name.
pub(crate) fn write_codec(
    o: &crate::options::FormatOptions,
) -> crate::error::Result<Option<codec::Codec>> {
    match o.str("compression").or_else(|| o.str("codec")) {
        None => Ok(None),
        Some(c) => codec::Codec::parse_write(c).ok_or_else(|| {
            krishiv_common::error::CodecNotAvailableWithAvailableCodecsSuggestion {
                codec_name: c.to_ascii_lowercase(),
                available_codecs: codec::WRITE_NAMES.join(", "),
            }
            .into()
        }),
    }
}

/// `encoder`, compressing its output if the write options name a codec.
///
/// # Errors
/// `CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION` for an unknown codec.
pub(crate) fn compress_output(
    encoder: Box<dyn crate::format::Encoder>,
    o: &crate::options::FormatOptions,
) -> crate::error::FormatResult<Box<dyn crate::format::Encoder>> {
    Ok(match write_codec(o)? {
        Some(c) => Box::new(codec::CompressedEncoder::new(encoder, c)),
        None => encoder,
    })
}

/// `base` (`.csv`) with the suffix of the write codec; the base alone for an
/// unknown codec (the writer reports it).
pub(crate) fn output_suffix(base: &str, o: &crate::options::FormatOptions) -> String {
    match write_codec(o) {
        Ok(Some(c)) => format!("{base}{}", c.suffix()),
        _ => base.to_owned(),
    }
}
