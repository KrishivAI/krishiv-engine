// SPDX-License-Identifier: Apache-2.0
//! Dates and timestamps as text for the text formats: the session time
//! zone, Spark's default grammars and the `dateFormat` / `timestampFormat` /
//! `timestampNTZFormat` / `timeFormat` patterns.

use krishiv_common::error::{CastInvalidInput, KrishivError};
use krishiv_kernels::cast::{format_time, parse_time, parse_time_nanos};
use krishiv_kernels::datetime::{ZoneRef, resolve_zone, zone_id};
use krishiv_kernels::datetime_pattern::{DateTimePattern, Purpose, Zone};
use krishiv_kernels::text::{
    spark_string_to_date, spark_string_to_timestamp, spark_string_to_timestamp_ntz,
    split_timestamp_nanos, timestamp_nanos_of, timestamp_string_sub_micros, today_in,
};

use crate::options::FormatOptions;

/// Spark's default write patterns.
const DATE_PATTERN: &str = "yyyy-MM-dd";
const TIMESTAMP_PATTERN: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]";
/// [`TIMESTAMP_PATTERN`] without an offset's seconds (Spark 3.5, or
/// `spark.sql.files.supportSecondOffsetFormat` off).
const TIMESTAMP_PATTERN_MINUTES: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]";
const NTZ_PATTERN: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS]";
/// The patterns of [`Datetimes::with_every_digit`] for a value with microseconds and for one with
/// nanoseconds: of a `TIMESTAMP`, then of a `TIMESTAMP_NTZ`.
const FINER_PATTERNS: [[&str; 2]; 2] = [
    [
        "yyyy-MM-dd'T'HH:mm:ss.SSSSSS[XXXXX]",
        "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
    ],
    [
        "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS[XXXXX]",
        "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS",
    ],
];
/// The `FastDateFormat` patterns of dates and timestamps under LEGACY (read
/// and write defaults alike).
const LEGACY_DATE: &str = "yyyy-MM-dd";
const LEGACY_TIMESTAMP: &str = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX";
/// Spark's `TimestampFormatter.defaultPattern`: the legacy formatter an
/// unnamed `timestampFormat` is checked against under EXCEPTION.
const DEFAULT_TIMESTAMP_PATTERN: &str = "yyyy-MM-dd HH:mm:ss";

/// A text as a SQL string literal (Spark's `toSQLValue`).
pub(crate) fn sql_text(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// The error Spark's default grammar raises for a text that is not a value of
/// the type `target` (its SQL name): the cause of a malformed record.
///
/// Spark's reader of `TIMESTAMP_NTZ` raises an `INTERNAL_ERROR` instead; here
/// such a record has no cause.
pub(crate) fn cast_invalid_input(s: &str, target: &str) -> KrishivError {
    CastInvalidInput {
        expression: sql_text(s),
        source_type: "\"STRING\"".to_owned(),
        target_type: format!("\"{target}\""),
    }
    .into()
}

/// Dates and timestamps as text in one session time zone.
#[derive(Debug)]
pub(crate) struct Datetimes {
    zone_id: String,
    /// The session zone; an unsupported one fails only the conversions
    /// that need it, so a read without timestamps still works.
    rules: Result<ZoneRef, KrishivError>,
    date: Option<DateTimePattern>,
    timestamp: Option<DateTimePattern>,
    ntz: Option<DateTimePattern>,
    /// `timeFormat`: unset reads Spark's `TIME` grammar and writes the value's
    /// own digits (Spark 4.3.0, `tests/fixtures/spark-4.3.0/time-file-reads.json`).
    /// Spark builds the formatter lazily, so a pattern that does not compile
    /// fails each value it meets (a malformed record on read, the write on
    /// writing), never the reader itself; the error is kept for that.
    /// A pattern with a field Spark's timestamp checks refuse (`Q`, `E`,
    /// `F`, ...) fails every value, as in Spark (4.3.0 run: `E HH:mm:ss`,
    /// `QQ HH:mm:ss`, `F HH:mm:ss` read `Mon 12:34:56` and the like as NULL;
    /// the fixture's `qqq HH` parses nothing).
    time: Option<Result<DateTimePattern, KrishivError>>,
    /// A `TIME` read in the default grammar keeps six fraction digits, not
    /// nine (the Spark 4.2 profile, `krishiv.io.text.timeNanos` off).
    time_micros_only: bool,
    /// Today in the session zone, for a bare time of day.
    today: i32,
    fallback_date: bool,
    fallback_timestamp: bool,
    /// Under `timeParserPolicy=EXCEPTION`, reading: the `FastDateFormat`
    /// patterns of Spark's `checkParsedDiff` (see [`Legacy`]).
    exception: Option<Legacy>,
    /// The JSON date fallback's last step: a text that is a whole number is
    /// a day count since the epoch, rebased from the Julian calendar
    /// (`JacksonParser`, Spark 1.5's storage; CSV has no such step). Spark
    /// 4.3.0 run: JSON `"123"` reads `1970-05-04`, `"-5"` `1969-12-27`, CSV
    /// `123` NULL.
    epoch_days: bool,
    /// The compiled [`FINER_PATTERNS`], after [`Datetimes::with_every_digit`].
    finer: Option<[[DateTimePattern; 2]; 2]>,
}

/// The legacy formatters `timeParserPolicy=EXCEPTION` checks a text the new
/// parser refuses against (Spark's `Iso8601*Formatter.checkParsedDiff`, the
/// options' `FAST_DATE_FORMAT`): when one reads it, the read fails with
/// `INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER`, after
/// the fallback (which catches the error) found nothing either. A pattern
/// left unnamed checks against Spark's default one (`yyyy-MM-dd`,
/// `yyyy-MM-dd HH:mm:ss`); an unnamed `timestampNTZFormat` is not checked
/// (Spark 3.5.7, 4.0.0, 4.2.1 and 4.3.0 runs alike,
/// `krishiv-session/tests/time_parser_exception.rs`). Inference never fails
/// (Spark wraps it in `allCatch`). Nanosecond timestamps are checked alike
/// (Spark 4.3's `parseNanos`; `tests/scripts/probe_time_parser_exception_4.scala`).
#[derive(Debug)]
struct Legacy {
    date: DateTimePattern,
    timestamp: DateTimePattern,
    ntz: Option<DateTimePattern>,
}

/// Spark's `cleanLegacyTimestampStr`: the fallback (only) drops `GMT`, after
/// the pattern or the default grammar read the text as written.
fn clean(s: &str) -> std::borrow::Cow<'_, str> {
    if s.contains("GMT") {
        std::borrow::Cow::Owned(s.replace("GMT", ""))
    } else {
        std::borrow::Cow::Borrowed(s)
    }
}

/// `s` as a day count since the epoch, rebased from the Julian calendar:
/// `JacksonParser`'s `rebaseJulianToGregorianDays(parser.getText.toInt)`
/// (Java's `parseInt`: an optional sign, any BMP Unicode digit, no space;
/// one out of `int` range is no number).
fn epoch_day(s: &str) -> Option<i32> {
    let days = krishiv_kernels::text::java_parse_integral(s, 32)?;
    i32::try_from(krishiv_kernels::datetime_pattern::legacy::rebase_julian_days(days)).ok()
}

/// A text to parse as a date or time, as the reader holds it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Parsed<'a> {
    /// The text the default grammars and the fallbacks read (Spark's `UTF8String`: a JSON lone
    /// surrogate is `?`).
    pub text: &'a str,
    /// The text a user's pattern reads (the Java string: a JSON lone surrogate stays one unit no
    /// pattern matches); the same text but for a JSON string with a lone surrogate.
    pub pattern: &'a str,
}

impl<'a> From<&'a str> for Parsed<'a> {
    fn from(text: &'a str) -> Self {
        Self {
            text,
            pattern: text,
        }
    }
}

impl Datetimes {
    /// The conversions of `o` for the JSON reader and writer: its `timeZone`
    /// and patterns. For reading ([`Purpose::Parse`]) an unset pattern means
    /// Spark's lenient default grammar (`JSONOptions.dateFormatInRead` is the
    /// option alone); for writing the default patterns are used.
    ///
    /// # Errors
    /// An invalid pattern or time zone.
    pub(crate) fn new(o: &FormatOptions, purpose: Purpose) -> Result<Self, KrishivError> {
        Self::build(o, purpose, false, true)
    }

    /// [`Datetimes::new`] for the CSV reader and writer. Under `preferDate`
    /// (default on, off under LEGACY) a read without `dateFormat` takes the
    /// strict `yyyy-MM-dd` (`CSVOptions.dateFormatInRead`), so with the
    /// fallback turned off `2024-01-02 03:04:05` is NULL; with `preferDate`
    /// off dates read leniently as in JSON (Spark 4.2.1 and 4.3.0 runs,
    /// `time-text-profiles.json`).
    ///
    /// # Errors
    /// An invalid pattern or time zone.
    pub(crate) fn csv(o: &FormatOptions, purpose: Purpose) -> Result<Self, KrishivError> {
        Self::build(o, purpose, crate::text::prefer_date(o)?, false)
    }

    fn build(
        o: &FormatOptions,
        purpose: Purpose,
        strict_date_default: bool,
        epoch_days: bool,
    ) -> Result<Self, KrishivError> {
        let configured = o.str("timeZone").unwrap_or("UTC");
        let rules = resolve_zone(configured);
        let zone_id = zone_id(configured);
        let pattern = |opt: &str, default: &str| -> Result<Option<DateTimePattern>, KrishivError> {
            match (o.str(opt), purpose) {
                (Some(p), _) => DateTimePattern::new(p, purpose).map(Some),
                (None, Purpose::Format | Purpose::FormatTime) => {
                    DateTimePattern::new(default, purpose).map(Some)
                }
                (None, Purpose::Parse | Purpose::ParseNtz) => Ok(None),
            }
        };
        // Under LEGACY (the CSV and JSON options carry the policy) dates and
        // timestamps take `FastDateFormat` patterns, Spark's legacy defaults
        // when none is named, for reading and writing alike
        // (`JSONOptions`/`CSVOptions` `dateFormatInRead`, `timestampFormatInRead`,
        // `commonTimestampFormat`; the generators build `FAST_DATE_FORMAT`
        // formatters). `TIMESTAMP_NTZ` keeps the `java.time` pattern. The
        // generators build their formatters eagerly, so a pattern that does
        // not compile fails the write, never one value.
        let legacy = crate::text::legacy_parser(o);
        let reading = matches!(purpose, Purpose::Parse | Purpose::ParseNtz);
        let (date, timestamp) = if legacy {
            let fast = |opt: &str, default: &str| -> Result<DateTimePattern, KrishivError> {
                let p = DateTimePattern::new_fast(o.str(opt).unwrap_or(default));
                match p.build_error() {
                    Some(e) if !reading => Err(e),
                    _ => Ok(p),
                }
            };
            (
                Some(fast("dateFormat", LEGACY_DATE)?),
                Some(fast("timestampFormat", LEGACY_TIMESTAMP)?),
            )
        } else {
            (
                pattern("dateFormat", DATE_PATTERN)?,
                pattern(
                    "timestampFormat",
                    if o.bool(crate::text::SECOND_OFFSETS_CONF).unwrap_or(true) {
                        TIMESTAMP_PATTERN
                    } else {
                        TIMESTAMP_PATTERN_MINUTES
                    },
                )?,
            )
        };
        let ntz = pattern("timestampNTZFormat", NTZ_PATTERN)?;
        // Writing, `HH:mm:ss` is Spark's fraction formatter (UnivocityGenerator,
        // JacksonGenerator), as with no `timeFormat`; reading keeps it exact.
        let time = o
            .str("timeFormat")
            .filter(|p| {
                !(matches!(purpose, Purpose::Format | Purpose::FormatTime)
                    && *p == krishiv_kernels::datetime_pattern::DEFAULT_TIME_PATTERN)
            })
            .map(|p| DateTimePattern::new(p, purpose));
        let exception = (reading && crate::text::exception_parser(o)).then(|| Legacy {
            date: DateTimePattern::new_fast(o.str("dateFormat").unwrap_or(LEGACY_DATE)),
            timestamp: DateTimePattern::new_fast(
                o.str("timestampFormat")
                    .unwrap_or(DEFAULT_TIMESTAMP_PATTERN),
            ),
            ntz: o.str("timestampNTZFormat").map(DateTimePattern::new_fast),
        });
        let explicit = o.bool("enableDateTimeParsingFallback");
        // CSV under `preferDate` reads `yyyy-MM-dd` when no `dateFormat` is
        // named; the fallback (on unless named) makes that lenient again.
        let date = match (date, purpose) {
            (None, Purpose::Parse | Purpose::ParseNtz) if strict_date_default => {
                Some(DateTimePattern::new(DATE_PATTERN, purpose)?)
            }
            (date, _) => date,
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_micros()).ok())
            .unwrap_or(0);
        Ok(Self {
            // `JacksonParser` and `UnivocityParser`: the fallback is on under
            // LEGACY or without a `dateFormat` option, unless named.
            fallback_date: explicit.unwrap_or(legacy || o.str("dateFormat").is_none()),
            // Spark reads only `timestampFormatInRead` here; a
            // `timestampNTZFormat` neither turns it off nor has a fallback of
            // its own (`parseWithoutTimeZone(datum, false)`; Spark 4.3.0 run).
            fallback_timestamp: explicit.unwrap_or(legacy || o.str("timestampFormat").is_none()),
            today: rules.as_ref().map_or(0, |r| today_in(now, r)),
            zone_id,
            rules,
            date,
            timestamp,
            ntz,
            time,
            time_micros_only: !o.bool(crate::text::TIME_NANOS_CONF).unwrap_or(true),
            exception,
            epoch_days,
            finer: None,
        })
    }

    /// Writes a timestamp with digits below the millisecond with six or nine fraction digits,
    /// where Spark's default patterns cut them off: for text that is the only copy of a value.
    ///
    /// # Errors
    /// None in practice: the patterns are constants.
    pub(crate) fn with_every_digit(mut self) -> Result<Self, KrishivError> {
        let compile = |p: &str| DateTimePattern::new(p, Purpose::Format);
        let [[micros, micros_ntz], [nanos, nanos_ntz]] = FINER_PATTERNS;
        self.finer = Some([
            [compile(micros)?, compile(micros_ntz)?],
            [compile(nanos)?, compile(nanos_ntz)?],
        ]);
        Ok(self)
    }

    /// The pattern of [`Datetimes::with_every_digit`] for a value of `micros` and `rest`
    /// nanoseconds, for a `TIMESTAMP_NTZ` if `ntz`; `None` when the usual one shows all of it.
    fn finer(&self, micros: i64, rest: u16, ntz: bool) -> Option<&DateTimePattern> {
        let [of_micros, of_nanos] = self.finer.as_ref()?;
        let [instant, local] = match rest {
            0 if micros.checked_rem_euclid(1_000) == Some(0) => return None,
            0 => of_micros,
            _ => of_nanos,
        };
        Some(if ntz { local } else { instant })
    }

    /// `parsed` unless it is `None` and the EXCEPTION policy's legacy
    /// formatter of the kind reads `s` ([`Legacy`]).
    fn checked<T>(
        &self,
        parsed: Option<T>,
        s: &str,
        legacy_reads: impl FnOnce(&Legacy) -> bool,
    ) -> Result<Option<T>, KrishivError> {
        match (&parsed, &self.exception) {
            (None, Some(l)) if legacy_reads(l) => {
                Err(krishiv_kernels::datetime_pattern::parse_by_new_parser(s))
            }
            _ => Ok(parsed),
        }
    }

    /// Whether the legacy `p` reads `s` as a timestamp (an error is a refusal).
    fn legacy_timestamp(&self, p: &DateTimePattern, s: &str) -> bool {
        self.rules()
            .is_ok_and(|rules| matches!(p.parse_timestamp(s, rules), Ok(Some(_))))
    }

    pub(crate) fn rules(&self) -> Result<&ZoneRef, KrishivError> {
        self.rules.as_ref().map_err(Clone::clone)
    }

    fn zone(&self) -> Result<Zone<'_>, KrishivError> {
        Ok(Zone {
            id: &self.zone_id,
            rules: self.rules()?,
        })
    }

    /// Whether a `DATE` is read by the default grammar: no `dateFormat`, no legacy parser.
    pub(crate) fn default_date(&self) -> bool {
        self.date.is_none()
    }

    /// Whether a `TIMESTAMP` is read by the default grammar: no `timestampFormat`, no legacy parser.
    pub(crate) fn default_timestamp(&self) -> bool {
        self.timestamp.is_none()
    }

    /// A `DATE` from text; `Ok(None)` when it does not parse.
    ///
    /// # Errors
    /// A region zone id in the text.
    pub(crate) fn parse_date<'s>(
        &self,
        s: impl Into<Parsed<'s>>,
    ) -> Result<Option<i32>, KrishivError> {
        let s = s.into();
        let parsed = match &self.date {
            Some(p) => p.parse_date(s.pattern)?,
            None => spark_string_to_date(s.text),
        };
        let parsed = match parsed {
            None if self.fallback_date => spark_string_to_date(&clean(s.text))
                .or_else(|| self.epoch_days.then(|| epoch_day(s.text)).flatten()),
            other => other,
        };
        self.checked(parsed, s.pattern, |l| {
            matches!(l.date.parse_date(s.pattern), Ok(Some(_)))
        })
    }

    /// A `TIMESTAMP` (microseconds since the epoch) from text: the pattern,
    /// else the default grammar, on the text as written; then, when the
    /// fallback is on, the default grammar without `GMT` (Spark 4.3.0 run:
    /// `... 10:00:00 Etc/GMT+1` is 11:00 UTC, `... 10:00:00 GMT` 10:00 UTC
    /// unless the legacy pattern missed it, when it is local time).
    ///
    /// # Errors
    /// A region zone id in the text.
    pub(crate) fn parse_timestamp<'s>(
        &self,
        s: impl Into<Parsed<'s>>,
    ) -> Result<Option<i64>, KrishivError> {
        let s = s.into();
        let rules = self.rules()?;
        let parsed = match &self.timestamp {
            Some(p) => p.parse_timestamp(s.pattern, rules)?,
            None => spark_string_to_timestamp(s.text, rules, self.today)?,
        };
        let parsed = match parsed {
            None if self.fallback_timestamp => {
                spark_string_to_timestamp(&clean(s.text), rules, self.today)?
            }
            other => other,
        };
        self.checked(parsed, s.pattern, |l| {
            self.legacy_timestamp(&l.timestamp, s.pattern)
        })
    }

    /// A `TIMESTAMP` under `timestampFormat` alone (the default grammar
    /// when unset), without the fallback: Spark's inference
    /// (`timestampFormatter.parseOptional`).
    ///
    /// # Errors
    /// A region zone id in the text.
    pub(crate) fn parse_timestamp_exact<'s>(
        &self,
        s: impl Into<Parsed<'s>>,
    ) -> Result<Option<i64>, KrishivError> {
        let s = s.into();
        let rules = self.rules()?;
        match &self.timestamp {
            Some(p) => p.parse_timestamp(s.pattern, rules),
            None => spark_string_to_timestamp(s.text, rules, self.today),
        }
    }

    /// A `TIMESTAMP_NTZ` (local microseconds) from text: `timestampNTZFormat`,
    /// else the zone-less grammar, with no fallback whatever the policy, for
    /// reading and inference alike (Spark's `parseWithoutTimeZone(datum, false)`
    /// and `parseWithoutTimeZoneOptional(text, false)`).
    ///
    /// # Errors
    /// A text the pattern refuses with an error of its own.
    pub(crate) fn parse_ntz<'s>(
        &self,
        s: impl Into<Parsed<'s>>,
    ) -> Result<Option<i64>, KrishivError> {
        let s = s.into();
        let parsed = match &self.ntz {
            Some(p) => p.parse_local(s.pattern, false)?,
            None => spark_string_to_timestamp_ntz(s.text),
        };
        self.checked(parsed, s.pattern, |l| {
            l.ntz
                .as_ref()
                .is_some_and(|p| self.legacy_timestamp(p, s.pattern))
        })
    }

    /// A `TIME` (nanoseconds since midnight) from text: `timeFormat` exactly
    /// when set (no fallback to the default grammar), else Spark's `TIME`
    /// grammar. Up to nine fraction digits are kept whatever the column's
    /// precision (Spark 4.3.0: a `TIME(3)` column reads `12:34:56.123456789`);
    /// the default grammar keeps six under the Spark 4.2 profile
    /// (`12:34:56.123456`), a pattern still nine (Spark 4.2.1 run).
    ///
    /// # Errors
    /// A text the pattern refuses with an error of its own.
    pub(crate) fn parse_time<'s>(
        &self,
        s: impl Into<Parsed<'s>>,
    ) -> Result<Option<i64>, KrishivError> {
        let s = s.into();
        match &self.time {
            // Spark's formatter fails to build on this value: not a time.
            Some(Err(_)) => Ok(None),
            // Every digit the pattern reads, under the Spark 4.2 profile too
            // (Spark 4.2.1 run, `tests/fixtures/spark-4.2.1/time-text-profiles.json`:
            // `HH:mm:ss.SSSSSSSSS` reads nine digits into `TIME(6)`).
            Some(Ok(p)) => p.parse_time_of_day_nanos(s.pattern),
            None if self.time_micros_only => Ok(parse_time(s.text)),
            None => Ok(parse_time_nanos(s.text)),
        }
    }

    /// `nanos` (a `TIME`) as text: `timeFormat` when set, else `HH:mm:ss` with
    /// the fraction's own digits.
    ///
    /// # Errors
    /// A `timeFormat` that does not compile, or names a field a time of day
    /// has not (a date, a zone) outside an optional section: Spark fails the
    /// write at the first non-NULL `TIME` (`TASK_WRITE_FAILED`). Every
    /// fraction digit is kept (`SSSSSSSSS` prints nine).
    pub(crate) fn format_time(&self, nanos: i64) -> Result<String, KrishivError> {
        match &self.time {
            Some(Err(e)) => Err(e.clone()),
            Some(Ok(p)) => p.format_time_of_day(nanos)?.ok_or_else(|| {
                crate::error::unsupported(
                    "a TIME written with a timeFormat field a time of day has not (a date or a zone)",
                )
            }),
            None => Ok(format_time(nanos)),
        }
    }

    /// `days` as text.
    ///
    /// # Errors
    /// A value the pattern cannot show.
    pub(crate) fn format_date(&self, days: i32) -> Result<String, KrishivError> {
        match &self.date {
            Some(p) => p.format_date(days),
            None => Err(crate::error::internal("a date pattern for writing")),
        }
    }

    /// `micros` (an instant) as text in the session zone.
    ///
    /// # Errors
    /// A value the pattern cannot show.
    pub(crate) fn format_timestamp(&self, micros: i64) -> Result<String, KrishivError> {
        match self.finer(micros, 0, false).or(self.timestamp.as_ref()) {
            Some(p) => p.format_timestamp(micros, self.zone()?),
            None => Err(crate::error::internal("a timestamp pattern for writing")),
        }
    }

    /// A local date-time as text.
    ///
    /// # Errors
    /// A value the pattern cannot show.
    pub(crate) fn format_ntz(&self, local: i64) -> Result<String, KrishivError> {
        match self.finer(local, 0, true).or(self.ntz.as_ref()) {
            Some(p) => p.format_local(local),
            None => Err(crate::error::internal("a timestamp pattern for writing")),
        }
    }

    /// A `TIMESTAMP_LTZ(precision)` (nanoseconds since the epoch) from text, as Spark 4.3's
    /// `parseNanos`: the pattern, else the default grammar on the text as written; no fallback to
    /// the default grammar after a pattern fails. Digits past `precision` are floored.
    ///
    /// # Errors
    /// A region zone id in the text; `DATETIME_OVERFLOW` for an instant past the nanosecond
    /// carrier (1677-09-21 to 2262-04-11).
    pub(crate) fn parse_timestamp_nanos<'s>(
        &self,
        s: impl Into<Parsed<'s>>,
        precision: u8,
    ) -> Result<Option<i64>, KrishivError> {
        let s = s.into();
        let rules = self.rules()?;
        let parsed = match &self.timestamp {
            Some(p) => p.parse_timestamp_nanos(s.pattern, rules)?,
            // As written: Spark's `GMT` clean-up belongs to the microsecond fallback, which the
            // nanosecond types do not have.
            None => spark_string_to_timestamp(s.text, rules, self.today)?
                .map(|m| (m, timestamp_string_sub_micros(s.text))),
        };
        // A past-carrier value is no parse failure: Spark's `checkParsedDiff` sees only those.
        let parsed = self.checked(parsed, s.pattern, |l| {
            self.legacy_timestamp(&l.timestamp, s.pattern)
        })?;
        parsed.map(|v| nanos_of(v, precision)).transpose()
    }

    /// A `TIMESTAMP_NTZ(precision)` (local nanoseconds) from text, as Spark 4.3's
    /// `parseWithoutTimeZoneNanos(s, precision, false)`; digits past `precision` are floored.
    ///
    /// # Errors
    /// A region zone id in the text; `DATETIME_OVERFLOW` past the nanosecond carrier.
    pub(crate) fn parse_ntz_nanos<'s>(
        &self,
        s: impl Into<Parsed<'s>>,
        precision: u8,
    ) -> Result<Option<i64>, KrishivError> {
        let s = s.into();
        let parsed = match &self.ntz {
            Some(p) => p.parse_local_nanos(s.pattern, false)?,
            None => spark_string_to_timestamp_ntz(s.text)
                .map(|m| (m, timestamp_string_sub_micros(s.text))),
        };
        let parsed = self.checked(parsed, s.pattern, |l| {
            l.ntz
                .as_ref()
                .is_some_and(|p| self.legacy_timestamp(p, s.pattern))
        })?;
        parsed.map(|v| nanos_of(v, precision)).transpose()
    }

    /// `nanos` (a `TIMESTAMP_LTZ(precision)` instant) as text in the session zone, as Spark 4.3's
    /// `formatNanos`: floored to `precision`, then the pattern prints as many digits as it has.
    ///
    /// # Errors
    /// A value the pattern cannot show.
    pub(crate) fn format_timestamp_nanos(
        &self,
        nanos: i64,
        precision: u8,
    ) -> Result<String, KrishivError> {
        let (micros, rest) = split_timestamp_nanos(nanos, precision);
        match (self.finer(micros, rest, false)).or(self.timestamp.as_ref()) {
            Some(p) => p.format_timestamp_nanos(micros, rest, self.zone()?),
            None => Err(crate::error::internal("a timestamp pattern for writing")),
        }
    }

    /// `nanos` (a `TIMESTAMP_NTZ(precision)` local date-time) as text, as Spark 4.3's
    /// `formatWithoutTimeZoneNanos`.
    ///
    /// # Errors
    /// A value the pattern cannot show.
    pub(crate) fn format_ntz_nanos(
        &self,
        nanos: i64,
        precision: u8,
    ) -> Result<String, KrishivError> {
        let (micros, rest) = split_timestamp_nanos(nanos, precision);
        match self.finer(micros, rest, true).or(self.ntz.as_ref()) {
            Some(p) => p.format_local_nanos(micros, rest),
            None => Err(crate::error::internal("a timestamp pattern for writing")),
        }
    }
}

/// Microseconds and the nanoseconds within them as one nanosecond value floored to `precision`.
///
/// # Errors
/// `DATETIME_OVERFLOW` past the `i64` nanosecond carrier.
fn nanos_of((micros, rest): (i64, u16), precision: u8) -> Result<i64, KrishivError> {
    timestamp_nanos_of(micros, rest, precision).ok_or_else(|| {
        krishiv_common::error::DatetimeOverflow {
            operation: "read a nanosecond timestamp from text".to_owned(),
        }
        .into()
    })
}
