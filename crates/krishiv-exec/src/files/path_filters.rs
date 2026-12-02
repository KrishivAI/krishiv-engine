// SPDX-License-Identifier: Apache-2.0
//! The file-source read options that choose which listed files a read keeps: `pathGlobFilter`,
//! `modifiedBefore` and `modifiedAfter`, as Spark 4.3.0's `PathFilterFactory` (`pathFilters.scala`)
//! applies them in `PartitioningAwareFileIndex.allFiles` / `listFiles`: to files only, after
//! partition discovery (a partition directory whose files all fail still types its column), and
//! before schema inference (no file left is `UNABLE_TO_INFER_SCHEMA`).
//!
//! - `pathGlobFilter`: Hadoop's `GlobFilter`, a `GlobPattern` matched against the file's name alone.
//!   Its syntax errors are Hadoop's `Illegal file pattern` texts, raised as
//!   `KRISHIV_INVALID_FORMAT_OPTION_VALUE` (Spark raises a plain `IOException`).
//! - `modifiedBefore` / `modifiedAfter`: the text read by Spark's `stringToTimestamp` in the
//!   `timeZone` option's zone, else the session's. Spark compares it with the file's modification
//!   time (whole milliseconds) shifted to that zone's wall clock (`DateTimeUtils.fromUTCTime`), so
//!   outside UTC the boundary moves by the zone's offset; that is kept. Strict on both sides.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use krishiv_common::config::{Config, SESSION_TIME_ZONE};
use krishiv_common::error::{KrishivError, KrishivInvalidFormatOptionValue, LegacyErrorTemp1294};
use krishiv_common::secret::OptionValue;
use krishiv_io::FileRef;
use krishiv_io::partition::glob::Glob;
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};

use crate::error::Result;

const MICROS_PER_MILLI: i64 = 1_000;
const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

/// The filters a read's options ask for; empty when it names none.
#[derive(Debug, Default)]
pub(super) struct PathFilters {
    glob: Option<Glob>,
    /// `modifiedBefore`, `modifiedAfter`: thresholds in microseconds, and the zone of the shift.
    before: Option<i64>,
    after: Option<i64>,
    zone: Option<ZoneRef>,
}

impl PathFilters {
    /// The filters of `options` (names matched ignoring case, as Spark's `CaseInsensitiveMap`).
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a glob Hadoop refuses; `KRISHIV_UNSUPPORTED_FEATURE`
    /// for an escape whose regex meaning Hadoop keeps (`\d`); `_LEGACY_ERROR_TEMP_1294` for a time
    /// that is no timestamp; `INVALID_TIMEZONE` for an unknown zone.
    pub(super) fn new(
        format: &str,
        options: &BTreeMap<String, OptionValue>,
        session: &Config,
    ) -> Result<Self> {
        let get = |name: &str| {
            options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .and_then(|(_, v)| v.as_plain())
        };
        let glob = match get("pathGlobFilter") {
            Some(text) => Some(name_glob(format, text)?),
            None => None,
        };
        let before_text = get("modifiedBefore");
        let after_text = get("modifiedAfter");
        if before_text.is_none() && after_text.is_none() {
            return Ok(Self {
                glob,
                ..Self::default()
            });
        }
        let zone_text = get("timeZone")
            .map(str::to_owned)
            .or_else(|| {
                session
                    .get(&SESSION_TIME_ZONE)
                    .and_then(|v| v.as_str())
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| "UTC".to_owned());
        let zone = resolve_zone(&zone_text)?;
        let threshold = |strategy: &str, text: &str| -> Result<i64> {
            let invalid = || -> KrishivError {
                LegacyErrorTemp1294 {
                    strategy: strategy.to_owned(),
                    time_string: text.to_owned(),
                }
                .into()
            };
            let today = today(&zone).ok_or_else(invalid)?;
            krishiv_kernels::text::spark_string_to_timestamp(text, &zone, today)
                .ok()
                .flatten()
                .ok_or_else(invalid)
        };
        // Spark's message names the option as `FileIndexOptions` spells it: lower case.
        let before = before_text
            .map(|t| threshold("modifiedbefore", t))
            .transpose()?;
        let after = after_text
            .map(|t| threshold("modifiedafter", t))
            .transpose()?;
        Ok(Self {
            glob,
            before,
            after,
            zone: Some(zone),
        })
    }

    /// Whether the read asks for no filter.
    pub(super) fn is_empty(&self) -> bool {
        self.glob.is_none() && self.before.is_none() && self.after.is_none()
    }

    /// Whether `file` passes every filter.
    pub(super) fn accepts(&self, file: &FileRef) -> bool {
        if let Some(glob) = &self.glob {
            let name = file.path.filename().unwrap_or_default();
            if !glob.matches(&[name]) {
                return false;
            }
        }
        if self.before.is_none() && self.after.is_none() {
            return true;
        }
        // Hadoop's `getModificationTime` is in milliseconds; a store that reports none reads as 0.
        let millis = file
            .modified_micros
            .unwrap_or(0)
            .div_euclid(MICROS_PER_MILLI);
        let local = self
            .zone
            .as_ref()
            .and_then(|zone| local_micros(millis.saturating_mul(MICROS_PER_MILLI), zone))
            .unwrap_or(i64::MIN);
        self.before.is_none_or(|t| t > local) && self.after.is_none_or(|t| local > t)
    }
}

/// Spark's `DateTimeUtils.fromUTCTime`: the wall clock of `utc` in `zone`, as UTC microseconds.
fn local_micros(utc: i64, zone: &ZoneRef) -> Option<i64> {
    let offset = zone.offset_at_utc(utc.div_euclid(MICROS_PER_SECOND));
    utc.checked_add(i64::from(offset).checked_mul(MICROS_PER_SECOND)?)
}

/// Today's date in `zone` (days since the epoch): a time of day alone (`10:00:00`) is today's, as
/// Spark reads it.
fn today(zone: &ZoneRef) -> Option<i32> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    let now = i64::try_from(now.as_micros()).ok()?;
    i32::try_from(local_micros(now, zone)?.div_euclid(MICROS_PER_DAY)).ok()
}

/// Hadoop's `GlobFilter(text)` over one file name: `GlobPattern`'s own checks, then the pattern.
fn name_glob(format: &str, text: &str) -> Result<Glob> {
    let illegal = |reason: String| -> KrishivError {
        KrishivInvalidFormatOptionValue {
            value: format!("'{text}'"),
            option: "\"pathGlobFilter\"".to_owned(),
            format: format!("\"{format}\""),
            reason: format!("Illegal file pattern: error parsing regexp: {reason}"),
        }
        .into()
    };
    check_glob_pattern(text).map_err(|e| match e {
        GlobError::Illegal(reason) => illegal(reason),
        GlobError::RegexEscape(c) => super::unsupported(format!(
            "pathGlobFilter with the escape \\{c} (a regular-expression class or anchor in Hadoop's pattern)"
        )),
    })?;
    Glob::parse(text).map_err(illegal)
}

#[derive(Debug, PartialEq, Eq)]
enum GlobError {
    /// Hadoop's `PatternSyntaxException` text, without the `error parsing regexp: ` prefix.
    Illegal(String),
    /// An escaped letter or digit Hadoop hands to its regex engine (re2j) with a meaning of its own.
    RegexEscape(char),
}

/// Escaped letters and digits re2j reads as a class, an anchor, a control character, a quote or a
/// code (`\d`, `\b`, `\t`, `\Q`, `\x41`, `\0`): Hadoop keeps them as such, `Glob` would match the
/// letter. Any other escaped letter or digit is re2j's `invalid escape sequence`.
const REGEX_ESCAPES: &str = "dDsSwWbBAzpPQEaftnrvx01234567";

/// The errors Hadoop 3.4's `GlobPattern.set` raises, with its positions, and re2j's for an escape.
fn check_glob_pattern(glob: &str) -> std::result::Result<(), GlobError> {
    let chars: Vec<char> = glob.chars().collect();
    let len = chars.len();
    let at = |what: &str, pos: usize| GlobError::Illegal(format!("{what} at pos {pos}: `{glob}`"));
    let mut set_open = false;
    let mut curly_open = 0usize;
    let mut i = 0;
    while i < len {
        match chars[i] {
            '\\' => {
                i += 1;
                let Some(&c) = chars.get(i) else {
                    return Err(at("Missing escaped character", i));
                };
                if c.is_ascii_alphanumeric() {
                    return Err(if REGEX_ESCAPES.contains(c) {
                        GlobError::RegexEscape(c)
                    } else {
                        GlobError::Illegal(format!("invalid escape sequence: `\\{c}`"))
                    });
                }
            }
            '{' => curly_open += 1,
            '}' if curly_open > 0 => curly_open -= 1,
            '[' => {
                if set_open {
                    return Err(at("Unclosed character class", i));
                }
                set_open = true;
            }
            ']' => set_open = false,
            _ => {}
        }
        i += 1;
    }
    if set_open {
        return Err(at("Unclosed character class", len));
    }
    if curly_open > 0 {
        return Err(at("Unclosed group", len));
    }
    check_ranges(&chars)
}

/// The regex Hadoop 3.4's `GlobPattern.set` builds from a glob that passed its own checks: `*` is
/// `.*`, `?` is `.`, `[!` is `[^`, a `^` outside a set is escaped (in a set it is left alone, so `[^`
/// negates the class as `[!` does), `{a,b}` is `(?:a|b)`, and `.$()|+`
/// are escaped.
fn hadoop_regex(glob: &[char]) -> Vec<char> {
    let mut out = Vec::with_capacity(glob.len() + 8);
    let (mut set_open, mut curly_open) = (false, 0usize);
    let mut i = 0;
    while i < glob.len() {
        let c = glob[i];
        match c {
            '\\' => {
                out.push(c);
                if let Some(&n) = glob.get(i + 1) {
                    out.push(n);
                }
                i += 2;
                continue;
            }
            '.' | '$' | '(' | ')' | '|' | '+' => out.push('\\'),
            '*' => out.push('.'),
            '?' => {
                out.push('.');
                i += 1;
                continue;
            }
            '{' => {
                out.extend("(?:".chars());
                curly_open += 1;
                i += 1;
                continue;
            }
            ',' if curly_open > 0 => {
                out.push('|');
                i += 1;
                continue;
            }
            '}' if curly_open > 0 => {
                curly_open -= 1;
                out.push(')');
                i += 1;
                continue;
            }
            '[' => set_open = true,
            '^' if !set_open => out.push('\\'),
            '!' => {
                out.push(if set_open && i > 0 && glob[i - 1] == '[' {
                    '^'
                } else {
                    '!'
                });
                i += 1;
                continue;
            }
            ']' => set_open = false,
            _ => {}
        }
        out.push(c);
        i += 1;
    }
    out
}

/// re2j's checks of the character classes in the regex Hadoop builds (Spark 4.3.0 runs,
/// `tests/scripts/path_glob_filter_probe.scala`): after `[` and an optional `^`, a leading `]` is
/// a member, `-` first or last is a member, an escaped character is one member; a range whose end
/// comes before its start is `invalid character class range` (`[z-a]*`; `[z-?]*` is `z-.`), and a
/// class with no closing `]` is `missing closing ]` with the regex from its `[` (`[]*` is `[].*`).
fn check_ranges(glob: &[char]) -> std::result::Result<(), GlobError> {
    let re = hadoop_regex(glob);
    let text = |from: usize, to: usize| -> String { re[from..to].iter().collect() };
    // One member at `i`: its character and the index after it.
    let member = |i: usize| match re.get(i) {
        Some('\\') => re.get(i + 1).map(|&c| (c, i + 2)),
        Some(&c) => Some((c, i + 1)),
        None => None,
    };
    let mut i = 0;
    while i < re.len() {
        match re[i] {
            '\\' => i += 2,
            '[' => {
                let start = i;
                let missing = || {
                    GlobError::Illegal(format!("missing closing ]: `{}`", text(start, re.len())))
                };
                i += 1;
                if re.get(i) == Some(&'^') {
                    i += 1;
                }
                let mut first = true;
                loop {
                    match re.get(i) {
                        None => return Err(missing()),
                        Some(']') if !first => break,
                        Some(_) => {}
                    }
                    first = false;
                    let Some((lo, next)) = member(i) else {
                        return Err(missing());
                    };
                    if re.get(next) == Some(&'-') && re.get(next + 1).is_some_and(|&c| c != ']') {
                        let Some((hi, end)) = member(next + 1) else {
                            return Err(missing());
                        };
                        if hi < lo {
                            return Err(GlobError::Illegal(format!(
                                "invalid character class range: `{}`",
                                text(i, end)
                            )));
                        }
                        i = end;
                    } else {
                        i = next;
                    }
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spark 4.3.0 runs (`tests/scripts/path_glob_filter_probe.scala`): the patterns Hadoop refuses,
    /// with its messages.
    #[test]
    fn hadoop_refuses_these_patterns() {
        let illegal = |s: &str| match check_glob_pattern(s) {
            Err(GlobError::Illegal(m)) => m,
            other => panic!("{s}: {other:?}"),
        };
        assert_eq!(illegal("["), "Unclosed character class at pos 1: `[`");
        assert_eq!(illegal("[[]*"), "Unclosed character class at pos 1: `[[]*`");
        assert_eq!(illegal("{a"), "Unclosed group at pos 2: `{a`");
        assert_eq!(illegal("{a,b"), "Unclosed group at pos 4: `{a,b`");
        assert_eq!(illegal("a\\"), "Missing escaped character at pos 2: `a\\`");
        assert_eq!(illegal("o\\ld*"), "invalid escape sequence: `\\l`");
        assert_eq!(check_glob_pattern("\\d*"), Err(GlobError::RegexEscape('d')));
        // Class ranges and unclosed classes.
        assert_eq!(illegal("[z-a]*"), "invalid character class range: `z-a`");
        assert_eq!(illegal("[!z-a]*"), "invalid character class range: `z-a`");
        assert_eq!(illegal("x[9-0]"), "invalid character class range: `9-0`");
        assert_eq!(illegal("[z-?]*"), "invalid character class range: `z-.`");
        assert_eq!(illegal("[a-*]*"), "invalid character class range: `a-.`");
        assert_eq!(illegal("[]*"), "missing closing ]: `[].*`");
        assert_eq!(illegal("[!]*"), "missing closing ]: `[^].*`");
        assert_eq!(illegal("[]"), "missing closing ]: `[]`");
        assert_eq!(illegal("[^]*"), "missing closing ]: `[^].*`");
        assert_eq!(illegal("[a-.]*"), "invalid character class range: `a-\\.`");
        assert_eq!(
            illegal("[)-(]*"),
            "invalid character class range: `\\)-\\(`"
        );
        for ok in [
            "a}b*",
            "^o*",
            "x\\.y*",
            "[a-]*",
            "[a-a]*",
            "[-a]*",
            "[]-a]*",
            "[?-a]*",
            "[x\\-a]*",
            "[^-A]*",
            "[^a]*",
            "[a^]*",
            "[^^]*",
            "[!^]*",
            "[]]*",
            "q\\[1\\]*",
            "{}ab*",
            "a{,x}b*",
            "{a{,x}b,zz}*",
            "a,b*",
            "[!]]*",
            "\\{*",
            "\\ *",
            "\\é*",
            "a}",
            "",
            "d/*",
        ] {
            assert_eq!(check_glob_pattern(ok), Ok(()), "{ok}");
        }
    }

    /// The names each pattern keeps in Spark 4.3.0 (directory `e/` of the runs).
    #[test]
    fn names_match_as_spark_matches_them() {
        let names = [
            "]z.csv", "^ob.csv", "a,b.csv", "a-b.csv", "ab.csv", "a}b.csv", "q[1].csv", "x.y.csv",
        ];
        let kept = |pattern: &str| -> Vec<&str> {
            let glob = name_glob("csv", pattern).unwrap_or_else(|e| panic!("{pattern}: {e}"));
            names
                .iter()
                .copied()
                .filter(|n| glob.matches(&[n]))
                .collect()
        };
        assert_eq!(kept("a}b*"), ["a}b.csv"]);
        assert_eq!(kept("^o*"), ["^ob.csv"]);
        assert_eq!(kept("x\\.y*"), ["x.y.csv"]);
        assert_eq!(kept("x.y*"), ["x.y.csv"]);
        assert_eq!(kept("*.*"), names);
        assert_eq!(kept("**.csv"), names);
        assert_eq!(kept("[a-]*"), ["a,b.csv", "a-b.csv", "ab.csv", "a}b.csv"]);
        assert_eq!(kept("[a-b]*"), ["a,b.csv", "a-b.csv", "ab.csv", "a}b.csv"]);
        assert_eq!(kept("[]]*"), ["]z.csv"]);
        assert_eq!(kept("[!]]*"), &names[1..]);
        assert_eq!(kept("q\\[1\\]*"), ["q[1].csv"]);
        assert!(kept("q[1]*").is_empty());
        assert_eq!(kept("{}ab*"), ["ab.csv"]);
        assert_eq!(kept("a{,x}b*"), ["ab.csv"]);
        assert_eq!(kept("{a{,x}b,zz}*"), ["ab.csv"]);
        assert_eq!(kept("{a}b*"), ["ab.csv"]);
        assert_eq!(kept("a,b*"), ["a,b.csv"]);
        assert_eq!(kept("?b.csv"), ["ab.csv"]);
        assert!(kept("\\{*").is_empty());
        assert!(kept("a}").is_empty());
        assert!(kept("").is_empty());
        assert!(kept("d/*").is_empty());
    }

    fn filters(pairs: &[(&str, &str)]) -> Result<PathFilters> {
        let options = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), OptionValue::from_user(k, *v)))
            .collect();
        PathFilters::new("csv", &options, &Config::default())
    }

    fn file(name: &str, modified_micros: i64) -> FileRef {
        FileRef {
            store: krishiv_io::StoreId::new("file://"),
            path: object_store::path::Path::from(name),
            size: 1,
            version: krishiv_io::VersionToken::Immutable,
            modified_micros: Some(modified_micros),
        }
    }

    /// 2020-06-01T12:00:00Z, `x.data` of the runs.
    const NOON: i64 = 1_591_012_800 * MICROS_PER_SECOND;

    fn kept(pairs: &[(&str, &str)], micros: i64) -> bool {
        filters(pairs)
            .unwrap_or_else(|e| panic!("{pairs:?}: {e}"))
            .accepts(&file("d/x.data", micros))
    }

    /// The boundaries Spark 4.3.0 drew for a file modified at noon UTC.
    #[test]
    fn modified_bounds_are_sparks() {
        let la = "America/Los_Angeles";
        let b = |t: &str, tz: &str| kept(&[("modifiedBefore", t), ("timeZone", tz)], NOON);
        let a = |t: &str, tz: &str| kept(&[("modifiedAfter", t), ("timeZone", tz)], NOON);
        assert!(!b("2020-06-01T12:00:00", "UTC"));
        assert!(b("2020-06-01T12:00:00.001", "UTC"));
        assert!(b("2020-06-01 12:00:00.0005", "UTC"));
        assert!(b("2020-06-01T12:00:00.000001", "UTC"));
        assert!(b("2020-06-02", "UTC"));
        assert!(b(" 2020-06-02 ", "UTC"));
        assert!(!a("2020-06-01T12:00:00", "UTC"));
        // Outside UTC the file's time is shifted to the zone's wall clock, the text read in it.
        assert!(b("2020-05-31T22:00:00.001", la));
        assert!(!b("2020-05-31T22:00:00", la));
        assert!(b("2020-06-01T00:00:00.001", la));
        assert!(a("2020-05-31T21:59:59.999", la));
        assert!(!a("2020-05-31T22:00:00", la));
        assert!(b("2020-06-01T05:00:00.001Z", la));
        assert!(!b("2020-06-01T05:00:00Z", la));
        assert!(b("2020-06-02T02:00:00.001", "+07:00"));
        assert!(!b("2020-06-02T02:00:00", "+07:00"));
        // Milliseconds only: a file at noon plus 999 microseconds is at noon.
        assert!(!kept(
            &[
                ("modifiedAfter", "2020-06-01T12:00:00"),
                ("timeZone", "UTC")
            ],
            NOON + 999
        ));
        // Both bounds and the glob.
        let both = [
            ("modifiedBefore", "2025-01-01"),
            ("modifiedAfter", "2001-01-01"),
            ("pathGlobFilter", "*.data"),
            ("timeZone", "UTC"),
        ];
        assert!(kept(&both, NOON));
        assert!(!kept(&both, 0));
        // Option names ignore case.
        assert!(!kept(&[("PATHGLOBFILTER", "old*")], NOON));
    }

    #[test]
    fn a_time_of_day_is_today() {
        assert!(kept(
            &[("modifiedBefore", "10:00:00"), ("timeZone", "UTC")],
            NOON
        ));
        assert!(!kept(
            &[("modifiedAfter", "10:00:00"), ("timeZone", "UTC")],
            NOON
        ));
    }

    #[test]
    fn bad_values_raise_sparks_errors() {
        let err = |pairs: &[(&str, &str)]| {
            filters(pairs)
                .err()
                .unwrap_or_else(|| panic!("{pairs:?} passed"))
        };
        let e = err(&[("modifiedAfter", "garbage")]);
        assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_1294");
        assert!(
            e.to_string().contains(
                "The timestamp provided for the 'modifiedafter' option is invalid. The expected format is 'YYYY-MM-DDTHH:mm:ss', but the provided timestamp: garbage."
            ),
            "{e}"
        );
        let e = err(&[("modifiedBefore", "")]);
        assert!(e.to_string().contains("'modifiedbefore'"), "{e}");
        let e = err(&[("modifiedBefore", "2020-06-01"), ("timeZone", "Foo/Bar")]);
        assert_eq!(e.error_class().name(), "INVALID_TIMEZONE");
        let e = err(&[("pathGlobFilter", "[")]);
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INVALID_FORMAT_OPTION_VALUE"
        );
        assert!(
            e.to_string().contains(
                "Illegal file pattern: error parsing regexp: Unclosed character class at pos 1: `[`"
            ),
            "{e}"
        );
        let e = err(&[("pathGlobFilter", "\\d*")]);
        assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
        // A zone that is wrong is not read without a time filter, as in Spark.
        assert!(filters(&[("timeZone", "Foo/Bar"), ("pathGlobFilter", "*")]).is_ok());
    }
}
