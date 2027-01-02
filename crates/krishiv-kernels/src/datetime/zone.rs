// SPDX-License-Identifier: Apache-2.0
//! Named time zones: [`resolve_zone`] turns a Spark zone id (`UTC`, a zone
//! offset, a short id such as `PST`, or a region id such as
//! `America/Los_Angeles`) into a [`ZoneRef`] that implements
//! [`TimeZoneRules`], so kernels stay pure functions of their inputs plus
//! the pinned bundled database.
//!
//! Resolution mirrors Spark's `DateTimeUtils.getZoneId` (`ZoneId.of` with
//! the short ids, as `krishiv-testkit`'s golden formatter parses zones):
//! fixed offsets resolve without the database, short ids map to their
//! region or offset, and anything else is looked up in the bundled TZDB.
//! Unknown ids are `INVALID_TIMEZONE`, with Spark's message. Results never
//! depend on the host: the system time-zone database is never read.
//!
//! Daylight transitions resolve as `java.time.ZonedDateTime.of` does: an
//! overlap keeps the earlier offset, a gap moves forward by the gap's
//! length (the offset before the transition applies to the gap's local
//! times).
#![expect(
    clippy::arithmetic_side_effects,
    reason = "byte indices stay in bounds (`i + 2` below `len`, the rest via `get`), string \
              slices fall on ASCII bytes, and hour/minute/second totals stay below 400,000"
)]

use std::sync::{Arc, OnceLock};

use jiff::Timestamp;
use jiff::tz::{TimeZone, TimeZoneDatabase};
use krishiv_common::error::{InvalidTimezone, KrishivError};

use super::systemv;
use crate::cast::{FixedOffset, TimeZoneRules};

/// The tz database every zone name resolves against: the one bundled in
/// `jiff-tzdb` (ADR 0028), never the host's. `TimeZone::get` reads `jiff`'s
/// global database instead, which prefers the host's `/usr/share/zoneinfo`
/// as soon as any crate in the build turns on `jiff`'s `tzdb-zoneinfo`
/// (Vortex does, through its default features); results would then depend
/// on the host's tzdata.
#[must_use]
pub fn bundled_db() -> &'static TimeZoneDatabase {
    static DB: OnceLock<TimeZoneDatabase> = OnceLock::new();
    DB.get_or_init(TimeZoneDatabase::bundled)
}

/// Microseconds in a second.
const MICROS: i128 = 1_000_000;

/// The most two UTC offsets can differ by: `jiff` offsets lie within ±25:59:59, so an instant
/// reads a local date-time at most this far from another's across any transitions.
const MAX_OFFSET_SPAN_SECONDS: i64 = 2 * 26 * 3600;

/// The id `java.time.ZoneId.of` gives a `spark.sql.session.timeZone` value,
/// which `VV` and `z` patterns print: an offset in full (`+05` is `+05:00`,
/// `GMT+5` is `GMT+05:00`), a zero offset as its prefix or `Z`. Anything
/// [`FixedOffset`] does not read stays as written.
#[must_use]
pub fn zone_id(configured: &str) -> String {
    let zone = configured.trim();
    let Some(FixedOffset(offset)) = FixedOffset::parse(zone) else {
        return zone.to_owned();
    };
    if !zone.contains(['+', '-']) {
        return zone.to_owned();
    }
    let prefix = ["UTC", "GMT", "UT"]
        .into_iter()
        .find(|p| zone.starts_with(p))
        .unwrap_or("");
    if offset == 0 {
        return if prefix.is_empty() { "Z" } else { prefix }.to_owned();
    }
    let (sign, abs) = if offset < 0 {
        ('-', -offset)
    } else {
        ('+', offset)
    };
    format!("{prefix}{sign}{:02}:{:02}", abs / 3600, abs / 60 % 60)
}

/// A resolved zone id: a fixed offset, or a region of the bundled time-zone
/// database.
#[derive(Debug, Clone)]
pub enum ZoneRef {
    /// `UTC`, `+05:30` and the other spellings [`FixedOffset`] reads.
    Fixed(FixedOffset),
    /// A region id (`America/Los_Angeles`), short id (`PST`) or `Etc/GMT`
    /// name the bundled database knows.
    Named(Region),
}

mod periods;

/// A zone of the bundled database with its offsets from 1900 to 2100 as a
/// table, built on first use and shared by clones (the zone cache of
/// [`resolve_zone`] is per thread, so per resolving thread), so per-row offset
/// lookups are a binary search (module `periods`). Dereferences to the `jiff`
/// zone.
#[derive(Debug, Clone)]
pub struct Region {
    zone: TimeZone,
    periods: Arc<OnceLock<Option<periods::Periods>>>,
}

impl Region {
    /// `zone` with an empty table.
    #[must_use]
    pub fn new(zone: TimeZone) -> Self {
        Self {
            zone,
            periods: Arc::new(OnceLock::new()),
        }
    }

    fn periods(&self) -> Option<&periods::Periods> {
        self.periods
            .get_or_init(|| periods::Periods::build(&self.zone))
            .as_ref()
    }
}

impl std::ops::Deref for Region {
    type Target = TimeZone;

    fn deref(&self) -> &TimeZone {
        &self.zone
    }
}

impl TimeZoneRules for ZoneRef {
    fn offset_at_utc(&self, utc_seconds: i64) -> i32 {
        match self {
            Self::Fixed(fixed) => fixed.offset_at_utc(utc_seconds),
            Self::Named(zone) => zone
                .periods()
                .and_then(|p| p.offset_at_utc(utc_seconds))
                .unwrap_or_else(|| {
                    Timestamp::from_second(fold_seconds(utc_seconds))
                        .map(|t| zone.to_offset(t).seconds())
                        .unwrap_or(0)
                }),
        }
    }

    fn offset_for_local(&self, local_seconds: i64) -> i32 {
        match self {
            Self::Fixed(fixed) => fixed.offset_for_local(local_seconds),
            Self::Named(zone) => {
                if let Some(offset) = zone
                    .periods()
                    .and_then(|p| p.offset_for_local(local_seconds))
                {
                    return offset;
                }
                // The local date-time read as if it were UTC, resolved the
                // way `java.time.ZonedDateTime.of` does: the earlier offset
                // in an overlap, forward by the gap's length in a gap. The
                // offset to apply is then the difference between the local
                // time and the resulting instant.
                let local = fold_seconds(local_seconds);
                let resolved = Timestamp::from_second(local)
                    .map(|t| t.to_zoned_datetime(TimeZone::UTC).datetime())
                    .and_then(|dt| zone.to_ambiguous_zoned_datetime(dt).compatible());
                resolved
                    .ok()
                    .and_then(|z| i32::try_from(local.checked_sub(z.timestamp().as_second())?).ok())
                    .unwrap_or(0)
            }
        }
    }

    fn legacy_offset_at_utc(&self, utc_seconds: i64) -> i32 {
        match self {
            Self::Named(zone) if utc_seconds < UTC_1900 => raw_offset(zone),
            _ => self.offset_at_utc(utc_seconds),
        }
    }

    fn region_id(&self) -> Option<&str> {
        match self {
            Self::Fixed(_) => None,
            Self::Named(zone) => zone.iana_name(),
        }
    }
}

impl ZoneRef {
    /// Whether local date-times in this zone never run backwards: no transition
    /// lowers the offset (a DST fallback or a move west repeats local times).
    /// Spark's `TIMESTAMP` subtraction takes the local date-times in the session
    /// zone, so only here does its order follow the instants' order. A fixed
    /// offset always does. The scan stops at the first lowering transition, and a
    /// zone with only raising ones has finitely many (a recurring rule lowers too).
    #[must_use]
    pub fn local_time_is_monotonic(&self) -> bool {
        let Self::Named(zone) = self else {
            return true;
        };
        let mut offset = zone.to_offset(Timestamp::MIN);
        for transition in zone.following(Timestamp::MIN) {
            if transition.offset() < offset {
                return false;
            }
            offset = transition.offset();
        }
        true
    }

    /// Whether another instant on one side of `utc_micros` reads a local
    /// date-time in this zone at least as near: with `later`, an instant
    /// after it whose local date-time is not after its own; without, an
    /// instant before it whose local date-time is not before its own. Only a
    /// transition that lowers the offset makes one (a DST fallback repeats
    /// local times), and only within the offset's drop of it, so the
    /// transitions within 52 hours of it are read. An as-of join
    /// whose distance subtracts local date-times (Spark's
    /// `subtractTimestamps`) can pick another row than the nearest instant
    /// only where this holds for the instant matched. A fixed offset never
    /// does; an instant outside the zone database's range always does (no
    /// claim is made there).
    #[must_use]
    pub fn local_time_turns_back_near(&self, utc_micros: i64, later: bool) -> bool {
        let Self::Named(zone) = self else {
            return false;
        };
        let Ok(at) = Timestamp::from_microsecond(utc_micros) else {
            return true;
        };
        let x = i128::from(utc_micros);
        let local_x = x + i128::from(zone.to_offset(at).seconds()) * MICROS;
        let span = i128::from(MAX_OFFSET_SPAN_SECONDS) * MICROS;
        if later {
            // A transition at `t` to offset `o`: its earliest instant reads `t + o`.
            for transition in zone.following(at) {
                let t = i128::from(transition.timestamp().as_second()) * MICROS;
                if t - x > span {
                    return false;
                }
                if t + i128::from(transition.offset().seconds()) * MICROS <= local_x {
                    return true;
                }
            }
            false
        } else {
            // A transition at `t <= x` from offset `o`: the instant just before it,
            // `t - 1µs`, reads the latest local date-time of the period it ends.
            let after = Timestamp::from_microsecond(utc_micros.saturating_add(1)).unwrap_or(at);
            for transition in zone.preceding(after) {
                let t = i128::from(transition.timestamp().as_second()) * MICROS;
                if x - t > span {
                    return false;
                }
                let before = transition
                    .timestamp()
                    .checked_sub(jiff::SignedDuration::from_secs(1))
                    .map_or(transition.offset(), |b| zone.to_offset(b));
                if t - 1 + i128::from(before.seconds()) * MICROS >= local_x {
                    return true;
                }
            }
            false
        }
    }

    /// `java.util.TimeZone`'s raw (standard) offset at `utc_seconds`, which
    /// the legacy parser adds a zone name's saving to: the smallest of the
    /// offset then and the offsets of the periods just before and after it
    /// that are of the other kind (daylight or not). So daylight time reads
    /// the standard time around it, a zone whose standard offset changed
    /// reads the one in force (`America/Scoresbysund` is -02:00 in July
    /// 2024, its summer after the change; between two different standard
    /// offsets, the one leaving a one-hour saving), and a zone whose database marks
    /// winter as daylight time (`Europe/Dublin`) reads its winter offset.
    /// Before 1900, as [`TimeZoneRules::legacy_offset_at_utc`], the raw
    /// offset.
    #[must_use]
    pub fn standard_offset_at_utc(&self, utc_seconds: i64) -> i32 {
        let zone = match self {
            Self::Fixed(fixed) => return fixed.0,
            Self::Named(zone) => zone,
        };
        if utc_seconds < UTC_1900 {
            return raw_offset(zone);
        }
        let Ok(t) = Timestamp::from_second(fold_seconds(utc_seconds)) else {
            return raw_offset(zone);
        };
        let info = zone.to_offset_info(t);
        let now = info.offset().seconds();
        let dst = info.dst().is_dst();
        // The periods just before and after of the other kind. Daylight time
        // looks past daylight periods for the standard time around it
        // (London's 1941 double summer time, +02:00, sits between +01:00
        // summer periods; Java 21 reads +00:00); standard time looks one
        // period each way. `preceding` starts with the transition into the
        // current period.
        let run = if dst { SAME_KIND_RUN } else { 1 };
        let before = zone
            .preceding(t)
            .skip(1)
            .take(run)
            .find(|tr| tr.dst().is_dst() != dst)
            .map(|tr| tr.offset().seconds());
        let after = zone
            .following(t)
            .take(run)
            .find(|tr| tr.dst().is_dst() != dst)
            .map(|tr| tr.offset().seconds());
        // Daylight time between two different standard offsets: the change
        // came with this period's start or its end, and the standard offset
        // in force leaves a one-hour saving (Java 21: `America/Bahia_Banderas`
        // is -06:00 in July 2010, after its April change; `Europe/Istanbul`
        // +02:00 in July 2016, before its September change).
        if let (true, Some(b), Some(a)) = (dst, before, after)
            && a != b
        {
            let miss = |std: i32| (i64::from(now) - i64::from(std) - 3600).abs();
            return match miss(a).cmp(&miss(b)) {
                std::cmp::Ordering::Less => a,
                std::cmp::Ordering::Greater => b,
                std::cmp::Ordering::Equal => a.min(b),
            };
        }
        [before, after].into_iter().flatten().fold(now, i32::min)
    }
}

/// How many transitions of the same kind (daylight or not) the standard
/// offset search walks past on each side; London's war years have the
/// longest run.
const SAME_KIND_RUN: usize = 16;

/// 1900-01-01T00:00:00Z: `java.util.TimeZone` (`ZoneInfoFile`) keeps no
/// transition before it.
const UTC_1900: i64 = -2_208_988_800;

/// `java.util.TimeZone.getRawOffset`: the standard offset of the zone's last
/// rules, read in the year 2400 (past every scheduled change) as the smaller
/// of the January and July offsets (daylight time is ahead of standard
/// time). Assumed, unverified against a Spark run, for the zones whose
/// database marks winter time as daylight time (`Europe/Dublin`) or that
/// shift during Ramadan (`Africa/Casablanca`).
fn raw_offset(zone: &TimeZone) -> i32 {
    // The database marks the standard offset of these two as daylight time
    // all year (+01:00 with a negative saving); Java's raw offset is 0
    // (Spark 4.2: Africa/Casablanca prints `+0000 WET` before 1900).
    if zone
        .iana_name()
        .is_some_and(|n| matches!(n, "Africa/Casablanca" | "Africa/El_Aaiun"))
    {
        return 0;
    }
    // 2400-01-15 and 2400-07-15, 00:00 UTC.
    const SAMPLES: [i64; 2] = [13_570_675_200, 13_586_400_000];
    SAMPLES
        .iter()
        .filter_map(|&s| Timestamp::from_second(s).ok())
        .map(|t| zone.to_offset(t).seconds())
        .min()
        .unwrap_or(0)
}

/// Seconds within `jiff`'s timestamp range: the bundled database ends at
/// the end of year 9999 while `java.time` extends the last rule
/// indefinitely, so out-of-range lookups fold whole 400-year Gregorian
/// cycles (146097 days: the same dates, weekdays and leapness, which is
/// what the yearly-repeating modern rules read). A transition weekday may
/// still drift across the fold.
pub(crate) fn fold_seconds(seconds: i64) -> i64 {
    const CYCLE: i64 = 146_097 * 86_400;
    let (lo, hi) = (Timestamp::MIN.as_second(), Timestamp::MAX.as_second());
    if seconds > hi {
        let cycles = seconds
            .saturating_sub(hi)
            .div_euclid(CYCLE)
            .saturating_add(1);
        seconds.saturating_sub(cycles.saturating_mul(CYCLE))
    } else if seconds < lo {
        let cycles = lo
            .saturating_sub(seconds)
            .div_euclid(CYCLE)
            .saturating_add(1);
        seconds.saturating_add(cycles.saturating_mul(CYCLE))
    } else {
        seconds
    }
}

/// The zone `text` names: a fixed offset without the database, else the
/// bundled database. Untrimmed text never resolves (Spark's `ZoneId.of`
/// does not trim either).
///
/// # Errors
/// `INVALID_TIMEZONE` for text no zone id can have and for unknown region
/// ids.
pub fn resolve_zone(text: &str) -> Result<ZoneRef, KrishivError> {
    /// Zones resolved on this thread: a batch names few distinct zones,
    /// so each is looked up once rather than once per row.
    const CACHE_CAP: usize = 256;
    thread_local! {
        static CACHE: std::cell::RefCell<std::collections::HashMap<String, ZoneRef>> =
            std::cell::RefCell::new(std::collections::HashMap::new());
    }
    if let Some(hit) = CACHE.with(|c| c.borrow().get(text).cloned()) {
        return Ok(hit);
    }
    let zone = resolve_uncached(text)?;
    CACHE.with(|c| {
        let mut cache = c.borrow_mut();
        if cache.len() >= CACHE_CAP {
            cache.clear();
        }
        cache.insert(text.to_owned(), zone.clone());
    });
    Ok(zone)
}

fn resolve_uncached(text: &str) -> Result<ZoneRef, KrishivError> {
    if text != text.trim() || text.is_empty() {
        return Err(invalid(text));
    }
    if let Some(fixed) = FixedOffset::parse(text) {
        return Ok(ZoneRef::Fixed(fixed));
    }
    // Spark's `getZoneId` pads a single hour or minute digit (`+5:30` is
    // `+05:30`) before anything else.
    let padded = pad_hour(text);
    if let Some(id) = SHORT_IDS
        .iter()
        .find(|(short, _)| *short == padded)
        .map(|(_, id)| *id)
    {
        return Ok(match offset_seconds(id) {
            Some(secs) => ZoneRef::Fixed(FixedOffset(secs)),
            // A short id that names a region resolves like one.
            None => ZoneRef::Named(Region::new(
                bundled_db().get(id).map_err(|_| invalid(text))?,
            )),
        });
    }
    if matches!(padded.as_str(), "Z" | "UTC" | "GMT" | "UT") {
        return Ok(ZoneRef::Fixed(FixedOffset(0)));
    }
    if let Some(secs) = offset_seconds(&padded) {
        return Ok(ZoneRef::Fixed(FixedOffset(secs)));
    }
    for prefix in ["UTC", "GMT", "UT"] {
        if let Some(secs) = padded.strip_prefix(prefix).and_then(offset_seconds) {
            return Ok(ZoneRef::Fixed(FixedOffset(secs)));
        }
    }
    // `Etc/GMT+5` is a fixed UTC-05:00 (POSIX signs flip, whole hours
    // only); the database answers it too, but only within its year
    // range, so certain zones resolve here. Anything else falls through
    // to the database below.
    if let Some(rest) = padded.strip_prefix("Etc/GMT")
        && !rest.is_empty()
        && let Some(digits) = rest.strip_prefix('+').or_else(|| rest.strip_prefix('-'))
        && (1..=2).contains(&digits.len())
        // Spark rejects a zero-padded hour (`Etc/GMT+05`); the database
        // below does too.
        && !(digits.len() == 2 && digits.starts_with('0'))
        && digits.bytes().all(|b| b.is_ascii_digit())
        && let Ok(hours) = digits.parse::<i32>()
        && hours <= 12
    {
        // The sign flips: `Etc/GMT+5` is five hours *behind* UTC.
        let secs = if rest.as_bytes()[0] == b'+' {
            -hours * 3600
        } else {
            hours * 3600
        };
        return Ok(ZoneRef::Fixed(FixedOffset(secs)));
    }
    // The JDK's `SystemV/*` ids are not in the IANA database.
    if padded.starts_with("SystemV/") {
        return systemv::zone(&padded)
            .map(|zone| ZoneRef::Named(Region::new(zone)))
            .ok_or_else(|| invalid(text));
    }
    bundled_db()
        .get(&padded)
        .map_err(|_| invalid(text))
        .and_then(|zone| {
            // The database matches case-insensitively; Spark's
            // `ZoneId.of` does not, so only the database's own spelling
            // resolves (`etc/utc` is not a zone).
            if zone.iana_name().is_some_and(|name| name == padded) {
                Ok(ZoneRef::Named(Region::new(zone)))
            } else {
                Err(invalid(text))
            }
        })
}

fn invalid(text: &str) -> KrishivError {
    InvalidTimezone {
        time_zone: text.to_owned(),
    }
    .into()
}

/// Spark's two `getZoneId` normalizations, in order: a single hour digit
/// before a colon gains a zero (`+5:30` is `+05:30`), then a single minute
/// digit at the end does (`+10:7` is `+10:07`). Each replaces the first
/// match only.
fn pad_hour(name: &str) -> String {
    let b = name.as_bytes();
    let hour = (0..b.len().saturating_sub(2))
        .find(|&i| matches!(b[i], b'+' | b'-') && b[i + 1].is_ascii_digit() && b[i + 2] == b':');
    let name = match hour {
        Some(i) => format!("{}0{}", &name[..=i], &name[i + 1..]),
        None => name.to_owned(),
    };
    let b = name.as_bytes();
    let minute = (0..b.len().saturating_sub(2)).find(|&i| {
        matches!(b[i], b'+' | b'-')
            && b[i + 1].is_ascii_digit()
            && b[i + 2].is_ascii_digit()
            && b.get(i + 3) == Some(&b':')
            && b.get(i + 4).is_some_and(u8::is_ascii_digit)
            && b.get(i + 5).is_none()
    });
    match minute {
        Some(i) => format!("{}0{}", &name[..i + 4], &name[i + 4..]),
        None => name,
    }
}

/// `+h`, `+hh`, `+hh:mm`, `+hhmm`, `+hh:mm:ss` or `+hhmmss` (or with `-`)
/// as the seconds east of UTC, as Java's `ZoneOffset.of` takes them.
fn offset_seconds(s: &str) -> Option<i32> {
    let (sign, rest) = match s.split_at_checked(1)? {
        ("+", rest) => (1, rest),
        ("-", rest) => (-1, rest),
        _ => return None,
    };
    let colons = rest.matches(':').count();
    let bytes = rest.as_bytes();
    let shaped = colons == 0
        || (bytes.get(2) == Some(&b':')
            && (colons == 1 && rest.len() == 5
                || colons == 2 && rest.len() == 8 && bytes.get(5) == Some(&b':')));
    let digits: String = rest.chars().filter(|c| *c != ':').collect();
    if !shaped || !digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let part = |i: usize| -> Option<i32> { digits.get(i..i + 2)?.parse().ok() };
    let (h, m, sec) = match digits.len() {
        1 => (digits.parse().ok()?, 0, 0),
        2 => (part(0)?, 0, 0),
        4 => (part(0)?, part(2)?, 0),
        6 => (part(0)?, part(2)?, part(4)?),
        _ => return None,
    };
    // `i32::from_str` accepts a leading sign, so `h * 3600` below is the
    // only arithmetic: hours below 24 and a total within +-18:00 cannot
    // overflow.
    let total = h * 3600 + m * 60 + sec;
    (m < 60 && sec < 60 && total <= 18 * 3600).then_some(sign * total)
}

/// Java's `ZoneId.SHORT_IDS`: the three-letter ids `ZoneId.of` accepts.
/// Offsets stay fixed (`EST` is `-05:00`); the rest name regions.
const SHORT_IDS: [(&str, &str); 28] = [
    ("ACT", "Australia/Darwin"),
    ("AET", "Australia/Sydney"),
    ("AGT", "America/Argentina/Buenos_Aires"),
    ("ART", "Africa/Cairo"),
    ("AST", "America/Anchorage"),
    ("BET", "America/Sao_Paulo"),
    ("BST", "Asia/Dhaka"),
    ("CAT", "Africa/Harare"),
    ("CNT", "America/St_Johns"),
    ("CST", "America/Chicago"),
    ("CTT", "Asia/Shanghai"),
    ("EAT", "Africa/Addis_Ababa"),
    ("ECT", "Europe/Paris"),
    ("IET", "America/Indiana/Indianapolis"),
    ("IST", "Asia/Kolkata"),
    ("JST", "Asia/Tokyo"),
    ("MIT", "Pacific/Apia"),
    ("NET", "Asia/Yerevan"),
    ("NST", "Pacific/Auckland"),
    ("PLT", "Asia/Karachi"),
    ("PNT", "America/Phoenix"),
    ("PRT", "America/Puerto_Rico"),
    ("PST", "America/Los_Angeles"),
    ("SST", "Pacific/Guadalcanal"),
    ("VST", "Asia/Ho_Chi_Minh"),
    ("EST", "-05:00"),
    ("MST", "-07:00"),
    ("HST", "-10:00"),
];

#[cfg(test)]
mod tests {
    use super::*;

    /// Names a host's zone files may leave out resolve from the bundled database.
    #[test]
    fn old_region_names_resolve_whatever_the_host_has() {
        for name in ["CET", "EST5EDT", "MET", "WET", "PST8PDT", "US/Pacific"] {
            assert!(
                matches!(resolve_zone(name), Ok(ZoneRef::Named(_))),
                "{name}"
            );
        }
    }

    /// `America/Los_Angeles` falls back at 2024-11-03 09:00 UTC (01:59:59 PDT, then 01:00 PST).
    #[test]
    fn local_time_turns_back_only_within_a_fallbacks_reach() {
        let la = resolve_zone("America/Los_Angeles").expect("zone");
        let micros = |s: &str| s.parse::<Timestamp>().expect("instant").as_microsecond();
        // 01:55 PDT: 01:10 PST, later, reads earlier.
        assert!(la.local_time_turns_back_near(micros("2024-11-03T08:55:00Z"), true));
        // 00:59:59.999999 PDT: the earliest PST instant reads 01:00, after it.
        assert!(!la.local_time_turns_back_near(micros("2024-11-03T07:59:59.999999Z"), true));
        // 01:00 PDT: exactly the first PST instant's local date-time.
        assert!(la.local_time_turns_back_near(micros("2024-11-03T08:00:00Z"), true));
        // Backward: 01:10 PST has 01:55 PDT before it reading later.
        assert!(la.local_time_turns_back_near(micros("2024-11-03T09:10:00Z"), false));
        // 02:00 PST: the last PDT instant reads 01:59:59.999999, before it.
        assert!(!la.local_time_turns_back_near(micros("2024-11-03T10:00:00Z"), false));
        // 01:59:59.999999 PST: the last PDT instant reads the same.
        assert!(la.local_time_turns_back_near(micros("2024-11-03T09:59:59.999999Z"), false));
        // Away from any fallback, and across the spring gap, either way.
        for at in [
            "2024-07-01T17:00:00Z",
            "2024-12-01T18:00:00Z",
            "2024-03-10T10:30:00Z",
        ] {
            assert!(!la.local_time_turns_back_near(micros(at), true), "{at}");
            assert!(!la.local_time_turns_back_near(micros(at), false), "{at}");
        }
        // The PST hour itself, forward: no later instant reads earlier.
        assert!(!la.local_time_turns_back_near(micros("2024-11-03T09:10:00Z"), true));
        let utc = resolve_zone("UTC").expect("zone");
        assert!(!utc.local_time_turns_back_near(micros("2024-11-03T08:55:00Z"), true));
        // Past the database's range no claim is made.
        assert!(la.local_time_turns_back_near(i64::MAX, true));
    }

    /// Zone names resolve against the bundled database even when the build
    /// turns on `jiff`'s host lookup (`tzdb-zoneinfo`, unified in by Vortex):
    /// `Zulu` and `Etc/Zulu` are in the bundled `backward` file, while many
    /// hosts' tzdata (Debian and Ubuntu's `tzdata` without `tzdata-legacy`)
    /// lack `Zulu`. The answer is the same on every host.
    #[test]
    fn zone_names_resolve_against_the_bundled_database() {
        for name in ["Zulu", "Etc/Zulu", "America/Nuuk", "Asia/Kolkata"] {
            assert!(
                matches!(resolve_zone(name), Ok(ZoneRef::Named(_))),
                "{name}"
            );
        }
        assert!(bundled_db().get("Zulu").is_ok());
    }

    /// `resolve_zone` and [`TimeZoneRules`] agree with Spark's documented
    /// DST behavior; results are asserted, unverified against a Spark run
    /// (no Spark oracle is available here), except the offset spot checks
    /// from the golden formatter (`cell.rs`, pinned against Spark 4.2).
    #[test]
    fn fixed_offsets_resolve_without_the_database() {
        for (text, secs) in [
            ("UTC", 0),
            ("Z", 0),
            ("UT", 0),
            ("Etc/UTC", 0),
            ("+05:30", 19_800),
            ("-8", -28_800),
            ("UTC-08:00", -28_800),
            ("GMT+1", 3600),
            ("+5:30", 19_800),
            ("EST", -18_000),
            ("PST", -28_800),
        ] {
            let zone = resolve_zone(text).expect(text);
            assert_eq!(zone.offset_at_utc(0), secs, "{text}");
            assert_eq!(zone.offset_for_local(0), secs, "{text}");
        }
        // `PST` is Los Angeles, not a fixed offset: it moves with DST.
        let pst = resolve_zone("PST").expect("PST");
        assert_eq!(pst.offset_at_utc(1_700_000_000), -28_800);
        assert_eq!(pst.offset_at_utc(1_715_000_000), -25_200);
    }

    /// Fixed offsets (and `Etc/GMT+5`, a region without transitions) keep local
    /// time in instant order; New York's fallback and Kolkata's 1945 move west
    /// repeat local times.
    #[test]
    fn local_time_runs_backwards_only_where_an_offset_drops() {
        for (text, monotonic) in [
            ("UTC", true),
            ("+05:30", true),
            ("Etc/GMT+5", true),
            ("America/New_York", false),
            ("PST", false),
            ("Asia/Kolkata", false),
        ] {
            let zone = resolve_zone(text).expect(text);
            assert_eq!(zone.local_time_is_monotonic(), monotonic, "{text}");
        }
    }

    /// The legacy offset switches to the raw (modern standard) offset only
    /// strictly before 1900-01-01 UTC; at that instant it is the database's.
    #[test]
    fn legacy_offset_switches_strictly_before_1900() {
        let kolkata = resolve_zone("Asia/Kolkata").expect("Asia/Kolkata");
        assert_eq!(
            kolkata.legacy_offset_at_utc(UTC_1900),
            kolkata.offset_at_utc(UTC_1900)
        );
        assert_ne!(kolkata.offset_at_utc(UTC_1900), 19_800);
        assert_eq!(kolkata.legacy_offset_at_utc(UTC_1900 - 1), 19_800);
    }

    /// Seconds inside `jiff`'s range, the range ends included, are untouched;
    /// one past either end folds by whole 400-year cycles back into range.
    #[test]
    fn fold_seconds_leaves_the_range_ends_alone() {
        const CYCLE: i64 = 146_097 * 86_400;
        let (lo, hi) = (Timestamp::MIN.as_second(), Timestamp::MAX.as_second());
        assert_eq!(fold_seconds(hi), hi);
        assert_eq!(fold_seconds(lo), lo);
        assert_eq!(fold_seconds(hi + 1), hi + 1 - CYCLE);
        assert_eq!(fold_seconds(lo - 1), lo - 1 + CYCLE);
        assert_eq!(fold_seconds(hi + CYCLE - 1), hi - 1);
        assert_eq!(fold_seconds(hi + CYCLE), hi - CYCLE);
        assert_eq!(fold_seconds(lo - CYCLE + 1), lo + 1);
        assert_eq!(fold_seconds(lo - CYCLE), lo + CYCLE);
    }

    /// The per-thread cache clears when full and keeps resolving correctly.
    #[test]
    fn resolve_zone_survives_more_names_than_the_cache_holds() {
        for h in 0..300 {
            let text = format!("+{:02}:{:02}", h / 60, h % 60);
            let secs = (h / 60) * 3600 + (h % 60) * 60;
            assert_eq!(resolve_zone(&text).expect(&text).offset_at_utc(0), secs);
            assert_eq!(resolve_zone(&text).expect(&text).offset_at_utc(0), secs);
        }
    }

    /// Standard time also reads the raw offset only strictly before 1900.
    #[test]
    fn standard_offset_switches_strictly_before_1900() {
        let kolkata = resolve_zone("Asia/Kolkata").expect("Asia/Kolkata");
        assert_eq!(kolkata.standard_offset_at_utc(UTC_1900 - 1), 19_800);
        assert_ne!(kolkata.standard_offset_at_utc(UTC_1900), 19_800);
        assert_ne!(kolkata.standard_offset_at_utc(UTC_1900 + 1), 19_800);
    }

    /// `Etc/GMT+h` is h hours behind UTC (POSIX signs), a single or double
    /// digit hour up to 12 (the database answers 13 and 14 east) with no zero padding.
    #[test]
    fn etc_gmt_offsets_flip_the_sign_and_refuse_padding() {
        for (text, secs) in [
            ("Etc/GMT+5", -5 * 3600),
            ("Etc/GMT-5", 5 * 3600),
            ("Etc/GMT+0", 0),
            ("Etc/GMT+10", -10 * 3600),
            ("Etc/GMT-10", 10 * 3600),
            ("Etc/GMT+12", -12 * 3600),
            ("Etc/GMT-12", 12 * 3600),
            ("Etc/GMT-14", 14 * 3600),
        ] {
            let zone = resolve_zone(text).expect(text);
            assert_eq!(zone.offset_at_utc(0), secs, "{text}");
        }
        for text in [
            "Etc/GMT+05",
            "Etc/GMT-05",
            "Etc/GMT+00",
            "Etc/GMT+13",
            "Etc/GMT+1a",
        ] {
            assert!(resolve_zone(text).is_err(), "{text}");
        }
    }

    /// Spark pads the first single-digit hour before a colon, then a
    /// single-digit minute ending the text.
    #[test]
    fn pad_hour_pads_the_first_hour_and_a_final_minute() {
        for (text, padded) in [
            ("+5:30", "+05:30"),
            ("-5:30", "-05:30"),
            ("+5:", "+05:"),
            ("+10:7", "+10:07"),
            ("+10:07", "+10:07"),
            ("+5:7", "+05:07"),
            ("UTC+10:7", "UTC+10:07"),
            ("UTC+5:30", "UTC+05:30"),
            ("+5:30:15", "+05:30:15"),
            ("A-5:30-6:30", "A-05:30-6:30"),
            ("+05:30:1", "+05:30:1"),
            ("+10:7x", "+10:7x"),
            ("++5:3", "++05:03"),
            ("x5:30", "x5:30"),
            ("5:30", "5:30"),
            ("+5", "+5"),
            ("+:5", "+:5"),
            ("", ""),
        ] {
            assert_eq!(pad_hour(text), padded, "{text}");
        }
    }

    #[test]
    fn offset_seconds_takes_both_signs() {
        assert_eq!(offset_seconds("+05:30"), Some(19_800));
        assert_eq!(offset_seconds("-05:30"), Some(-19_800));
        assert_eq!(offset_seconds("+5"), Some(18_000));
        assert_eq!(offset_seconds("+0530"), Some(19_800));
        assert_eq!(offset_seconds("05:30"), None);
        assert_eq!(
            resolve_zone("+5:30").expect("+5:30").offset_at_utc(0),
            19_800
        );
    }

    #[test]
    fn unknown_ids_are_invalid_timezones() {
        for text in [
            "",
            " ",
            " UTC",
            "UTC ",
            "xx",
            "abc",
            "etc/utc",
            "Mars/Olympus",
            "America/Foo",
            "+19:00",
            "++5",
        ] {
            let err = resolve_zone(text).expect_err(text);
            assert_eq!(
                err.error_class(),
                krishiv_common::error::ErrorClass::InvalidTimezone,
                "{text}"
            );
        }
    }

    /// Spring-forward gaps move forward, fall-back overlaps keep the
    /// earlier offset (unverified against a Spark run).
    #[test]
    fn dst_edges_follow_java_time() {
        let local = |y, m, d, h, mi| {
            jiff::civil::date(y, m, d)
                .at(h, mi, 0, 0)
                .to_zoned_datetime(TimeZone::UTC)
                .expect("test date")
                .timestamp()
                .as_second()
        };
        let la = resolve_zone("America/Los_Angeles").expect("LA");
        // 2024-03-10 02:30 does not exist: the offset before the gap (-8h)
        // moves it to 03:30 PDT.
        assert_eq!(la.offset_for_local(local(2024, 3, 10, 2, 30)), -8 * 3600);
        assert_eq!(la.offset_for_local(local(2024, 3, 10, 3, 30)), -7 * 3600);
        // 2024-11-03 01:30 happens twice: PDT first.
        assert_eq!(la.offset_for_local(local(2024, 11, 3, 1, 30)), -7 * 3600);
        assert_eq!(la.offset_for_local(local(2024, 11, 3, 2, 30)), -8 * 3600);
        assert_eq!(la.offset_at_utc(local(2024, 3, 10, 10, 0)), -7 * 3600);
        assert_eq!(la.offset_at_utc(local(2024, 3, 10, 9, 59)), -8 * 3600);
    }

    /// Spark 4.2.0's `VV` for each session zone.
    #[test]
    fn zone_ids_follow_java_time() {
        for (configured, id) in [
            ("UTC", "UTC"),
            ("GMT", "GMT"),
            ("UT", "UT"),
            ("UT+5", "UT+05:00"),
            ("UT+00:00", "UT"),
            ("Z", "Z"),
            ("Etc/UTC", "Etc/UTC"),
            ("+00:00", "Z"),
            ("-00:00", "Z"),
            ("GMT+00:00", "GMT"),
            ("UTC+00:00", "UTC"),
            ("+05:30", "+05:30"),
            ("+5:30", "+05:30"),
            ("+05", "+05:00"),
            ("-08:00", "-08:00"),
            ("GMT+5", "GMT+05:00"),
            ("UTC+05:30", "UTC+05:30"),
            ("GMT-08:00", "GMT-08:00"),
            ("America/Los_Angeles", "America/Los_Angeles"),
            (" GMT ", "GMT"),
        ] {
            assert_eq!(zone_id(configured), id, "{configured}");
        }
    }

    /// Asia/Kolkata (no DST since 1945) and Australia/Lord_Howe (a
    /// 30-minute DST): winter and summer offsets, a gap and an overlap.
    /// Unverified against a Spark run.
    #[test]
    fn kolkata_and_lord_howe_edges() {
        let utc = |y, mo, d, h, mi| {
            jiff::civil::date(y, mo, d)
                .at(h, mi, 0, 0)
                .to_zoned_datetime(TimeZone::UTC)
                .expect("test date")
                .timestamp()
                .as_second()
        };
        let local = |y, mo, d, h, mi| {
            jiff::civil::date(y, mo, d)
                .at(h, mi, 0, 0)
                .to_zoned_datetime(TimeZone::UTC)
                .expect("test date")
                .timestamp()
                .as_second()
        };
        let kolkata = resolve_zone("Asia/Kolkata").expect("Kolkata");
        assert_eq!(kolkata.offset_at_utc(utc(2024, 1, 15, 12, 0)), 19_800);
        assert_eq!(kolkata.offset_at_utc(utc(2024, 7, 15, 12, 0)), 19_800);
        assert_eq!(kolkata.offset_for_local(local(2024, 7, 15, 12, 0)), 19_800);
        let howe = resolve_zone("Australia/Lord_Howe").expect("Lord_Howe");
        // +11:00 in January (DST), +10:30 in July.
        assert_eq!(howe.offset_at_utc(utc(2024, 1, 15, 12, 0)), 39_600);
        assert_eq!(howe.offset_at_utc(utc(2024, 7, 15, 12, 0)), 37_800);
        // The 2024-10-06 02:15 wall time does not exist (clocks spring
        // 02:00 forward): the offset before the transition applies.
        assert_eq!(howe.offset_for_local(local(2024, 10, 6, 2, 15)), 37_800);
        // 2024-04-07 01:45 happens twice: the earlier offset first.
        assert_eq!(howe.offset_for_local(local(2024, 4, 7, 1, 45)), 39_600);
        // A singleton TZDB name resolves with DST too.
        let cet = resolve_zone("CET").expect("CET");
        assert_eq!(cet.offset_at_utc(utc(2024, 1, 15, 12, 0)), 3600);
        assert_eq!(cet.offset_at_utc(utc(2024, 7, 15, 12, 0)), 7200);
    }

    /// Java 21 non-lenient `SimpleDateFormat` (`yyyy-MM-dd HH:mm z` with the
    /// standard name, e.g. `2010-07-01 12:00 CST`): the standard offset in
    /// force around a change of standard offset.
    #[test]
    fn the_standard_offset_follows_a_change_at_either_end_of_summer() {
        let utc = |y, mo, d| {
            jiff::civil::date(y, mo, d)
                .at(12, 0, 0, 0)
                .to_zoned_datetime(TimeZone::UTC)
                .expect("test date")
                .timestamp()
                .as_second()
        };
        let std = |zone: &str, y, mo, d| {
            resolve_zone(zone)
                .expect("zone")
                .standard_offset_at_utc(utc(y, mo, d))
        };
        // Changed with the April 2010 start of summer: -07:00 to -06:00.
        assert_eq!(std("America/Bahia_Banderas", 2010, 7, 1), -6 * 3600);
        assert_eq!(std("America/Bahia_Banderas", 2010, 1, 15), -7 * 3600);
        assert_eq!(std("America/Bahia_Banderas", 2009, 7, 1), -7 * 3600);
        // Changed with the March 2024 start of summer: -01:00 to -02:00.
        assert_eq!(std("America/Scoresbysund", 2024, 7, 1), -2 * 3600);
        assert_eq!(std("America/Scoresbysund", 2023, 7, 1), -3600);
        // Changed with the September 2016 end of summer: +02:00 to +03:00.
        assert_eq!(std("Europe/Istanbul", 2016, 7, 1), 2 * 3600);
        // Winter marked as daylight time with a negative saving.
        assert_eq!(std("Europe/Dublin", 2024, 7, 1), 0);
        assert_eq!(std("Europe/Dublin", 2024, 1, 15), 0);
    }

    /// Every accepted and refused shape of `offset_seconds`, with the
    /// boundaries of each field (mutation gaps from the kernels shard).
    #[test]
    fn offset_seconds_shapes_and_bounds() {
        for (text, secs) in [
            ("+5", Some(18_000)),
            ("-5", Some(-18_000)),
            ("+05", Some(18_000)),
            ("+0530", Some(19_800)),
            ("-0530", Some(-19_800)),
            ("+053015", Some(19_815)),
            ("+05:30", Some(19_800)),
            ("+05:30:15", Some(19_815)),
            ("+00:59", Some(3_540)),
            ("+00:00:59", Some(59)),
            ("+18:00", Some(64_800)),
            ("+18:00:00", Some(64_800)),
            ("+00:60", None),
            ("+00:00:60", None),
            ("+18:00:01", None),
            ("+18:01", None),
            ("+05:3", None),
            ("+05:300", None),
            ("+05:30:1", None),
            ("+05:3:15", None),
            ("+05:30:150", None),
            ("+0:530", None),
            ("+0530:15", None),
            ("+05::3015", None),
            ("+05:3015", None),
            ("+05:3x:15", None),
            ("+05:30x15", None),
            ("+123", None),
            ("+12345", None),
            ("05:30", None),
            ("", None),
        ] {
            assert_eq!(offset_seconds(text), secs, "{text}");
        }
    }

    /// `Etc/GMT` offsets resolve fixed, including hour 0 and two digits;
    /// a zero-padded hour is not one.
    #[test]
    fn etc_gmt_offsets_resolve_fixed() {
        for (text, secs) in [
            ("Etc/GMT+0", 0),
            ("Etc/GMT-0", 0),
            ("Etc/GMT+5", -18_000),
            ("Etc/GMT-5", 18_000),
            ("Etc/GMT+10", -36_000),
            ("Etc/GMT-12", 43_200),
        ] {
            assert!(
                matches!(resolve_zone(text), Ok(ZoneRef::Fixed(FixedOffset(s))) if s == secs),
                "{text}"
            );
        }
        assert!(resolve_zone("Etc/GMT+05").is_err());
        assert!(resolve_zone("Etc/GMT+13").is_err());
    }
}
