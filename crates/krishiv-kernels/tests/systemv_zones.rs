// SPDX-License-Identifier: Apache-2.0
//! The JDK's `SystemV/*` zone ids against Spark 4.2.0: `tests/fixtures/spark-4.2.0/systemv-zones.tsv` holds, for
//! the 13 ids, the offset `from_utc_timestamp` applied at 12:00 UTC on the day before and the day of every
//! transition between 1960 and 2045, and spot days in 1800, 1899, 1900, 2046, 2100 and 2300.
//!
//! Not run under Miri: it reads the fixture file, which Miri's isolation forbids.
#![cfg(not(miri))]

use std::path::Path;

use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::datetime::resolve_zone;

/// Days since the epoch of a civil date (Howard Hinnant's algorithm).
fn days(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[test]
fn systemv_zones_match_spark() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/spark-4.2.0/systemv-zones.tsv");
    let text = std::fs::read_to_string(path).unwrap();
    let mut wrong = Vec::new();
    let mut total = 0;
    for line in text.lines() {
        let mut f = line.split('\t');
        let (id, date, want) = (f.next().unwrap(), f.next().unwrap(), f.next().unwrap());
        let mut d = date.split('-').map(|p| p.parse::<i64>().unwrap());
        let (y, m, dd) = (d.next().unwrap(), d.next().unwrap(), d.next().unwrap());
        let zone = resolve_zone(id).unwrap();
        let got = zone.offset_at_utc(days(y, m, dd) * 86_400 + 43_200);
        total += 1;
        if got.to_string() != want {
            wrong.push(format!("{id} {date}: got {got}, Spark {want}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {total} differ:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(15)].join("\n")
    );
}
