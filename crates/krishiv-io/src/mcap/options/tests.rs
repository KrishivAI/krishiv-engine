// SPDX-License-Identifier: Apache-2.0

//! Tests of the read options.

use super::*;

#[test]
fn times_parse_as_nanoseconds_or_timestamps() {
    assert_eq!(parse_time("startTime", "1500").unwrap(), 1500);
    assert_eq!(
        parse_time("startTime", "1970-01-01 00:00:01.5").unwrap(),
        1_500_000_000
    );
    assert_eq!(
        parse_time("startTime", "1970-01-01T00:00:02+00:00").unwrap(),
        2_000_000_000
    );
    assert_eq!(
        parse_time("startTime", "1970-01-02").unwrap(),
        86_400_000_000_000
    );
    // Past the signed range: the timestamp form reaches what the
    // numeric one does.
    assert_eq!(
        parse_time("endTime", "2262-04-11T23:47:16.854775808Z").unwrap(),
        9_223_372_036_854_775_808
    );
    assert_eq!(
        parse_time("endTime", "2554-07-21T23:34:33.709551615Z").unwrap(),
        u64::MAX
    );
    for bad in [
        "",
        "-1",
        "soon",
        "1960-01-01",
        "1969-12-31T23:59:59.999999999Z",
        "99999999999999999999",
        "2554-07-21T23:34:33.709551616Z",
    ] {
        let e = parse_time("startTime", bad).unwrap_err().to_string();
        assert!(
            e.contains("KRISHIV_INVALID_FORMAT_OPTION_VALUE"),
            "{bad}: {e}"
        );
    }
}
