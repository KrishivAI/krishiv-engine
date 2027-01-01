// SPDX-License-Identifier: Apache-2.0
//! The bucket width of a stream join's new state, read from the run's fixed confs
//! (`krishiv.stream.join.stateBucketMs`, S13 D2).

use std::collections::BTreeMap;

use krishiv_common::config::STREAM_JOIN_STATE_BUCKET_MS;
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};

/// The set width in microseconds; `None` leaves the join its default.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` when the value is no whole number above zero, or is too large for a time in
/// microseconds.
pub fn state_bucket_us(conf: &BTreeMap<String, String>) -> Result<Option<i64>, KrishivError> {
    let entry = &STREAM_JOIN_STATE_BUCKET_MS;
    let Some(raw) = conf.get(entry.key) else {
        return Ok(None);
    };
    match entry
        .parse(entry.key, raw)?
        .as_int()
        .and_then(|ms| ms.checked_mul(1000))
    {
        Some(us) => Ok(Some(us)),
        None => Err(KrishivInvalidConfigValue {
            value: format!("'{raw}'"),
            key: format!("\"{}\"", entry.key),
            reason: "it does not fit a time in microseconds".to_owned(),
        }
        .into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(value: &str) -> Result<Option<i64>, KrishivError> {
        let key = STREAM_JOIN_STATE_BUCKET_MS.key.to_owned();
        state_bucket_us(&BTreeMap::from([(key, value.to_owned())]))
    }

    #[test]
    fn the_width_is_read_in_microseconds() {
        assert_eq!(state_bucket_us(&BTreeMap::new()).unwrap(), None);
        assert_eq!(read("2500").unwrap(), Some(2_500_000));
        let most = i64::MAX / 1000;
        assert_eq!(read(&most.to_string()).unwrap(), Some(most * 1000));
    }

    #[test]
    fn a_width_that_is_no_positive_time_is_refused() {
        for bad in ["0", "-5", "1s", "9223372036854775807"] {
            let error = read(bad).unwrap_err().to_string();
            assert!(
                error.contains("KRISHIV_INVALID_CONFIG_VALUE"),
                "{bad}: {error}"
            );
            assert!(
                error.contains(STREAM_JOIN_STATE_BUCKET_MS.key),
                "{bad}: {error}"
            );
        }
    }
}
