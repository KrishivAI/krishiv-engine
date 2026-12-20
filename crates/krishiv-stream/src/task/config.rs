// SPDX-License-Identifier: Apache-2.0
//! The credit budget and frame size of a streaming task's channels, read from the run's fixed confs
//! (`krishiv.stream.minInputBytes`, `receiverBytes`, `maxFrameBytes`; S0 §1.3).

use std::collections::BTreeMap;

use krishiv_common::config::{
    ConfigEntry, STREAM_MAX_FRAME_BYTES, STREAM_MIN_INPUT_BYTES, STREAM_RECEIVER_BYTES,
};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_exec::exchange::stream::StreamChannelConfig;

/// The channel budget the confs fixed for the run give: each key the confs hold, else its default.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` when a value is no size, does not fit this machine's address
/// space, `minInputBytes` is zero (a sender could never get credit), or `maxFrameBytes` is below
/// `minInputBytes` (a sender would wait for more credit than any frame takes).
pub fn channel_config(
    conf: &BTreeMap<String, String>,
) -> Result<StreamChannelConfig, KrishivError> {
    let min_input_bytes = size(conf, &STREAM_MIN_INPUT_BYTES)?;
    let receiver_bytes = size(conf, &STREAM_RECEIVER_BYTES)?;
    let max_frame_bytes = size(conf, &STREAM_MAX_FRAME_BYTES)?;
    if min_input_bytes == 0 {
        return Err(invalid(
            &STREAM_MIN_INPUT_BYTES,
            "0",
            "it must be above zero",
        ));
    }
    if max_frame_bytes < min_input_bytes {
        return Err(invalid(
            &STREAM_MAX_FRAME_BYTES,
            &max_frame_bytes.to_string(),
            &format!(
                "it must be at least `{}` ({min_input_bytes} bytes)",
                STREAM_MIN_INPUT_BYTES.key
            ),
        ));
    }
    Ok(StreamChannelConfig {
        min_input_bytes,
        receiver_bytes,
        max_frame_bytes,
    })
}

/// The entry's value in bytes: the conf's text, else the entry's default.
fn size(conf: &BTreeMap<String, String>, entry: &ConfigEntry) -> Result<usize, KrishivError> {
    let value = match conf.get(entry.key) {
        Some(raw) => entry.parse(entry.key, raw)?,
        None => entry
            .default
            .clone()
            .ok_or_else(|| invalid(entry, "", "the key has no value"))?,
    };
    let bytes = value
        .as_size()
        .ok_or_else(|| invalid(entry, &value.to_string(), "it is no size"))?;
    usize::try_from(bytes)
        .map_err(|_| invalid(entry, &bytes.to_string(), "it does not fit in memory here"))
}

fn invalid(entry: &ConfigEntry, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: format!("'{value}'"),
        key: format!("\"{}\"", entry.key),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conf(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn no_confs_give_the_defaults() {
        let c = channel_config(&BTreeMap::new()).unwrap();
        let d = StreamChannelConfig::default();
        assert_eq!(
            (c.min_input_bytes, c.receiver_bytes, c.max_frame_bytes),
            (d.min_input_bytes, d.receiver_bytes, d.max_frame_bytes)
        );
        assert_eq!(
            (c.min_input_bytes, c.receiver_bytes, c.max_frame_bytes),
            (256 << 10, 8 << 20, 4 << 20)
        );
    }

    #[test]
    fn set_confs_are_read_with_units() {
        let c = channel_config(&conf(&[
            ("krishiv.stream.minInputBytes", "64k"),
            ("krishiv.stream.receiverBytes", "0"),
            ("krishiv.stream.maxFrameBytes", "64k"),
        ]))
        .unwrap();
        assert_eq!(
            (c.min_input_bytes, c.receiver_bytes, c.max_frame_bytes),
            (64 << 10, 0, 64 << 10)
        );
    }

    #[test]
    fn a_zero_floor_is_refused() {
        let e = channel_config(&conf(&[("krishiv.stream.minInputBytes", "0")])).unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
        assert!(
            e.to_string().contains("krishiv.stream.minInputBytes"),
            "{e}"
        );
    }

    #[test]
    fn a_frame_below_the_floor_is_refused() {
        let e = channel_config(&conf(&[
            ("krishiv.stream.minInputBytes", "1m"),
            ("krishiv.stream.maxFrameBytes", "512k"),
        ]))
        .unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
        assert!(
            e.to_string().contains("krishiv.stream.maxFrameBytes"),
            "{e}"
        );
    }

    #[test]
    fn a_value_that_is_no_size_is_refused() {
        let e = channel_config(&conf(&[("krishiv.stream.receiverBytes", "lots")])).unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
    }
}
