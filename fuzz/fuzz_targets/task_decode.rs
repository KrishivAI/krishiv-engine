// SPDX-License-Identifier: Apache-2.0
//! `krishiv.task.v1` decoding on arbitrary bytes: cluster messages and the
//! records of the coordinator's log. Decoding returns a value or an error,
//! never panics or takes memory out of proportion (run with `-timeout` and
//! `-rss_limit_mb`). A decoded message encodes, and that encoding decodes to a
//! message with the same encoding.
#![no_main]

use krishiv_plan_codec::task::{
    SUPPORTED, THIS_BUILD, decode_message, decode_record, encode_message,
};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = decode_record(data, SUPPORTED);
    let Ok(received) = decode_message(data, THIS_BUILD) else {
        return;
    };
    let encoded = encode_message(&received.message, &received.header, THIS_BUILD)
        .expect("a decoded message encodes");
    let again = decode_message(&encoded, THIS_BUILD).expect("its encoding decodes");
    assert!(
        matches!(encode_message(&again.message, &again.header, THIS_BUILD), Ok(b) if b == encoded),
        "re-encoding changed the message"
    );
});
