// SPDX-License-Identifier: Apache-2.0
//! `krishiv.plan.v1` decoding on arbitrary bytes. Decoding returns a plan or an
//! error, never panics, overflows the stack or takes super-linear time or memory
//! (run with `-timeout` and `-rss_limit_mb`). A decoded plan encodes, and that
//! encoding decodes to a plan with the same encoding.
#![no_main]

use krishiv_plan_codec::{decode, encode, features_of};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = features_of(data);
    let Ok(plan) = decode(data) else {
        return;
    };
    let encoded = encode(&plan).expect("a decoded plan encodes");
    let again = decode(&encoded).expect("its encoding decodes");
    assert!(
        matches!(encode(&again), Ok(b) if b == encoded),
        "re-encoding changed the plan"
    );
});
