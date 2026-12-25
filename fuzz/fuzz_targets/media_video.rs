// SPDX-License-Identifier: Apache-2.0
//! `video_info`: the video track of MP4, Matroska, AVI and Ogg.
//! Any bytes give facts or nothing, never a panic, an endless loop or an unbounded allocation.
#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    let _ = krishiv_io::media::video_info(data);
});
