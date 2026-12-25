// SPDX-License-Identifier: Apache-2.0
//! `audio_info`: WAV, AIFF, FLAC, MP3, AAC, Ogg and the audio track of MP4, Matroska and AVI.
//! Any bytes give facts or nothing, never a panic, an endless loop or an unbounded allocation.
#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    let _ = krishiv_io::media::audio_info(data);
});
