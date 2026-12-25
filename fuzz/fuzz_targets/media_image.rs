// SPDX-License-Identifier: Apache-2.0
//! `image_info` and the thumbnail of the same bytes: PNG, JPEG, GIF, BMP, TIFF and WebP headers and the EXIF block.
//! Any bytes give facts or nothing, never a panic, an endless loop or an unbounded allocation.
#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    if let Some(info) = krishiv_io::media::image_info(data) {
        // A small file may declare a large image: its decode is bounded, but too slow for a fuzz run.
        if i64::from(info.width) * i64::from(info.height) > 1 << 20 {
            return;
        }
        assert!(info.width > 0 && info.height > 0);
        for text in [&info.exif.camera_make, &info.exif.camera_model]
            .into_iter()
            .flatten()
        {
            assert!(text.len() <= krishiv_io::media::MAX_TEXT);
        }
    }
    let mut maker = krishiv_io::Thumbnailer::new();
    if let Ok(Some(small)) = maker.thumbnail(data, 16, krishiv_io::ThumbnailFormat::Png) {
        let info = krishiv_io::media::image_info(&small).expect("a thumbnail is an image");
        assert!(info.width <= 16 && info.height <= 16);
    }
});
