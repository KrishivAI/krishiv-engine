// SPDX-License-Identifier: Apache-2.0
//! The media family's bindings: the struct of a file's headers, NULL for any other bytes. The formats
//! themselves are tested in `krishiv_io::media`.

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, StructArray};
use krishiv_common::error::ErrorClass;

use super::super::bind_scalar;
use super::{BindOptions, bind, bytes, class, col, ints, lit, run, strs, types};
use crate::registry::media::{audio_type, image_type, video_type};

/// A GIF of 2 by 3 pixels with no image in it.
const GIF: &[u8] = b"GIF89a\x02\x00\x03\x00\x00\x00\x00;";

/// Half a second of silence: one 8-bit channel at 8 kHz.
fn wav() -> Vec<u8> {
    let mut file = b"RIFF".to_vec();
    file.extend(4036u32.to_le_bytes());
    file.extend(b"WAVEfmt \x10\0\0\0\x01\0\x01\0");
    file.extend(8000u32.to_le_bytes());
    file.extend(8000u32.to_le_bytes());
    file.extend(b"\x01\0\x08\0data");
    file.extend(4000u32.to_le_bytes());
    file.resize(44 + 4000, 0x80);
    file
}

fn field<'a>(a: &'a StructArray, name: &str) -> &'a arrow_array::ArrayRef {
    a.column_by_name(name).unwrap()
}

#[test]
fn an_image_is_a_row_and_other_bytes_are_null() {
    let files = bytes(&[Some(GIF), None, Some(b""), Some(&wav()), Some(&GIF[..7])]);
    let out = run("image_metadata", &[&files]);
    assert_eq!(out.data_type(), &image_type().to_arrow());
    let out = out.as_struct();
    let null: Vec<bool> = (0..out.len()).map(|i| out.is_null(i)).collect();
    assert_eq!(null, [false, true, true, true, true]);
    assert_eq!(field(out, "format").as_string_view().value(0), "gif");
    assert_eq!(field(out, "width").as_primitive::<Int32Type>().value(0), 2);
    assert_eq!(field(out, "height").as_primitive::<Int32Type>().value(0), 3);
    for absent in ["orientation", "taken_at", "camera_make", "latitude"] {
        assert!(field(out, absent).is_null(0), "{absent}");
    }
}

#[test]
fn a_sound_is_audio_and_not_a_video() {
    let files = bytes(&[Some(&wav()), Some(GIF)]);
    let out = run("audio_metadata", &[&files]);
    assert_eq!(out.data_type(), &audio_type().to_arrow());
    let out = out.as_struct();
    assert!(out.is_valid(0) && out.is_null(1));
    assert_eq!(field(out, "format").as_string_view().value(0), "wav");
    assert_eq!(field(out, "codec").as_string_view().value(0), "pcm");
    let length = field(out, "duration_ms").as_primitive::<Int64Type>();
    assert_eq!(length.value(0), 500);
    let rate = field(out, "sample_rate").as_primitive::<Int32Type>();
    assert_eq!(rate.value(0), 8000);
    let channels = field(out, "channels").as_primitive::<Int32Type>();
    assert_eq!(channels.value(0), 1);

    let out = run("video_metadata", &[&files]);
    assert_eq!(out.data_type(), &video_type().to_arrow());
    assert_eq!(out.null_count(), 2);
}

#[test]
fn only_bytes_bind() {
    let text = types(&[&strs(&[Some("GIF89a")])]);
    for name in [
        "image_metadata",
        "image_thumbnail",
        "audio_metadata",
        "video_metadata",
    ] {
        assert!(bind_scalar(name, &text, &BindOptions::new()).is_err());
        assert!(bind_scalar(name, &[], &BindOptions::new()).is_err());
    }
}

/// A WBMP of 8 by 1 white pixels, wide enough to shrink.
const WBMP: &[u8] = &[0, 0, 8, 1, 0xFF];

fn width(file: &[u8]) -> i32 {
    krishiv_io::media::image_info(file).unwrap().width
}

#[test]
fn a_thumbnail_is_made_per_row() {
    let files = bytes(&[
        Some(WBMP),
        Some(WBMP),
        None,
        Some(b"text"),
        Some(WBMP),
        Some(WBMP),
    ]);
    let sides = ints(&[Some(4), Some(100), Some(4), Some(4), None, Some(4)]);
    let formats = strs(&[
        Some("png"),
        Some("JPG"),
        Some("png"),
        Some("png"),
        Some("png"),
        None,
    ]);
    let out = run("image_thumbnail", &[&files, &sides, &formats]);
    let out = out.as_binary::<i32>();
    let null: Vec<bool> = (0..out.len()).map(|i| out.is_null(i)).collect();
    assert_eq!(null, [false, false, true, true, true, true]);
    assert_eq!(width(out.value(0)), 4);
    assert!(out.value(0).starts_with(b"\x89PNG"));
    assert_eq!(width(out.value(1)), 8, "never enlarged");
    assert!(out.value(1).starts_with(b"\xFF\xD8"));

    let out = run(
        "image_thumbnail",
        &[&bytes(&[Some(WBMP)]), &ints(&[Some(4)])],
    );
    let small = out.as_binary::<i32>().value(0);
    assert!(small.starts_with(b"\xFF\xD8"), "a JPEG by default");
}

#[test]
fn a_thumbnail_refuses_other_sides_and_formats() {
    let file = bytes(&[Some(WBMP)]);
    let fails = |side: i32, format: &str| {
        let (side, format) = (ints(&[Some(side)]), strs(&[Some(format)]));
        bind("image_thumbnail", &[&file, &side, &format])
            .invoke(&[col(&file), lit(&side), lit(&format)], 1)
            .unwrap_err()
    };
    for (side, format) in [
        (0, "png"),
        (-1, "png"),
        (65536, "png"),
        (4, "webp"),
        (4, ""),
    ] {
        let e = fails(side, format);
        assert_eq!(
            class(&e),
            ErrorClass::KrishivInvalidFunctionArgument,
            "{side} {format}"
        );
    }
    let e = fails(0, "png").to_string();
    assert!(
        e.contains("`max_side`") && e.contains("between 1 and 65535"),
        "{e}"
    );
}
