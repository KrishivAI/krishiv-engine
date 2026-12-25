// SPDX-License-Identifier: Apache-2.0
//! Tests of the media headers: one small file per format, built here box by box, then every cut of it and many
//! damaged copies.

use std::io::Cursor;

use ::image::{DynamicImage, ImageFormat};

use super::*;

// ---- builders ----

/// Joins parts of a file.
fn cat(parts: &[&[u8]]) -> Vec<u8> {
    parts.concat()
}

/// `bytes` at `at` in a block of `len` zeros, for each pair.
fn block(len: usize, fields: &[(usize, &[u8])]) -> Vec<u8> {
    let mut b = vec![0; len];
    for (at, bytes) in fields {
        b[*at..at + bytes.len()].copy_from_slice(bytes);
    }
    b
}

fn len32(n: usize) -> u32 {
    u32::try_from(n).unwrap()
}

/// An MP4 box.
fn mp4_box(kind: &[u8; 4], content: &[u8]) -> Vec<u8> {
    cat(&[&len32(content.len() + 8).to_be_bytes(), kind, content])
}

/// A RIFF chunk with its padding byte.
fn riff(id: &[u8; 4], content: &[u8]) -> Vec<u8> {
    let pad = vec![0; content.len() % 2];
    cat(&[id, &len32(content.len()).to_le_bytes(), content, &pad])
}

/// An AIFF chunk with its padding byte.
fn iff(id: &[u8; 4], content: &[u8]) -> Vec<u8> {
    let pad = vec![0; content.len() % 2];
    cat(&[id, &len32(content.len()).to_be_bytes(), content, &pad])
}

/// A Matroska element with an eight-byte length.
fn element(id: &[u8], content: &[u8]) -> Vec<u8> {
    let len = (1u64 << 56) | content.len() as u64;
    cat(&[id, &len.to_be_bytes(), content])
}

/// One tag of a TIFF directory: tag, type, count, value bytes.
type Tag = (u16, u16, u32, Vec<u8>);

/// A little-endian TIFF directory that starts at `at`, with the long values behind it.
fn directory(at: usize, tags: &[Tag]) -> Vec<u8> {
    let mut head = u16::try_from(tags.len()).unwrap().to_le_bytes().to_vec();
    let mut tail = Vec::new();
    let behind = at + 2 + 12 * tags.len() + 4;
    for (tag, kind, count, value) in tags {
        head.extend(tag.to_le_bytes());
        head.extend(kind.to_le_bytes());
        head.extend(count.to_le_bytes());
        if value.len() <= 4 {
            head.extend(block(4, &[(0, value)]));
        } else {
            head.extend(len32(behind + tail.len()).to_le_bytes());
            tail.extend(value);
        }
    }
    cat(&[&head, &[0; 4], &tail])
}

fn ascii(tag: u16, s: &str) -> Tag {
    let v = cat(&[s.as_bytes(), &[0]]);
    (tag, 2, len32(v.len()), v)
}

fn fractions(tag: u16, parts: [(u32, u32); 3]) -> Tag {
    let v = parts
        .iter()
        .flat_map(|(n, d)| [n.to_le_bytes(), d.to_le_bytes()].concat())
        .collect();
    (tag, 5, 3, v)
}

/// An EXIF block with the camera, the time and a position south and west.
fn exif_block(date: &str, gps: &[Tag]) -> Vec<u8> {
    let main = |camera: usize, position: usize| {
        directory(
            8,
            &[
                ascii(0x10F, "Acme"),
                ascii(0x110, "One Two"),
                (0x112, 3, 1, 6u16.to_le_bytes().to_vec()),
                (0x8769, 4, 1, len32(camera).to_le_bytes().to_vec()),
                (0x8825, 4, 1, len32(position).to_le_bytes().to_vec()),
            ],
        )
    };
    let camera_at = 8 + main(0, 0).len();
    let camera = directory(camera_at, &[ascii(0x9003, date)]);
    let gps_at = camera_at + camera.len();
    cat(&[
        b"II*\0\x08\0\0\0",
        &main(camera_at, gps_at),
        &camera,
        &directory(gps_at, gps),
    ])
}

fn position() -> Vec<Tag> {
    vec![
        ascii(1, "S"),
        fractions(2, [(33, 1), (30, 1), (0, 1)]),
        ascii(3, "W"),
        fractions(4, [(70, 1), (0, 1), (36, 1)]),
    ]
}

const DATE: &str = "2024:02:29 12:34:56";
/// `DATE` as microseconds since 1970.
const DATE_MICROS: i64 = 1_709_210_096_000_000;

fn camera_file() -> Vec<u8> {
    exif_block(DATE, &position())
}

fn assert_camera(e: &Exif) {
    assert_eq!(e.orientation, Some(6));
    assert_eq!(e.taken_at_micros, Some(DATE_MICROS));
    assert_eq!(e.camera_make.as_deref(), Some("Acme"));
    assert_eq!(e.camera_model.as_deref(), Some("One Two"));
    assert_eq!(e.latitude, Some(-33.5));
    assert_eq!(e.longitude, Some(-70.01));
}

/// A 5 × 3 picture written by the `image` crate.
fn encoded(format: ImageFormat, picture: &DynamicImage) -> Vec<u8> {
    let mut out = Cursor::new(Vec::new());
    picture.write_to(&mut out, format).unwrap();
    out.into_inner()
}

fn rgb() -> DynamicImage {
    DynamicImage::new_rgb8(5, 3)
}

/// The PNG of `rgb()` with a chunk put behind its header.
fn png_with(id: &[u8; 4], content: &[u8]) -> Vec<u8> {
    let file = encoded(ImageFormat::Png, &rgb());
    let chunk = cat(&[&len32(content.len()).to_be_bytes(), id, content, &[0; 4]]);
    cat(&[&file[..33], &chunk, &file[33..]])
}

fn jpeg_with_camera() -> Vec<u8> {
    let file = encoded(ImageFormat::Jpeg, &rgb());
    let content = cat(&[b"Exif\0\0", &camera_file()]);
    let len = u16::try_from(content.len() + 2).unwrap().to_be_bytes();
    cat(&[&file[..2], &[0xFF, 0xE1], &len, &content, &file[2..]])
}

fn webp_file(chunks: &[u8]) -> Vec<u8> {
    riff(b"RIFF", &cat(&[b"WEBP", chunks]))
}

/// The extended WebP: 5 × 3 with alpha and a camera's notes.
fn webp_extended() -> Vec<u8> {
    let head = block(10, &[(0, &[0x18]), (4, &[4]), (7, &[2])]);
    webp_file(&cat(&[
        &riff(b"VP8X", &head),
        &riff(b"VP8L", &[0x2F, 0, 0, 0, 0]),
        &riff(b"EXIF", &camera_file()),
    ]))
}

fn mp4_track(kind: &[u8; 4], entry: &[u8], header: &[u8], times: &[u8]) -> Vec<u8> {
    let table = mp4_box(
        b"stbl",
        &cat(&[
            &mp4_box(b"stsd", &cat(&[&[0, 0, 0, 0, 0, 0, 0, 1], entry])),
            &mp4_box(b"stts", times),
        ]),
    );
    // 5 s at 1000 units a second.
    let time = block(
        24,
        &[(12, &1000u32.to_be_bytes()), (16, &5000u32.to_be_bytes())],
    );
    let media = cat(&[
        &mp4_box(b"mdhd", &time),
        &mp4_box(b"hdlr", &block(24, &[(8, kind)])),
        &mp4_box(b"minf", &table),
    ]);
    mp4_box(
        b"trak",
        &cat(&[&mp4_box(b"tkhd", header), &mp4_box(b"mdia", &media)]),
    )
}

/// H.264 of 640 × 360 at 25 frames a second, turned by 90 degrees, with AAC stereo at 44.1 kHz; 5.5 s.
fn mp4_file() -> Vec<u8> {
    let one = 0x0001_0000u32.to_be_bytes();
    let minus = 0xFFFF_0000u32.to_be_bytes();
    // The matrix (0, 1, -1, 0), three numbers a row.
    let turned = block(84, &[(44, &one), (52, &minus)]);
    let video = mp4_box(
        b"avc1",
        &block(
            78,
            &[(24, &640u16.to_be_bytes()), (26, &360u16.to_be_bytes())],
        ),
    );
    let audio = mp4_box(
        b"mp4a",
        &block(
            28,
            &[(16, &2u16.to_be_bytes()), (24, &44_100u16.to_be_bytes())],
        ),
    );
    // 125 frames of 40 units.
    let frames = block(16, &[(7, &[1]), (11, &[125]), (15, &[40])]);
    let movie = block(
        100,
        &[(12, &600u32.to_be_bytes()), (16, &3300u32.to_be_bytes())],
    );
    cat(&[
        &mp4_box(b"ftyp", b"isom\0\0\0\0isom"),
        &mp4_box(b"mdat", &[7; 64]),
        &mp4_box(
            b"moov",
            &cat(&[
                &mp4_box(b"mvhd", &movie),
                &mp4_track(b"vide", &video, &turned, &frames),
                &mp4_track(b"soun", &audio, &block(84, &[]), &block(8, &[])),
            ]),
        ),
    ])
}

/// VP9 of 320 × 240 at 25 frames a second, with Opus stereo at 48 kHz; 2.5 s.
fn mkv_file(doc_type: &[u8]) -> Vec<u8> {
    let info = element(
        &[0x15, 0x49, 0xA9, 0x66],
        &element(&[0x44, 0x89], &2500f64.to_be_bytes()),
    );
    let video = cat(&[
        &element(&[0x83], &[1]),
        &element(&[0x86], b"V_VP9"),
        &element(&[0x23, 0xE3, 0x83], &40_000_000u32.to_be_bytes()),
        &element(
            &[0xE0],
            &cat(&[
                &element(&[0xB0], &320u16.to_be_bytes()),
                &element(&[0xBA], &[240]),
            ]),
        ),
    ]);
    let audio = cat(&[
        &element(&[0x83], &[2]),
        &element(&[0x86], b"A_OPUS"),
        &element(
            &[0xE1],
            &cat(&[
                &element(&[0xB5], &48_000f32.to_be_bytes()),
                &element(&[0x9F], &[2]),
            ]),
        ),
    ]);
    let tracks = element(
        &[0x16, 0x54, 0xAE, 0x6B],
        &cat(&[&element(&[0xAE], &video), &element(&[0xAE], &audio)]),
    );
    cat(&[
        &element(&[0x1A, 0x45, 0xDF, 0xA3], &element(&[0x42, 0x82], doc_type)),
        &element(&[0x18, 0x53, 0x80, 0x67], &cat(&[&info, &tracks])),
    ])
}

/// Motion JPEG of 160 × 120, 50 frames at 25 a second, with PCM mono at 8 kHz.
fn avi_file() -> Vec<u8> {
    let list = |kind: &[u8; 4], content: &[u8]| riff(b"LIST", &cat(&[kind, content]));
    let main = block(
        56,
        &[(0, &40_000u32.to_le_bytes()), (16, &50u32.to_le_bytes())],
    );
    let header = |kind: &[u8; 4], rate: u32, len: u32| {
        block(
            56,
            &[
                (0, kind),
                (20, &1u32.to_le_bytes()),
                (24, &rate.to_le_bytes()),
                (32, &len.to_le_bytes()),
            ],
        )
    };
    // The negative height stores the rows from the top.
    let picture = block(
        40,
        &[
            (4, &160i32.to_le_bytes()),
            (8, &(-120i32).to_le_bytes()),
            (16, b"MJPG"),
        ],
    );
    let sound = block(16, &[(0, &[1]), (2, &[1]), (4, &8000u32.to_le_bytes())]);
    let streams = cat(&[
        &riff(b"avih", &main),
        &list(
            b"strl",
            &cat(&[
                &riff(b"strh", &header(b"vids", 25, 50)),
                &riff(b"strf", &picture),
            ]),
        ),
        &list(
            b"strl",
            &cat(&[
                &riff(b"strh", &header(b"auds", 8000, 16_000)),
                &riff(b"strf", &sound),
            ]),
        ),
    ]);
    riff(b"RIFF", &cat(&[b"AVI ", &list(b"hdrl", &streams)]))
}

fn ogg_page(flags: u8, granule: u64, serial: u32, content: &[u8]) -> Vec<u8> {
    let head = block(
        27,
        &[
            (0, b"OggS"),
            (5, &[flags]),
            (6, &granule.to_le_bytes()),
            (14, &serial.to_le_bytes()),
            (26, &[1]),
        ],
    );
    cat(&[&head, &[u8::try_from(content.len()).unwrap()], content])
}

/// Opus stereo: 3 s behind a pre-skip of 312 samples. The last page has no position.
fn opus_file() -> Vec<u8> {
    let head = block(
        19,
        &[(0, b"OpusHead\x01"), (9, &[2]), (10, &312u16.to_le_bytes())],
    );
    cat(&[
        &ogg_page(2, 0, 7, &head),
        &ogg_page(0, 0, 7, b"OpusTags"),
        &ogg_page(0, 144_312, 7, &[1; 40]),
        &ogg_page(0, u64::MAX, 7, &[1; 40]),
    ])
}

fn vorbis_file() -> Vec<u8> {
    let head = block(
        30,
        &[
            (0, b"\x01vorbis"),
            (11, &[1]),
            (12, &22_050u32.to_le_bytes()),
        ],
    );
    cat(&[&ogg_page(2, 0, 1, &head), &ogg_page(4, 11_025, 1, &[0; 9])])
}

fn wav_file(tag: u16, data: usize) -> Vec<u8> {
    let format = block(
        16,
        &[
            (0, &tag.to_le_bytes()),
            (2, &[2]),
            (4, &8000u32.to_le_bytes()),
            (8, &32_000u32.to_le_bytes()),
        ],
    );
    riff(
        b"RIFF",
        &cat(&[
            b"WAVE",
            &riff(b"fmt ", &format),
            &riff(b"data", &vec![0; data]),
        ]),
    )
}

/// 22,050 frames of mono at 44.1 kHz.
fn aiff_file(form: &[u8; 4], codec: &[u8]) -> Vec<u8> {
    let common = cat(&[
        &1u16.to_be_bytes(),
        &22_050u32.to_be_bytes(),
        &16u16.to_be_bytes(),
        // 44,100 as an 80-bit float.
        &[0x40, 0x0E, 0xAC, 0x44, 0, 0, 0, 0, 0, 0],
        codec,
    ]);
    iff(b"FORM", &cat(&[form, &iff(b"COMM", &common)]))
}

/// 96,000 samples of stereo at 48 kHz; `samples` 0 leaves the length out.
fn flac_file(samples: u64) -> Vec<u8> {
    let packed = (48_000u64 << 44) | (1 << 41) | (15 << 36) | samples;
    let info = block(34, &[(10, &packed.to_be_bytes())]);
    cat(&[b"fLaC", &[0x80, 0, 0, 34], &info])
}

/// An ID3v2 tag with 200 bytes of notes.
fn id3() -> Vec<u8> {
    cat(&[b"ID3\x04\0\0\0\0\x01\x48", &[0; 200]])
}

/// Frames of 417 bytes: MPEG-1 layer 3, 128 kbit/s, 44.1 kHz, stereo.
fn mp3_frames(n: usize) -> Vec<u8> {
    block(417, &[(0, &[0xFF, 0xFB, 0x90, 0])]).repeat(n)
}

/// An MP3 whose first frame counts 100 frames.
fn mp3_counted() -> Vec<u8> {
    let mut file = mp3_frames(3);
    file[36..40].copy_from_slice(b"Xing");
    file[43] = 1;
    file[47] = 100;
    file
}

/// AAC-LC stereo at 44.1 kHz: `n` frames of 100 bytes.
fn aac_file(n: usize) -> Vec<u8> {
    block(100, &[(0, &[0xFF, 0xF1, 0x50, 0x80, 0x0C, 0x80, 0])]).repeat(n)
}

// ---- images ----

#[track_caller]
fn image(file: &[u8]) -> ImageInfo {
    image_info(file).expect("an image")
}

/// Format, width, height, bits, alpha.
type Shape = (&'static str, i32, i32, Option<i32>, bool);

fn shape(i: &ImageInfo) -> Shape {
    (i.format, i.width, i.height, i.bit_depth, i.has_alpha)
}

#[test]
fn files_of_the_image_crate() {
    let cases: [(ImageFormat, DynamicImage, Shape); 8] = [
        (ImageFormat::Png, rgb(), ("png", 5, 3, Some(8), false)),
        (
            ImageFormat::Png,
            DynamicImage::new_rgba16(5, 3),
            ("png", 5, 3, Some(16), true),
        ),
        (
            ImageFormat::Png,
            DynamicImage::new_luma_a8(5, 3),
            ("png", 5, 3, Some(8), true),
        ),
        (ImageFormat::Jpeg, rgb(), ("jpeg", 5, 3, Some(8), false)),
        (ImageFormat::Bmp, rgb(), ("bmp", 5, 3, Some(8), false)),
        (
            ImageFormat::Bmp,
            DynamicImage::new_rgba8(5, 3),
            ("bmp", 5, 3, Some(8), true),
        ),
        (ImageFormat::Tiff, rgb(), ("tiff", 5, 3, Some(8), false)),
        (
            ImageFormat::Tiff,
            DynamicImage::new_luma16(5, 3),
            ("tiff", 5, 3, Some(16), false),
        ),
    ];
    for (format, picture, want) in cases {
        let got = image(&encoded(format, &picture));
        assert_eq!(shape(&got), want);
        assert_eq!(got.exif, Exif::default());
    }
    let gif = image(&encoded(ImageFormat::Gif, &DynamicImage::new_rgba8(5, 3)));
    assert_eq!((gif.format, gif.width, gif.height), ("gif", 5, 3));
    assert!(gif.has_alpha);
}

#[test]
fn a_png_with_a_clear_colour_has_alpha() {
    assert!(image(&png_with(b"tRNS", &[0; 6])).has_alpha);
}

#[test]
fn a_gif_without_a_clear_colour() {
    // Two colours of 4 bits each; a comment, then a graphic control without the flag.
    let file = cat(&[
        b"GIF89a\x07\0\x09\0\xB0\0\0",
        &[0; 6],
        b"\x21\xFE\x02hi\0\x21\xF9\x04\0\0\0\0\0\x2C",
    ]);
    assert_eq!(shape(&image(&file)), ("gif", 7, 9, Some(4), false));
}

#[test]
fn webp_of_the_three_kinds() {
    let lossy = block(10, &[(3, &[0x9D, 1, 0x2A, 5, 0x40, 3, 0])]);
    let file = webp_file(&riff(b"VP8 ", &lossy));
    assert_eq!(shape(&image(&file)), ("webp", 5, 3, Some(8), false));

    let bits: u32 = 4 | (2 << 14) | (1 << 28);
    let lossless = cat(&[&[0x2F], &bits.to_le_bytes()]);
    let file = webp_file(&riff(b"VP8L", &lossless));
    assert_eq!(shape(&image(&file)), ("webp", 5, 3, Some(8), true));

    let got = image(&webp_extended());
    assert_eq!(shape(&got), ("webp", 5, 3, Some(8), true));
    assert_camera(&got.exif);
}

#[test]
fn the_oldest_bmp_header() {
    let file = block(
        26,
        &[
            (0, b"BM"),
            (14, &[12]),
            (18, &[5]),
            (20, &[3]),
            (22, &[1]),
            (24, &[24]),
        ],
    );
    assert_eq!(shape(&image(&file)), ("bmp", 5, 3, Some(8), false));
}

#[test]
fn a_bmp_stored_from_the_top() {
    let file = block(
        54,
        &[
            (0, b"BM"),
            (14, &[40]),
            (18, &[5]),
            (22, &(-3i32).to_le_bytes()),
            (28, &[16]),
        ],
    );
    assert_eq!(shape(&image(&file)), ("bmp", 5, 3, Some(5), false));
}

#[test]
fn the_notes_of_a_camera() {
    assert_camera(&image(&jpeg_with_camera()).exif);
    assert_camera(&image(&png_with(b"eXIf", &camera_file())).exif);
}

#[test]
fn a_date_that_is_none() {
    for date in [
        "0000:00:00 00:00:00",
        "    :  :     :  :  ",
        "2023:02:29 12:00:00",
        "2024:13:01 12:00:00",
        "2024:01:01 24:00:00",
        "2024-01-01 12:00:00",
        "2024",
    ] {
        let (_, e) = exif::read(&exif_block(date, &[])).unwrap();
        assert_eq!(e.taken_at_micros, None, "{date}");
        assert_eq!(e.camera_make.as_deref(), Some("Acme"));
    }
}

#[test]
fn half_a_position_is_none() {
    let mut no_letter = position();
    no_letter.remove(0);
    let mut too_far = position();
    too_far[1] = fractions(2, [(91, 1), (0, 1), (0, 1)]);
    let mut no_degrees = position();
    no_degrees[1] = fractions(2, [(0, 0), (0, 0), (0, 0)]);
    for gps in [no_letter, too_far, no_degrees, position()[..2].to_vec()] {
        let (_, e) = exif::read(&exif_block(DATE, &gps)).unwrap();
        assert_eq!((e.latitude, e.longitude), (None, None));
    }
    // Seconds left out as 0/0 are none.
    let mut no_seconds = position();
    no_seconds[1] = fractions(2, [(33, 1), (30, 1), (0, 0)]);
    let (_, e) = exif::read(&exif_block(DATE, &no_seconds)).unwrap();
    assert_eq!(e.latitude, Some(-33.5));
}

#[test]
fn a_side_of_zero_is_no_image() {
    let mut file = encoded(ImageFormat::Png, &rgb());
    file[16..20].fill(0);
    assert_eq!(image_info(&file), None);
}

// ---- audio and video ----

/// Format, codec, milliseconds, rate, channels.
type Sound<'a> = (
    &'a str,
    Option<&'a str>,
    Option<i64>,
    Option<i32>,
    Option<i32>,
);

#[track_caller]
fn assert_audio(file: &[u8], want: Sound<'_>) {
    let a = audio_info(file).expect("audio");
    let got = (
        a.format,
        a.codec.as_deref(),
        a.duration_ms,
        a.sample_rate,
        a.channels,
    );
    assert_eq!(got, want);
}

#[test]
fn an_mp4() {
    let file = mp4_file();
    let v = video_info(&file).unwrap();
    assert_eq!((v.format, v.codec.as_deref()), ("mp4", Some("h264")));
    assert_eq!((v.width, v.height), (Some(640), Some(360)));
    assert_eq!((v.duration_ms, v.frame_rate), (Some(5500), Some(25.0)));
    assert_eq!(
        (v.rotation, v.audio_codec.as_deref()),
        (Some(90), Some("aac"))
    );
    assert_audio(
        &file,
        ("mp4", Some("aac"), Some(5000), Some(44_100), Some(2)),
    );
}

#[test]
fn matroska_and_webm() {
    for (doc_type, format) in [(&b"matroska"[..], "matroska"), (b"webm", "webm")] {
        let file = mkv_file(doc_type);
        let v = video_info(&file).unwrap();
        assert_eq!((v.format, v.codec.as_deref()), (format, Some("vp9")));
        assert_eq!((v.width, v.height), (Some(320), Some(240)));
        assert_eq!((v.duration_ms, v.frame_rate), (Some(2500), Some(25.0)));
        assert_eq!(v.audio_codec.as_deref(), Some("opus"));
        assert_audio(
            &file,
            (format, Some("opus"), Some(2500), Some(48_000), Some(2)),
        );
    }
}

#[test]
fn an_avi() {
    let file = avi_file();
    let v = video_info(&file).unwrap();
    assert_eq!((v.format, v.codec.as_deref()), ("avi", Some("mjpeg")));
    assert_eq!((v.width, v.height), (Some(160), Some(120)));
    assert_eq!((v.duration_ms, v.frame_rate), (Some(2000), Some(25.0)));
    assert_eq!(v.audio_codec.as_deref(), Some("pcm"));
    assert_audio(&file, ("avi", Some("pcm"), Some(2000), Some(8000), Some(1)));
}

#[test]
fn ogg_files() {
    assert_audio(
        &opus_file(),
        ("ogg", Some("opus"), Some(3000), Some(48_000), Some(2)),
    );
    assert_audio(
        &vorbis_file(),
        ("ogg", Some("vorbis"), Some(500), Some(22_050), Some(1)),
    );
    // No picture in it.
    assert_eq!(video_info(&opus_file()), None);
}

#[test]
fn wav_files() {
    assert_audio(
        &wav_file(1, 16_000),
        ("wav", Some("pcm"), Some(500), Some(8000), Some(2)),
    );
    // A cut file is as long as what is there.
    let cut = &wav_file(1, 16_000)[..44 + 8000];
    assert_audio(cut, ("wav", Some("pcm"), Some(250), Some(8000), Some(2)));
}

#[test]
fn aiff_files() {
    let want = |format, codec| (format, Some(codec), Some(500), Some(44_100), Some(1));
    assert_audio(&aiff_file(b"AIFF", b""), want("aiff", "pcm"));
    assert_audio(&aiff_file(b"AIFC", b"ulaw\0\0"), want("aiff", "mulaw"));
}

#[test]
fn flac_files() {
    assert_audio(
        &flac_file(96_000),
        ("flac", Some("flac"), Some(2000), Some(48_000), Some(2)),
    );
    assert_audio(
        &flac_file(0),
        ("flac", Some("flac"), None, Some(48_000), Some(2)),
    );
    let tagged = cat(&[&id3(), &flac_file(96_000)]);
    assert_audio(
        &tagged,
        ("flac", Some("flac"), Some(2000), Some(48_000), Some(2)),
    );
}

#[test]
fn mp3_files() {
    // 100 frames of 1152 samples.
    assert_audio(
        &mp3_counted(),
        ("mp3", Some("mp3"), Some(2612), Some(44_100), Some(2)),
    );
    // No count: 100 × 417 bytes at 16,000 bytes a second, with or without the notes around them.
    let plain = mp3_frames(100);
    let want = ("mp3", Some("mp3"), Some(2606), Some(44_100), Some(2));
    assert_audio(&plain, want);
    let old_tag = block(128, &[(0, b"TAG")]);
    assert_audio(&cat(&[&id3(), &plain, &old_tag]), want);
}

#[test]
fn aac_files() {
    // 43 blocks of 1024 samples.
    assert_audio(
        &aac_file(43),
        ("aac", Some("aac"), Some(998), Some(44_100), Some(2)),
    );
}

// ---- bad files ----

fn samples() -> Vec<Vec<u8>> {
    vec![
        encoded(ImageFormat::Png, &rgb()),
        png_with(b"eXIf", &camera_file()),
        jpeg_with_camera(),
        encoded(ImageFormat::Gif, &DynamicImage::new_rgba8(5, 3)),
        encoded(ImageFormat::Bmp, &rgb()),
        encoded(ImageFormat::Tiff, &rgb()),
        camera_file(),
        webp_extended(),
        mp4_file(),
        mkv_file(b"webm"),
        avi_file(),
        opus_file(),
        vorbis_file(),
        wav_file(1, 64),
        aiff_file(b"AIFC", b"ulaw\0\0"),
        flac_file(96_000),
        mp3_counted(),
        aac_file(3),
    ]
}

fn read_all(file: &[u8]) -> (Option<ImageInfo>, Option<AudioInfo>, Option<VideoInfo>) {
    (image_info(file), audio_info(file), video_info(file))
}

#[test]
fn other_bytes_are_none() {
    for file in [
        &b""[..],
        b"R",
        b"RIFF",
        b"hello, this is no media file",
        &[0; 4096],
        &[0xFF; 4096],
    ] {
        assert_eq!(read_all(file), (None, None, None));
    }
}

#[test]
fn every_cut_ends() {
    for file in samples() {
        for n in 0..file.len() {
            let _ = read_all(&file[..n]);
        }
    }
}

#[test]
fn damaged_files_end() {
    // A fixed sequence, so a failure repeats.
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next = |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state % below as u64).unwrap()
    };
    for file in samples() {
        // Each byte at its extremes, then several bytes at once.
        for at in 0..file.len() {
            for value in [0, 1, 0x7F, 0x80, 0xFF] {
                let mut bad = file.clone();
                bad[at] = value;
                let _ = read_all(&bad);
            }
        }
        for _ in 0..500 {
            let mut bad = file.clone();
            for _ in 0..=next(6) {
                let at = next(bad.len());
                bad[at] = u8::try_from(next(256)).unwrap();
            }
            let _ = read_all(&bad);
        }
    }
}
