// SPDX-License-Identifier: Apache-2.0
//! The functions of Krishiv's own that Spark does not have, with their documentation in the form of
//! Spark's (`spark-function-docs.jsonl`). `DESCRIBE FUNCTION`, the SQL reference and the module a
//! function goes to in the generated Rust and JavaScript surfaces all read this one table.

/// The documentation of one function of Krishiv's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct KrishivFunctionDoc {
    /// The SQL name, lower case.
    pub name: &'static str,
    /// The documentation group, one of Spark's (`string_funcs`).
    pub group: &'static str,
    /// `signature - description`, as Spark writes its usage text.
    pub usage: &'static str,
    /// The examples: each statement on a `> ` line, its result on the lines after it.
    pub examples: &'static str,
}

/// Every function of Krishiv's own, sorted by name.
const DOCS: &[KrishivFunctionDoc] = &[
    KrishivFunctionDoc {
        name: "audio_metadata",
        group: "misc_funcs",
        usage: "audio_metadata(content) - Returns what the headers of the audio file `content` say, as a \
                struct of `format`, `codec`, `duration_ms`, `sample_rate` and `channels`. No sample is \
                decoded. A field the file does not state is NULL, and so is the whole result for a NULL, \
                damaged or other file.",
        examples: r#"
    Examples:
      > SELECT audio_metadata(X'52494646641F000057415645666D74201000000001000100401F0000401F00000100080064617461401F0000').sample_rate;
       8000
  "#,
    },
    KrishivFunctionDoc {
        name: "image_metadata",
        group: "misc_funcs",
        usage: "image_metadata(content) - Returns what the headers of the image file `content` say, as a \
                struct of `format`, `width`, `height`, `bit_depth`, `has_alpha`, `orientation`, `taken_at`, \
                `camera_make`, `camera_model`, `latitude` and `longitude`. No pixel is decoded; the last six \
                come from the file's EXIF data. A field the file does not state is NULL, and so is the \
                whole result for a NULL, damaged or other file.",
        examples: r#"
    Examples:
      > SELECT image_metadata(X'474946383961020003000000003B').height;
       3
  "#,
    },
    KrishivFunctionDoc {
        name: "image_thumbnail",
        group: "misc_funcs",
        usage: "image_thumbnail(content, max_side[, format]) - Returns the image file `content` scaled down so \
                that its longer side is at most `max_side` pixels (1 to 65535), as a file of `format`: `jpeg` \
                (the default; `jpg` is the same) or `png`. The aspect ratio is kept, the EXIF orientation is \
                applied, and a smaller image keeps its size. Transparent parts become white in a JPEG. PNG, \
                JPEG, GIF (its first frame), BMP, TIFF and WBMP files are read. The result is NULL for a NULL \
                argument, a damaged or other file (WebP too) and an image of more than 67108864 pixels.",
        examples: r#"
    Examples:
      > SELECT image_metadata(image_thumbnail(X'00000801FF', 4, 'png')).width;
       4
  "#,
    },
    KrishivFunctionDoc {
        name: "video_metadata",
        group: "misc_funcs",
        usage: "video_metadata(content) - Returns what the headers of the video file `content` say, as a \
                struct of `format`, `codec`, `width`, `height`, `duration_ms`, `frame_rate`, `rotation` and \
                `audio_codec`. No frame is decoded. A field the file does not state is NULL, and so is the \
                whole result for a NULL or damaged file and a file with no video.",
        examples: r#"
    Examples:
      > SELECT video_metadata(X'00') IS NULL;
       true
  "#,
    },
];

/// The documentation of every function of Krishiv's own, sorted by name.
#[must_use]
pub fn krishiv_function_docs() -> &'static [KrishivFunctionDoc] {
    DOCS
}
