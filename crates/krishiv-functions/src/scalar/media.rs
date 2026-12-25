// SPDX-License-Identifier: Apache-2.0
//! `image_metadata`, `audio_metadata` and `video_metadata`: what a file's own headers say, read by
//! `krishiv_io::media` without decoding a pixel or a sample. A NULL file, bytes of another kind and a
//! damaged file are NULL; a fact the file does not state is a NULL field. `image_thumbnail` decodes the image
//! and writes a smaller one.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, StringViewBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::{Array as _, ArrayRef, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::DataType;
use krishiv_common::error::{KrishivError, KrishivInvalidFunctionArgument, UnableToAcquireMemory};
use krishiv_io::media::{AudioInfo, ImageInfo, VideoInfo, audio_info, image_info, video_info};
use krishiv_io::{MAX_THUMBNAIL_SIDE, ThumbnailFormat, Thumbnailer};

use super::args::{Inputs, internal, is_binary, is_string};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};
use crate::registry::media::{audio_type, image_type, video_type};

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &[
    "image_metadata",
    "image_thumbnail",
    "audio_metadata",
    "video_metadata",
];

/// Binds a media function.
pub(super) fn bind(name: &str, args: &[BindArg], _opts: &BindOptions) -> FamilyResult {
    let listed = listed(NAMES, name)?;
    let fits = match (listed, args) {
        ("image_thumbnail", [content, side, format @ ..]) => {
            is_binary(&content.data_type())
                && side.data_type() == DataType::Int32
                && (format.is_empty() || matches!(format, [f] if is_string(&f.data_type())))
        }
        ("image_thumbnail", _) => false,
        (_, [content]) => is_binary(&content.data_type()),
        _ => false,
    };
    if !fits {
        return Some((listed, Err(bad_types(listed, args))));
    }
    let binding = match listed {
        "image_metadata" => Binding::new(image_type().to_arrow(), image_metadata),
        "image_thumbnail" => Binding::new(DataType::Binary, image_thumbnail),
        "audio_metadata" => Binding::new(audio_type().to_arrow(), audio_metadata),
        _ => Binding::new(video_type().to_arrow(), video_metadata),
    };
    Some((listed, Ok(binding)))
}

/// The file of every row, read by `read`.
fn read_rows<T>(
    x: &Inputs<'_>,
    read: fn(&[u8]) -> Option<T>,
) -> Result<Vec<Option<T>>, KrishivError> {
    let files = x.binaries(0)?;
    Ok(files.iter().map(|f| f.and_then(read)).collect())
}

/// The struct column of `rows` with the fields' columns in the order of `result`.
fn structs<T>(
    result: &krishiv_types::DataType,
    rows: &[Option<T>],
    columns: Vec<ArrayRef>,
) -> Result<ArrayRef, KrishivError> {
    let DataType::Struct(fields) = result.to_arrow() else {
        return Err(internal("a media result is not a struct".to_owned()));
    };
    let valid = NullBuffer::from_iter(rows.iter().map(Option::is_some));
    StructArray::try_new(fields, columns, Some(valid))
        .map(|a| Arc::new(a) as ArrayRef)
        .map_err(|e| internal(e.to_string()))
}

/// One field of every row through its builder; a NULL row has a NULL field.
macro_rules! field {
    ($rows:expr, $builder:ty, |$row:ident| $value:expr) => {{
        let mut b = <$builder>::new();
        for row in $rows {
            b.append_option(row.as_ref().and_then(|$row| $value));
        }
        Arc::new(b.finish()) as ArrayRef
    }};
}

fn image_metadata(x: &Inputs<'_>) -> Result<ArrayRef, KrishivError> {
    let rows: Vec<Option<ImageInfo>> = read_rows(x, image_info)?;
    let columns = vec![
        field!(&rows, StringViewBuilder, |i| Some(i.format)),
        field!(&rows, Int32Builder, |i| Some(i.width)),
        field!(&rows, Int32Builder, |i| Some(i.height)),
        field!(&rows, Int32Builder, |i| i.bit_depth),
        field!(&rows, BooleanBuilder, |i| Some(i.has_alpha)),
        field!(&rows, Int32Builder, |i| i.exif.orientation),
        field!(&rows, TimestampMicrosecondBuilder, |i| i
            .exif
            .taken_at_micros),
        field!(&rows, StringViewBuilder, |i| i.exif.camera_make.as_deref()),
        field!(&rows, StringViewBuilder, |i| i.exif.camera_model.as_deref()),
        field!(&rows, Float64Builder, |i| i.exif.latitude),
        field!(&rows, Float64Builder, |i| i.exif.longitude),
    ];
    structs(&image_type(), &rows, columns)
}

/// The error for a `value` of `parameter` that `image_thumbnail` does not take.
fn invalid(parameter: &str, value: String, reason: String) -> KrishivError {
    KrishivInvalidFunctionArgument {
        value,
        parameter: parameter.to_owned(),
        function_name: "`image_thumbnail`".to_owned(),
        reason,
    }
    .into()
}

/// `image_thumbnail(content, max_side[, format])`.
fn image_thumbnail(x: &Inputs<'_>) -> Result<ArrayRef, KrishivError> {
    let files = x.binaries(0)?;
    let sides = x.int(1)?;
    let formats = if x.arity() > 2 { Some(x.str(2)?) } else { None };
    let mut out = BinaryBuilder::new();
    let mut total = 0usize;
    // Dropped after the column is built: its reservation covers the bytes until then.
    let mut maker = Thumbnailer::new();
    for row in 0..x.rows() {
        let side = sides.get(row);
        let format = match &formats {
            Some(f) => f.get(row),
            None => Some("jpeg"),
        };
        let (true, Some(side), Some(format)) = (files.is_valid(row), side, format) else {
            out.append_null();
            continue;
        };
        let max_side = u32::try_from(side)
            .ok()
            .filter(|s| (1..=MAX_THUMBNAIL_SIDE).contains(s))
            .ok_or_else(|| {
                let reason = format!("it must be between 1 and {MAX_THUMBNAIL_SIDE}");
                invalid("`max_side`", side.to_string(), reason)
            })?;
        let format = ThumbnailFormat::parse(format).ok_or_else(|| {
            let reason = "it must be 'jpeg' or 'png'".to_owned();
            invalid("`format`", format!("'{format}'"), reason)
        })?;
        let Some(small) = maker.thumbnail(files.value(row), max_side, format)? else {
            out.append_null();
            continue;
        };
        // The column's offsets are 32-bit.
        total = total.saturating_add(small.len());
        if i32::try_from(total).is_err() {
            return Err(UnableToAcquireMemory {
                requested_bytes: total.to_string(),
                received_bytes: "0".to_owned(),
            }
            .into());
        }
        out.append_value(&small);
    }
    Ok(Arc::new(out.finish()) as ArrayRef)
}

fn audio_metadata(x: &Inputs<'_>) -> Result<ArrayRef, KrishivError> {
    let rows: Vec<Option<AudioInfo>> = read_rows(x, audio_info)?;
    let columns = vec![
        field!(&rows, StringViewBuilder, |a| Some(a.format)),
        field!(&rows, StringViewBuilder, |a| a.codec.as_deref()),
        field!(&rows, Int64Builder, |a| a.duration_ms),
        field!(&rows, Int32Builder, |a| a.sample_rate),
        field!(&rows, Int32Builder, |a| a.channels),
    ];
    structs(&audio_type(), &rows, columns)
}

fn video_metadata(x: &Inputs<'_>) -> Result<ArrayRef, KrishivError> {
    let rows: Vec<Option<VideoInfo>> = read_rows(x, video_info)?;
    let columns = vec![
        field!(&rows, StringViewBuilder, |v| Some(v.format)),
        field!(&rows, StringViewBuilder, |v| v.codec.as_deref()),
        field!(&rows, Int32Builder, |v| v.width),
        field!(&rows, Int32Builder, |v| v.height),
        field!(&rows, Int64Builder, |v| v.duration_ms),
        field!(&rows, Float64Builder, |v| v.frame_rate),
        field!(&rows, Int32Builder, |v| v.rotation),
        field!(&rows, StringViewBuilder, |v| v.audio_codec.as_deref()),
    ];
    structs(&video_type(), &rows, columns)
}
