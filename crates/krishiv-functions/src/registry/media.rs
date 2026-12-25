// SPDX-License-Identifier: Apache-2.0
//! The analysis signatures of Krishiv's own media functions: `image_metadata`, `audio_metadata` and
//! `video_metadata` give a struct for the bytes of a file, `image_thumbnail` another image file. All are NULL
//! for bytes they cannot read.

use krishiv_common::error::KrishivError;
use krishiv_types::{DataType, StructField, StructType};

use super::defs::{Spec, scalar};
use crate::signature::{ArgType, Arity, CallTypes, InputType, Inputs};

pub(super) fn specs() -> Vec<Spec> {
    let content = Inputs::Expects(vec![InputType::Exact(DataType::Binary)]);
    let mut out = scalar(&["image_metadata"], &content, image_result);
    out.extend(scalar(&["audio_metadata"], &content, audio_result));
    out.extend(scalar(&["video_metadata"], &content, video_result));
    let thumbnail = Inputs::Expects(vec![
        InputType::Exact(DataType::Binary),
        InputType::Exact(DataType::Integer),
        InputType::Exact(DataType::String),
    ]);
    out.extend(scalar(&["image_thumbnail"], &thumbnail, thumbnail_result));
    out
}

/// The argument counts of a media function; `None` for any other name.
pub(super) fn arity(name: &str) -> Option<Arity> {
    match name {
        "image_metadata" | "audio_metadata" | "video_metadata" => Some(Arity::new(
            [false, true, false, false, false, false, false],
            "1",
        )),
        "image_thumbnail" => Some(Arity::new(
            [false, false, true, true, false, false, false],
            "[2, 3]",
        )),
        _ => None,
    }
}

/// A struct of nullable fields.
fn record(fields: &[(&str, DataType)]) -> DataType {
    StructType::new(
        fields
            .iter()
            .map(|(name, t)| StructField::new(*name, t.clone(), true)),
    )
    .into()
}

/// The result of `image_metadata`.
pub(crate) fn image_type() -> DataType {
    record(&[
        ("format", DataType::String),
        ("width", DataType::Integer),
        ("height", DataType::Integer),
        ("bit_depth", DataType::Integer),
        ("has_alpha", DataType::Boolean),
        ("orientation", DataType::Integer),
        ("taken_at", DataType::TimestampNtz),
        ("camera_make", DataType::String),
        ("camera_model", DataType::String),
        ("latitude", DataType::Double),
        ("longitude", DataType::Double),
    ])
}

/// The result of `audio_metadata`.
pub(crate) fn audio_type() -> DataType {
    record(&[
        ("format", DataType::String),
        ("codec", DataType::String),
        ("duration_ms", DataType::Long),
        ("sample_rate", DataType::Integer),
        ("channels", DataType::Integer),
    ])
}

/// The result of `video_metadata`.
pub(crate) fn video_type() -> DataType {
    record(&[
        ("format", DataType::String),
        ("codec", DataType::String),
        ("width", DataType::Integer),
        ("height", DataType::Integer),
        ("duration_ms", DataType::Long),
        ("frame_rate", DataType::Double),
        ("rotation", DataType::Integer),
        ("audio_codec", DataType::String),
    ])
}

fn thumbnail_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(DataType::Binary, true))
}

fn image_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(image_type(), true))
}

fn audio_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(audio_type(), true))
}

fn video_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(video_type(), true))
}
