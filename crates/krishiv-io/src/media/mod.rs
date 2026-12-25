// SPDX-License-Identifier: Apache-2.0
//! What a media file's headers say about it: the readers behind `image_metadata`, `audio_metadata` and
//! `video_metadata`.
//!
//! The bytes are not trusted. Every reader is bounded by the slice it is given: it follows a length only inside
//! the file, takes time linear in the file, and holds nothing that grows with it (a text is cut at
//! [`MAX_TEXT`]). No pixel and no sample is decoded. A file that no reader understands is `None`, never an error.

mod audio;
mod avi;
mod bytes;
mod exif;
mod image;
mod mkv;
mod mp4;
mod ogg;
#[cfg(test)]
mod tests;

pub use self::exif::Exif;
pub use self::image::{ImageInfo, image_info};

/// The longest text taken from a header (a camera's name, a codec id), in bytes.
pub const MAX_TEXT: usize = 256;

/// What the headers of an audio file say, or those of the audio track of a video file.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AudioInfo {
    /// The container: `wav`, `aiff`, `flac`, `mp3`, `aac`, `ogg`, `mp4`, `matroska`, `webm` or `avi`.
    pub format: &'static str,
    /// The codec, such as `pcm`, `mp3`, `aac`, `opus`; the file's own id for one without a common name.
    pub codec: Option<String>,
    /// The length in milliseconds. Estimated for an MP3 without a frame count.
    pub duration_ms: Option<i64>,
    /// Samples a second.
    pub sample_rate: Option<i32>,
    /// Channels.
    pub channels: Option<i32>,
}

/// What the headers of a video file say.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct VideoInfo {
    /// The container: `mp4`, `matroska`, `webm`, `avi` or `ogg`.
    pub format: &'static str,
    /// The video codec, such as `h264`, `hevc`, `av1`, `vp9`; the file's own id for one without a common name.
    pub codec: Option<String>,
    /// The coded width in pixels, before any rotation.
    pub width: Option<i32>,
    /// The coded height in pixels, before any rotation.
    pub height: Option<i32>,
    /// The length in milliseconds.
    pub duration_ms: Option<i64>,
    /// Frames a second, on average.
    pub frame_rate: Option<f64>,
    /// Degrees to turn the picture clockwise for display: 0, 90, 180 or 270.
    pub rotation: Option<i32>,
    /// The codec of the first audio track; `None` when there is none.
    pub audio_codec: Option<String>,
}

/// One track of a container.
#[derive(Debug, Clone, Default, PartialEq)]
struct Track {
    codec: Option<String>,
    duration_ms: Option<i64>,
    width: Option<i32>,
    height: Option<i32>,
    frame_rate: Option<f64>,
    rotation: Option<i32>,
    sample_rate: Option<i32>,
    channels: Option<i32>,
}

/// A container file: its first video and its first audio track. Others are passed over, so the memory held does
/// not depend on how many the file has.
#[derive(Debug, Clone, Default, PartialEq)]
struct Container {
    format: &'static str,
    duration_ms: Option<i64>,
    video: Option<Track>,
    audio: Option<Track>,
}

/// Reads a file that can hold both kinds of track.
fn container(file: &[u8]) -> Option<Container> {
    mp4::read(file)
        .or_else(|| mkv::read(file))
        .or_else(|| avi::read(file))
        .or_else(|| ogg::read(file))
}

/// What the headers of an audio file say; also of a container file with an audio track.
#[must_use]
pub fn audio_info(file: &[u8]) -> Option<AudioInfo> {
    let (format, track) = match container(file) {
        Some(c) => {
            let mut t = c.audio?;
            t.duration_ms = t.duration_ms.or(c.duration_ms);
            (c.format, t)
        }
        None => audio::read(file)?,
    };
    Some(AudioInfo {
        format,
        codec: track.codec,
        duration_ms: track.duration_ms,
        sample_rate: track.sample_rate,
        channels: track.channels,
    })
}

/// What the headers of a video file say. A container without a video track is `None`.
#[must_use]
pub fn video_info(file: &[u8]) -> Option<VideoInfo> {
    let c = container(file)?;
    let video = c.video?;
    Some(VideoInfo {
        format: c.format,
        codec: video.codec,
        width: video.width,
        height: video.height,
        duration_ms: c.duration_ms.or(video.duration_ms),
        frame_rate: video.frame_rate,
        rotation: video.rotation,
        audio_codec: c.audio.and_then(|a| a.codec),
    })
}
