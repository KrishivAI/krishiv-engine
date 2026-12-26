// SPDX-License-Identifier: Apache-2.0
//! The batches a provider gets. Their `Debug` shows sizes, never the text of a row.

use std::fmt;
use std::sync::Arc;

use crate::ModelRef;

/// Settings of a completion that are the same for every row of a batch.
#[derive(Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct CompleteParams {
    /// The instruction sent before each prompt.
    pub system: Option<String>,
    /// The most tokens of one answer.
    pub max_tokens: Option<u32>,
    /// The sampling temperature.
    pub temperature: Option<f64>,
    /// The JSON schema an answer must follow, as JSON text.
    pub json_schema: Option<String>,
}

impl fmt::Debug for CompleteParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompleteParams")
            .field("system_bytes", &self.system.as_ref().map(String::len))
            .field("max_tokens", &self.max_tokens)
            .field("temperature", &self.temperature)
            .field(
                "json_schema_bytes",
                &self.json_schema.as_ref().map(String::len),
            )
            .finish()
    }
}

/// The type of a file sent with a prompt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum FileKind {
    /// A PNG image.
    Png,
    /// A JPEG image.
    Jpeg,
    /// A GIF image.
    Gif,
    /// A WebP image.
    Webp,
}

impl FileKind {
    /// The type the first bytes of `data` show, or `None` when it is none of them. A file name is
    /// never asked.
    #[must_use]
    pub fn detect(data: &[u8]) -> Option<Self> {
        if data.starts_with(b"\x89PNG\r\n\x1a\n") {
            Some(Self::Png)
        } else if data.starts_with(&[0xff, 0xd8, 0xff]) {
            Some(Self::Jpeg)
        } else if data.starts_with(b"GIF87a") || data.starts_with(b"GIF89a") {
            Some(Self::Gif)
        } else if data.starts_with(b"RIFF") && data.get(8..12) == Some(b"WEBP".as_slice()) {
            Some(Self::Webp)
        } else {
            None
        }
    }

    /// The media type, such as `image/png`.
    #[must_use]
    pub fn media_type(self) -> &'static str {
        match self {
            Self::Png => "image/png",
            Self::Jpeg => "image/jpeg",
            Self::Gif => "image/gif",
            Self::Webp => "image/webp",
        }
    }
}

/// A file sent with a prompt. A clone shares the bytes.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct InputFile {
    kind: FileKind,
    data: Arc<[u8]>,
}

impl InputFile {
    /// The file with the bytes `data`, or `None` when [`FileKind::detect`] does not know them.
    #[must_use]
    pub fn new(data: impl Into<Arc<[u8]>>) -> Option<Self> {
        let data = data.into();
        FileKind::detect(&data).map(|kind| Self { kind, data })
    }

    /// The type of the file.
    #[must_use]
    pub fn kind(&self) -> FileKind {
        self.kind
    }

    /// The bytes of the file.
    #[must_use]
    pub fn data(&self) -> &[u8] {
        &self.data
    }
}

impl fmt::Debug for InputFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InputFile")
            .field("kind", &self.kind)
            .field("bytes", &self.data.len())
            .finish()
    }
}

/// Prompts to complete, one per row.
#[derive(Clone, PartialEq)]
#[non_exhaustive]
pub struct CompleteBatch {
    /// The model to call.
    pub model: ModelRef,
    /// The prompts.
    pub prompts: Vec<String>,
    /// The settings for all prompts.
    pub params: CompleteParams,
    /// The files of each prompt, in the order of the prompts; empty when no prompt has one. Only
    /// a model with [`Capabilities::images`](crate::Capabilities::images) may get any.
    pub files: Vec<Vec<InputFile>>,
}

impl CompleteBatch {
    /// A batch of `prompts` for `model`.
    #[must_use]
    pub fn new(model: ModelRef, prompts: Vec<String>, params: CompleteParams) -> Self {
        Self {
            model,
            prompts,
            params,
            files: Vec::new(),
        }
    }

    /// The same batch with `files`, one list for each prompt.
    #[must_use]
    pub fn with_files(mut self, files: Vec<Vec<InputFile>>) -> Self {
        self.files = files;
        self
    }
}

impl fmt::Debug for CompleteBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompleteBatch")
            .field("model", &self.model)
            .field("rows", &self.prompts.len())
            .field("bytes", &bytes(&self.prompts))
            .field("files", &self.files.iter().map(Vec::len).sum::<usize>())
            .field(
                "file_bytes",
                &self
                    .files
                    .iter()
                    .flatten()
                    .map(|file| file.data.len())
                    .sum::<usize>(),
            )
            .field("params", &self.params)
            .finish()
    }
}

/// Texts to embed, one per row.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EmbedBatch {
    /// The model to call.
    pub model: ModelRef,
    /// The texts.
    pub texts: Vec<String>,
}

impl EmbedBatch {
    /// A batch of `texts` for `model`.
    #[must_use]
    pub fn new(model: ModelRef, texts: Vec<String>) -> Self {
        Self { model, texts }
    }
}

impl fmt::Debug for EmbedBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EmbedBatch")
            .field("model", &self.model)
            .field("rows", &self.texts.len())
            .field("bytes", &bytes(&self.texts))
            .finish()
    }
}

/// Texts to count the tokens of, one per row.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TokenBatch {
    /// The model whose tokens are counted.
    pub model: ModelRef,
    /// The texts.
    pub texts: Vec<String>,
}

impl TokenBatch {
    /// A batch of `texts` for `model`.
    #[must_use]
    pub fn new(model: ModelRef, texts: Vec<String>) -> Self {
        Self { model, texts }
    }
}

impl fmt::Debug for TokenBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenBatch")
            .field("model", &self.model)
            .field("rows", &self.texts.len())
            .field("bytes", &bytes(&self.texts))
            .finish()
    }
}

fn bytes(rows: &[String]) -> usize {
    rows.iter().map(String::len).sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_shows_sizes_and_no_text() {
        let model = || ModelRef::new("m", "model-1");
        let rows = || vec!["private".to_owned(), "é".to_owned()];
        let params = CompleteParams {
            system: Some("private".to_owned()),
            json_schema: Some("private".to_owned()),
            ..CompleteParams::default()
        };
        for shown in [
            format!("{:?}", CompleteBatch::new(model(), rows(), params)),
            format!("{:?}", EmbedBatch::new(model(), rows())),
            format!("{:?}", TokenBatch::new(model(), rows())),
        ] {
            assert!(!shown.contains("private"), "{shown}");
            assert!(shown.contains("rows: 2, bytes: 9"), "{shown}");
        }
    }

    #[test]
    fn a_file_is_known_by_its_first_bytes() {
        for (data, media_type) in [
            (&b"\x89PNG\r\n\x1a\nx"[..], "image/png"),
            (&[0xff, 0xd8, 0xff, 0xe0], "image/jpeg"),
            (b"GIF87a", "image/gif"),
            (b"GIF89a", "image/gif"),
            (b"RIFF\0\0\0\0WEBP", "image/webp"),
        ] {
            let file = InputFile::new(data).expect("a known type");
            assert_eq!(file.kind().media_type(), media_type);
            assert_eq!(file.data(), data);
        }
        for data in [
            &b""[..],
            b"https://example.com/a.png",
            b"\x89PNG",
            &[0xff, 0xd8],
            b"RIFF\0\0\0\0WAVE",
            b"%PDF-1.7",
        ] {
            assert_eq!(InputFile::new(data), None, "{data:?}");
        }
    }

    #[test]
    fn debug_of_files_shows_count_and_size() {
        let file = InputFile::new(&b"GIF89aprivate"[..]).expect("a GIF");
        let batch = CompleteBatch::new(
            ModelRef::new("m", "model-1"),
            vec!["a".to_owned(), "b".to_owned()],
            CompleteParams::default(),
        )
        .with_files(vec![vec![file.clone(), file.clone()], Vec::new()]);
        let shown = format!("{batch:?} {file:?}");
        assert!(shown.contains("files: 2, file_bytes: 26"), "{shown}");
        assert!(shown.contains("kind: Gif, bytes: 13"), "{shown}");
        assert!(!shown.contains("private"), "{shown}");
    }
}
