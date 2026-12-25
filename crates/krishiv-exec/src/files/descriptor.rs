// SPDX-License-Identifier: Apache-2.0
//! The read of a protobuf descriptor file named by path (`from_protobuf`, `to_protobuf`).

use krishiv_common::error::{
    CannotParseProtobufDescriptor, KrishivError, ProtobufDescriptorFileNotFound,
};
use krishiv_common::secret::OptionValue;
use krishiv_io::SmallFile;
use krishiv_io::protobuf::DescriptorSet;

use super::FileReads;

impl FileReads {
    /// Whether the local store opens only files beneath the allowed roots
    /// (`krishiv.io.local.allowedRoots`): a descriptor file is then read through it.
    #[must_use]
    pub fn with_confined_local(mut self, confined: bool) -> Self {
        self.confined_local = confined;
        self
    }

    /// The bytes of the descriptor file at `qualified`, the path the access policy allowed;
    /// `path` is the path as written, for the error. Only a local file is read.
    pub(super) async fn descriptor(
        &self,
        path: &str,
        qualified: &OptionValue,
    ) -> Result<Vec<u8>, KrishivError> {
        let missing = || {
            KrishivError::from(ProtobufDescriptorFileNotFound {
                file_path: path.to_owned(),
            })
        };
        let text = match qualified.as_plain() {
            Some(text) if text.starts_with("file:") || !text.contains("://") => text,
            _ => return Err(missing()),
        };
        if !self.confined_local {
            return DescriptorSet::read_file(path, text);
        }
        let at = self.paths.locate(text)?;
        let read = self
            .io
            .small_file(&at.store, &at.path, DescriptorSet::MAX_BYTES)
            .await?;
        match read {
            SmallFile::Bytes(bytes) => Ok(bytes.to_vec()),
            SmallFile::Missing => Err(missing()),
            SmallFile::Unreadable => Err(CannotParseProtobufDescriptor {}.into()),
        }
    }
}
