// SPDX-License-Identifier: Apache-2.0
//! The background `Full` check over the SlateDB state backend (S0 §5.4 step 3a).

use krishiv_state::{SlateDbBackend, StateSnapshot};

use super::{FullCheckFiles, StateFile, VerifyError};

impl FullCheckFiles for SlateDbBackend {
    async fn files(&self, snapshot: &StateSnapshot) -> Result<Vec<StateFile>, VerifyError> {
        let files = self.files_of(snapshot).await?;
        Ok(files
            .into_iter()
            .map(|(name, size)| StateFile { name, size })
            .collect())
    }

    async fn read_file(&self, file: &StateFile) -> Result<(), VerifyError> {
        self.verify_file(&file.name).await
    }
}
