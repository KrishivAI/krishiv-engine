// SPDX-License-Identifier: Apache-2.0
//! The keys a write to an encrypted table (v3, `encryption.key-id`) uses.
//!
//! - [`FileKeys`]: a new key and AAD prefix for each file. It comes from the
//!   table's metadata alone, so the code that writes a manifest decides by
//!   itself that it must be encrypted and can never leave a plain one behind.
//!   A data or delete file's key goes, in plain, into its manifest entry, and a
//!   manifest's into the manifest list: both are encrypted themselves.
//! - [`TableKeys`]: the keys of manifest lists. Each is wrapped by a key
//!   encryption key (KEK) of the table, and a KEK by the table's master key,
//!   which only the key service holds. Both wrapped keys are entries of
//!   `metadata.json`, added in the commit that adds the snapshot, never before
//!   it: a list whose key no metadata records cannot be read by anyone.
//!
//! One write makes at most one KEK: a retry on a base that lacks it uses it
//! again. When two writers make one each, both are kept, and each list names
//! the one its key is wrapped with.
//!
//! No error here carries the text of a key service's or a decoder's error,
//! which may quote what it was given.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use iceberg::TableUpdate;
use iceberg::encryption::{
    AesKeySize, EncryptedOutputFile, EncryptionManager, KeyManagementClient, SecureKey,
    StandardKeyMetadata,
};
use iceberg::io::{FileIO, OutputFile};
use iceberg::spec::{
    DataFile, EncryptedKey, FormatVersion, Snapshot, TableMetadata, TableProperties,
};
use krishiv_common::error::KrishivError;

use super::encrypted_file::decryption_failed;
use super::metadata_tables::{internal, unsupported};
use super::storage::from_iceberg;
use crate::plan::{KeyMetadata, TableSnapshot, VersionSpec};

/// The kind of file named in errors about a manifest list.
const LIST: &str = "manifest list";

/// Refuses `action` ("appending to", ...) on an encrypted table, before anything
/// is written. A table that lost its key id but has keys is encrypted too.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` naming `action`.
pub(crate) fn refuse_encrypted(metadata: &TableMetadata, action: &str) -> Result<(), KrishivError> {
    let named = metadata
        .properties()
        .contains_key(TableProperties::PROPERTY_ENCRYPTION_KEY_ID);
    if named || metadata.encryption_keys_iter().next().is_some() {
        return Err(unsupported(format!("{action} an encrypted Iceberg table")));
    }
    Ok(())
}

/// Refuses a write to an encrypted table that was opened without its key
/// service, before anything is written.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE`; as [`FileKeys::of`].
pub(crate) fn check_writable(
    metadata: &TableMetadata,
    keys: Option<&TableKeys>,
) -> Result<(), KrishivError> {
    if FileKeys::of(metadata)?.is_none() {
        // Keys without a key id: the property was lost, and the files would be plain.
        return refuse_encrypted(metadata, "writing, without its encryption.key-id, to");
    }
    if keys.is_none() {
        return refuse_encrypted(metadata, "writing, without its key service, to");
    }
    Ok(())
}

/// Makes the keys of an encrypted table's new files.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FileKeys {
    size: AesKeySize,
}

impl FileKeys {
    /// The keys of `metadata`'s new files; `None` for a table that is not
    /// encrypted.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for `encryption.key-id` on a table below
    /// format version 3 and for a key length AES does not have.
    pub(crate) fn of(metadata: &TableMetadata) -> Result<Option<Self>, KrishivError> {
        let properties = metadata.properties();
        if !properties.contains_key(TableProperties::PROPERTY_ENCRYPTION_KEY_ID) {
            return Ok(None);
        }
        if metadata.format_version() < FormatVersion::V3 {
            return Err(unsupported(format!(
                "writing an Iceberg table with {} in format version {} (encryption needs version 3)",
                TableProperties::PROPERTY_ENCRYPTION_KEY_ID,
                metadata.format_version() as u8
            )));
        }
        let size = match properties.get(TableProperties::PROPERTY_ENCRYPTION_DATA_KEY_LENGTH) {
            None => AesKeySize::default(),
            Some(text) => text
                .parse()
                .ok()
                .and_then(|length| AesKeySize::from_key_length(length).ok())
                .ok_or_else(|| {
                    unsupported(format!(
                        "writing an Iceberg table with {} = '{text}'",
                        TableProperties::PROPERTY_ENCRYPTION_DATA_KEY_LENGTH
                    ))
                })?,
        };
        Ok(Some(Self { size }))
    }

    /// A new key and AAD prefix, for one file only.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key is refused, which a generated one is not.
    pub(crate) fn generate(self) -> Result<StandardKeyMetadata, KrishivError> {
        // 16 random bytes, as Java's AAD prefix; no key, but the same source.
        let prefix = SecureKey::generate(AesKeySize::Bits128);
        Ok(
            StandardKeyMetadata::try_new(SecureKey::generate(self.size).as_bytes())
                .map_err(from_iceberg)?
                .with_aad_prefix(prefix.as_bytes()),
        )
    }

    /// `output`, encrypted with a key of its own.
    ///
    /// # Errors
    /// As [`Self::generate`].
    pub(crate) fn output(self, output: OutputFile) -> Result<EncryptedOutputFile, KrishivError> {
        Ok(EncryptedOutputFile::new(output, self.generate()?))
    }

    /// Writes `bytes` to `location`, encrypted with a key of its own: the
    /// stored length, and the key metadata the file is read with.
    ///
    /// # Errors
    /// As [`Self::generate`]; the storage's failures with their class.
    pub(crate) async fn write(
        self,
        io: &FileIO,
        location: &str,
        bytes: Bytes,
    ) -> Result<(u64, KeyMetadata), KrishivError> {
        let output = self.output(io.new_output(location).map_err(from_iceberg)?)?;
        let written = output.write(bytes).await.map_err(from_iceberg)?;
        let key = encode(&output.key_metadata_with_saved_file_metadata(&written))?;
        Ok((written.size, key))
    }
}

/// Refuses a file of `files`, the new entries of a table whose keys are `keys`,
/// that is plain in an encrypted table, or encrypted in a plain one: a plain
/// manifest would show its key.
///
/// # Errors
/// `INTERNAL_ERROR` naming the first such file.
pub(crate) fn check_files<'a>(
    keys: Option<FileKeys>,
    files: impl IntoIterator<Item = &'a DataFile>,
) -> Result<(), KrishivError> {
    let other = files
        .into_iter()
        .find(|f| f.key_metadata().is_some() != keys.is_some());
    match other {
        None => Ok(()),
        Some(f) if keys.is_some() => Err(internal(format!(
            "the new file {} of an encrypted Iceberg table is not encrypted",
            f.file_path()
        ))),
        Some(f) => Err(internal(format!(
            "the new file {} is encrypted, but its Iceberg table is not",
            f.file_path()
        ))),
    }
}

/// `key` as Iceberg stores it.
///
/// # Errors
/// `INTERNAL_ERROR` when it cannot be encoded.
pub(crate) fn encode(key: &StandardKeyMetadata) -> Result<KeyMetadata, KrishivError> {
    key.encode()
        .map(|bytes| KeyMetadata::from(&*bytes))
        .map_err(|_| internal("the key metadata of a new file cannot be encoded".to_owned()))
}

/// What a commit adds to the table for the key of its manifest list.
pub(crate) struct WrappedListKey {
    /// The id of the list key's entry: the snapshot's `key-id`.
    pub(crate) id: String,
    /// The entries the base lacks, the KEK before the key it wraps.
    pub(crate) updates: Vec<TableUpdate>,
}

/// Opens and makes the manifest list keys of one table, through the key
/// service that holds its master key.
pub(crate) struct TableKeys {
    kms: Arc<dyn KeyManagementClient>,
    /// The KEK this write made, wrapped by the master key.
    made: Mutex<Option<EncryptedKey>>,
}

impl fmt::Debug for TableKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TableKeys(..)")
    }
}

impl TableKeys {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "no catalog opens a table with its key service yet"
        )
    )]
    pub(crate) fn new(kms: Arc<dyn KeyManagementClient>) -> Self {
        Self {
            kms,
            made: Mutex::new(None),
        }
    }

    /// The key service.
    pub(crate) fn service(&self) -> Arc<dyn KeyManagementClient> {
        Arc::clone(&self.kms)
    }

    /// The crate's key manager over `metadata`'s entries and the KEK this
    /// write made. A new one each time: it cannot be given another base.
    fn manager(&self, metadata: &TableMetadata) -> Result<EncryptionManager, KrishivError> {
        let master = metadata
            .properties()
            .get(TableProperties::PROPERTY_ENCRYPTION_KEY_ID)
            .ok_or_else(|| internal("the keys of a table that is not encrypted".to_owned()))?;
        let size = FileKeys::of(metadata)?.map_or_else(AesKeySize::default, |keys| keys.size);
        let made = self.made().clone();
        let entries: HashMap<String, EncryptedKey> = made
            .iter()
            .chain(metadata.encryption_keys_iter())
            .map(|key| (key.key_id().to_owned(), key.clone()))
            .collect();
        Ok(EncryptionManager::builder()
            .kms_client(Arc::clone(&self.kms))
            .table_key_id(master.clone())
            .encryption_keys(entries)
            .key_size(size)
            .build())
    }

    fn made(&self) -> std::sync::MutexGuard<'_, Option<EncryptedKey>> {
        self.made.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The key metadata of the manifest list at `location`, from the entry
    /// `id` of `metadata`.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_DECRYPTION_FAILED` when the entry is missing or does
    /// not open with the table's master key.
    async fn open(
        &self,
        metadata: &TableMetadata,
        id: &str,
        location: &str,
    ) -> Result<KeyMetadata, KrishivError> {
        if metadata.encryption_key(id).is_none() {
            return Err(decryption_failed(
                LIST,
                location,
                "the table's metadata does not hold its key",
            ));
        }
        let key = self
            .manager(metadata)?
            .decrypt_manifest_list_key_metadata(id)
            .await
            .map_err(|_| {
                decryption_failed(
                    LIST,
                    location,
                    "its key could not be opened with the table's master key",
                )
            })?;
        encode(&key)
    }

    /// Wraps `key`, a new manifest list's with its length, for a commit onto
    /// `base`. Every call makes a new entry.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key service does not wrap or open a KEK.
    pub(crate) async fn wrap(
        &self,
        base: &TableMetadata,
        key: &StandardKeyMetadata,
    ) -> Result<WrappedListKey, KrishivError> {
        let manager = self.manager(base)?;
        let id = manager
            .encrypt_manifest_list_key_metadata(key)
            .await
            .map_err(|_| {
                internal(
                    "the key of a new Iceberg manifest list could not be wrapped with the \
                     table's master key"
                        .to_owned(),
                )
            })?;
        let (entry, kek) = manager.with_encryption_keys(|keys| {
            let entry = keys.get(&id).cloned();
            let kek = entry
                .as_ref()
                .and_then(|e| e.encrypted_by_id())
                .and_then(|kek| keys.get(kek))
                .cloned();
            (entry, kek)
        });
        let (Some(entry), Some(kek)) = (entry, kek) else {
            return Err(internal(
                "the wrapped key of a new Iceberg manifest list is missing".to_owned(),
            ));
        };
        let mut updates = Vec::with_capacity(2);
        if base.encryption_key(kek.key_id()).is_none() {
            *self.made() = Some(kek.clone());
            updates.push(TableUpdate::AddEncryptionKey {
                encryption_key: kek,
            });
        }
        updates.push(TableUpdate::AddEncryptionKey {
            encryption_key: entry,
        });
        Ok(WrappedListKey { id, updates })
    }
}

/// The key metadata of `snapshot`'s manifest list for a write to `metadata`'s
/// table (`None`: the table is not encrypted).
///
/// # Errors
/// `KRISHIV_ICEBERG_DECRYPTION_FAILED` for a plain list in an encrypted table,
/// an encrypted one in a table that names no master key, and a key that is
/// missing or does not open; as [`FileKeys::of`].
pub(crate) async fn list_key(
    keys: Option<&TableKeys>,
    metadata: &TableMetadata,
    snapshot: &Snapshot,
) -> Result<Option<KeyMetadata>, KrishivError> {
    let location = snapshot.manifest_list();
    let failed = |reason| Err(decryption_failed(LIST, location, reason));
    match (FileKeys::of(metadata)?, snapshot.encryption_key_id(), keys) {
        (None, None, _) => Ok(None),
        (None, Some(_), _) => failed("the table does not name its master key"),
        (Some(_), None, _) => failed("it is not encrypted, but its table is"),
        (Some(_), Some(_), None) => failed("the table was opened without its key"),
        (Some(_), Some(id), Some(keys)) => keys.open(metadata, id, location).await.map(Some),
    }
}

/// The current snapshot of `metadata`, its manifest list's key opened with `keys` (a write's).
///
/// # Errors
/// As [`list_key`] and [`table_snapshot`](super::scan::table_snapshot).
pub(crate) async fn current_snapshot(
    keys: Option<&TableKeys>,
    metadata: &TableMetadata,
) -> Result<TableSnapshot, KrishivError> {
    let key = match metadata.current_snapshot() {
        Some(s) => list_key(keys, metadata, s).await?,
        None => None,
    };
    super::scan::table_snapshot(metadata, &VersionSpec::Current, |_| Ok(key))
}

#[cfg(test)]
#[path = "table_keys_tests.rs"]
pub(super) mod tests;
