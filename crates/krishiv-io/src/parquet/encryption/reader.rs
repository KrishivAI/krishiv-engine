// SPDX-License-Identifier: Apache-2.0
//! Opening an encrypted file: which keys its footer names, unwrapping them
//! through the server's key service, and decoding the footer with them.
//!
//! arrow-rs asks for keys from inside a synchronous decode, so the decode is
//! repeated: a round records the keys it lacks, they are unwrapped, and the
//! next round finds them.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use krishiv_common::error::{KrishivError, KrishivParquetDecryptionFailed};
use parquet::DecodeResult;
use parquet::encryption::decrypt::{FileDecryptionProperties, KeyRetriever};
use parquet::errors::ParquetError;
use parquet::file::column_crypto_metadata::ColumnCryptoMetaData;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder};

use super::keys::{Access, Asked, Key, MAX_REQUESTS};
use super::material::{KeyMaterial, MaterialRefusal};
use super::modules::{self, FooterCrypto, FooterRefusal};
use super::options::{self, unsupported};
use super::{ParquetKeys, service};
use crate::error::{FormatError, FormatResult};
use crate::io::IoContext;
use crate::options::FormatOptions;
use crate::parquet::{contain, thrift_guard};

/// Decodes after which a footer that still asks for keys is refused.
const MAX_ROUNDS: usize = 4;

/// The bytes of a footer, as they were read.
pub(in crate::parquet) struct FooterBytes {
    pub(in crate::parquet) size: u64,
    /// Everything between the last page and the footer's length.
    pub(in crate::parquet) footer: Bytes,
    /// The ranges the push decoder needs.
    pub(in crate::parquet) parts: Vec<(Range<u64>, Bytes)>,
}

/// Leaf columns that cannot be read, each with the reason.
pub(in crate::parquet) type Hidden = BTreeMap<usize, KrishivError>;

/// The keys of the encrypted column chunks of one file, by row group and leaf,
/// to check their page headers with.
#[derive(Default)]
pub(in crate::parquet) struct PageKeys {
    pub(in crate::parquet) file_aad: Vec<u8>,
    pub(in crate::parquet) columns: BTreeMap<(usize, usize), Key>,
}

impl std::fmt::Debug for PageKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PageKeys").finish_non_exhaustive()
    }
}

impl PageKeys {
    /// Heap bytes held, for the metadata cache's bound.
    pub(in crate::parquet) fn heap(&self) -> usize {
        let column = std::mem::size_of::<((usize, usize), Key)>();
        self.file_aad.len() + self.columns.len() * column
    }
}

fn page_keys(
    meta: &ParquetMetaData,
    keys: &FileKeys,
    file_aad: Vec<u8>,
    footer_key: &[u8],
) -> PageKeys {
    let columns = keys.with(|s| {
        let mut columns = BTreeMap::new();
        for (i, rg) in meta.row_groups().iter().enumerate() {
            for (leaf, c) in rg.columns().iter().enumerate() {
                let metadata = match c.crypto_metadata() {
                    Some(ColumnCryptoMetaData::ENCRYPTION_WITH_FOOTER_KEY) => Some(footer_key),
                    Some(ColumnCryptoMetaData::ENCRYPTION_WITH_COLUMN_KEY(k)) => {
                        k.key_metadata.as_deref()
                    }
                    None => None,
                };
                if let Some(Ok(key)) = metadata.and_then(|m| s.known.get(m)) {
                    columns.insert((i, leaf), Arc::clone(key));
                }
            }
        }
        columns
    });
    PageKeys { file_aad, columns }
}

/// An error of an encrypted file that is not a missing key.
pub(in crate::parquet) fn failed(reason: &str) -> FormatError {
    FormatError::Other(failure(reason))
}

fn failure(reason: &str) -> KrishivError {
    KrishivParquetDecryptionFailed {
        reason: reason.to_owned(),
    }
    .into()
}

#[derive(Default)]
struct State {
    /// Key metadata and what it was resolved to.
    known: BTreeMap<Vec<u8>, Result<Key, KrishivError>>,
    missing: BTreeSet<Vec<u8>>,
    /// The first refused key of a round. The footer's key is asked for first.
    refused: Option<KrishivError>,
}

/// The keys of one file. arrow-rs keeps it as long as the file's metadata.
#[derive(Default)]
struct FileKeys(Mutex<State>);

impl FileKeys {
    fn with<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        f(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Resolves the keys that `wanted` (key metadata) names, all together.
    async fn resolve(
        &self,
        wanted: BTreeSet<Vec<u8>>,
        asked: &mut Asked,
        keys: &ParquetKeys,
        access: &Access<'_>,
    ) -> FormatResult<()> {
        let (mut names, mut materials) = (Vec::new(), Vec::new());
        for metadata in wanted {
            if self.with(|s| s.known.contains_key(&metadata)) {
                continue;
            }
            let refusal = match KeyMaterial::parse(&metadata) {
                Ok(material) => {
                    names.push(metadata);
                    materials.push(material);
                    continue;
                }
                Err(MaterialRefusal::Malformed(why)) => {
                    failure(&format!("the key metadata is malformed: {why}"))
                }
                Err(MaterialRefusal::External) => {
                    krishiv_common::error::KrishivUnsupportedFeature {
                        feature: "Parquet key material stored outside the file".to_owned(),
                    }
                    .into()
                }
            };
            self.with(|s| s.known.insert(metadata, Err(refusal)));
        }
        let found = keys
            .unwrap_all(asked, &materials, access)
            .await
            .map_err(|_| {
                failed(&format!(
                    "the file needs more than {MAX_REQUESTS} requests to the key service; a file with that many \
                     encrypted columns must be written with parquet.encryption.double.wrapping = true"
                ))
            })?;
        self.with(|s| s.known.extend(names.into_iter().zip(found)));
        Ok(())
    }

    fn refusal(&self, metadata: &[u8]) -> Option<KrishivError> {
        self.with(|s| match s.known.get(metadata) {
            Some(Ok(_)) => None,
            Some(Err(e)) => Some(e.clone()),
            None => Some(failure("the key of a column was not resolved")),
        })
    }
}

impl KeyRetriever for FileKeys {
    fn retrieve_key(&self, key_metadata: &[u8]) -> parquet::errors::Result<Vec<u8>> {
        self.with(|s| match s.known.get(key_metadata) {
            Some(Ok(key)) => Ok(key.to_vec()),
            Some(Err(e)) => {
                if s.refused.is_none() {
                    s.refused = Some(e.clone());
                }
                Err(ParquetError::General("the key was refused".to_owned()))
            }
            None => {
                s.missing.insert(key_metadata.to_vec());
                Err(ParquetError::General(
                    "the key is not resolved yet".to_owned(),
                ))
            }
        })
    }
}

/// One decode of the footer with the keys resolved so far.
fn decode(bytes: &FooterBytes, keys: &Arc<FileKeys>) -> FormatResult<ParquetMetaData> {
    // The crate's own message can carry key metadata; ours cannot.
    let refused = |_: ParquetError| failed("the footer does not decrypt or is malformed");
    let malformed = |_: String| failed("the footer is malformed");
    contain("reading the encrypted footer", malformed, || {
        let retriever: Arc<dyn KeyRetriever> = Arc::<FileKeys>::clone(keys);
        let properties = FileDecryptionProperties::with_key_retriever(retriever)
            .build()
            .map_err(refused)?;
        let mut decoder = ParquetMetaDataPushDecoder::try_new(bytes.size)
            .map_err(refused)?
            .with_page_index_policy(PageIndexPolicy::Skip)
            .with_file_decryption_properties(Some(properties));
        for (range, part) in &bytes.parts {
            decoder
                .push_range(range.clone(), part.clone())
                .map_err(refused)?;
        }
        match decoder.try_decode().map_err(refused)? {
            DecodeResult::Data(meta) => Ok(meta),
            _ => Err(failed("the footer is incomplete")),
        }
    })
}

/// The leaves that have a key of their own, with its metadata.
fn column_keys(meta: &ParquetMetaData) -> impl Iterator<Item = (usize, Option<&Vec<u8>>)> {
    meta.row_groups()
        .iter()
        .flat_map(|rg| rg.columns().iter().enumerate())
        .filter_map(|(leaf, c)| match c.crypto_metadata() {
            Some(ColumnCryptoMetaData::ENCRYPTION_WITH_COLUMN_KEY(k)) => {
                Some((leaf, k.key_metadata.as_ref()))
            }
            _ => None,
        })
}

fn hidden_columns(meta: &ParquetMetaData, keys: &FileKeys) -> Hidden {
    let mut hidden = Hidden::new();
    for (leaf, metadata) in column_keys(meta) {
        let refusal = match metadata {
            Some(m) => keys.refusal(m),
            None => Some(failure("a column names no key")),
        };
        if let Some(e) = refusal {
            hidden.entry(leaf).or_insert(e);
        }
    }
    hidden
}

/// Whether a column of a file with a plain footer is encrypted.
pub(in crate::parquet) fn has_encrypted_columns(meta: &ParquetMetaData) -> bool {
    meta.row_groups()
        .iter()
        .any(|rg| rg.columns().iter().any(|c| c.crypto_metadata().is_some()))
}

/// The encrypted columns of a file with a plain footer, on a server that has
/// no key service: its other columns stay readable.
pub(in crate::parquet) fn all_hidden(meta: &ParquetMetaData) -> Hidden {
    let mut hidden = Hidden::new();
    for rg in meta.row_groups() {
        for (leaf, c) in rg.columns().iter().enumerate() {
            if c.crypto_metadata().is_some() {
                hidden.entry(leaf).or_insert_with(no_service);
            }
        }
    }
    hidden
}

fn no_service() -> KrishivError {
    // The file's own KMS id and URL are never used: it could name any host.
    service::unavailable(
        "",
        "the server has no Parquet key service (krishiv.parquet.encryption.keyService)",
    )
}

/// Decodes the footer of an encrypted file. `plain` is the decode without
/// keys of a file whose footer is not encrypted.
pub(in crate::parquet) async fn open(
    io: &IoContext,
    bytes: &FooterBytes,
    plain: Option<&ParquetMetaData>,
    o: &FormatOptions,
) -> FormatResult<(ParquetMetaData, Hidden, PageKeys)> {
    let keys = io
        .parquet_keys()
        .ok_or_else(|| FormatError::Other(no_service()))?;
    // What cannot be read is refused before a secret or a key is asked for.
    let refused = |e| match e {
        FooterRefusal::Malformed(why) => failed(&format!("the footer is malformed: {why}")),
        FooterRefusal::Unsupported(what) => unsupported(what),
    };
    let (crypto, clear) = if plain.is_some() {
        let clear = modules::check_plain_footer(&bytes.footer).map_err(refused)?;
        (None, Some(clear))
    } else {
        let crypto = FooterCrypto::parse(&bytes.footer).map_err(refused)?;
        (Some(crypto), None)
    };
    let (file_aad, footer_key) = match (&crypto, clear) {
        (Some(c), _) => (c.file_aad().to_vec(), c.key_metadata.clone()),
        (None, Some(c)) => (c.file_aad, c.key_metadata),
        (None, None) => return Err(failed("the footer names no algorithm")),
    };
    let access = Access {
        principal: io.principal(),
        token: o
            .resolve_secret(options::ACCESS_TOKEN, io.principal(), io.secrets())
            .await
            .map_err(FormatError::Other)?,
        secrets: io.secrets(),
        lifetime: options::lifetime(o),
    };
    let file = Arc::new(FileKeys::default());
    let mut asked = Asked::default();
    if let Some(plain) = plain {
        let wanted = column_keys(plain).filter_map(|(_, m)| m.cloned()).collect();
        file.resolve(wanted, &mut asked, keys, &access).await?;
    }
    if let Some(crypto) = crypto {
        // arrow-rs decodes the plaintext without limits, so it is decrypted
        // here first and its structure checked.
        let wanted = BTreeSet::from([crypto.key_metadata.clone()]);
        file.resolve(wanted, &mut asked, keys, &access).await?;
        let key = file.with(|s| match s.known.get(&crypto.key_metadata) {
            Some(Ok(key)) => Ok(Arc::clone(key)),
            Some(Err(e)) => Err(FormatError::Other(e.clone())),
            None => Err(failed("the footer key was not resolved")),
        })?;
        let footer = crypto
            .decrypt(&bytes.footer, &key)
            .ok_or_else(|| failed("the footer key is wrong or the file was changed"))?;
        thrift_guard::check(&footer)
            .map_err(|why| failed(&format!("the footer is malformed: {why}")))?;
    }
    for _ in 0..MAX_ROUNDS {
        let decoded = decode(bytes, &file);
        let (missing, refused) = file.with(|s| (std::mem::take(&mut s.missing), s.refused.take()));
        if missing.is_empty() {
            let meta = decoded.map_err(|e| refused.map_or(e, FormatError::Other))?;
            let hidden = hidden_columns(&meta, &file);
            let pages = page_keys(&meta, &file, file_aad, &footer_key);
            return Ok((meta, hidden, pages));
        }
        file.resolve(missing, &mut asked, keys, &access).await?;
    }
    Err(failed("the footer keeps asking for keys"))
}
