// SPDX-License-Identifier: Apache-2.0
//! Where the sink's data files go, and the record of it that recovery needs.
//!
//! The files of an epoch are at `<data path>/krishiv-stream/<query id>/<sink id>/<table uuid>/
//! g<generation>-<writer id>/e<epoch>/` in each table, below it in the partition's folder. They
//! stay there when they are committed. The uuid keeps two tables with one data path apart:
//! recovery deletes in a table's folder what that table does not name. The writer id is new in every generation: a copied
//! checkpoint root has the same query id and counts the same generations, and recovery in one root
//! must not delete the files of the other. A table with `write.object-storage.enabled` gets the same
//! folders below its `write.object-storage.path`, without a hash in the path: recovery finds the
//! files of a crashed epoch by listing one prefix.
//!
//! A task calls [`Folders::enter`] before it opens the first file in a table. The
//! [`Touched`] record that this writes tells a later generation where to look ([`super::clean`]).

use std::collections::HashSet;
use std::sync::{Mutex, MutexGuard, PoisonError};

use iceberg::spec::TableMetadata;
use iceberg::writer::file_writer::location_generator::{
    DefaultLocationGenerator, LocationGenerator,
};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_types::stream::{QueryId, SinkId};

use super::super::data_file::OBJECT_STORE_ENABLED;
use super::super::storage::from_iceberg;
use super::clean::{Folder, Touched, TouchedId};
use super::records::{Records, RecordsError};
use super::route::Target;

type Result<T> = std::result::Result<T, KrishivError>;

const DATA_PATH: &str = "write.data.path";
const OBJECT_STORE_PATH: &str = "write.object-storage.path";

/// The folders of one task attempt in one generation.
pub(crate) struct Folders {
    records: Records,
    /// `krishiv-stream/<query id>/<sink id>/`.
    folder: String,
    writer: WriterId,
    /// The place of the attempt's first record.
    id: TouchedId,
    entered: Mutex<Entered>,
}

#[derive(Default)]
struct Entered {
    /// Table uuids with the prefix that a record names.
    folders: HashSet<(String, String)>,
    /// The number of the next record.
    next: u64,
}

impl Folders {
    /// `writer` is the generation's. `id` names the generation, the task and its attempt; its `n`
    /// is the first number to try.
    pub(crate) fn new(
        records: Records,
        query: QueryId,
        sink: &SinkId,
        writer: WriterId,
        id: TouchedId,
    ) -> Self {
        Self {
            records,
            folder: format!("krishiv-stream/{query}/{sink}/"),
            writer,
            id,
            entered: Mutex::new(Entered {
                folders: HashSet::new(),
                next: id.n,
            }),
        }
    }

    /// Records the tables among these that this attempt has not written yet. No file may be opened
    /// in a table before this returned.
    pub(crate) async fn enter<'a>(
        &self,
        tables: impl IntoIterator<Item = (&'a Target, &'a str, &'a TableMetadata)>,
    ) -> Result<()> {
        let mut new = HashSet::new();
        let mut folders = Vec::new();
        for (name, uuid, metadata) in tables {
            let key = (uuid.to_owned(), self.prefix(metadata)?);
            if self.lock().folders.contains(&key) || !new.insert(key.clone()) {
                continue;
            }
            folders.push(Folder {
                uuid: key.0,
                prefix: key.1,
                namespace: name.namespace.clone(),
                table: name.table.clone(),
            });
        }
        if folders.is_empty() {
            return Ok(());
        }
        let n = self.lock().next;
        let id = TouchedId { n, ..self.id };
        let id = self.records.write_touched(id, &Touched { folders }).await;
        let id = id.map_err(failed)?;
        let mut entered = self.lock();
        entered.next = id.n.saturating_add(1);
        entered.folders.extend(new);
        Ok(())
    }

    /// The table as its writer has to see it, to put the files into the folder of `epoch`.
    pub(crate) fn redirect(&self, metadata: &TableMetadata, epoch: u64) -> Result<TableMetadata> {
        let (generation, writer) = (self.id.generation, self.writer.hex());
        let path = format!("{}g{generation}-{writer}/e{epoch}", self.prefix(metadata)?);
        let properties = [
            (DATA_PATH.to_owned(), path),
            (OBJECT_STORE_ENABLED.to_owned(), "false".to_owned()),
        ];
        let made = metadata
            .clone()
            .into_builder(None)
            .set_properties(properties.into())
            .and_then(iceberg::spec::TableMetadataBuilder::build)
            .map_err(from_iceberg)?;
        Ok(made.metadata)
    }

    /// The sink's folder in the table, with its `/`.
    fn prefix(&self, metadata: &TableMetadata) -> Result<String> {
        let folder = format!("{}{}/", self.folder, metadata.uuid());
        let properties = metadata.properties();
        let hashed = properties.get(OBJECT_STORE_ENABLED);
        // The default generator does not know the root that the hashed paths have.
        if hashed.is_some_and(|on| on.eq_ignore_ascii_case("true"))
            && !properties.contains_key(DATA_PATH)
            && let Some(root) = properties.get(OBJECT_STORE_PATH)
        {
            return Ok(format!("{}/{folder}", root.trim_end_matches('/')));
        }
        let data = DefaultLocationGenerator::new(metadata).map_err(from_iceberg)?;
        Ok(data.generate_location(None, &folder))
    }

    fn lock(&self) -> MutexGuard<'_, Entered> {
        // Nothing panics while the lock is held.
        self.entered.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn failed(error: RecordsError) -> KrishivError {
    match error {
        RecordsError::Storage(error) => error,
        error => InternalError {
            message: format!("dynamic sink, record of its folders: {error}"),
        }
        .into(),
    }
}

#[cfg(test)]
mod tests;
