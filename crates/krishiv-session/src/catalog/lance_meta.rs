// SPDX-License-Identifier: Apache-2.0
//! The columns of a stored Lance table, read from its manifest.

use std::sync::{Arc, PoisonError};

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::TableMeta;

use super::{QueryCatalog, TempTable};

impl QueryCatalog {
    /// `meta`, just loaded by [`Self::load_stored`], with the columns of the table's manifest when
    /// it is a Lance table: another engine may have changed them since `CREATE`, and the scan
    /// reads the version opened here.
    pub(super) async fn manifest_meta(
        &self,
        mut meta: TableMeta,
    ) -> Result<TableMeta, KrishivError> {
        let bare = meta.ident.name.to_lowercase();
        let namespace = meta.ident.namespace.first().map_or("", String::as_str);
        let key = format!("{}.{bare}", namespace.to_lowercase());
        let Some(entry) = self.loaded(&key) else {
            return Ok(meta);
        };
        let TempTable::Files {
            source, partitions, ..
        } = &*entry
        else {
            return Ok(meta);
        };
        if !crate::lance::is_lance(source) {
            return Ok(meta);
        }
        let columns = self.scans.lance.columns(source).await;
        meta.columns = columns.map_err(|e| crate::lance::missing_table(e, &meta.ident))?;
        let fresh = Arc::new(TempTable::Files {
            source: source.clone(),
            columns: meta.columns.clone(),
            known: true,
            permanent: true,
            partitions: partitions.clone(),
        });
        let mut loaded = self.loaded.lock().unwrap_or_else(PoisonError::into_inner);
        // The bare name holds the same entry only when the query wrote it bare.
        if loaded.get(&bare).is_some_and(|e| Arc::ptr_eq(e, &entry)) {
            loaded.insert(bare, Arc::clone(&fresh));
        }
        loaded.insert(key, fresh);
        Ok(meta)
    }
}
