// SPDX-License-Identifier: Apache-2.0

//! Making and changing the views of a declared SQL catalog, as Java's `JdbcCatalog`: write a new
//! metadata file, then point the row at it if it still names the file the change was made from.
//!
//! The location policy checks the view's location and the exact file before anything is written:
//! the statement chooses the first and a property (`write.metadata.path`) can move the second. An
//! answer that leaves the outcome open is settled by reading the row again, and a file is deleted
//! only when no row can name it.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{
    KrishivError, KrishivIcebergViewCommitFailed, KrishivIcebergViewCommitStateUnknown,
    KrishivIcebergViewUnsupported,
};
use krishiv_connectors_iceberg::{StorageRegistration, ViewDocument, view_now_ms};
use krishiv_plan::analyzer::{TableIdent, ViewDraft};
use krishiv_session::catalog_registry::ScanInputs;

use super::sql::{SqlCatalog, ViewPointer, file_uri, is, storable};
use super::unsupported;
use crate::iceberg_sql::{ViewSwap, view_already_exists};
use crate::location::check_location;

/// Tries of a change that other writers keep overtaking: one and Java's four retries.
const ATTEMPTS: u32 = 5;

const ALREADY_EXISTS: &str = "VIEW_ALREADY_EXISTS";

/// One statement on one view: its name and the storage of the session.
struct Change {
    ident: TableIdent,
    relation: String,
    storage: StorageRegistration,
    inputs: ScanInputs,
}

impl SqlCatalog {
    pub(super) async fn create_sql_view(
        &self,
        id: &TableIdent,
        draft: &ViewDraft,
        inputs: Option<ScanInputs>,
    ) -> Result<(), KrishivError> {
        let change = self.view_change(id, inputs)?;
        self.create_once(&change, draft).await
    }

    pub(super) async fn replace_sql_view(
        &self,
        id: &TableIdent,
        draft: &ViewDraft,
        inputs: Option<ScanInputs>,
    ) -> Result<(), KrishivError> {
        let change = self.view_change(id, inputs)?;
        for _ in 0..ATTEMPTS {
            let Some(at) = self.pointer(&change).await? else {
                match self.create_once(&change, draft).await {
                    // Another writer made the view meanwhile: replace that one. A table stays.
                    Err(e) if is(&e, ALREADY_EXISTS) => {
                        if self.pointer(&change).await?.is_none() {
                            return Err(e);
                        }
                        continue;
                    }
                    done => return done,
                }
            };
            let base = change.load(&at.uri).await?;
            let next = base.replace(draft, view_now_ms(&change.storage)?)?;
            if self.commit(&change, &at, &next).await? {
                return Ok(());
            }
        }
        Err(change.overtaken())
    }

    /// `false` when there is no such view.
    pub(super) async fn alter_sql_view(
        &self,
        id: &TableIdent,
        set: &BTreeMap<String, String>,
        unset: &[String],
        inputs: Option<ScanInputs>,
    ) -> Result<bool, KrishivError> {
        if !storable(&id.namespace) {
            return Ok(false);
        }
        let change = self.view_change(id, inputs)?;
        for _ in 0..ATTEMPTS {
            let Some(at) = self.pointer(&change).await? else {
                return Ok(false);
            };
            let next = change.load(&at.uri).await?.with_properties(set, unset)?;
            if self.commit(&change, &at, &next).await? {
                return Ok(true);
            }
        }
        Err(change.overtaken())
    }

    fn view_change(
        &self,
        id: &TableIdent,
        inputs: Option<ScanInputs>,
    ) -> Result<Change, KrishivError> {
        let relation = self.inner.relation(&id.namespace, &id.name);
        let Some(inputs) = inputs else {
            return Err(unsupported(format!(
                "writing the view {relation} without the storage settings of a session"
            )));
        };
        Ok(Change {
            ident: TableIdent {
                catalog: self.inner.name.clone(),
                namespace: id.namespace.clone(),
                name: id.name.clone(),
            },
            relation,
            storage: StorageRegistration::new(inputs.io.clone(), Arc::clone(&inputs.paths)),
            inputs,
        })
    }

    async fn pointer(&self, change: &Change) -> Result<Option<ViewPointer>, KrishivError> {
        let (namespace, name) = change.name();
        self.blocking(move |c| c.view_pointer(&namespace, &name))
            .await
    }

    /// Makes the view, or answers `VIEW_ALREADY_EXISTS` for a view or table of the name.
    async fn create_once(&self, change: &Change, draft: &ViewDraft) -> Result<(), KrishivError> {
        // Before a file is written; the row's own key settles the race.
        if self.pointer(change).await?.is_some() {
            return Err(view_already_exists(&change.relation));
        }
        let location = match &draft.location {
            Some(location) => file_uri(location),
            None => self.default_location(change).await?,
        };
        let now = view_now_ms(&change.storage)?;
        let view = ViewDocument::create(&change.ident, draft, &location, now)?;
        let file = self.write(change, &view, None).await?;
        let ((namespace, name), next) = (change.name(), file.clone());
        let registered = self
            .blocking(move |c| c.file()?.register_view(&namespace, &name, &next))
            .await;
        match registered {
            Ok(()) => Ok(()),
            Err(e) if is(&e, ALREADY_EXISTS) => {
                ViewDocument::discard(&change.storage, &file).await;
                Err(e)
            }
            Err(e) => self.settle(change, None, &view, &file, e).await,
        }
    }

    /// Points the view at `view`, made from the document `at` names; `false` when the row no
    /// longer names that one.
    async fn commit(
        &self,
        change: &Change,
        at: &ViewPointer,
        view: &ViewDocument,
    ) -> Result<bool, KrishivError> {
        let file = self.write(change, view, Some(&at.uri)).await?;
        let ((namespace, name), next) = (change.name(), file.clone());
        let expected = at.stored.clone();
        let swapped = self
            .blocking(move |c| c.file()?.commit_view(&namespace, &name, &expected, &next))
            .await;
        match swapped {
            Ok(ViewSwap::Moved) => Ok(true),
            Ok(ViewSwap::Conflict | ViewSwap::Gone) => {
                ViewDocument::discard(&change.storage, &file).await;
                Ok(false)
            }
            Err(e) => self
                .settle(change, Some(&at.stored), view, &file, e)
                .await
                .map(|()| true),
        }
    }

    /// Writes `view` to its next metadata file and answers where, once the location policy has
    /// allowed the view's location and that file.
    async fn write(
        &self,
        change: &Change,
        view: &ViewDocument,
        base: Option<&str>,
    ) -> Result<String, KrishivError> {
        let file = file_uri(&view.next_location(base)?);
        let location = view.json()["location"].as_str().unwrap_or_default();
        for target in [&file_uri(location), &file] {
            check_location(
                &self.inner.name,
                &change.relation,
                target,
                &*self.inner.policy,
            )?;
        }
        view.write(&change.storage, &file).await?;
        Ok(file)
    }

    /// Whether the change to `view`, written to `file` and answered with `error`, is in the
    /// catalog. `before` is what the row held.
    async fn settle(
        &self,
        change: &Change,
        before: Option<&str>,
        view: &ViewDocument,
        file: &str,
        error: KrishivError,
    ) -> Result<(), KrishivError> {
        let now = match self.pointer(change).await {
            Ok(now) => now,
            Err(e) => return Err(change.unknown(&format!("{error}; then {e}"))),
        };
        match now {
            Some(at) if at.stored == file => Ok(()),
            now if now.as_ref().map(|at| at.stored.as_str()) == before => {
                ViewDocument::discard(&change.storage, file).await;
                Err(error)
            }
            // The row moved on, perhaps from our version: a later one may keep it as current.
            Some(at) => match change.load(&at.uri).await {
                Ok(current) if current.shows(view) => Ok(()),
                _ => Err(change.unknown(&error.to_string())),
            },
            None => Err(change.unknown(&error.to_string())),
        }
    }

    /// Where a view goes that names no location: under its namespace's, else the warehouse's.
    async fn default_location(&self, change: &Change) -> Result<String, KrishivError> {
        let refused = |message: &str| -> KrishivError {
            KrishivIcebergViewUnsupported {
                view: change.relation.clone(),
                message: message.to_owned(),
            }
            .into()
        };
        let (namespace, name) = change.name();
        // The name becomes folders here: it must not climb out of the warehouse.
        if namespace
            .iter()
            .chain(std::iter::once(&name))
            .flat_map(|part| part.split('/'))
            .any(|step| matches!(step, "" | "." | ".."))
        {
            return Err(refused(
                "a name that is no folder name needs a LOCATION clause",
            ));
        }
        let of = namespace.clone();
        let stored = self
            .blocking(move |c| match c.file()?.namespace_properties(&of) {
                Ok(mut properties) => Ok(properties.remove("location")),
                // A view can be made in a namespace that is not there, as in Java.
                Err(e) if is(&e, "SCHEMA_NOT_FOUND") => Ok(None),
                Err(e) => Err(e),
            })
            .await?;
        let folder = match (stored, &self.inner.warehouse) {
            (Some(location), _) => location.trim_end_matches('/').to_owned(),
            (None, Some(warehouse)) => {
                format!(
                    "{}/{}",
                    warehouse.trim_end_matches('/'),
                    namespace.join("/")
                )
            }
            (None, None) => {
                return Err(refused(
                    "the catalog declares no warehouse, so the view needs a LOCATION clause",
                ));
            }
        };
        Ok(file_uri(&format!("{folder}/{name}")))
    }
}

impl Change {
    fn name(&self) -> (Vec<String>, String) {
        (self.ident.namespace.clone(), self.ident.name.clone())
    }

    async fn load(&self, uri: &str) -> Result<ViewDocument, KrishivError> {
        ViewDocument::load(&self.storage, &self.ident, uri, &self.inputs.config).await
    }

    fn overtaken(&self) -> KrishivError {
        KrishivIcebergViewCommitFailed {
            view: self.relation.clone(),
            attempts: ATTEMPTS.to_string(),
        }
        .into()
    }

    fn unknown(&self, reason: &str) -> KrishivError {
        KrishivIcebergViewCommitStateUnknown {
            view: self.relation.clone(),
            reason: reason.to_owned(),
        }
        .into()
    }
}
