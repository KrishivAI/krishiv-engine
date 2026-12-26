// SPDX-License-Identifier: Apache-2.0
//! Creating, replacing, altering and renaming the views of a declared Iceberg REST catalog (P4 ice-views).
//!
//! The server writes the metadata file. A create sends the whole view, a change sends the view's uuid as the
//! requirement and the updates that make the new document from the one that was loaded.
//!
//! - **Races.** A 409 on a change loads the view again and applies the change to what is there now, at most
//!   [`ATTEMPTS`] times. A 409 on a create says the name is taken.
//! - **Unknown outcomes.** After a request whose outcome is unknown the view is loaded: a view that shows the change
//!   ends the statement, one that is as it was before gets the request again, and anything else is
//!   `KRISHIV_ICEBERG_VIEW_COMMIT_STATE_UNKNOWN`. Once an outcome was unknown, no later failure is reported as
//!   "nothing was changed".
//!
//! Everything here blocks: [`RestCatalog`](super::table::RestCatalog) runs it off the compute workers.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_common::error::{
    KrishivError, KrishivIcebergViewCommitFailed, KrishivIcebergViewCommitStateUnknown,
    SchemaNotFound, ViewAlreadyExists,
};
use krishiv_connectors_iceberg::{StorageRegistration, ViewDocument, view_now_ms};
use krishiv_plan::analyzer::{TableIdent, ViewDraft};
use serde_json::json;

use super::quoted;
use crate::iceberg_rest::{RestCaller, RestClient, ViewWrite};

/// How often one statement sends its change.
const ATTEMPTS: u32 = 5;

/// The first wait before a view is loaded to settle an unknown outcome; it doubles.
const SETTLE_WAIT: Duration = Duration::from_millis(100);

/// How often the view is loaded to settle one unknown outcome when the loads fail.
const SETTLE_LOADS: u32 = 4;

/// What one request did.
enum Step {
    Done,
    /// Nothing is there of it: load again and send again.
    Again,
    /// The name is taken (a create or a rename).
    Taken,
    /// The view does not exist.
    Gone,
}

/// One statement's write of the view `ident`.
pub(super) struct RestViewWrite<'c> {
    client: &'c RestClient,
    who: RestCaller,
    ident: TableIdent,
    /// Why the outcome of an earlier request of this statement is not known.
    doubt: Option<String>,
}

impl<'c> RestViewWrite<'c> {
    pub(super) fn new(client: &'c RestClient, who: RestCaller, ident: TableIdent) -> Self {
        Self {
            client,
            who,
            ident,
            doubt: None,
        }
    }

    pub(super) fn create(
        mut self,
        draft: &ViewDraft,
        storage: &StorageRegistration,
    ) -> Result<(), KrishivError> {
        let done = self.try_create(draft, storage);
        self.settled(done)
    }

    /// Creates the view or replaces the one that is there.
    pub(super) fn replace(
        mut self,
        draft: &ViewDraft,
        storage: &StorageRegistration,
    ) -> Result<(), KrishivError> {
        let done = self.try_replace(draft, storage);
        self.settled(done)
    }

    /// `false` when there is no such view.
    pub(super) fn alter(
        mut self,
        set: &BTreeMap<String, String>,
        unset: &[String],
    ) -> Result<bool, KrishivError> {
        let done = self.try_alter(set, unset);
        self.settled(done)
    }

    /// `false` when there is no such view.
    pub(super) fn rename(mut self, to: &TableIdent) -> Result<bool, KrishivError> {
        let done = self.try_rename(to);
        self.settled(done)
    }

    /// A failure after an unknown outcome does not say that nothing was changed.
    fn settled<T>(self, done: Result<T, KrishivError>) -> Result<T, KrishivError> {
        match (done, self.doubt) {
            (Err(e), Some(reason)) => Err(KrishivIcebergViewCommitStateUnknown {
                view: relation(&self.ident),
                reason: format!("{reason}; then: {e}"),
            }
            .into()),
            (done, _) => done,
        }
    }

    fn try_create(
        &mut self,
        draft: &ViewDraft,
        storage: &StorageRegistration,
    ) -> Result<(), KrishivError> {
        match self.create_once(draft, storage)? {
            Step::Done => Ok(()),
            Step::Taken => Err(already_exists(&self.ident)),
            Step::Gone => Err(no_namespace(&self.ident)),
            Step::Again => Err(self.overtaken()),
        }
    }

    fn try_replace(
        &mut self,
        draft: &ViewDraft,
        storage: &StorageRegistration,
    ) -> Result<(), KrishivError> {
        for _ in 0..ATTEMPTS {
            let step = if let Some(base) = self.load(&self.ident)? {
                let next = base.replace(draft, view_now_ms(storage)?)?;
                self.commit(&base, &next)?
            } else {
                match self.create_once(draft, storage)? {
                    // Another writer made the view meanwhile: replace that one. A table stays.
                    Step::Taken if self.load(&self.ident)?.is_none() => {
                        return Err(already_exists(&self.ident));
                    }
                    Step::Gone => return Err(no_namespace(&self.ident)),
                    step => step,
                }
            };
            if matches!(step, Step::Done) {
                return Ok(());
            }
        }
        Err(self.overtaken())
    }

    fn try_alter(
        &mut self,
        set: &BTreeMap<String, String>,
        unset: &[String],
    ) -> Result<bool, KrishivError> {
        for _ in 0..ATTEMPTS {
            let Some(base) = self.load(&self.ident)? else {
                return Ok(false);
            };
            let next = base.with_properties(set, unset)?;
            match self.commit(&base, &next)? {
                Step::Done => return Ok(true),
                Step::Gone => return Ok(false),
                Step::Again | Step::Taken => {}
            }
        }
        Err(self.overtaken())
    }

    fn try_rename(&mut self, to: &TableIdent) -> Result<bool, KrishivError> {
        let Some(source) = self.load(&self.ident)? else {
            return Ok(false);
        };
        let uuid = source.uuid();
        for _ in 0..ATTEMPTS {
            let sent = self.client.rename_view_as(
                &self.who,
                (&self.ident.namespace, &self.ident.name),
                (&to.namespace, &to.name),
            )?;
            // After an unknown outcome, a refusal can be the answer to our own rename.
            if self.doubt.is_some()
                && matches!(sent, ViewWrite::Conflict | ViewWrite::Missing)
                && self.load(to)?.is_some_and(|v| v.uuid() == uuid)
            {
                return Ok(true);
            }
            match sent {
                ViewWrite::Done => return Ok(true),
                ViewWrite::Conflict => return Err(already_exists(to)),
                ViewWrite::Missing if self.load(&self.ident)?.is_some() => {
                    return Err(no_namespace(to));
                }
                ViewWrite::Missing => return Ok(false),
                ViewWrite::Unknown(reason) => {
                    self.doubt = Some(reason);
                    if self.settle(to)?.is_some_and(|v| v.uuid() == uuid) {
                        return Ok(true);
                    }
                    if self.load(&self.ident)?.is_none_or(|v| v.uuid() != uuid) {
                        return Err(self.overtaken());
                    }
                }
            }
        }
        Err(self.overtaken())
    }

    /// Creates the view, sending the same request again while an unknown outcome left nothing behind.
    fn create_once(
        &mut self,
        draft: &ViewDraft,
        storage: &StorageRegistration,
    ) -> Result<Step, KrishivError> {
        let location = draft.location.as_deref();
        let made = ViewDocument::create(
            &self.ident,
            draft,
            location.unwrap_or_default(),
            view_now_ms(storage)?,
        )?;
        let body = made.create_request(&self.ident.name, location)?;
        let mut unsure = false;
        for _ in 0..ATTEMPTS {
            let sent = self.client.create_view_as(
                &self.who,
                &self.ident.namespace,
                &self.ident.name,
                &body,
            )?;
            match sent {
                ViewWrite::Done => return Ok(Step::Done),
                ViewWrite::Missing => return Ok(Step::Gone),
                ViewWrite::Conflict => {
                    let ours = unsure
                        && self
                            .load(&self.ident)?
                            .is_some_and(|v| v.created_from(&made, location));
                    return Ok(if ours { Step::Done } else { Step::Taken });
                }
                ViewWrite::Unknown(reason) => {
                    self.doubt = Some(reason);
                    unsure = true;
                    match self.settle(&self.ident)? {
                        Some(v) if v.created_from(&made, location) => return Ok(Step::Done),
                        Some(_) => return Ok(Step::Taken),
                        None => {}
                    }
                }
            }
        }
        Ok(Step::Again)
    }

    /// Sends the change from `base` to `next` once.
    fn commit(&mut self, base: &ViewDocument, next: &ViewDocument) -> Result<Step, KrishivError> {
        let updates = next.updates_since(base)?;
        if updates.is_empty() {
            return Ok(Step::Done);
        }
        let body = json!({
            "requirements": [{ "type": "assert-view-uuid", "uuid": base.uuid() }],
            "updates": updates,
        });
        let sent = self.client.commit_view_as(
            &self.who,
            &self.ident.namespace,
            &self.ident.name,
            &body,
        )?;
        Ok(match sent {
            ViewWrite::Done => Step::Done,
            ViewWrite::Conflict => Step::Again,
            ViewWrite::Missing => Step::Gone,
            ViewWrite::Unknown(reason) => {
                self.doubt = Some(reason);
                match self.settle(&self.ident)? {
                    Some(now) if now.shows(next) => Step::Done,
                    Some(now) if now.json() == base.json() => Step::Again,
                    // The change may have landed below another writer's: applying it again could undo theirs.
                    _ => return Err(self.overtaken()),
                }
            }
        })
    }

    /// Loads `ident` after a wait, again while the load fails.
    fn settle(&self, ident: &TableIdent) -> Result<Option<ViewDocument>, KrishivError> {
        let mut wait = SETTLE_WAIT;
        for _ in 1..SETTLE_LOADS {
            std::thread::sleep(wait);
            if let Ok(found) = self.load(ident) {
                return Ok(found);
            }
            wait *= 2;
        }
        std::thread::sleep(wait);
        self.load(ident)
    }

    fn load(&self, ident: &TableIdent) -> Result<Option<ViewDocument>, KrishivError> {
        self.client
            .load_view_as(&self.who, &ident.namespace, &ident.name)?
            .map(|loaded| ViewDocument::from_json(ident, loaded.metadata))
            .transpose()
    }

    fn overtaken(&self) -> KrishivError {
        KrishivIcebergViewCommitFailed {
            view: relation(&self.ident),
            attempts: ATTEMPTS.to_string(),
        }
        .into()
    }
}

fn already_exists(ident: &TableIdent) -> KrishivError {
    ViewAlreadyExists {
        relation_name: relation(ident),
    }
    .into()
}

/// The server has no namespace of that name to put a view in.
fn no_namespace(ident: &TableIdent) -> KrishivError {
    SchemaNotFound {
        schema_name: joined(std::iter::once(&ident.catalog).chain(&ident.namespace)),
    }
    .into()
}

/// The quoted name of a view, its catalog first.
pub(super) fn relation(ident: &TableIdent) -> String {
    joined(
        std::iter::once(&ident.catalog)
            .chain(&ident.namespace)
            .chain([&ident.name]),
    )
}

fn joined<'a>(parts: impl Iterator<Item = &'a String>) -> String {
    parts.map(|part| quoted(part)).collect::<Vec<_>>().join(".")
}
