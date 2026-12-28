// SPDX-License-Identifier: Apache-2.0
//! Reads of Delta tables at recorded versions (feature `delta`): inside [`scope`] every query's
//! [`DeltaReads`](super::DeltaReads) opens each table root at the version [`Pins`] name, whatever
//! the table's current version is. The drift check of a materialized view reads its sources as
//! its last refresh did.
//!
//! The pins are a task-local taken when a query's reads are built, so a query must be analyzed
//! and run from inside the scope. A run builds its reads on a task of the session's executor, which
//! gets them through [`carried`].

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};

tokio::task_local! {
    static CURRENT: Arc<Pins>;
}

/// The tables (store and root) a scope's queries may read, each with the table id and version it is read at.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Pins(BTreeMap<String, Pin>);

/// One root's pin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Pin {
    /// The Delta metadata id: a table created again at the root is another table.
    pub(super) id: String,
    pub(super) version: u64,
}

impl Pins {
    /// The pins of recorded source versions: `<table id>@<version>` by store and root, as
    /// [`DeltaReads::root_version`](super::DeltaReads) writes them.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a text of another form.
    pub(crate) fn parse(versions: &BTreeMap<String, String>) -> Result<Self, KrishivError> {
        let pins = versions
            .iter()
            .map(|(root, at)| {
                let pin = at.rsplit_once('@').and_then(|(id, version)| {
                    Some(Pin {
                        id: id.to_owned(),
                        version: version.parse().ok()?,
                    })
                });
                pin.map(|pin| (root.clone(), pin)).ok_or_else(|| {
                    KrishivError::from(InternalError {
                        message: format!("`{at}` is not a recorded table version"),
                    })
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(Self(pins))
    }

    /// The pin of `root`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a root without one: reading its current version would
    /// mix two states of the sources.
    pub(super) fn of(&self, root: &str) -> Result<&Pin, KrishivError> {
        self.0.get(root).ok_or_else(|| {
            KrishivUnsupportedFeature {
                feature: format!(
                    "Reading {root} at a recorded version: the last refresh recorded none for it"
                ),
            }
            .into()
        })
    }
}

/// Runs `work` with every Delta table its queries read pinned to `pins`.
pub(crate) async fn scope<F: Future>(pins: Arc<Pins>, work: F) -> F::Output {
    CURRENT.scope(pins, work).await
}

/// The pins of the calling task, if it runs in a [`scope`].
pub(super) fn current() -> Option<Arc<Pins>> {
    CURRENT.try_with(Arc::clone).ok()
}

/// Whether the calling task runs in a [`scope`].
pub(crate) fn active() -> bool {
    current().is_some()
}

/// `work` with the pins of the calling task, if it runs in a [`scope`]: a query's run is spawned on
/// the session's executor, and reads what its analysis read.
pub(crate) fn carried<F: Future>(work: F) -> impl Future<Output = F::Output> {
    match current() {
        Some(pins) => futures::future::Either::Left(CURRENT.scope(pins, work)),
        None => futures::future::Either::Right(work),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn versions(at: &str) -> BTreeMap<String, String> {
        BTreeMap::from([("file:///t/".to_owned(), at.to_owned())])
    }

    #[test]
    fn a_recorded_version_parses_and_another_root_has_no_pin() {
        let pins = Pins::parse(&versions("a-b@7")).unwrap();
        let pin = pins.of("file:///t/").unwrap();
        assert_eq!((pin.id.as_str(), pin.version), ("a-b", 7));
        assert!(pins.of("file:///u/").is_err());
    }

    #[test]
    fn other_texts_are_refused() {
        for at in ["7", "a@", "a@-1", "a@x", ""] {
            assert!(Pins::parse(&versions(at)).is_err(), "{at}");
        }
    }

    #[test]
    fn the_pins_end_with_their_scope() {
        let pins = Arc::new(Pins::parse(&versions("a@1")).unwrap());
        futures::executor::block_on(async {
            assert!(current().is_none());
            scope(Arc::clone(&pins), async {
                assert_eq!(current().as_deref(), Some(&*pins));
            })
            .await;
            assert!(current().is_none());
        });
    }
}
