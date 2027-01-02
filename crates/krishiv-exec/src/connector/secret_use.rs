// SPDX-License-Identifier: Apache-2.0
//! [`SecretUse`]: the right of a running read or write to the secrets its connector was opened with.

use std::collections::BTreeMap;

use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_io::IoContext;

use super::resolve_references;
use crate::error::Result;

/// The secret references among the options a connector was opened with, and the I/O context that
/// resolved them.
///
/// The connector keeps the value it was opened with. What is asked again is whether the query may
/// still have it: the context's cache asks the provider once per `krishiv.secrets.refreshInterval`,
/// so a check between two batches is a lookup.
pub(super) struct SecretUse {
    references: BTreeMap<String, OptionValue>,
    io: IoContext,
}

impl SecretUse {
    /// `None` when no option is a secret reference: nothing to ask again.
    pub(super) fn of(options: &BTreeMap<String, OptionValue>, io: &IoContext) -> Option<Self> {
        let references: BTreeMap<_, _> = options
            .iter()
            .filter(|(_, v)| matches!(v, OptionValue::Secret(SecretValue::Reference { .. })))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        (!references.is_empty()).then(|| Self {
            references,
            io: io.clone(),
        })
    }

    /// Passes while every secret may still be read.
    ///
    /// # Errors
    /// What [`resolve_references`] reports: `USAGE` was taken away, the secret was removed, or its
    /// provider has not answered for longer than `krishiv.secrets.maxStaleIntervals` allows.
    pub(super) async fn check(&self) -> Result<()> {
        resolve_references(&self.references, &self.io)
            .await
            .map(drop)
    }
}
