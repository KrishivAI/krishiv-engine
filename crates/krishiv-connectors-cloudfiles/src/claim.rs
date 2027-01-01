// SPDX-License-Identifier: Apache-2.0
//! One reader for each queue in this process: two would take each other's messages.

use std::collections::BTreeSet;
use std::sync::{Mutex, MutexGuard, PoisonError};

use krishiv_common::error::KrishivError;

use crate::error::invalid;

static CLAIMED: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

fn claimed() -> MutexGuard<'static, BTreeSet<String>> {
    CLAIMED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The right to read a queue, until it is dropped.
pub(crate) struct Claim(String);

impl Claim {
    /// Claims `queue`, the name of a queue in one spelling whatever the options wrote; `option` is the one that names it.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` while another reader has it.
    pub(crate) fn new(option: &str, queue: String) -> Result<Self, KrishivError> {
        if claimed().insert(queue.clone()) {
            Ok(Self(queue))
        } else {
            Err(invalid(
                option,
                "another stream already reads this queue: give each stream a queue of its own",
            ))
        }
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        claimed().remove(&self.0);
    }
}
