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
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Claim(Vec<String>);

impl Claim {
    /// Claims the queue that each of `names` stands for, in one spelling whatever the options wrote; `option` is the one
    /// that names it. Two readers have the same queue when they share any name: its own one, which another endpoint does not
    /// change, or the address of the requests, which one endpoint can give to several names.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` while another reader has it.
    pub(crate) fn new(option: &str, names: Vec<String>) -> Result<Self, KrishivError> {
        let mut claimed = claimed();
        if names.iter().any(|name| claimed.contains(name)) {
            return Err(invalid(
                option,
                "another stream already reads this queue: give each stream a queue of its own",
            ));
        }
        claimed.extend(names.iter().cloned());
        Ok(Self(names))
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        let mut claimed = claimed();
        for name in &self.0 {
            claimed.remove(name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_shared_name_is_enough_and_a_refused_claim_keeps_nothing() {
        let claim = |names: [&str; 2]| {
            let names = names.map(|name| format!("claim test {name}"));
            Claim::new("cloudFiles.queueName", names.into())
        };
        let first = claim(["a", "b"]).unwrap();
        claim(["a", "c"]).unwrap_err();
        claim(["c", "b"]).unwrap_err();
        let other = claim(["c", "d"]).unwrap();
        drop(first);
        claim(["a", "b"]).unwrap();
        claim(["a", "d"]).unwrap_err();
        drop(other);
        claim(["a", "d"]).unwrap();
    }
}
