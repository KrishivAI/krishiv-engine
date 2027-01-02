// SPDX-License-Identifier: Apache-2.0
//! The secrets a task gets beside its plan (ADR 0038): the values of the
//! numbered slots that the plan codec writes in place of an inline secret.

use krishiv_common::secret::OptionValue;

/// The values of an encoded plan's secret slots, by slot number.
///
/// It has no serialized form on purpose: whoever sends it does so field by
/// field over a channel meant for secrets. `Debug` prints only the count, and
/// each value's text is cleared when it is dropped.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct TaskSecrets(Vec<OptionValue>);

impl TaskSecrets {
    /// The number of slots.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the plan has no slot.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The value of `slot`, if there is one.
    #[must_use]
    pub fn get(&self, slot: usize) -> Option<&OptionValue> {
        self.0.get(slot)
    }

    /// The values, slot 0 first.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &OptionValue> {
        self.0.iter()
    }
}

/// The values of slots 0, 1, 2.. in that order.
impl FromIterator<OptionValue> for TaskSecrets {
    fn from_iter<I: IntoIterator<Item = OptionValue>>(values: I) -> Self {
        Self(values.into_iter().collect())
    }
}

impl std::fmt::Debug for TaskSecrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TaskSecrets({} slots)", self.0.len())
    }
}
