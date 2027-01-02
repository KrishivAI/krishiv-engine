// SPDX-License-Identifier: Apache-2.0
//! The secrets of a plan that is sent to a task (codec feature
//! `task_secret`, ADR 0038). The plan's bytes hold a numbered slot where an
//! option of a connector is an inline secret or a URL with credentials; the
//! values travel beside the plan, over an encrypted channel, and are never
//! stored with it.

use std::cell::{Cell, RefCell};

use krishiv_common::secret::OptionValue;
use krishiv_exec::physical::PhysicalPlan;
pub use krishiv_exec::physical::TaskSecrets;

use crate::decode::decode_plan;
use crate::encode::encode_plan;
use crate::error::{CodecError, Result, corrupt};
use crate::{Limits, ReaderFeatures};

/// [`encode`](crate::encode) for a plan whose connector options may hold
/// inline secrets or URLs with credentials: the bytes hold a slot for each
/// and the values are returned beside them. The bytes do not depend on the
/// values. A plan without such an option gives the bytes of
/// [`encode`](crate::encode) and no secrets.
///
/// # Errors
/// As [`encode`](crate::encode), which still refuses such a value anywhere
/// but in a connector's options.
pub fn encode_with_secrets(plan: &PhysicalPlan) -> Result<(Vec<u8>, TaskSecrets)> {
    use prost::Message as _;
    let sink = SecretSink(Some(RefCell::default()));
    let (message, sink) = encode_plan(plan, sink)?;
    let values = sink.0.map(RefCell::into_inner).unwrap_or_default();
    Ok((message.encode_to_vec(), values.into_iter().collect()))
}

/// [`decode_with`](crate::decode_with) for a plan written by
/// [`encode_with_secrets`]: each slot gets its value back, so the plan is the
/// one that was encoded.
///
/// # Errors
/// As [`decode`](crate::decode); [`CodecError::MissingSecret`] for a slot
/// `secrets` has no value for, and [`CodecError::Corrupt`] when it has values
/// for slots the plan does not have.
pub fn decode_with_secrets(
    bytes: &[u8],
    limits: &Limits,
    reader: &ReaderFeatures,
    secrets: &TaskSecrets,
) -> Result<PhysicalPlan> {
    decode_plan(bytes, limits, reader, secrets)
}

/// Where the encoder puts the values it may not write. The default refuses
/// them.
#[derive(Default)]
pub(crate) struct SecretSink(Option<RefCell<Vec<OptionValue>>>);

impl SecretSink {
    /// The slot that now holds `value`; `None` when this encoding takes no
    /// secrets.
    pub(crate) fn put(&self, value: &OptionValue) -> Result<Option<u32>> {
        let Some(values) = &self.0 else {
            return Ok(None);
        };
        let mut values = values.borrow_mut();
        let slot = u32::try_from(values.len())
            .map_err(|_| CodecError::Unsupported("more secrets than slots".to_owned()))?;
        values.push(value.clone());
        Ok(Some(slot))
    }
}

/// The decoder's side: slots are read in the order they were numbered.
pub(crate) struct SecretSlots<'a> {
    values: &'a TaskSecrets,
    next: Cell<u32>,
}

impl<'a> SecretSlots<'a> {
    pub(crate) fn new(values: &'a TaskSecrets) -> Self {
        Self {
            values,
            next: Cell::new(0),
        }
    }

    /// The value of `slot`, which the option `key` holds.
    pub(crate) fn take(&self, key: &str, slot: u32) -> Result<OptionValue> {
        if slot != self.next.get() {
            return Err(corrupt("a task secret out of order"));
        }
        self.next.set(slot.saturating_add(1));
        let value = usize::try_from(slot)
            .ok()
            .and_then(|i| self.values.get(i))
            .ok_or_else(|| CodecError::MissingSecret {
                option: key.to_owned(),
                slot,
            })?;
        // Only what the encoder moves to a slot may come from one.
        if !crate::source::is_task_secret(value) {
            return Err(corrupt("a task secret slot with a value that is no secret"));
        }
        Ok(value.clone())
    }

    /// Checks that every value was used: values left over belong to another
    /// plan.
    pub(crate) fn finish(&self) -> Result<()> {
        if self.next.get() as usize == self.values.len() {
            Ok(())
        } else {
            Err(corrupt("more task secrets than the plan has slots"))
        }
    }
}
