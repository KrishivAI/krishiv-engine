// SPDX-License-Identifier: Apache-2.0
//! Where a loader stands, and the state a training checkpoint keeps of it.
//!
//! The order is a pure function of the plan and the epoch, so the state is
//! four values and the same on every rank.

use krishiv_common::error::{KrishivMlLoaderInvalidState, KrishivMlLoaderOtherPlan};
use serde_json::{Value, json};

use crate::error::Result;

/// Version of the state's layout.
pub const STATE_VERSION: u64 = 1;

/// What `state_dict()` returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoaderState {
    /// The plan the position belongs to.
    pub plan_hash: String,
    /// The epoch.
    pub epoch: u64,
    /// Batches of the epoch handed out so far.
    pub step: u64,
}

impl LoaderState {
    /// The state as JSON: `{version, plan_hash, epoch, step}`.
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "version": STATE_VERSION,
            "plan_hash": self.plan_hash,
            "epoch": self.epoch,
            "step": self.step,
        })
    }

    /// Reads a state [`Self::to_json`] wrote.
    ///
    /// # Errors
    /// `KRISHIV_ML_LOADER.INVALID_STATE` for another version, or a field that
    /// is missing or not of its type.
    pub fn from_json(value: &Value) -> Result<Self> {
        let number = |name: &str| {
            value
                .get(name)
                .and_then(Value::as_u64)
                .ok_or_else(|| invalid(format!("`{name}` is missing or not a whole number")))
        };
        let version = number("version")?;
        if version != STATE_VERSION {
            return Err(invalid(format!(
                "it has version {version}; this release reads version {STATE_VERSION}"
            )));
        }
        let plan_hash = value
            .get("plan_hash")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("`plan_hash` is missing or not a string".to_owned()))?;
        Ok(Self {
            plan_hash: plan_hash.to_owned(),
            epoch: number("epoch")?,
            step: number("step")?,
        })
    }
}

/// The position of a running loader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoaderPosition {
    plan_hash: String,
    epoch: u64,
    step: u64,
    /// The step comes from a loaded state that no iteration has used yet.
    resumed: bool,
}

impl LoaderPosition {
    /// The start of epoch 0 of a plan.
    #[must_use]
    pub fn new(plan_hash: String) -> Self {
        Self {
            plan_hash,
            epoch: 0,
            step: 0,
            resumed: false,
        }
    }

    /// The epoch.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The next step.
    #[must_use]
    pub fn step(&self) -> u64 {
        self.step
    }

    /// The state to save.
    #[must_use]
    pub fn state(&self) -> LoaderState {
        LoaderState {
            plan_hash: self.plan_hash.clone(),
            epoch: self.epoch,
            step: self.step,
        }
    }

    /// Takes over a saved state; the next iteration continues there.
    ///
    /// # Errors
    /// `KRISHIV_ML_LOADER.OTHER_PLAN` for a state of another plan.
    pub fn load(&mut self, state: &LoaderState) -> Result<()> {
        if state.plan_hash != self.plan_hash {
            return Err(KrishivMlLoaderOtherPlan {
                state_plan: state.plan_hash.clone(),
                plan: self.plan_hash.clone(),
            }
            .into());
        }
        self.epoch = state.epoch;
        self.step = state.step;
        self.resumed = true;
        Ok(())
    }

    /// Goes to the start of `epoch`, except when a state of that very epoch
    /// was just loaded: then its step stays, so the usual loop
    /// (`load_state_dict`, then `set_epoch` in every round) resumes.
    pub fn set_epoch(&mut self, epoch: u64) {
        if !(self.resumed && self.epoch == epoch) {
            self.step = 0;
            self.resumed = false;
        }
        self.epoch = epoch;
    }

    /// Starts an iteration over an epoch of `steps` steps and returns its
    /// first step: the loaded one, or 0. A state saved after the last step
    /// gives `steps`: no batch is left.
    ///
    /// # Errors
    /// `KRISHIV_ML_LOADER.INVALID_STATE` for a loaded step past the epoch's
    /// end.
    pub fn begin(&mut self, steps: u64) -> Result<u64> {
        if !self.resumed {
            self.step = 0;
        } else if self.step > steps {
            return Err(invalid(format!(
                "step {} is past the {steps} steps of epoch {}",
                self.step, self.epoch
            )));
        }
        self.resumed = false;
        Ok(self.step)
    }

    /// Counts one batch handed out.
    pub fn advance(&mut self) {
        self.step += 1;
    }
}

fn invalid(reason: String) -> krishiv_common::error::KrishivError {
    KrishivMlLoaderInvalidState { reason }.into()
}
