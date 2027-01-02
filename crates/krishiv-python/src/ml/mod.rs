// SPDX-License-Identifier: Apache-2.0
//! The native half of `krishiv.ml`, the ML data loader (ADR 0081).

mod loader;
mod plan;
mod relation;
mod tensor;

pub(crate) use loader::PyMlLoader;
pub(crate) use plan::PyMlLoaderPlan;
