// SPDX-License-Identifier: Apache-2.0
//! D1 and D2: the plan's stateful operators against the manifest's (design `0.4-S6-S7-state.md`).
//!
//! SKELETON (2026-12-18): not in `lib.rs` yet. Intended surface, fixed by `plan_check/tests.rs`:
//! - `OperatorKind` (`StateStoreSave`, `Dedupe`, ... with Spark's `OperatorName` strings).
//! - `OperatorDescriptor { kind, lineage, key_schema, value_schema, value_encoding_version }`,
//!   stored in the manifest's `operators` map with `next_operator_id` (format table, §4).
//! - `Matching::{Ordinal, Lineage}`: Spark-API queries match by ordinal (numbered from the sink
//!   end, as Spark does) and need an equal kind; pipelines match by lineage, unique or refused.
//! - `check_operators(stored, plan, matching, schema_check) -> Result<(), KrishivError>`: operators
//!   first, then key, then value; names ignored, types and field counts exact, only nullable to
//!   not null passes. `schema_check == false` skips the schema comparison only.
#[cfg(test)]
mod tests;
