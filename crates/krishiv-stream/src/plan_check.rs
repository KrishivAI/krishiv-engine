// SPDX-License-Identifier: Apache-2.0
//! D1 and D2 (design `0.4-S6-S7-state.md`): a restarted plan's stateful operators against the ones
//! the manifest stored, before any state is read (S0 §5.4 step 3a).
//!
//! The order is Spark's (apache/spark v4.2.0, `IncrementalExecution.checkOperatorValidWithMetadata`
//! then `StateSchemaCompatibilityChecker.check`): operators first, then each state's key schema,
//! then its value schema.
//! - **Operators** ([`Matching::Ordinal`], Spark-API queries): the operator at each ordinal, numbered
//!   from the sink end as Spark numbers them, needs the stored kind. A removed or an added operator
//!   is refused too (`not found` on one side). No stored operator skips the check, as in Spark.
//!   [`Matching::Lineage`] (Krishiv pipelines) pairs operators by lineage; equal lineages pair in
//!   order, and a stored lineage without exactly as many plan operators is refused, never guessed.
//! - **Schemas** (`DataType.equalsIgnoreNameAndCompatibleNullability(new, stored)`): names are not
//!   compared, types and field counts are; only a nullable field (array element, map value) that
//!   becomes not null passes. `dedupe` stores an empty placeholder value, so its value schema is
//!   not compared (Spark's `formatValidationCheckValue = false`). `stateSchemaCheck = false` skips
//!   the schema comparison, never the operator one.

use std::collections::BTreeMap;

use krishiv_common::error::{
    InternalError, InvalidLogVersionMaxSupportedVersion, KrishivError,
    StateStoreKeySchemaNotCompatible, StateStoreValueSchemaNotCompatible,
    StreamingStatefulOperatorNotMatchInStateMetadata,
};
use krishiv_state::StateOperatorId;
use krishiv_types::{DataType, StructField, StructType};

use crate::ttl::StateTtl;

/// A stateful operator's kind, with Spark's `StateStoreWriter.shortName`
/// (`StatefulOperatorsUtils` at v4.2.0).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum OperatorKind {
    /// A streaming aggregate (`StateStoreSaveExec`).
    StateStoreSave,
    /// A session-window aggregate (`SessionWindowStateStoreSaveExec`).
    SessionWindowStateStoreSave,
    /// `dropDuplicates` (`StreamingDeduplicateExec`).
    Dedupe,
    /// `dropDuplicatesWithinWatermark`.
    DedupeWithinWatermark,
    /// A stream-stream join.
    SymmetricHashJoin,
    /// `flatMapGroupsWithState` / `mapGroupsWithState`.
    FlatMapGroupsWithState,
    /// A streaming `limit`.
    GlobalLimit,
    /// `transformWithState`.
    TransformWithState,
}

impl OperatorKind {
    /// Spark's name for the kind, as its errors and state metadata print it.
    #[must_use]
    pub fn spark_name(self) -> &'static str {
        match self {
            Self::StateStoreSave => "stateStoreSave",
            Self::SessionWindowStateStoreSave => "sessionWindowStateStoreSaveExec",
            Self::Dedupe => "dedupe",
            Self::DedupeWithinWatermark => "dedupeWithinWatermark",
            Self::SymmetricHashJoin => "symmetricHashJoin",
            Self::FlatMapGroupsWithState => "flatMapGroupsWithState",
            Self::GlobalLimit => "globalLimit",
            Self::TransformWithState => "transformWithStateExec",
        }
    }

    /// Every kind, in declaration order.
    pub const ALL: [Self; 8] = [
        Self::StateStoreSave,
        Self::SessionWindowStateStoreSave,
        Self::Dedupe,
        Self::DedupeWithinWatermark,
        Self::SymmetricHashJoin,
        Self::FlatMapGroupsWithState,
        Self::GlobalLimit,
        Self::TransformWithState,
    ];

    /// The kind [`Self::spark_name`] names.
    #[must_use]
    pub fn from_spark_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.spark_name() == name)
    }

    /// Whether the value schema is compared: `dedupe` stores a placeholder value.
    fn checks_value(self) -> bool {
        self != Self::Dedupe
    }
}

/// One named state of an operator (a join has several): its schemas and value format.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateSchemas {
    /// The key's fields.
    pub key: Vec<StructField>,
    /// The value's fields.
    pub value: Vec<StructField>,
    /// The value encoding's format version byte.
    pub value_encoding_version: u8,
}

/// A stateful operator as the manifest stores it and as the restarted plan declares it (D1, D2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorDescriptor {
    /// The kind.
    pub kind: OperatorKind,
    /// The lineage hash (D1): kind, sources, upstream operators and keys; not names, not the
    /// operator's own aggregate functions. Only [`Matching::Lineage`] reads it.
    pub lineage: u64,
    /// The states, by name.
    pub states: BTreeMap<String, StateSchemas>,
}

impl OperatorDescriptor {
    /// The name of an operator's only state, as Spark names it.
    pub const DEFAULT_STATE: &'static str = "default";

    /// An operator with one state, [`Self::DEFAULT_STATE`], value encoding version 1, lineage 0.
    #[must_use]
    pub fn new(kind: OperatorKind, key: Vec<StructField>, value: Vec<StructField>) -> Self {
        let states = BTreeMap::from([(
            Self::DEFAULT_STATE.to_owned(),
            StateSchemas {
                key,
                value,
                value_encoding_version: 1,
            },
        )]);
        Self {
            kind,
            lineage: 0,
            states,
        }
    }

    /// This operator with its [`Self::DEFAULT_STATE`] named `name`, the name the operator opens it
    /// under and puts in its snapshots.
    #[must_use]
    pub fn with_state_name(mut self, name: String) -> Self {
        if let Some(schemas) = self.states.remove(Self::DEFAULT_STATE) {
            self.states.insert(name, schemas);
        }
        self
    }

    /// This operator with `lineage`.
    #[must_use]
    pub fn with_lineage(mut self, lineage: u64) -> Self {
        self.lineage = lineage;
        self
    }
}

/// The lineage hash version this build computes. A stored operator with another version has a
/// lineage this build cannot reproduce: [`Matching::Lineage`] refuses it, never guesses.
pub const LINEAGE_VERSION: u16 = 1;

/// A stateful operator as the manifest stores it (D1): its place in the plan and its descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredOperator {
    /// The position in Spark's order, the operator nearest the sink 0.
    pub ordinal: u32,
    /// The [`LINEAGE_VERSION`] that computed `descriptor.lineage`.
    pub lineage_version: u16,
    /// Kind, lineage and states.
    pub descriptor: OperatorDescriptor,
    /// The state TTL the operator last wrote its state with, `None` without one (S14).
    pub ttl: Option<StateTtl>,
}

/// D1 and D2 against a manifest's operators: they are put in ordinal order and paired with `plan`
/// by [`match_operators`].
///
/// Returns, for every pair, the stored operator's id and the plan operator's index; a plan
/// operator in no pair is new.
///
/// # Errors
/// As [`match_operators`]; under [`Matching::Lineage`] a stored operator whose lineage version is
/// not [`LINEAGE_VERSION`] does not pair (`STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA`).
pub fn check_manifest_operators(
    stored: &BTreeMap<StateOperatorId, StoredOperator>,
    plan: &[OperatorDescriptor],
    matching: Matching,
    schema_check: bool,
) -> Result<Vec<(StateOperatorId, usize)>, KrishivError> {
    let mut ordered: Vec<(&StateOperatorId, &StoredOperator)> = stored.iter().collect();
    ordered.sort_by_key(|(_, op)| op.ordinal);
    let descriptors: Vec<OperatorDescriptor> = ordered
        .iter()
        .map(|(_, op)| op.descriptor.clone())
        .collect();
    if matching == Matching::Lineage
        && ordered
            .iter()
            .any(|(_, op)| op.lineage_version != LINEAGE_VERSION)
    {
        return Err(not_match(&descriptors, plan));
    }
    let pairs = match_operators(&descriptors, plan, matching, schema_check)?;
    Ok(pairs
        .into_iter()
        .filter_map(|(s, p)| ordered.get(s).map(|(id, _)| (**id, p)))
        .collect())
}

/// How stored operators pair with the plan's (D1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Matching {
    /// Spark-API queries: by position, numbered from the sink end; kinds must be equal.
    Ordinal,
    /// Krishiv pipelines: by lineage and kind; equal lineages pair in order.
    Lineage,
}

/// Pairs `stored` with `plan` (D1) and compares each pair's schemas (D2) unless `schema_check` is
/// off. Operators are in Spark's order, the one nearest the sink first.
///
/// Returns `(stored index, plan index)` for every pair; a plan operator in no pair is new and
/// starts with empty state (only under [`Matching::Lineage`]).
///
/// # Errors
/// `STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA` when the operators do not pair, then
/// `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE` or `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE` for the
/// first state whose schema changed in a way Spark refuses;
/// `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION` before those, also with `schema_check` off, for a
/// stored state whose `value_encoding_version` is above the plan operator's (D5).
pub fn match_operators(
    stored: &[OperatorDescriptor],
    plan: &[OperatorDescriptor],
    matching: Matching,
    schema_check: bool,
) -> Result<Vec<(usize, usize)>, KrishivError> {
    if stored.is_empty() {
        return Ok(Vec::new());
    }
    let pairs = match matching {
        Matching::Ordinal => ordinal_pairs(stored, plan),
        Matching::Lineage => lineage_pairs(stored, plan),
    }
    .ok_or_else(|| not_match(stored, plan))?;
    for &(s, p) in &pairs {
        check_value_encoding(&stored[s], &plan[p])?;
    }
    if schema_check {
        for &(s, p) in &pairs {
            check_schemas(&stored[s], &plan[p])?;
        }
    }
    Ok(pairs)
}

/// [`match_operators`] without the pairs.
///
/// # Errors
/// As [`match_operators`].
pub fn check_operators(
    stored: &[OperatorDescriptor],
    plan: &[OperatorDescriptor],
    matching: Matching,
    schema_check: bool,
) -> Result<(), KrishivError> {
    match_operators(stored, plan, matching, schema_check).map(drop)
}

fn ordinal_pairs(
    stored: &[OperatorDescriptor],
    plan: &[OperatorDescriptor],
) -> Option<Vec<(usize, usize)>> {
    (stored.len() == plan.len() && stored.iter().zip(plan).all(|(s, p)| s.kind == p.kind))
        .then(|| (0..stored.len()).map(|i| (i, i)).collect())
}

fn lineage_pairs(
    stored: &[OperatorDescriptor],
    plan: &[OperatorDescriptor],
) -> Option<Vec<(usize, usize)>> {
    let group = |ops: &[OperatorDescriptor]| {
        let mut by: BTreeMap<(u64, OperatorKind), Vec<usize>> = BTreeMap::new();
        for (i, op) in ops.iter().enumerate() {
            by.entry((op.lineage, op.kind)).or_default().push(i);
        }
        by
    };
    let in_plan = group(plan);
    let mut pairs = Vec::with_capacity(stored.len());
    for (key, s) in group(stored) {
        let p = in_plan.get(&key).filter(|p| p.len() == s.len())?;
        pairs.extend(s.into_iter().zip(p.iter().copied()));
    }
    pairs.sort_unstable();
    Some(pairs)
}

fn not_match(stored: &[OperatorDescriptor], plan: &[OperatorDescriptor]) -> KrishivError {
    let render = |ops: &[OperatorDescriptor]| {
        ops.iter()
            .enumerate()
            .map(|(i, op)| {
                format!(
                    "(OperatorId: {i} -> OperatorName: {})",
                    op.kind.spark_name()
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    StreamingStatefulOperatorNotMatchInStateMetadata {
        ops_in_metadata_seq: render(stored),
        ops_in_cur_batch_seq: render(plan),
    }
    .into()
}

/// Key, then value, for every state both sides have. A state only the plan has is new.
///
/// States pair by name within an operator, under both matchings (Fable r1 nit 4): a stored state
/// the plan no longer declares is not compared (its data is left unread), and a plan state with
/// no stored one is new and starts empty (tested, `states_pair_by_name_within_an_operator`).
/// The name of a normalized key's state also holds the key format and whether the key is collated
/// (`krishiv_exec::rows::norm_key::state_name`), so a key column whose collation changed gives
/// another name: such a state is compared with the stored one of the same base name.
fn check_schemas(
    stored: &OperatorDescriptor,
    plan: &OperatorDescriptor,
) -> Result<(), KrishivError> {
    for (name, new) in &plan.states {
        let same_base = || {
            let base = keyed_base(name)?;
            let mut states = stored.states.iter();
            states.find_map(|(n, old)| (keyed_base(n) == Some(base)).then_some(old))
        };
        let Some(old) = stored.states.get(name).or_else(same_base) else {
            continue;
        };
        if !fields_compatible(&new.key, &old.key) {
            return Err(StateStoreKeySchemaNotCompatible {
                stored_key_schema: struct_string(&old.key),
                new_key_schema: struct_string(&new.key),
            }
            .into());
        }
        if plan.kind.checks_value() && !fields_compatible(&new.value, &old.value) {
            return Err(StateStoreValueSchemaNotCompatible {
                stored_value_schema: struct_string(&old.value),
                new_value_schema: struct_string(&new.value),
            }
            .into());
        }
    }
    Ok(())
}

/// `agg` of `agg.k1` and `agg.k1.c1`; `None` for a name without a key format.
fn keyed_base(name: &str) -> Option<&str> {
    let (base, format) = name.split_once(".k")?;
    format
        .starts_with(|c: char| c.is_ascii_digit())
        .then_some(base)
}

/// D5: a stored state whose value encoding is newer than the plan's operator reads is a hard
/// version error, also with the schema check off (the bytes would be misread, not refused).
fn check_value_encoding(
    stored: &OperatorDescriptor,
    plan: &OperatorDescriptor,
) -> Result<(), KrishivError> {
    for (name, new) in &plan.states {
        let Some(old) = stored.states.get(name) else {
            continue;
        };
        if old.value_encoding_version > new.value_encoding_version {
            return Err(KrishivError::from(InvalidLogVersionMaxSupportedVersion {
                max_supported_version: new.value_encoding_version.to_string(),
                version: old.value_encoding_version.to_string(),
            })
            .with_cause(
                InternalError {
                    message: format!(
                        "state `{name}` of the `{}` operator was written with value encoding \
                         version {}; this build reads up to {}",
                        plan.kind.spark_name(),
                        old.value_encoding_version,
                        new.value_encoding_version
                    ),
                }
                .into(),
            ));
        }
    }
    Ok(())
}

/// Spark's `StructType.toString`.
fn struct_string(fields: &[StructField]) -> String {
    DataType::Struct(StructType::new(fields.iter().cloned())).scala_string()
}

/// `equalsIgnoreNameAndCompatibleNullability(from = new, to = stored)` over a struct's fields.
fn fields_compatible(from: &[StructField], to: &[StructField]) -> bool {
    from.len() == to.len()
        && from.iter().zip(to).all(|(f, t)| {
            (t.nullable() || !f.nullable()) && compatible(f.data_type(), t.data_type())
        })
}

fn compatible(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Array(f), DataType::Array(t)) => {
            (t.contains_null() || !f.contains_null())
                && compatible(f.element_type(), t.element_type())
        }
        (DataType::Map(f), DataType::Map(t)) => {
            (t.value_contains_null() || !f.value_contains_null())
                && compatible(f.key_type(), t.key_type())
                && compatible(f.value_type(), t.value_type())
        }
        (DataType::Struct(f), DataType::Struct(t)) => fields_compatible(f.fields(), t.fields()),
        (f, t) => f == t,
    }
}

#[cfg(test)]
mod tests;
