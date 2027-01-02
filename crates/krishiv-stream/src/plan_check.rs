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
//!   [`Matching::Lineage`] (Krishiv pipelines) pairs operators by name, then by equal hashes, in
//!   order among equal ones; a stored operator without a certain partner is refused, never guessed.
//! - **Definition** (design `0.4-state-format-1.md` §2, §3): two hashes say what an operator
//!   computes, `lineage` (its input and keys) and `detail` (its own functions and output). The
//!   schemas cannot tell `min(v)` from `max(v)`; `detail` can. A pipeline refuses a changed `detail`.
//!   A Spark-API query starts as Spark does, with one warning ([`definition_changes`]), or is refused
//!   under [`OnDefinitionChange::Error`].
//! - **Schemas** (`DataType.equalsIgnoreNameAndCompatibleNullability(new, stored)`): names are not
//!   compared, types and field counts are; only a nullable field (array element, map value) that
//!   becomes not null passes. `dedupe` stores an empty placeholder value, so its value schema is
//!   not compared (Spark's `formatValidationCheckValue = false`). `stateSchemaCheck = false` skips
//!   the schema comparison, never the operator one.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::config::{Config, ConfigValue, STREAM_RESTORE_ON_DEFINITION_CHANGE};
use krishiv_common::error::{
    InternalError, InvalidLogVersionMaxSupportedVersion, KrishivError,
    StateStoreKeySchemaNotCompatible, StateStoreValueSchemaNotCompatible,
    StreamingStatefulOperatorNotMatchInStateMetadata,
};
use krishiv_exec::rows::norm_key::state_base;
use krishiv_state::StateOperatorId;
use krishiv_types::{DataType, StructField, StructType};

use crate::state_layout::StatePlace;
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

/// The two hashes of an operator's definition, in one hash version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperatorHashes {
    /// As [`OperatorDescriptor::lineage`].
    pub lineage: u64,
    /// As [`OperatorDescriptor::detail`].
    pub detail: u64,
}

/// A stateful operator as the manifest stores it and as the restarted plan declares it (D1, D2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorDescriptor {
    /// The kind.
    pub kind: OperatorKind,
    /// The lineage hash (D1): kind, sources, upstream operators and keys; not names, not the
    /// operator's own aggregate functions.
    pub lineage: u64,
    /// The hash of what the operator itself computes: its functions, their arguments and its
    /// output expressions. It leaves `lineage` out, so an upstream edit does not change it. The
    /// watermark delay and the TTL are in neither hash.
    pub detail: u64,
    /// The name the query gave the operator's state, at most [`Self::MAX_NAME_CHARS`] characters,
    /// unique in the query and compared byte by byte. Only [`Matching::Lineage`] reads it.
    pub name: Option<String>,
    /// Both hashes as version [`LINEAGE_VERSION`]` - 1` computes them, for a checkpoint of the
    /// release before. The plan's side only: a manifest never stores it.
    pub previous: Option<OperatorHashes>,
    /// The states, by name.
    pub states: BTreeMap<String, StateSchemas>,
}

impl OperatorDescriptor {
    /// The name of an operator's only state, as Spark names it.
    pub const DEFAULT_STATE: &'static str = "default";

    /// The longest name, in characters.
    pub const MAX_NAME_CHARS: usize = 128;

    /// An operator with one state, [`Self::DEFAULT_STATE`], value encoding version 1, both hashes 0
    /// and no name.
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
            detail: 0,
            name: None,
            previous: None,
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

    /// This operator with `detail`.
    #[must_use]
    pub fn with_detail(mut self, detail: u64) -> Self {
        self.detail = detail;
        self
    }

    /// This operator with `name`; the plan check refuses one that is too long or not unique.
    #[must_use]
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// This operator with its hashes in the version before [`LINEAGE_VERSION`].
    #[must_use]
    pub fn with_previous(mut self, previous: OperatorHashes) -> Self {
        self.previous = Some(previous);
        self
    }

    /// The operator at `at`, for a message.
    fn describe(&self, at: usize) -> String {
        let kind = self.kind.spark_name();
        match &self.name {
            Some(name) => format!("operator {at} (`{kind}`, named `{name}`)"),
            None => format!("operator {at} (`{kind}`)"),
        }
    }
}

/// Whether the operators' names keep the rules of [`OperatorDescriptor::name`]; the error says
/// which does not.
pub(crate) fn check_names<'a>(
    operators: impl IntoIterator<Item = &'a OperatorDescriptor>,
) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    for name in operators.into_iter().filter_map(|op| op.name.as_deref()) {
        let max = OperatorDescriptor::MAX_NAME_CHARS;
        let chars = name.chars().count();
        if !(1..=max).contains(&chars) {
            return Err(format!(
                "a state name has {chars} characters, not 1 to {max}"
            ));
        }
        if !seen.insert(name) {
            return Err(format!("two stateful operators have the name {name:?}"));
        }
    }
    Ok(())
}

/// `check_names` of a query's plan.
///
/// # Errors
/// `INTERNAL_ERROR` for a name that is empty, too long or used twice.
pub fn check_plan_names(plan: &[OperatorDescriptor]) -> Result<(), KrishivError> {
    check_names(plan).map_err(|message| InternalError { message }.into())
}

/// The version of both hashes, `lineage` and `detail`, this build computes. A checkpoint of the
/// version before is compared with [`OperatorDescriptor::previous`]; any other version has hashes
/// this build cannot reproduce, and [`Matching::Lineage`] refuses it, never guesses.
pub const LINEAGE_VERSION: u16 = 1;

/// A stateful operator as the manifest stores it (D1): its place in the plan and its descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredOperator {
    /// The position in Spark's order, the operator nearest the sink 0.
    pub ordinal: u32,
    /// The [`LINEAGE_VERSION`] that computed `descriptor.lineage` and `descriptor.detail`.
    pub lineage_version: u16,
    /// Kind, hashes, name and states.
    pub descriptor: OperatorDescriptor,
    /// The slot and the value schema id of every state of `descriptor`, by the same names.
    pub places: BTreeMap<String, StatePlace>,
    /// The state TTL the operator last wrote its state with, `None` without one (S14).
    pub ttl: Option<StateTtl>,
}

/// What a restart of a Spark-API query does when an operator's definition is not the
/// checkpoint's (`krishiv.stream.restore.onDefinitionChange`). A pipeline always refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnDefinitionChange {
    /// Start as Spark does, with a warning.
    #[default]
    Spark,
    /// Refuse the start.
    Error,
}

impl OnDefinitionChange {
    /// The setting in `config`.
    #[must_use]
    pub fn from_config(config: &Config) -> Self {
        match config
            .get(&STREAM_RESTORE_ON_DEFINITION_CHANGE)
            .and_then(ConfigValue::as_str)
        {
            Some("error") => Self::Error,
            _ => Self::Spark,
        }
    }
}

/// D1 and D2 against a manifest's operators: they are put in ordinal order and paired with `plan`
/// by [`match_operators`], with the plan's hashes in the version the manifest stored.
///
/// Returns, for every pair, the stored operator's id and the plan operator's index; a plan
/// operator in no pair is new.
///
/// # Errors
/// As [`check_plan_names`] and [`match_operators`]. Also
/// `STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA` under [`Matching::Lineage`] when the
/// stored hashes are of a version this build cannot compute, and under [`Matching::Ordinal`] with
/// [`OnDefinitionChange::Error`] when there are [`definition_changes`].
pub fn check_manifest_operators(
    stored: &BTreeMap<StateOperatorId, StoredOperator>,
    plan: &[OperatorDescriptor],
    matching: Matching,
    schema_check: bool,
    on_definition_change: OnDefinitionChange,
) -> Result<Vec<(StateOperatorId, usize)>, KrishivError> {
    check_plan_names(plan)?;
    if stored.is_empty() {
        return Ok(Vec::new());
    }
    let ordered = in_order(stored);
    let descriptors: Vec<OperatorDescriptor> = ordered
        .iter()
        .map(|(_, op)| op.descriptor.clone())
        .collect();
    let pairs = match matching {
        Matching::Ordinal => {
            let pairs = match_operators(&descriptors, plan, matching, schema_check)?;
            if on_definition_change == OnDefinitionChange::Error
                && let Some(why) = definition_changes(stored, plan)
            {
                return Err(not_match_because(&descriptors, plan, why));
            }
            pairs
        }
        Matching::Lineage => {
            let plan = plan_in_stored_version(&ordered, plan)
                .ok_or_else(|| not_match_because(&descriptors, plan, NOT_COMPARABLE.to_owned()))?;
            match_operators(&descriptors, &plan, matching, schema_check)?
        }
    };
    Ok(pairs
        .into_iter()
        .filter_map(|(s, p)| ordered.get(s).map(|(id, _)| (**id, p)))
        .collect())
}

/// What differs between the definitions of the operators a Spark-API query restores and its
/// plan's, by position; `None` when nothing does. Spark starts such a query and reads the old state
/// with the new definition.
#[must_use]
pub fn definition_changes(
    stored: &BTreeMap<StateOperatorId, StoredOperator>,
    plan: &[OperatorDescriptor],
) -> Option<String> {
    if stored.is_empty() {
        return None;
    }
    let ordered = in_order(stored);
    let Some(plan) = plan_in_stored_version(&ordered, plan) else {
        return Some(NOT_COMPARABLE.to_owned());
    };
    let changes: Vec<String> = ordered
        .iter()
        .zip(&plan)
        .enumerate()
        .filter_map(|(i, ((_, old), new))| {
            let what = match (
                old.descriptor.lineage != new.lineage,
                old.descriptor.detail != new.detail,
            ) {
                (false, false) => return None,
                (true, false) => "its input or keys changed",
                (false, true) => "its functions or output changed",
                (true, true) => "its input or keys, and its functions or output, changed",
            };
            Some(format!("{}: {what}", new.describe(i)))
        })
        .collect();
    (!changes.is_empty()).then(|| changes.join("; "))
}

const NOT_COMPARABLE: &str = "the checkpoint's operator hashes are of a version this build cannot \
                              compute, so the operators' definitions cannot be compared";

fn in_order(
    stored: &BTreeMap<StateOperatorId, StoredOperator>,
) -> Vec<(&StateOperatorId, &StoredOperator)> {
    let mut ordered: Vec<_> = stored.iter().collect();
    ordered.sort_by_key(|(_, op)| op.ordinal);
    ordered
}

/// `plan` with its hashes in the one version all `stored` operators have; `None` when they differ
/// among themselves or the plan has no hashes in it.
fn plan_in_stored_version(
    stored: &[(&StateOperatorId, &StoredOperator)],
    plan: &[OperatorDescriptor],
) -> Option<Vec<OperatorDescriptor>> {
    let version = stored.first()?.1.lineage_version;
    if stored.iter().any(|(_, op)| op.lineage_version != version) {
        return None;
    }
    if version == LINEAGE_VERSION {
        return Some(plan.to_vec());
    }
    if version.checked_add(1) != Some(LINEAGE_VERSION) {
        return None;
    }
    plan.iter()
        .map(|op| {
            let OperatorHashes { lineage, detail } = op.previous?;
            Some(op.clone().with_lineage(lineage).with_detail(detail))
        })
        .collect()
}

/// How stored operators pair with the plan's (D1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Matching {
    /// Spark-API queries: by position, numbered from the sink end; kinds must be equal.
    Ordinal,
    /// Krishiv pipelines: equal names first; then equal kind, lineage and detail, in order among
    /// equal ones; then equal kind and lineage when one operator is left on each side, which only
    /// serves to say that its detail changed. A name picks the partner and nothing more: kind,
    /// schemas and detail are still checked.
    Lineage,
}

/// Pairs `stored` with `plan` (D1) and compares each pair's schemas (D2) unless `schema_check` is
/// off, then under [`Matching::Lineage`] each pair's `detail`, always. Operators are in Spark's
/// order, the one nearest the sink first.
///
/// Returns `(stored index, plan index)` for every pair; a plan operator in no pair is new and
/// starts with empty state (only under [`Matching::Lineage`]).
///
/// # Errors
/// `STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA` when the operators do not pair, then
/// `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE` or `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE` for the
/// first state whose schema changed in a way Spark refuses, then the first class again for a pair
/// whose `detail` differs under [`Matching::Lineage`];
/// `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION` before those, also with `schema_check` off, for a
/// stored state whose `value_encoding_version` is above the plan operator's (D5), and, there too,
/// `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE` for a state whose key format changed and the first class for an aggregate
/// none of whose stored states the plan's reads.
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
        check_key_formats(&stored[s], &plan[p])?;
    }
    if let Some(&(s, p)) = (pairs.iter()).find(|&&(s, p)| !keeps_state(&stored[s], &plan[p])) {
        let names = |op: &OperatorDescriptor| op.states.keys().cloned().collect::<Vec<_>>();
        let why = format!(
            "{}: its state is laid out in another way (`{}`, in the checkpoint `{}`), as after a watermark was added, \
             removed or moved to another grouping key",
            plan[p].describe(p),
            names(&plan[p]).join("`, `"),
            names(&stored[s]).join("`, `"),
        );
        return Err(not_match_because(stored, plan, why));
    }
    if schema_check {
        for &(s, p) in &pairs {
            check_schemas(&stored[s], &plan[p])?;
        }
    }
    if matching == Matching::Lineage
        && let Some(&(_, p)) = pairs
            .iter()
            .find(|&&(s, p)| stored[s].detail != plan[p].detail)
    {
        let why = format!(
            "{}: its functions or output changed, so its state has another meaning",
            plan[p].describe(p)
        );
        return Err(not_match_because(stored, plan, why));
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

/// The pairs of [`Matching::Lineage`]; `None` when a stored operator has no certain partner.
fn lineage_pairs(
    stored: &[OperatorDescriptor],
    plan: &[OperatorDescriptor],
) -> Option<Vec<(usize, usize)>> {
    fn group<K: Ord>(
        ops: &[OperatorDescriptor],
        left: &BTreeSet<usize>,
        key: impl Fn(&OperatorDescriptor) -> K,
    ) -> BTreeMap<K, Vec<usize>> {
        let mut by: BTreeMap<K, Vec<usize>> = BTreeMap::new();
        for &i in left {
            by.entry(key(&ops[i])).or_default().push(i);
        }
        by
    }
    // Two names that differ (equal ones pair first) are two operators, whatever the hashes say.
    let both_named = |s: usize, p: usize| stored[s].name.is_some() && plan[p].name.is_some();
    let mut pairs = Vec::with_capacity(stored.len());
    let mut stored_left: BTreeSet<usize> = (0..stored.len()).collect();
    let mut plan_left: BTreeSet<usize> = (0..plan.len()).collect();

    for (s, old) in stored.iter().enumerate() {
        let Some(name) = &old.name else { continue };
        let Some(p) = plan.iter().position(|op| op.name.as_ref() == Some(name)) else {
            continue;
        };
        if old.kind != plan[p].kind {
            return None;
        }
        stored_left.remove(&s);
        plan_left.remove(&p);
        pairs.push((s, p));
    }

    let same = |op: &OperatorDescriptor| (op.kind, op.lineage, op.detail);
    let in_plan = group(plan, &plan_left, same);
    for (key, olds) in group(stored, &stored_left, same) {
        let Some(news) = in_plan.get(&key) else {
            continue;
        };
        if olds.len() != news.len() {
            return None;
        }
        for (&s, &p) in olds.iter().zip(news) {
            if both_named(s, p) {
                return None;
            }
            stored_left.remove(&s);
            plan_left.remove(&p);
            pairs.push((s, p));
        }
    }

    let input = |op: &OperatorDescriptor| (op.kind, op.lineage);
    let in_plan = group(plan, &plan_left, input);
    for (key, olds) in group(stored, &stored_left, input) {
        let (&[s], Some(&[p])) = (olds.as_slice(), in_plan.get(&key).map(Vec::as_slice)) else {
            return None;
        };
        if both_named(s, p) {
            return None;
        }
        pairs.push((s, p));
    }
    pairs.sort_unstable();
    Some(pairs)
}

/// [`not_match`], whose parameters are Spark's and show only the kinds, with `why` as its cause.
fn not_match_because(
    stored: &[OperatorDescriptor],
    plan: &[OperatorDescriptor],
    why: String,
) -> KrishivError {
    not_match(stored, plan).with_cause(InternalError { message: why }.into())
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
/// no stored one is new and starts empty (tested, `states_pair_by_name_within_an_operator`). The
/// same state under another key format is neither: [`check_key_formats`] refuses it before.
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

/// Whether the aggregate `plan` reads any state of `stored`. Its state's name says how the key is laid out, so with no
/// name in common it would start empty while the sources go on: the groups so far would be lost without a word. Other
/// kinds may drop and add states.
fn keeps_state(stored: &OperatorDescriptor, plan: &OperatorDescriptor) -> bool {
    plan.kind != OperatorKind::StateStoreSave
        || stored.states.is_empty()
        || (plan.states.keys()).any(|new| {
            stored
                .states
                .keys()
                .any(|old| state_base(old) == state_base(new))
        })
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

/// A state's name holds the format of its keys (`<base>.k1`, `<base>.k1.c1` with a collated key).
/// A stored state the plan has only in another format is a hard error, also with the schema check
/// off: taken as one state dropped and one added, the query would go on with empty state.
fn check_key_formats(
    stored: &OperatorDescriptor,
    plan: &OperatorDescriptor,
) -> Result<(), KrishivError> {
    for (name, new) in &plan.states {
        if stored.states.contains_key(name) {
            continue;
        }
        let same = |old: &&String| {
            !plan.states.contains_key(*old) && state_base(old.as_str()) == state_base(name)
        };
        let Some((old_name, old)) = stored.states.iter().find(|(old, _)| same(old)) else {
            continue;
        };
        return Err(KrishivError::from(StateStoreKeySchemaNotCompatible {
            stored_key_schema: struct_string(&old.key),
            new_key_schema: struct_string(&new.key),
        })
        .with_cause(
            InternalError {
                message: format!(
                    "the `{}` operator stored its state as `{old_name}`; the plan's keys are in \
                     another format, `{name}`, and cannot read it",
                    plan.kind.spark_name()
                ),
            }
            .into(),
        ));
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
