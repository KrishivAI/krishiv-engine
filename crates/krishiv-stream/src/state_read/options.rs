// SPDX-License-Identifier: Apache-2.0
//! The options of the `statestore` source, checked in the order and with the errors of Spark 4.2.0's
//! `StateSourceOptions.apply`. The checks stop once for the log: the default of `batchId` and `changeEndBatchId` is the
//! newest batch, and Spark looks for it only after the checks before it passed.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use krishiv_common::error::{
    KrishivError, StdsCommittedBatchUnavailable, StdsConflictOptions,
    StdsInvalidOptionValueIsEmpty, StdsInvalidOptionValueIsNegative,
    StdsInvalidOptionValueWithMessage, StdsRequiredOptionUnspecified,
};

type Result<T> = std::result::Result<T, KrishivError>;

const DEFAULT_STORE: &str = "default";

/// Which side of a stream-stream join is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum JoinSide {
    /// `left`.
    Left,
    /// `right`.
    Right,
    /// `none`, the default: a state store by its name.
    #[default]
    None,
}

impl fmt::Display for JoinSide {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Left => "left",
            Self::Right => "right",
            Self::None => "none",
        })
    }
}

/// What a read asks for besides the state at one batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// The state at the batch.
    AtBatch,
    /// The state at the batch, rebuilt from an older snapshot (`snapshotStartBatchId`, `snapshotPartitionId`).
    FromSnapshot {
        /// The batch of the snapshot.
        start: i64,
        /// The only partition read.
        partition: i32,
    },
    /// What the batches from `start` changed (`readChangeFeed`); the last one is the read's batch.
    ChangeFeed {
        /// The first batch.
        start: i64,
    },
}

/// The options given, after every check that needs no checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GivenOptions {
    operator_id: i32,
    store_name: String,
    join_side: JoinSide,
    state_var_name: Option<String>,
    read_registered_timers: bool,
    flatten_collection_types: bool,
    batch_id: Option<i64>,
    snapshot_start: Option<i64>,
    snapshot_partition: Option<i32>,
    change_feed: bool,
    change_start: Option<i64>,
    change_end: Option<i64>,
}

/// The checked options of a read, with its batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateReadOptions {
    /// The checkpoint, as errors name it.
    pub location: String,
    /// The batch read; not negative.
    pub batch_id: i64,
    /// Spark's `operatorId`: the operator nearest the sink is 0. Not negative.
    pub operator_id: i32,
    /// The state store's name.
    pub store_name: String,
    /// The side of a join.
    pub join_side: JoinSide,
    /// The state variable of a `transformWithState`.
    pub state_var_name: Option<String>,
    /// Whether the timers of a `transformWithState` are read.
    pub read_registered_timers: bool,
    /// Whether a list or map variable gives a row per element.
    pub flatten_collection_types: bool,
    /// What is read.
    pub mode: Mode,
}

impl StateReadOptions {
    /// Spark's `modifySourceOptions`: an operator that keeps all its states in one store, as ours do, takes another
    /// store name as the name of a state.
    pub(super) fn name_state_by_store(&mut self) {
        if self.store_name != DEFAULT_STORE {
            self.state_var_name = Some(std::mem::replace(
                &mut self.store_name,
                DEFAULT_STORE.to_owned(),
            ));
        }
    }
}

/// Spark's `StateSourceOptions.toString`, the `sourceOptions` of its errors.
impl fmt::Display for StateReadOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "StateSourceOptions(checkpointLocation={}, batchId={}, operatorId={}, storeName={}, joinSide={}, \
             stateVarName={}, flattenCollectionTypes={}",
            self.location,
            self.batch_id,
            self.operator_id,
            self.store_name,
            self.join_side,
            self.state_var_name.as_deref().unwrap_or("None"),
            self.flatten_collection_types,
        )?;
        match self.mode {
            Mode::AtBatch => {}
            Mode::FromSnapshot { start, partition } => write!(
                f,
                ", snapshotStartBatchId={start}, snapshotPartitionId={partition}"
            )?,
            Mode::ChangeFeed { start } => write!(
                f,
                ", changeStartBatchId={start}, changeEndBatchId={}",
                self.batch_id
            )?,
        }
        f.write_str(")")
    }
}

/// `STDS_INVALID_OPTION_VALUE.WITH_MESSAGE` for option `name`.
pub(super) fn invalid(name: &str, message: impl Into<String>) -> KrishivError {
    StdsInvalidOptionValueWithMessage {
        option_name: name.to_owned(),
        message: message.into(),
    }
    .into()
}

/// `STDS_REQUIRED_OPTION_UNSPECIFIED` for option `name`.
pub(super) fn required(name: &str) -> KrishivError {
    StdsRequiredOptionUnspecified {
        option_name: name.to_owned(),
    }
    .into()
}

/// `STDS_COMMITTED_BATCH_UNAVAILABLE` for the checkpoint at `location`.
pub(super) fn no_committed_batch(location: &str) -> KrishivError {
    StdsCommittedBatchUnavailable {
        checkpoint_location: location.to_owned(),
    }
    .into()
}

fn negative(name: &str) -> KrishivError {
    StdsInvalidOptionValueIsNegative {
        option_name: name.to_owned(),
    }
    .into()
}

fn conflict(a: &str, b: &str) -> KrishivError {
    StdsConflictOptions {
        options: format!("['{a}', '{b}']"),
    }
    .into()
}

fn check_not_negative(name: &str, value: i64) -> Result<()> {
    if value < 0 {
        Err(negative(name))
    } else {
        Ok(())
    }
}

/// The options by lower-case name: Spark's are case-insensitive.
struct Given<'a>(BTreeMap<String, &'a str>);

impl Given<'_> {
    fn text(&self, name: &str) -> Option<&str> {
        self.0.get(&name.to_lowercase()).copied()
    }

    /// A number: Spark fails with Java's `NumberFormatException`, which has no error class.
    fn number<T: FromStr>(&self, name: &str) -> Result<Option<T>> {
        self.text(name)
            .map(|text| {
                text.parse()
                    .map_err(|_| invalid(name, format!("For input string: \"{text}\"")))
            })
            .transpose()
    }

    fn boolean(&self, name: &str, default: bool) -> Result<bool> {
        match self.text(name) {
            None => Ok(default),
            Some(text) if text.eq_ignore_ascii_case("true") => Ok(true),
            Some(text) if text.eq_ignore_ascii_case("false") => Ok(false),
            Some(_) => Err(invalid(name, "Boolean value is expected")),
        }
    }
}

/// Checks the options of the `state-metadata` source: `batchId` is a number. It changes nothing in what the source
/// shows, as in Spark for every operator without state variables. Spark ignores the other options.
///
/// # Errors
/// As for the `batchId` of a state read.
pub fn check_metadata_options<'a>(
    options: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<()> {
    let given = Given(
        (options.into_iter())
            .map(|(name, value)| (name.to_lowercase(), value))
            .collect(),
    );
    given.number::<i64>("batchId").map(|_| ())
}

impl GivenOptions {
    /// Checks `options` as far as no checkpoint is needed. The path is not one of them: the caller resolved it
    /// (Spark asks for it first).
    ///
    /// # Errors
    /// Spark's `STDS_*` errors.
    pub fn parse<'a>(options: impl IntoIterator<Item = (&'a str, &'a str)>) -> Result<Self> {
        let given = Given(
            (options.into_iter())
                .map(|(name, value)| (name.to_lowercase(), value))
                .collect(),
        );
        let operator_id: i32 = given.number("operatorId")?.unwrap_or(0);
        check_not_negative("operatorId", operator_id.into())?;
        let store_name = given.text("storeName").unwrap_or(DEFAULT_STORE).trim();
        if store_name.is_empty() {
            return Err(StdsInvalidOptionValueIsEmpty {
                option_name: "storeName".to_owned(),
            }
            .into());
        }
        let state_var_name = given.text("stateVarName").map(|v| v.trim().to_owned());
        let read_registered_timers = given.boolean("readRegisteredTimers", false)?;
        if read_registered_timers && state_var_name.is_some() {
            return Err(conflict("readRegisteredTimers", "stateVarName"));
        }
        let flatten_collection_types = given.boolean("flattenCollectionTypes", true)?;
        let join_side = match given.text("joinSide") {
            None | Some("none") => JoinSide::None,
            Some("left") => JoinSide::Left,
            Some("right") => JoinSide::Right,
            Some(_) => return Err(invalid("joinSide", "Valid values are left,right,none")),
        };
        if join_side != JoinSide::None && store_name != DEFAULT_STORE {
            return Err(conflict("joinSide", "storeName"));
        }
        let parsed = Self {
            operator_id,
            store_name: store_name.to_owned(),
            join_side,
            state_var_name,
            read_registered_timers,
            flatten_collection_types,
            batch_id: given.number("batchId")?,
            snapshot_start: given.number("snapshotStartBatchId")?,
            snapshot_partition: given.number("snapshotPartitionId")?,
            change_feed: given.boolean("readChangeFeed", false)?,
            change_start: given.number("changeStartBatchId")?,
            change_end: given.number("changeEndBatchId")?,
        };
        parsed.check_modes()?;
        Ok(parsed)
    }

    fn check_modes(&self) -> Result<()> {
        if self.change_feed {
            let others = [
                ("joinSide", self.join_side != JoinSide::None),
                ("batchId", self.batch_id.is_some()),
                ("snapshotStartBatchId", self.snapshot_start.is_some()),
                ("snapshotPartitionId", self.snapshot_partition.is_some()),
            ];
            if let Some((name, _)) = others.iter().find(|(_, given)| *given) {
                return Err(conflict(name, "readChangeFeed"));
            }
            if self.change_start.is_none() {
                return Err(required("changeStartBatchId"));
            }
            return Ok(());
        }
        let only_for_feed = [
            ("changeStartBatchId", self.change_start),
            ("changeEndBatchId", self.change_end),
        ];
        match only_for_feed.iter().find(|(_, given)| given.is_some()) {
            Some((name, _)) => Err(invalid(
                name,
                "Only specify this option when readChangeFeed is set to true.",
            )),
            None => Ok(()),
        }
    }

    /// The batch asked for; none for the newest one.
    #[must_use]
    pub fn batch(&self) -> Option<i64> {
        if self.change_feed {
            self.change_end
        } else {
            self.batch_id
        }
    }

    /// The checks after the newest batch is known. `newest` is only used when [`Self::batch`] is none, and none then
    /// is a checkpoint without a readable batch.
    ///
    /// # Errors
    /// Spark's `STDS_*` errors.
    pub fn resolve(self, location: &str, newest: Option<i64>) -> Result<StateReadOptions> {
        let batch_id = (self.batch().or(newest)).ok_or_else(|| no_committed_batch(location))?;
        let mode = if let Some(start) = self.change_start {
            check_not_negative("changeStartBatchId", start)?;
            if batch_id < start {
                return Err(invalid(
                    "changeEndBatchId",
                    format!(
                        "changeEndBatchId cannot be smaller than changeStartBatchId. Please check the input to \
                         changeEndBatchId, or if you are using its default value, make sure that \
                         changeStartBatchId is less than {batch_id}."
                    ),
                ));
            }
            Mode::ChangeFeed { start }
        } else {
            check_not_negative("batchId", batch_id)?;
            self.snapshot_mode(batch_id)?
        };
        Ok(StateReadOptions {
            location: location.to_owned(),
            batch_id,
            operator_id: self.operator_id,
            store_name: self.store_name,
            join_side: self.join_side,
            state_var_name: self.state_var_name,
            read_registered_timers: self.read_registered_timers,
            flatten_collection_types: self.flatten_collection_types,
            mode,
        })
    }

    fn snapshot_mode(&self, batch_id: i64) -> Result<Mode> {
        if let Some(start) = self.snapshot_start {
            check_not_negative("snapshotStartBatchId", start)?;
            if start > batch_id {
                return Err(invalid(
                    "snapshotStartBatchId",
                    format!("value should be less than or equal to {batch_id}"),
                ));
            }
        }
        if let Some(partition) = self.snapshot_partition {
            check_not_negative("snapshotPartitionId", partition.into())?;
        }
        match (self.snapshot_start, self.snapshot_partition) {
            (None, None) => Ok(Mode::AtBatch),
            (Some(start), Some(partition)) => Ok(Mode::FromSnapshot { start, partition }),
            (None, Some(_)) => Err(required("snapshotStartBatchId")),
            (Some(_), None) => Err(required("snapshotPartitionId")),
        }
    }
}

#[cfg(test)]
mod tests;
