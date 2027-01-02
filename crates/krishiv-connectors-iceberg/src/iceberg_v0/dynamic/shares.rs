// SPDX-License-Identifier: Apache-2.0
//! Table commits in several tasks, for the option `dynamicCommitters` above 1. The coordinator
//! keeps the locks, the deferred files and the retries. A share gets what one table's commit needs
//! and gives back its outcome and the newest intent it wrote.
//!
//! A share may run twice, or go on after the coordinator gave it up: it writes its own intent and
//! commits only on the snapshot it walked, so one of the two loses and finds the other's mark.

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};

use krishiv_common::error::{InternalError, KrishivError};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::attempt::{OnLost, Order, Table, TableState, commit_table};
use super::defer::{self, DeferError, Deferred, Files};
use super::group::Failure;
use super::intent::{Floor, IntentId, TableIntent};

/// The share that commits a table. The same table always goes to the same share.
pub(crate) fn share_of(uuid: &str, committers: usize) -> usize {
    // `new` has a fixed key, unlike `RandomState`.
    let mut hasher = DefaultHasher::new();
    uuid.hash(&mut hasher);
    let committers = u64::try_from(committers).unwrap_or(u64::MAX).max(1);
    usize::try_from(hasher.finish() % committers).unwrap_or(0)
}

/// Runs a request in the task of its share.
#[async_trait::async_trait]
pub(crate) trait ShareRunner<F>: Send + Sync {
    /// The share's reply, or the reason why there is none. Without a reply the commit may still
    /// land, now or later.
    async fn run(&self, request: Request<F>) -> Result<Reply, KrishivError>;
}

/// One table's commit, as the coordinator sends it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Request<F> {
    /// The table's name, to load it by.
    pub(crate) name: String,
    pub(crate) uuid: String,
    pub(crate) branch: String,
    pub(crate) floor: Option<Floor>,
    pub(crate) fresh: bool,
    pub(crate) on_lost: OnLost,
    /// The sections that waited, by group. Pairs, as a JSON map has no number keys.
    pub(crate) deferred: Vec<(u64, Deferred<F>)>,
    /// The group and its sections; none for a retry.
    pub(crate) group: Option<(u64, Vec<Files<F>>)>,
    /// The table's newest intent.
    pub(crate) intent: Option<SentIntent>,
}

/// An intent with its id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct SentIntent {
    #[serde(with = "intent_id")]
    id: IntentId,
    intent: TableIntent,
}

impl From<(IntentId, TableIntent)> for SentIntent {
    fn from((id, intent): (IntentId, TableIntent)) -> Self {
        Self { id, intent }
    }
}

impl From<SentIntent> for (IntentId, TableIntent) {
    fn from(sent: SentIntent) -> Self {
        (sent.id, sent.intent)
    }
}

/// An intent's id as its path.
mod intent_id {
    use serde::de::Error;
    use serde::{Deserialize, Deserializer, Serializer};

    use super::IntentId;

    pub(super) fn serialize<S: Serializer>(id: &IntentId, to: S) -> Result<S::Ok, S::Error> {
        to.collect_str(id)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<IntentId, D::Error> {
        let path = String::deserialize(from)?;
        IntentId::parse(&path).ok_or_else(|| D::Error::custom(format!("no intent id: {path}")))
    }
}

/// What a share gives back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Reply {
    outcome: Outcome,
    /// The table's newest intent, also after a failure.
    intent: Option<SentIntent>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Outcome {
    /// The groups whose deferred files are of no use any more.
    Done {
        groups: Vec<u64>,
    },
    Passing {
        denied: bool,
        error: SentError,
    },
    Lasting {
        error: SentError,
    },
    Undecided {
        error: SentError,
    },
}

impl Reply {
    fn new(
        result: Result<Vec<u64>, Failure<KrishivError>>,
        intent: Option<(IntentId, TableIntent)>,
    ) -> Self {
        let outcome = match result {
            Ok(groups) => Outcome::Done { groups },
            Err(Failure::Passing { denied, error }) => Outcome::Passing {
                denied,
                error: SentError::new(&error),
            },
            Err(Failure::Lasting(error)) => Outcome::Lasting {
                error: SentError::new(&error),
            },
            Err(Failure::Undecided(error)) => Outcome::Undecided {
                error: SentError::new(&error),
            },
        };
        Self {
            outcome,
            intent: intent.map(SentIntent::from),
        }
    }

    /// The result of the commit and the table's newest intent.
    pub(crate) fn into_parts(self) -> CommitParts {
        let result = match self.outcome {
            Outcome::Done { groups } => Ok(groups),
            Outcome::Passing { denied, error } => Err(Failure::Passing {
                denied,
                error: error.into_error(),
            }),
            Outcome::Lasting { error } => Err(Failure::Lasting(error.into_error())),
            Outcome::Undecided { error } => Err(Failure::Undecided(error.into_error())),
        };
        (result, self.intent.map(Into::into))
    }
}

/// The result of a commit, and the table's newest intent.
pub(crate) type CommitParts = (
    Result<Vec<u64>, Failure<KrishivError>>,
    Option<(IntentId, TableIntent)>,
);

/// An error on its way to the coordinator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct SentError {
    class: String,
    parameters: Vec<(String, String)>,
    /// The text, for a coordinator that does not know the class.
    text: String,
    /// The texts of the causes, nearest first.
    causes: Vec<String>,
}

impl SentError {
    fn new(error: &KrishivError) -> Self {
        let parameters = error.message_parameters().iter();
        Self {
            class: error.error_class().name().to_owned(),
            parameters: parameters
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect(),
            text: error.to_string(),
            causes: error.causes().map(ToString::to_string).collect(),
        }
    }

    fn into_error(self) -> KrishivError {
        let error = KrishivError::from_class_name(&self.class, self.parameters)
            .unwrap_or_else(|| internal(self.text));
        let causes = self.causes.into_iter().rev();
        let cause = causes.fold(None, |inner: Option<KrishivError>, text| {
            let outer = internal(text);
            Some(match inner {
                Some(inner) => outer.with_cause(inner),
                None => outer,
            })
        });
        match cause {
            Some(cause) => error.with_cause(cause),
            None => error,
        }
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// A request or a reply as bytes.
pub(crate) fn encode<T: Serialize>(message: &T) -> Result<Vec<u8>, DeferError> {
    defer::serialize(message)
}

/// Reads the bytes of [`encode`].
pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, DeferError> {
    defer::parse(bytes)
}

/// Commits one table in its share. `table` is the table that the request names.
pub(crate) async fn run<T: Table<Error = KrishivError>>(
    table: &T,
    request: Request<T::File>,
) -> Reply {
    let mut state = TableState::<T::Loaded> {
        intent: request.intent.map(Into::into),
        current: None,
    };
    if let Some((id, _)) = &state.intent {
        // This task's numbers may be behind those of the task that wrote it.
        table.number_above(id.n).await;
    }
    let order = Order {
        uuid: &request.uuid,
        branch: &request.branch,
        floor: request.floor,
        fresh: request.fresh,
        on_lost: request.on_lost,
    };
    let deferred: BTreeMap<_, _> = request.deferred.into_iter().collect();
    let result = commit_table(table, &mut state, order, deferred, request.group).await;
    Reply::new(result, state.intent)
}

#[cfg(test)]
mod tests;
