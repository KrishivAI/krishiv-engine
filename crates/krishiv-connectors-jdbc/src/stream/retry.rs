// SPDX-License-Identifier: Apache-2.0
//! Runs a group commit until its outcome is known (design 0.4-stream-pg-sink §6).
//!
//! A commit is never sent again blindly: each attempt takes the lock on the mark row first, and the
//! mark says whether an earlier attempt was stored.

use std::hash::{BuildHasher, RandomState};
use std::time::Duration;

use futures::future::BoxFuture;

use super::group::{Failure, Limits, MarkRow, Outcome, Rows, Transactions};
use super::mark::{Group, OnLostMark};
use crate::write::session::ServerError;

const MAX_WAIT: Duration = Duration::from_secs(30);

/// Why no session could be opened.
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    /// The server or the network; another attempt can succeed.
    #[error(transparent)]
    Server(#[from] ServerError),
    /// A rule of the engine, such as an address it does not allow. It is not tried again.
    #[error("{0}")]
    Refused(String),
}

/// Opens sessions to the sink's database.
pub trait Open: Send + Sync {
    /// Dials the server and signs in.
    fn open(&self) -> BoxFuture<'_, Result<Box<dyn Transactions>, OpenError>>;
}

/// How often a commit is tried again.
#[derive(Debug, Clone, Copy)]
pub struct Retries {
    /// How often a commit is tried again.
    pub most: u32,
    /// The wait before the first of them; it doubles.
    pub backoff: Duration,
}

/// Why a group is not known to be committed.
#[derive(Debug, thiserror::Error)]
pub enum GiveUp {
    /// The group was not stored.
    #[error("{0}")]
    Failed(#[source] Failure),
    /// A `COMMIT` got no answer and the mark could not be read after it.
    #[error("whether the group was committed is not known: {0}")]
    Unknown(#[source] Failure),
    /// No connection was allowed or could be set up; nothing was sent.
    #[error("{0}")]
    Refused(String),
    /// As [`GiveUp::Refused`], after a `COMMIT` that got no answer.
    #[error("whether the group was committed is not known: {0}")]
    RefusedUnknown(String),
}

/// What a commit did, and the session for the next one.
pub struct Done {
    /// The session, ready for the next commit.
    pub session: Box<dyn Transactions>,
    /// What the commit did.
    pub outcome: Outcome,
    /// How often it was tried again.
    pub retries: u32,
}

impl std::fmt::Debug for Done {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Done")
            .field("outcome", &self.outcome)
            .field("retries", &self.retries)
            .finish_non_exhaustive()
    }
}

/// Whether the same transaction can succeed on another try. An error without a state is a lost
/// connection.
pub fn is_transient(error: &ServerError) -> bool {
    error.state().is_none_or(|state| {
        state.starts_with("08")
            || state.starts_with("57P")
            || matches!(state, "53300" | "40001" | "40P01" | "55P03")
    })
}

/// Commits `group`, over `session` first when there is one.
///
/// # Errors
/// [`GiveUp`] when the failure is permanent or the retries are used up.
#[expect(
    clippy::too_many_arguments,
    reason = "each is a separate part of one commit"
)]
pub async fn commit(
    open: &dyn Open,
    mut session: Option<Box<dyn Transactions>>,
    mark: &MarkRow<'_>,
    limits: &Limits,
    group: Group,
    on_lost: OnLostMark,
    rows: &dyn Rows,
    retries: Retries,
) -> Result<Done, GiveUp> {
    // A COMMIT without an answer is open until the mark was read after it.
    let mut unknown = false;
    let mut tried = 0;
    loop {
        let failure = match take(&mut session, open).await {
            Ok(session) => match mark.commit(session, limits, group, on_lost, rows).await {
                Ok((session, outcome)) => {
                    return Ok(Done {
                        session,
                        // The mark is there because an earlier attempt of this call put it there.
                        outcome: if unknown { Outcome::Committed } else { outcome },
                        retries: tried,
                    });
                }
                Err(failure) => failure,
            },
            Err(OpenError::Server(error)) => Failure::Server {
                error,
                mark_read: false,
            },
            Err(OpenError::Refused(text)) => {
                return Err(if unknown {
                    GiveUp::RefusedUnknown(text)
                } else {
                    GiveUp::Refused(text)
                });
            }
        };
        let again = match &failure {
            Failure::Server { error, mark_read } => {
                // Under its lock the mark was still below the group: the lost COMMIT did not happen.
                unknown &= !mark_read;
                is_transient(error)
            }
            Failure::Unknown(_) => {
                unknown = true;
                true
            }
            // The staged rows are read only after the mark was.
            Failure::Staged(_) => {
                unknown = false;
                false
            }
            Failure::Refused(_) | Failure::Table(_) => false,
        };
        if !again || tried == retries.most {
            return Err(if unknown {
                GiveUp::Unknown(failure)
            } else {
                GiveUp::Failed(failure)
            });
        }
        tokio::time::sleep(wait(
            retries.backoff,
            tried,
            RandomState::new().hash_one(tried),
        ))
        .await;
        tried += 1;
    }
}

async fn take(
    session: &mut Option<Box<dyn Transactions>>,
    open: &dyn Open,
) -> Result<Box<dyn Transactions>, OpenError> {
    match session.take() {
        Some(session) => Ok(session),
        None => open.open().await,
    }
}

/// Doubles for each try up to [`MAX_WAIT`]; `random` picks a point in the upper half, so that sinks
/// that lost one server do not all come back at once.
fn wait(backoff: Duration, tried: u32, random: u64) -> Duration {
    let full = backoff
        .saturating_mul(2_u32.saturating_pow(tried))
        .min(MAX_WAIT);
    let part = u32::try_from(random % 1024).unwrap_or(0);
    full / 2 + full / 2 * part / 1024
}

#[cfg(test)]
#[path = "retry_tests.rs"]
mod tests;
