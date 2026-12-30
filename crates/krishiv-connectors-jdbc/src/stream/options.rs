// SPDX-License-Identifier: Apache-2.0
//! The options of the streaming PostgreSQL sink (design 0.4-stream-pg-sink §4.2).
//!
//! An option this sink does not know is refused, because a misspelt `upsertKey` would silently turn
//! an upsert into an append. Connection properties of the driver belong in the URL.

use std::time::Duration;

use super::mark::OnLostMark;
use crate::options::{OptionError, boolean, int};

/// How often a commit reaches the server, and what a repeated one does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// The rows and the commit mark are written in one transaction.
    ExactlyOnce,
    /// Rows go out as they come; a repeat upserts the same keys again.
    Idempotent,
    /// Rows go out as they come; a repeat may write them twice.
    AtLeastOnce,
}

/// Why the options were refused. No text holds a value of `url`, `user` or `password`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SinkOptionError {
    /// A required option is missing or empty.
    #[error("the postgresql sink needs the option '{0}'")]
    Missing(&'static str),
    /// No option of the sink has this name.
    #[error(
        "the postgresql sink has no option '{0}'; properties of the connection are written in the \
         URL"
    )]
    Unknown(String),
    /// The value cannot be read.
    #[error("the value of the option '{name}' is not {expected}")]
    Value {
        /// The option.
        name: &'static str,
        /// What it must be.
        expected: &'static str,
    },
    /// An option that only means something for an upsert, without `upsertKey`.
    #[error("the option '{0}' needs the option 'upsertKey'")]
    NeedsKey(&'static str),
    /// `onLostCommitMark=commit` without a key could write rows twice.
    #[error(
        "onLostCommitMark=commit needs the option 'upsertKey', because the rows may already be in \
         the table and would be written twice; onLostCommitMark=skip goes on without them"
    )]
    CommitNeedsKey,
    /// The same column twice, or the delete column in the key.
    #[error("the column '{column}' is named more than once in upsertKey and deleteColumn")]
    Repeated {
        /// The column.
        column: String,
    },
}

/// The options of one sink, checked against each other but not against the table.
#[derive(Clone, PartialEq, Eq)]
pub struct SinkOptions {
    /// The `jdbc:postgresql:` URL.
    pub url: String,
    /// The target as the user wrote it. It goes to the server as a parameter, never into SQL text.
    pub table: String,
    /// The user, when it is not in the URL.
    pub user: Option<String>,
    /// The password, when it is not in the URL.
    pub password: Option<String>,
    /// The key columns of the target. Empty: rows are only inserted.
    pub key: Vec<String>,
    /// Go on when the plan does not prove that the key is unique in the query's result.
    pub allow_unproven_key: bool,
    /// The boolean column that marks a row as a delete. It is not written.
    pub delete_column: Option<String>,
    /// Another place for the mark table, as the user wrote it.
    pub mark_table: Option<String>,
    /// What a start does when the mark says less than the checkpoint.
    pub on_lost_mark: OnLostMark,
    /// The guarantee asked for.
    pub delivery: Delivery,
    /// Rows of one statement.
    pub batch_size: usize,
    /// How long a row waits at most, without `exactly_once`.
    pub flush_interval: Duration,
    /// How often a failed transaction is sent again.
    pub max_retries: u32,
    /// The first pause before that.
    pub retry_backoff: Duration,
}

impl std::fmt::Debug for SinkOptions {
    /// The URL may hold a password.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SinkOptions")
            .field("table", &self.table)
            .field("key", &self.key)
            .field("delete_column", &self.delete_column)
            .field("mark_table", &self.mark_table)
            .field("delivery", &self.delivery)
            .finish_non_exhaustive()
    }
}

impl SinkOptions {
    /// The options as `writeStream` got them. Names are read without regard to case.
    ///
    /// # Errors
    /// [`SinkOptionError`] names the option.
    pub fn parse<'a>(
        given: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, SinkOptionError> {
        let (mut url, mut table, mut user, mut password) = (None, None, None, None);
        let mut key = Vec::new();
        let (mut allow_unproven_key, mut allow_given) = (false, false);
        let (mut delete_column, mut mark_table) = (None, None);
        let mut on_lost_mark = OnLostMark::Fail;
        let mut delivery = Delivery::ExactlyOnce;
        let mut batch_size = 1000;
        let mut flush_interval = Duration::from_millis(100);
        let mut max_retries = 5;
        let mut retry_backoff = Duration::from_millis(200);
        for (name, value) in given {
            match name.to_ascii_lowercase().as_str() {
                "url" => url = Some(value.to_owned()),
                "dbtable" => table = filled(value),
                "user" => user = Some(value.to_owned()),
                "password" => password = Some(value.to_owned()),
                "upsertkey" => key = columns(value)?,
                "allowunprovenkey" => {
                    allow_unproven_key = flag("allowUnprovenKey", value)?;
                    allow_given = allow_unproven_key;
                }
                "deletecolumn" => {
                    delete_column = Some(filled(value).ok_or(SinkOptionError::Value {
                        name: "deleteColumn",
                        expected: "the name of a column",
                    })?);
                }
                "marktable" => {
                    mark_table = Some(filled(value).ok_or(SinkOptionError::Value {
                        name: "markTable",
                        expected: "the name of a table",
                    })?);
                }
                "onlostcommitmark" => {
                    on_lost_mark = match value.trim().to_ascii_lowercase().as_str() {
                        "fail" => OnLostMark::Fail,
                        "skip" => OnLostMark::Skip,
                        "commit" => OnLostMark::Commit,
                        _ => {
                            return Err(SinkOptionError::Value {
                                name: "onLostCommitMark",
                                expected: "'fail', 'skip' or 'commit'",
                            });
                        }
                    };
                }
                "delivery" => {
                    delivery = match value.trim().to_ascii_lowercase().as_str() {
                        "exactly_once" => Delivery::ExactlyOnce,
                        "idempotent" => Delivery::Idempotent,
                        "at_least_once" => Delivery::AtLeastOnce,
                        _ => {
                            return Err(SinkOptionError::Value {
                                name: "delivery",
                                expected: "'exactly_once', 'idempotent' or 'at_least_once'",
                            });
                        }
                    };
                }
                "batchsize" => {
                    batch_size = usize::try_from(number("batchsize", value)?)
                        .ok()
                        .filter(|rows| *rows > 0)
                        .ok_or(SinkOptionError::Value {
                            name: "batchsize",
                            expected: "a number of rows above 0",
                        })?;
                }
                "flushinterval" => flush_interval = duration("flushInterval", value)?,
                "maxretries" => {
                    max_retries = u32::try_from(number("maxRetries", value)?).map_err(|_| {
                        SinkOptionError::Value {
                            name: "maxRetries",
                            expected: "a number from 0",
                        }
                    })?;
                }
                "retrybackoff" => retry_backoff = duration("retryBackoff", value)?,
                // The query's own options, which Spark hands to the sink too.
                "checkpointlocation" | "queryname" => {}
                _ => return Err(SinkOptionError::Unknown(name.to_owned())),
            }
        }
        let options = Self {
            url: url
                .filter(|url| !url.trim().is_empty())
                .ok_or(SinkOptionError::Missing("url"))?,
            table: table.ok_or(SinkOptionError::Missing("dbtable"))?,
            user,
            password,
            key,
            allow_unproven_key,
            delete_column,
            mark_table,
            on_lost_mark,
            delivery,
            batch_size,
            flush_interval,
            max_retries,
            retry_backoff,
        };
        options.check(allow_given)?;
        Ok(options)
    }

    fn check(&self, allow_given: bool) -> Result<(), SinkOptionError> {
        if self.key.is_empty() {
            if self.delete_column.is_some() {
                return Err(SinkOptionError::NeedsKey("deleteColumn"));
            }
            if allow_given {
                return Err(SinkOptionError::NeedsKey("allowUnprovenKey"));
            }
            if self.delivery == Delivery::Idempotent {
                return Err(SinkOptionError::NeedsKey("delivery=idempotent"));
            }
            if self.on_lost_mark == OnLostMark::Commit {
                return Err(SinkOptionError::CommitNeedsKey);
            }
        }
        let mut names: Vec<&String> = self.key.iter().chain(&self.delete_column).collect();
        names.sort_unstable();
        match names.windows(2).find(|pair| pair[0] == pair[1]) {
            Some(pair) => Err(SinkOptionError::Repeated {
                column: pair[0].clone(),
            }),
            None => Ok(()),
        }
    }
}

/// The trimmed text, when there is one.
fn filled(text: &str) -> Option<String> {
    let text = text.trim();
    (!text.is_empty()).then(|| text.to_owned())
}

/// The names between the commas.
fn columns(text: &str) -> Result<Vec<String>, SinkOptionError> {
    text.split(',')
        .map(|name| {
            filled(name).ok_or(SinkOptionError::Value {
                name: "upsertKey",
                expected: "a list of column names with commas between them",
            })
        })
        .collect()
}

fn flag(name: &'static str, text: &str) -> Result<bool, SinkOptionError> {
    boolean(text.trim()).map_err(|_: OptionError| SinkOptionError::Value {
        name,
        expected: "'true' or 'false'",
    })
}

fn number(name: &'static str, text: &str) -> Result<i32, SinkOptionError> {
    int(text.trim()).map_err(|_: OptionError| SinkOptionError::Value {
        name,
        expected: "a number",
    })
}

/// `200`, `200 ms`, `2s`, `1 minute`: without a unit it is milliseconds.
fn duration(name: &'static str, text: &str) -> Result<Duration, SinkOptionError> {
    let wrong = SinkOptionError::Value {
        name,
        expected: "a time such as '200 ms' or '2 s'",
    };
    let text = text.trim();
    let end = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (digits, unit) = text.split_at(end);
    let millis = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "ms" | "millisecond" | "milliseconds" => 1,
        "s" | "second" | "seconds" => 1000,
        "m" | "min" | "minute" | "minutes" => 60_000,
        _ => return Err(wrong),
    };
    digits
        .parse::<u64>()
        .ok()
        .and_then(|count| count.checked_mul(millis))
        .map(Duration::from_millis)
        .ok_or(wrong)
}

#[cfg(test)]
#[path = "options_tests.rs"]
mod tests;
