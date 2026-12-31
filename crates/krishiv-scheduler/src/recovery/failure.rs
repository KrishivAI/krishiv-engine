// SPDX-License-Identifier: Apache-2.0
//! What the failure of a task attempt means: [`Failure::of`] sorts the error
//! class, [`Failure::verdict`] is the table.

/// The error of an attempt, as its worker sent it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskError {
    /// The error class.
    pub class: String,
    /// The message, for the client.
    pub message: String,
    /// Whether the worker thinks that another attempt could succeed.
    pub retryable: bool,
}

/// The kinds of failures that are treated differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Failure {
    /// The query or its data is wrong, or code of the user failed.
    User,
    /// The worker stops, or the attempt was cancelled.
    Interrupted,
    /// An input of the attempt no longer exists.
    InputLost,
    /// An input has other bytes than were written.
    InputCorrupt,
    /// The disk, the exchange store or a UDF process of the worker failed.
    Machine,
    /// The pool had no memory left.
    Memory,
    /// The worker does not hold the stage.
    StageUnknown,
    /// The attempt made no progress.
    Stalled,
    /// A class without an entry, which the worker calls retryable.
    OtherRetryable,
    /// A class without an entry, which the worker calls final.
    OtherFinal,
}

/// Which worker a failure speaks against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Blame {
    /// None.
    Nobody,
    /// The one that ran the attempt.
    Runner,
    /// The one that wrote the input.
    Writer,
}

/// What has to happen before the next attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum First {
    /// Nothing.
    Nothing,
    /// The lost input is made again.
    MakeInput,
    /// The worker gets the stage.
    SendStage,
}

/// What follows from a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The query ends with this error.
    End {
        /// Whom it speaks against.
        blame: Blame,
    },
    /// The task runs again.
    Again {
        /// Not where it has failed, if there is another worker.
        elsewhere: bool,
        /// Whether it counts towards the limit of the task.
        counts: bool,
        /// Whom it speaks against.
        blame: Blame,
        /// What comes before.
        first: First,
    },
}

/// The classes with an entry of their own. All others follow
/// [`TaskError::retryable`].
pub(super) const LISTED: &[(&str, Failure)] = &[
    ("KRISHIV_CONNECTOR_CANCELLED", Failure::Interrupted),
    ("KRISHIV_EXCHANGE_CORRUPT", Failure::InputCorrupt),
    ("KRISHIV_EXCHANGE_OUTPUT_LOST", Failure::InputLost),
    ("KRISHIV_EXCHANGE_STORE_FAILED", Failure::Machine),
    ("KRISHIV_PYTHON_WORKER_EXITED", Failure::Machine),
    ("KRISHIV_QUERY_ABORTED_OUT_OF_MEMORY", Failure::Memory),
    ("KRISHIV_SPILL_CAP_EXCEEDED", Failure::Machine),
    ("KRISHIV_SPILL_FILE_CORRUPT", Failure::Machine),
    ("KRISHIV_SPILL_IO_ERROR", Failure::Machine),
    ("KRISHIV_STAGE_UNKNOWN", Failure::StageUnknown),
    ("KRISHIV_TASK_STALLED", Failure::Stalled),
    ("KRISHIV_WORKER_DRAINING", Failure::Interrupted),
    ("OPERATION_CANCELED", Failure::Interrupted),
    ("PYTHON_EXCEPTION", Failure::User),
    ("UNABLE_TO_ACQUIRE_MEMORY", Failure::Memory),
];

impl Failure {
    /// The kind of an error.
    #[must_use]
    pub fn of(error: &TaskError) -> Self {
        // A subclass, as in `CLASS.SUBCLASS`, has the entry of its class.
        let class = error.class.split('.').next().unwrap_or_default();
        LISTED.iter().find(|(name, _)| *name == class).map_or_else(
            || {
                if error.retryable {
                    Self::OtherRetryable
                } else {
                    Self::OtherFinal
                }
            },
            |(_, kind)| *kind,
        )
    }

    /// What follows from it.
    #[must_use]
    pub const fn verdict(self) -> Verdict {
        match self {
            Self::User | Self::OtherFinal => Verdict::End {
                blame: Blame::Nobody,
            },
            Self::InputCorrupt => Verdict::End {
                blame: Blame::Writer,
            },
            Self::Interrupted => Verdict::Again {
                elsewhere: false,
                counts: false,
                blame: Blame::Nobody,
                first: First::Nothing,
            },
            Self::InputLost => Verdict::Again {
                elsewhere: false,
                counts: false,
                blame: Blame::Nobody,
                first: First::MakeInput,
            },
            Self::StageUnknown => Verdict::Again {
                elsewhere: false,
                counts: false,
                blame: Blame::Nobody,
                first: First::SendStage,
            },
            Self::Machine | Self::Stalled => Verdict::Again {
                elsewhere: true,
                counts: true,
                blame: Blame::Runner,
                first: First::Nothing,
            },
            Self::Memory => Verdict::Again {
                elsewhere: true,
                counts: true,
                blame: Blame::Nobody,
                first: First::Nothing,
            },
            Self::OtherRetryable => Verdict::Again {
                elsewhere: false,
                counts: true,
                blame: Blame::Nobody,
                first: First::Nothing,
            },
        }
    }
}
