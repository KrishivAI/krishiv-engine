// SPDX-License-Identifier: Apache-2.0
//! The one spelling of each pipeline enum that every surface prints: Python, the CLI, REST and the
//! stored records use the same `snake_case` words.

use super::{Decision, Effect, MemberClass, MemberKind, RunStatus, RunTrigger};

impl MemberKind {
    /// The kind in `snake_case`, for example `streaming_table`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MaterializedView => "materialized_view",
            Self::StreamingTable => "streaming_table",
            Self::TemporaryView => "temporary_view",
            Self::Sink => "sink",
        }
    }
}

impl MemberClass {
    /// The class in `snake_case`, for example `definition_changed`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unchanged => "unchanged",
            Self::OptionsChanged => "options_changed",
            Self::FormatChanged => "format_changed",
            Self::Added => "added",
            Self::Removed => "removed",
            Self::DefinitionChanged => "definition_changed",
            Self::KeyChanged => "key_changed",
        }
    }
}

impl Decision {
    /// The decision in `snake_case`: `keep` or `full_refresh`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Keep => "keep",
            Self::FullRefresh => "full_refresh",
        }
    }
}

impl Effect {
    /// The effect in `snake_case`: `none`, `initial`, `full` or `keep`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Initial => "initial",
            Self::Full => "full",
            Self::Keep => "keep",
        }
    }
}

impl RunStatus {
    /// The status in `snake_case`, for example `succeeded`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

impl RunTrigger {
    /// The trigger in `snake_case`: `schedule`, `manual`, `sdp` or `admin`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Schedule => "schedule",
            Self::Manual => "manual",
            Self::Sdp => "sdp",
            Self::Admin => "admin",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_status_is_spelled_as_its_stored_record() {
        for status in [
            RunStatus::Queued,
            RunStatus::Running,
            RunStatus::Succeeded,
            RunStatus::Failed,
            RunStatus::Cancelled,
        ] {
            let debug = format!("{status:?}").to_lowercase();
            assert_eq!(status.as_str(), debug);
        }
        assert_eq!(Decision::FullRefresh.as_str(), "full_refresh");
        assert_eq!(MemberKind::MaterializedView.as_str(), "materialized_view");
    }
}
