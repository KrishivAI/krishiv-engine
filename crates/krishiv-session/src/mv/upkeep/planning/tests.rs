// SPDX-License-Identifier: Apache-2.0
//! Which errors of the planning step become a recompute.

use krishiv_common::error::{
    DeltaTableNotFound, InternalError, InternalErrorExecutor, InternalErrorMemory,
    InternalErrorNetwork, InternalErrorShuffle, InternalErrorStorage,
    KrishivInsufficientPermissions, KrishivObjectStoreAccessDenied, KrishivQueryAbortedOutOfMemory,
    KrishivSpillIoError, KrishivUnsupportedFeature, OperationCanceled, SparkJobCancelled,
    UnableToAcquireMemory,
};

use super::*;

fn of_the_plan() -> [KrishivError; 2] {
    [
        InternalError {
            message: "no such column".to_owned(),
        }
        .into(),
        KrishivUnsupportedFeature {
            feature: "this node".to_owned(),
        }
        .into(),
    ]
}

#[test]
fn auto_recomputes_and_always_fails_with_the_error_itself() {
    for error in of_the_plan() {
        let class = error.error_class().name();
        let reason = planning_failed(IncrementalMode::Auto, "`v`", error).unwrap();
        assert_eq!(reason, RefreshReason::IncrementalPlanFailed, "{class}");
    }
    for error in of_the_plan() {
        let text = error.to_string();
        let failed = planning_failed(IncrementalMode::Always, "`v`", error).unwrap_err();
        assert_eq!(failed.to_string(), text);
    }
}

#[test]
fn an_error_that_is_not_of_the_plan_stops_every_mode() {
    let others = || -> Vec<KrishivError> {
        vec![
            OperationCanceled {}.into(),
            KrishivInsufficientPermissions {
                principal: "`ann`".to_owned(),
                privilege: "SELECT".to_owned(),
                securable: "`t`".to_owned(),
            }
            .into(),
            KrishivObjectStoreAccessDenied {}.into(),
            KrishivQueryAbortedOutOfMemory {
                held_bytes: "1".to_owned(),
            }
            .into(),
            UnableToAcquireMemory {
                requested_bytes: "1".to_owned(),
                received_bytes: "0".to_owned(),
            }
            .into(),
            InternalErrorMemory {
                message: "m".to_owned(),
            }
            .into(),
            InternalErrorExecutor {
                message: "m".to_owned(),
            }
            .into(),
            InternalErrorNetwork {
                message: "m".to_owned(),
            }
            .into(),
            InternalErrorShuffle {
                message: "m".to_owned(),
            }
            .into(),
            InternalErrorStorage {
                message: "m".to_owned(),
            }
            .into(),
            SparkJobCancelled {
                job_id: "1".to_owned(),
                reason: "stopped".to_owned(),
            }
            .into(),
            DeltaTableNotFound {
                table_name: "t".to_owned(),
            }
            .into(),
            KrishivSpillIoError {
                operation: "write".to_owned(),
                path: "p".to_owned(),
                reason: "full".to_owned(),
            }
            .into(),
        ]
    };
    for mode in [
        IncrementalMode::Auto,
        IncrementalMode::Always,
        IncrementalMode::Never,
    ] {
        for error in others() {
            let class = error.error_class().name();
            let failed = planning_failed(mode, "`v`", error).unwrap_err();
            assert_eq!(failed.error_class().name(), class);
        }
    }
}
