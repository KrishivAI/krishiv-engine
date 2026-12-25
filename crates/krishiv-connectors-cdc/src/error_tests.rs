// SPDX-License-Identifier: Apache-2.0
use krishiv_common::error::{
    ErrorClass, InternalError, KrishivError, KrishivIngestHistoryGap, KrishivIngestTargetNotEmpty,
    KrishivInvalidFormatOptionValue, KrishivPostgresCdcFailed, KrishivPostgresCdcGap,
    KrishivPostgresCdcSchemaChanged, KrishivPostgresCdcTableStopped,
};

use super::*;
use crate::testing::engine_error;

/// The class, SQLSTATE and message the user sees are those of the registry, with every parameter filled in.
#[test]
fn every_error_becomes_the_registrys() {
    let text = str::to_owned;
    let cases: Vec<(ConnectorError, KrishivError)> = vec![
        (
            invalid_option("'x'", "\"port\"", "\"postgres-cdc\"", "no number"),
            KrishivInvalidFormatOptionValue {
                value: text("'x'"),
                option: text("\"port\""),
                format: text("\"postgres-cdc\""),
                reason: text("no number"),
            }
            .into(),
        ),
        (
            internal("wrong split"),
            InternalError {
                message: text("wrong split"),
            }
            .into(),
        ),
        (
            failed("no route"),
            KrishivPostgresCdcFailed {
                reason: text("no route"),
            }
            .into(),
        ),
        (
            gap("public.t", "0/1", "0/2"),
            KrishivPostgresCdcGap {
                table: text("public.t"),
                position: text("0/1"),
                start: text("0/2"),
            }
            .into(),
        ),
        (
            schema_changed("public.t", "0/1", "a text"),
            KrishivPostgresCdcSchemaChanged {
                table: text("public.t"),
                position: text("0/1"),
                columns: text("a text"),
            }
            .into(),
        ),
        (
            table_stopped("public.t", "0/1", "truncated"),
            KrishivPostgresCdcTableStopped {
                table: text("public.t"),
                position: text("0/1"),
                reason: text("truncated"),
            }
            .into(),
        ),
        (
            history_gap("pg", "lake.t", "restored"),
            KrishivIngestHistoryGap {
                source: text("pg"),
                table: text("lake.t"),
                reason: text("restored"),
            }
            .into(),
        ),
        (
            target_not_empty("lake.t", "pg"),
            KrishivIngestTargetNotEmpty {
                table: text("lake.t"),
                source: text("pg"),
            }
            .into(),
        ),
    ];
    for (ours, expected) in cases {
        let sqlstate = ours.sqlstate.clone();
        let mapped = engine_error(&ours);
        assert_eq!(mapped.error_class(), expected.error_class());
        assert_eq!(mapped.sqlstate(), expected.sqlstate());
        assert_eq!(Some(sqlstate.as_str()), expected.sqlstate());
        assert_eq!(mapped.to_string(), expected.to_string());
    }
}
