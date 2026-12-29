// SPDX-License-Identifier: Apache-2.0
//! The typed answer of a completion with a `response_format`: the model's text
//! read as JSON of the declared type, as `from_json` reads it in FAILFAST mode.

use arrow_array::{Array, ArrayRef, StringArray};
use arrow_schema::DataType as ArrowType;
use krishiv_kernels::datetime::ZoneRef;
use krishiv_kernels::json::{JsonOptions, ParseMode, read_json};

use crate::error::{Result, internal};

/// How the answers of one call are read.
pub(crate) struct TypedAnswer {
    target: ArrowType,
    options: JsonOptions,
    zone: ZoneRef,
    query_start_micros: i64,
}

impl TypedAnswer {
    /// Answers of the type `target`, whose fields must all be nullable.
    pub(crate) fn new(
        target: ArrowType,
        time_micros_only: bool,
        zone: ZoneRef,
        query_start_micros: i64,
    ) -> Self {
        let options = JsonOptions {
            mode: ParseMode::FailFast,
            time_micros_only,
            ..JsonOptions::default()
        };
        Self {
            target,
            options,
            zone,
            query_start_micros,
        }
    }

    /// Whether `text` is a value of the type. JSON `null` and a blank answer are not.
    pub(super) fn fits(&self, text: &str) -> bool {
        self.column(&StringArray::from(vec![text]))
            .is_ok_and(|a| a.len() == 1 && a.is_valid(0))
    }

    /// The answers as a column; an absent answer is NULL.
    pub(super) fn column(&self, texts: &StringArray) -> Result<ArrayRef> {
        // The reader's own error quotes the text, which may hold data of the row.
        read_json(
            texts,
            &self.target,
            &self.options,
            &self.zone,
            self.query_start_micros,
        )
        .map_err(|_| internal("an AI answer does not match its response_format".to_owned()))
    }
}
