// SPDX-License-Identifier: Apache-2.0
//! `show_string` and `html_string` (Spark's `Dataset.showString` / `htmlString`, v4.3.0
//! `sql/core/.../classic/Dataset.scala`): the ROOT relation a PySpark `df.show()` sends.
//!
//! The input relation runs as the plan of an ordinary query and `krishiv_session::show` lays out
//! its first rows. The answer is one row of one string column, `show_string` (`html_string`).

use std::sync::Arc;

use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::DataFrame;

/// What a `show_string` / `html_string` ROOT relation asks.
pub(super) struct Request {
    /// The relation to show, as a plan of its own.
    pub(super) plan: pb::Plan,
    /// `num_rows`.
    pub(super) num_rows: i32,
    /// `truncate`: cut cells to this many characters, 0 for no cut.
    pub(super) truncate: i32,
    /// `vertical`; false for `html_string`.
    pub(super) vertical: bool,
    /// `html_string` rather than `show_string`.
    pub(super) html: bool,
}

/// The request of `plan`, when its ROOT relation is a `show_string` or an `html_string`.
pub(super) fn of(plan: &pb::Plan) -> Option<Request> {
    let Some(OpType::Root(relation)) = &plan.op_type else {
        return None;
    };
    let (input, num_rows, truncate, vertical, html) = match relation.rel_type.as_ref()? {
        RelType::ShowString(s) => (
            s.input.as_deref()?,
            s.num_rows,
            s.truncate,
            s.vertical,
            false,
        ),
        RelType::HtmlString(h) => (h.input.as_deref()?, h.num_rows, h.truncate, false, true),
        _ => return None,
    };
    Some(Request {
        plan: pb::Plan {
            op_type: Some(OpType::Root(Box::new(input.clone()))),
        },
        num_rows,
        truncate,
        vertical,
        html,
    })
}

/// The one-column schema of the answer.
pub(super) fn answer_schema(html: bool) -> SchemaRef {
    let name = if html { "html_string" } else { "show_string" };
    Arc::new(Schema::new(vec![Field::new(name, DataType::Utf8, true)]))
}

/// The one-row batch holding `text`.
///
/// # Errors
/// Arrow's, when the batch cannot be built.
pub(super) fn answer_batch(html: bool, text: String) -> Result<RecordBatch, KrishivError> {
    RecordBatch::try_new(
        answer_schema(html),
        vec![Arc::new(StringArray::from(vec![Some(text)]))],
    )
    .map_err(|e| {
        InternalError {
            message: format!("building the show_string row: {e}"),
        }
        .into()
    })
}

/// Runs `df` and lays out its first rows as `request` asks.
///
/// # Errors
/// The query's errors.
pub(super) async fn render(
    df: &DataFrame,
    request: &Request,
    max_batch_size: usize,
    profile: SparkProfile,
) -> Result<String, KrishivError> {
    let options = krishiv_session::show::ShowOptions {
        num_rows: request.num_rows,
        truncate: request.truncate,
        vertical: request.vertical,
        html: request.html,
    };
    krishiv_session::show::render(df, options, max_batch_size, profile).await
}
