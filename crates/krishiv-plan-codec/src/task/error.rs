// SPDX-License-Identifier: Apache-2.0
//! Errors on the wire. An error keeps its class, parameters, message, query
//! contexts, place and causes, so a user reads what a single process says.

use krishiv_common::error::{
    ErrorContextType, ErrorQueryContext, ErrorSite, KrishivError, KrishivRemoteError,
};
use krishiv_types::stream::QueryId;

use super::parts::{narrow, read_query, require, write_query};
use super::{TaskError, proto};

/// An error of another node, and where it happened.
#[derive(Debug, Clone)]
pub struct RemoteError {
    /// The error. A class that this build does not have is a
    /// `KRISHIV_REMOTE_ERROR` with the name and the text of the other.
    pub error: KrishivError,
    /// Whether a new attempt can succeed.
    pub retryable: bool,
    /// The node, or empty.
    pub node: String,
    /// The query, if the error belongs to one.
    pub query: Option<QueryId>,
    /// The stage.
    pub stage: Option<u32>,
    /// The partition.
    pub partition: Option<u32>,
    /// The attempt of the task.
    pub attempt: Option<u64>,
}

impl RemoteError {
    /// An error of `node` that belongs to no query and that no new attempt
    /// mends.
    #[must_use]
    pub fn of_node(error: KrishivError, node: impl Into<String>) -> Self {
        Self {
            error,
            retryable: false,
            node: node.into(),
            query: None,
            stage: None,
            partition: None,
            attempt: None,
        }
    }
}

fn parameters(error: &KrishivError) -> Vec<proto::ErrorParameter> {
    error
        .message_parameters()
        .iter()
        .map(|(name, value)| proto::ErrorParameter {
            name: (*name).to_owned(),
            value: value.clone(),
        })
        .collect()
}

pub(super) fn write(remote: &RemoteError) -> proto::Error {
    use proto::error_context::Type;
    let error = &remote.error;
    proto::Error {
        class: error.error_class().name().to_owned(),
        parameters: parameters(error),
        message: error.message().to_owned(),
        retryable: remote.retryable,
        node: remote.node.clone(),
        query_id: remote.query.map(write_query).unwrap_or_default(),
        stage: remote.stage,
        partition: remote.partition,
        attempt: remote.attempt,
        contexts: error
            .query_contexts()
            .iter()
            .map(|c| proto::ErrorContext {
                r#type: match c.context_type {
                    ErrorContextType::Sql => Type::Sql,
                    ErrorContextType::DataFrame => Type::DataFrame,
                }
                .into(),
                fragment: c.fragment.clone(),
                start: u64::try_from(c.start).unwrap_or(u64::MAX),
                stop: u64::try_from(c.stop).unwrap_or(u64::MAX),
                object_type: c.object_type.clone(),
                object_name: c.object_name.clone(),
                call_site: c.call_site.clone(),
                summary: c.summary.clone(),
            })
            .collect(),
        causes: error
            .causes()
            .map(|cause| proto::ErrorCause {
                class: cause.error_class().name().to_owned(),
                parameters: parameters(cause),
                message: cause.message().to_owned(),
            })
            .collect(),
        place: error.pending_site().map(|site| proto::ErrorPlace {
            source: site.source,
            start: site.start,
            end: site.end,
        }),
        spark_internal: error.is_spark_internal_reproduced(),
    }
}

pub(super) fn check(error: &proto::Error) -> Result<(), TaskError> {
    use proto::error_context::Type;
    require(!error.class.is_empty(), "an error has no class")?;
    require(
        error.causes.iter().all(|cause| !cause.class.is_empty()),
        "the cause of an error has no class",
    )?;
    require(
        error
            .contexts
            .iter()
            .all(|c| matches!(Type::try_from(c.r#type), Ok(Type::Sql | Type::DataFrame))),
        "the type of an error's query context is not known",
    )?;
    if !error.query_id.is_empty() {
        read_query(&error.query_id)?;
    }
    Ok(())
}

fn error_of(
    class: String,
    parameters: Vec<proto::ErrorParameter>,
    message: String,
) -> KrishivError {
    let parameters = parameters.into_iter().map(|p| (p.name, p.value)).collect();
    KrishivError::from_wire(&class, parameters, message.clone())
        .unwrap_or_else(|| KrishivRemoteError { class, message }.into())
}

pub(super) fn read(error: proto::Error) -> Result<RemoteError, TaskError> {
    use proto::error_context::Type;
    let mut result = error_of(error.class, error.parameters, error.message);
    // The chain is listed from the outside in, so it is built from its end.
    let cause = error.causes.into_iter().rev().fold(None, |inner, cause| {
        let cause = error_of(cause.class, cause.parameters, cause.message);
        Some(match inner {
            Some(inner) => cause.with_cause(inner),
            None => cause,
        })
    });
    if let Some(cause) = cause {
        result = result.with_cause(cause);
    }
    for c in error.contexts {
        result = result.with_query_context(ErrorQueryContext {
            context_type: if c.r#type == i32::from(Type::Sql) {
                ErrorContextType::Sql
            } else {
                ErrorContextType::DataFrame
            },
            fragment: c.fragment,
            start: narrow(c.start, "the start of a query context")?,
            stop: narrow(c.stop, "the end of a query context")?,
            object_type: c.object_type,
            object_name: c.object_name,
            call_site: c.call_site,
            summary: c.summary,
        });
    }
    if let Some(place) = error.place {
        result = result.with_pending_site(ErrorSite {
            source: place.source,
            start: place.start,
            end: place.end,
        });
    }
    if error.spark_internal {
        result = result.reproducing_spark_internal();
    }
    Ok(RemoteError {
        error: result,
        retryable: error.retryable,
        node: error.node,
        query: if error.query_id.is_empty() {
            None
        } else {
            Some(read_query(&error.query_id)?)
        },
        stage: error.stage,
        partition: error.partition,
        attempt: error.attempt,
    })
}
