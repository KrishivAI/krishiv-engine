// SPDX-License-Identifier: Apache-2.0
//! A [`KrishivError`] as the gRPC status Spark Connect sends
//! (`ErrorUtils.buildStatusFromThrowable`, Spark 4.2.0): code `INTERNAL`,
//! the error's message, and a `google.rpc.ErrorInfo` detail in the domain
//! `org.apache.spark` naming the exception class and its superclasses, the
//! SQLSTATE, the error class and its message parameters. PySpark raises the
//! matching Python exception from that detail. Krishiv's own refusals use
//! other codes: `RESOURCE_EXHAUSTED` for the session, operation and artifact limits,
//! `PERMISSION_DENIED` for `KRISHIV_INSUFFICIENT_PERMISSIONS` (ADR 0046 §8).
//!
//! Only the client-safe form of an error leaves ([`KrishivError::for_client`]).
//! The exception classes are the ones Spark raises where the Connect server
//! itself throws (`SparkSQLException`, `InvalidPlanInput`), and otherwise
//! chosen from the error class and SQLSTATE (`exception_classes`) so that
//! PySpark raises the Python exception Spark's would. An error sent on a
//! session also carries `errorId` (`crate::errors`, design P3-T011a §3.10);
//! `stackTrace` is never sent (no JVM).

use std::collections::BTreeMap;

use krishiv_common::error::{Audience, ErrorClass, KrishivError};
use krishiv_common::redact::redact;
use prost::Message;
use tonic::{Code, Status};

/// `google.rpc.Status`.
#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

/// `google.rpc.ErrorInfo`.
#[derive(Clone, PartialEq, prost::Message)]
struct ErrorInfo {
    #[prost(string, tag = "1")]
    reason: String,
    #[prost(string, tag = "2")]
    domain: String,
    #[prost(btree_map = "string, string", tag = "3")]
    metadata: BTreeMap<String, String>,
}

/// `java.lang.Exception` and above, as `ErrorUtils.allClasses` ends every
/// list (it appends `java.lang.Object`).
macro_rules! classes {
    ($($c:literal),* $(,)?) => {
        &[$($c,)* "java.lang.Exception", "java.lang.Throwable", "java.lang.Object"]
    };
}

/// `SparkSQLException` (`INVALID_HANDLE.*`, `INVALID_CURSOR.*` and the plan
/// decompression errors: `SparkConnectExecutionManager`, the Reattach and
/// ReleaseExecute handlers and `PlanCompressionUtils` at v4.3.0).
const SPARK_SQL_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.SparkSQLException",
    "java.sql.SQLException"
);
/// `SparkNoSuchElementException` (`SQL_CONF_NOT_FOUND`,
/// `QueryExecutionErrors.sqlConfigNotFoundError`, v4.3.0 line 1985).
const SPARK_NO_SUCH_ELEMENT_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.SparkNoSuchElementException",
    "java.util.NoSuchElementException",
    "java.lang.RuntimeException",
);
/// `SparkException`.
const SPARK_EXCEPTION: &[&str] = classes!("org.apache.spark.SparkException");
/// `InvalidPlanInput` (`CONNECT_INVALID_PLAN.*` from the planner;
/// `sql/connect/common/.../InvalidPlanInput.scala`, `extends Exception`).
const INVALID_PLAN_INPUT: &[&str] =
    classes!("org.apache.spark.sql.connect.common.InvalidPlanInput");
/// `AnalysisException` (`extends Exception`).
const ANALYSIS_EXCEPTION: &[&str] = classes!("org.apache.spark.sql.AnalysisException");
/// `ParseException` (`extends AnalysisException`).
const PARSE_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.sql.catalyst.parser.ParseException",
    "org.apache.spark.sql.AnalysisException",
);
/// `SparkRuntimeException` (`extends RuntimeException`).
const SPARK_RUNTIME_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.SparkRuntimeException",
    "java.lang.RuntimeException",
);
/// `SparkNumberFormatException`.
const SPARK_NUMBER_FORMAT_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.SparkNumberFormatException",
    "java.lang.NumberFormatException",
    "java.lang.IllegalArgumentException",
    "java.lang.RuntimeException",
);
/// `SparkArithmeticException`.
const SPARK_ARITHMETIC_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.SparkArithmeticException",
    "java.lang.ArithmeticException",
    "java.lang.RuntimeException",
);
/// `SparkDateTimeException`.
const SPARK_DATE_TIME_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.SparkDateTimeException",
    "java.time.DateTimeException",
    "java.lang.RuntimeException",
);
/// `SparkIllegalArgumentException`.
const SPARK_ILLEGAL_ARGUMENT_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.SparkIllegalArgumentException",
    "java.lang.IllegalArgumentException",
    "java.lang.RuntimeException",
);
/// `SparkIllegalStateException`.
const SPARK_ILLEGAL_STATE_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.SparkIllegalStateException",
    "java.lang.IllegalStateException",
    "java.lang.RuntimeException",
);
/// A classless `java.lang.IllegalArgumentException`: what a Scala `require` throws, with no Spark error
/// class (PySpark raises `IllegalArgumentException`, not a `SparkRuntimeException`).
const ILLEGAL_ARGUMENT_EXCEPTION: &[&str] = classes!(
    "java.lang.IllegalArgumentException",
    "java.lang.RuntimeException",
);
/// `SparkUnsupportedOperationException`.
const SPARK_UNSUPPORTED_OPERATION_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.SparkUnsupportedOperationException",
    "java.lang.UnsupportedOperationException",
    "java.lang.RuntimeException",
);
/// `SparkArrayIndexOutOfBoundsException`.
const SPARK_ARRAY_INDEX_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.SparkArrayIndexOutOfBoundsException",
    "java.lang.ArrayIndexOutOfBoundsException",
    "java.lang.IndexOutOfBoundsException",
    "java.lang.RuntimeException",
);
/// `SparkUpgradeException` (`extends RuntimeException`).
const SPARK_UPGRADE_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.SparkUpgradeException",
    "java.lang.RuntimeException",
);

/// `PythonException` (`core/.../api/python/PythonRDD.scala` v4.3.0 line 130:
/// `extends RuntimeException with SparkThrowable`), which Connect sends
/// unwrapped from the job failure (`ErrorUtils.isPythonExecutionException`,
/// v4.3.0 lines 283-288, 336-338). PySpark raises its `PythonException`
/// when the first entry is in `classes` (`errors/exceptions/connect.py`
/// line 189).
const PYTHON_EXCEPTION: &[&str] = classes!(
    "org.apache.spark.api.python.PythonException",
    "java.lang.RuntimeException",
);

/// The class Spark throws for `CAST_INVALID_INPUT`, which depends on the
/// target type (`QueryExecutionErrors`, v4.3.0): `invalidInputSyntaxForBooleanError`
/// is a `SparkRuntimeException`, a datetime target a `SparkDateTimeException`,
/// every other target a `SparkNumberFormatException`.
fn cast_input_classes(parameters: &[(&'static str, String)]) -> &'static [&'static str] {
    let target = parameters
        .iter()
        .find(|(name, _)| *name == "targetType")
        .map_or("", |(_, value)| value.trim_matches('"'));
    if target == "BOOLEAN" {
        SPARK_RUNTIME_EXCEPTION
    } else if target.starts_with("DATE") || target.starts_with("TIME") {
        SPARK_DATE_TIME_EXCEPTION
    } else {
        SPARK_NUMBER_FORMAT_EXCEPTION
    }
}

/// The Java class hierarchy Spark would raise for `class`, as
/// `ErrorUtils.allClasses` lists it. PySpark 4.3.0
/// (`pyspark/errors/exceptions/connect.py`, `EXCEPTION_CLASS_MAPPING`) picks
/// the Python exception from the first entry it knows, so the list decides
/// whether the client raises `AnalysisException`, `ParseException`,
/// `NumberFormatException`, ... Krishiv does not carry the thrown class, so
/// it is chosen from the class name and SQLSTATE with the rules of the
/// Python facade (`python/krishiv/errors.py`, `_class_for`).
pub(crate) fn exception_classes(
    class: ErrorClass,
    parameters: &[(&'static str, String)],
) -> &'static [&'static str] {
    let name = class.name();
    if name == "CAST_INVALID_INPUT" {
        return cast_input_classes(parameters);
    }
    // `SparkConnectConfigHandler` on a null value: `require(value != null, ...)`, an
    // `IllegalArgumentException` (the class itself is Krishiv's, a recorded difference).
    // Every other requirement is `ConfigHelpers.configRequirementError`, below.
    if name == "INVALID_CONF_VALUE.REQUIREMENT"
        && parameters
            .iter()
            .any(|(k, v)| *k == "confRequirement" && v.starts_with("value cannot be null for key:"))
    {
        return ILLEGAL_ARGUMENT_EXCEPTION;
    }
    let state = class.sql_state();
    let by_prefix: &[(&str, &[&str])] = &[
        ("INVALID_HANDLE.", SPARK_SQL_EXCEPTION),
        ("INVALID_CURSOR.", SPARK_SQL_EXCEPTION),
        // `SparkConnectSessionManager.validateCloneTargetSession` (v4.3.0
        // lines 183-205).
        ("INVALID_CLONE_SESSION_REQUEST.", SPARK_SQL_EXCEPTION),
        (
            "CONNECT_INVALID_PLAN.PLAN_SIZE_LARGER_THAN_MAX",
            SPARK_SQL_EXCEPTION,
        ),
        ("CONNECT_INVALID_PLAN.CANNOT_PARSE", SPARK_SQL_EXCEPTION),
        ("CONNECT_INVALID_PLAN.", INVALID_PLAN_INPUT),
        // `InvalidInputErrors.invalidSchemaTypeNonStruct` (v4.3.0, line 161) is an `InvalidPlanInput`:
        // the planner's refusal of a Python UDTF's non-struct return type, the only site that raises it in
        // Krishiv (`krishiv-connect` `python_udtf`). Spark raises the class elsewhere as an
        // `AnalysisException`; a Krishiv site of that kind needs its own carrier before it is added.
        ("INVALID_SCHEMA_TYPE_NON_STRUCT", INVALID_PLAN_INPUT),
        // The Interrupt handler throws `SparkSQLException` (v4.3.0 lines 45-61).
        (
            "INVALID_PARAMETER_VALUE.INTERRUPT_TYPE_",
            SPARK_SQL_EXCEPTION,
        ),
        ("UNSUPPORTED_FEATURE.INTERRUPT_TYPE", SPARK_SQL_EXCEPTION),
        ("SQL_CONF_NOT_FOUND", SPARK_NO_SUCH_ELEMENT_EXCEPTION),
        // `ConfigHelpers` (`configTypeMismatchError`, `configOutOfRangeOfOptionsError`,
        // `configRequirementError`) throw `SparkIllegalArgumentException`: the rejected value of a
        // registered key, which PySpark raises as `IllegalArgumentException`.
        ("INVALID_CONF_VALUE.", SPARK_ILLEGAL_ARGUMENT_EXCEPTION),
        // `QueryCompilationErrors.cannotModifyValueOf*ConfigError`.
        ("CANNOT_MODIFY_", ANALYSIS_EXCEPTION),
        ("KRISHIV_SESSION_LIMIT", SPARK_EXCEPTION),
        ("KRISHIV_OPERATION_LIMIT", SPARK_EXCEPTION),
        ("KRISHIV_ARTIFACT_LIMIT", SPARK_EXCEPTION),
        // `SparkRuntimeException` in `ArtifactManager.addArtifact` and
        // `SparkConnectAddArtifactsHandler.StagedArtifact` (v4.3.0).
        ("ARTIFACT_ALREADY_EXISTS", SPARK_RUNTIME_EXCEPTION),
        ("INVALID_ARTIFACT_PATH", SPARK_RUNTIME_EXCEPTION),
        ("INTERNAL_ERROR", SPARK_EXCEPTION),
        // A UDF that raised (38000).
        ("PYTHON_EXCEPTION", PYTHON_EXCEPTION),
        // Spark's crashed worker is a classless `SparkException("Python worker exited
        // unexpectedly (crashed)...")` (`PythonRunner.scala` v4.3.0 lines 1132-1143).
        ("KRISHIV_PYTHON_WORKER_EXITED", SPARK_EXCEPTION),
        // Spark's `ExecuteThreadRunner` throws a `SparkSQLException`
        // (v4.3.0, lines 105 and 175): PySpark raises `UnknownException`.
        ("OPERATION_CANCELED", SPARK_SQL_EXCEPTION),
        // A statement the engine stopped (timeout, operator kill, quota, drain): cancelled by
        // reason, so the same exception class as a cancel; `errorClass` tells them apart.
        ("KRISHIV_QUERY_TIMEOUT", SPARK_SQL_EXCEPTION),
        ("KRISHIV_QUERY_KILLED", SPARK_SQL_EXCEPTION),
        ("KRISHIV_QUERY_SCAN_LIMIT", SPARK_SQL_EXCEPTION),
        ("KRISHIV_QUERY_RESULT_LIMIT", SPARK_SQL_EXCEPTION),
        (
            "INCONSISTENT_BEHAVIOR_CROSS_VERSION",
            SPARK_UPGRADE_EXCEPTION,
        ),
        ("INVALID_ARRAY_INDEX", SPARK_ARRAY_INDEX_EXCEPTION),
        // `QueryExecutionErrors.invalidRegexGroupIndexError` (v4.3.0).
        (
            "INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX",
            SPARK_RUNTIME_EXCEPTION,
        ),
        ("INVALID_PARAMETER_VALUE", SPARK_ILLEGAL_ARGUMENT_EXCEPTION),
        // `StorageLevel.fromString` throws a classless `IllegalArgumentException` (the class is
        // Krishiv's).
        ("KRISHIV_INVALID_STORAGE_LEVEL", ILLEGAL_ARGUMENT_EXCEPTION),
        // `ConfigReader.substitute`'s `require` on a circular `${name}` reference (classless; the
        // class is Krishiv's).
        (
            "KRISHIV_SUBSTITUTION_CIRCULAR_REFERENCE",
            ILLEGAL_ARGUMENT_EXCEPTION,
        ),
        // Classes whose SQLSTATE does not say which exception Spark 4.3.0
        // throws, each seen on a Spark 4.3.0 server.
        ("INVALID_INTERVAL_FORMAT", SPARK_ILLEGAL_ARGUMENT_EXCEPTION),
        ("INVALID_TIMEZONE", SPARK_DATE_TIME_EXCEPTION),
        // `QueryCompilationErrors.cannotParseIntervalError`: the delay of `withWatermark`, the durations of `window`.
        ("CANNOT_PARSE_INTERVAL", ANALYSIS_EXCEPTION),
        // A file that cannot be read is a `SparkException`
        // (`QueryExecutionErrors.cannotReadFilesError`, v4.3.0); so is
        // Krishiv's own class for a store that refused the read.
        ("FAILED_READ_FILE", SPARK_EXCEPTION),
        ("KRISHIV_OBJECT_STORE_ACCESS_DENIED", SPARK_EXCEPTION),
        ("KRISHIV_OBJECT_STORE_REQUEST_FAILED", SPARK_EXCEPTION),
        ("MALFORMED_RECORD_IN_PARSING", SPARK_EXCEPTION),
        ("SCALAR_SUBQUERY_TOO_MANY_ROWS", SPARK_EXCEPTION),
        ("STAR_GROUP_BY_POS", ANALYSIS_EXCEPTION),
        // The two refusals of a Python aggregate (0A000), seen on a Spark 4.2.0 Connect server.
        ("INVALID_PANDAS_UDF_PLACEMENT", ANALYSIS_EXCEPTION),
        (
            "UNSUPPORTED_FEATURE.PANDAS_UDAF_IN_PIVOT",
            ANALYSIS_EXCEPTION,
        ),
        ("UNSUPPORTED_TIME_TYPE", ANALYSIS_EXCEPTION),
        ("WINDOW_FUNCTION_FRAME_NOT_ORDERED", ANALYSIS_EXCEPTION),
        ("WINDOW_FUNCTION_NOT_ALLOWED_IN_CLAUSE", ANALYSIS_EXCEPTION),
        // `StatFunctions.summary` throws a `SparkIllegalArgumentException`.
        ("UNRECOGNIZED_STATISTIC", SPARK_ILLEGAL_ARGUMENT_EXCEPTION),
        // Its `require` on the percentiles' range (the class is Krishiv's).
        (
            "KRISHIV_STATISTICS_PERCENTILE_OUT_OF_RANGE",
            ILLEGAL_ARGUMENT_EXCEPTION,
        ),
        // `StatFunctions.multipleApproxQuantiles`' `require`s (the class is Krishiv's).
        ("KRISHIV_STATISTICS_REQUIREMENT", ILLEGAL_ARGUMENT_EXCEPTION),
        // `PipelinesHandler` and `GraphRegistrationContext`.
        ("DATAFLOW_GRAPH_NOT_FOUND", SPARK_EXCEPTION),
        ("MULTIPART_FLOW_NAME_NOT_SUPPORTED", ANALYSIS_EXCEPTION),
        ("DEFINE_FLOW_ONCE_OPTION_NOT_SUPPORTED", ANALYSIS_EXCEPTION),
        (
            "KRISHIV_PIPELINE_SELECTION_INVALID",
            ILLEGAL_ARGUMENT_EXCEPTION,
        ),
        (
            "KRISHIV_PIPELINE_STORAGE_REQUIRED",
            ILLEGAL_ARGUMENT_EXCEPTION,
        ),
        // A graph started twice (exception class from the wire golden, `tests/spark-golden/pipelines/`).
        (
            "SPARK_CONNECT_ILLEGAL_STATE.EXECUTION_STATE_EXECUTE_HOLDER_ALREADY_EXISTS_GRAPH",
            SPARK_ILLEGAL_STATE_EXCEPTION,
        ),
        ("PIPELINE_STORAGE_ROOT_INVALID", SPARK_EXCEPTION),
        ("PIPELINE_DATASET_WITHOUT_FLOW", ANALYSIS_EXCEPTION),
        ("PARSE_", PARSE_EXCEPTION),
        ("UNSUPPORTED_DATATYPE", PARSE_EXCEPTION),
        ("INVALID_SQL_SYNTAX", PARSE_EXCEPTION),
        // Spark's unnamed errors: 0xxx are `QueryParsingErrors`, 1xxx `QueryCompilationErrors`.
        ("_LEGACY_ERROR_TEMP_0", PARSE_EXCEPTION),
        ("_LEGACY_ERROR_TEMP_1", ANALYSIS_EXCEPTION),
    ];
    if let Some((_, classes)) = by_prefix.iter().find(|(p, _)| name.starts_with(p)) {
        return classes;
    }
    match state {
        Some("42601") => PARSE_EXCEPTION,
        Some("22012" | "22003") => SPARK_ARITHMETIC_EXCEPTION,
        Some("22007" | "22008") => SPARK_DATE_TIME_EXCEPTION,
        Some("22023") => SPARK_ILLEGAL_ARGUMENT_EXCEPTION,
        Some("0A000") => SPARK_UNSUPPORTED_OPERATION_EXCEPTION,
        Some(s) if s.starts_with("42") => ANALYSIS_EXCEPTION,
        _ => SPARK_RUNTIME_EXCEPTION,
    }
}

/// `java.lang.IllegalArgumentException` and its superclasses.
const ILLEGAL_ARGUMENT_CHAIN: &[&str] = classes!(
    "java.lang.IllegalArgumentException",
    "java.lang.RuntimeException",
);

/// The Java exception Spark raises without an error class where Krishiv
/// has a `KRISHIV_*` class standing for it: its class chain and its message
/// (the `reason` parameter carries Java's message). Spark 4.2.0
/// `buildStatusFromThrowable` sends such an exception's message alone and
/// only `classes` in the metadata.
pub(crate) fn java_exception(error: &KrishivError) -> Option<(Vec<&str>, String)> {
    let parameter = |name: &str| {
        error
            .message_parameters()
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.as_str())
    };
    match error.error_class() {
        ErrorClass::KrishivInvalidFormatString => {
            let exception = parameter("exception")?;
            let mut chain = vec![exception, "java.util.IllegalFormatException"];
            chain.extend_from_slice(ILLEGAL_ARGUMENT_CHAIN);
            Some((chain, parameter("reason")?.to_owned()))
        }
        ErrorClass::KrishivInvalidBase64Input => Some((
            ILLEGAL_ARGUMENT_CHAIN.to_vec(),
            parameter("reason")?.to_owned(),
        )),
        _ => None,
    }
}

/// The gRPC status for `error`, in Spark Connect's shape, without an
/// `errorId` (an error before a session exists; one on a session goes
/// through `SessionErrors::status`).
#[must_use]
pub fn status_of(error: &KrishivError) -> Status {
    status_with_id(error, None)
}

/// Logs, at `warn` (as Flight SQL does), an error whose message the client gets
/// redacted ([`Audience::Operator`], e.g. `INTERNAL_ERROR`): the server log
/// is the only place its text survives, under the `error_id` the client
/// sees. The logs are fixed at `INFO`, so a lower level would drop it. The
/// text and each cause go through [`redact`] like every log sink.
fn log_hidden(error_id: &str, full: &KrishivError) {
    if full.audience() != Audience::Operator {
        return;
    }
    let causes: Vec<String> = full
        .causes()
        .map(|c| redact(&c.to_string()).into_owned())
        .collect();
    tracing::warn!(
        target: "krishiv::connect",
        error_id = %error_id,
        error_class = full.error_class().name(),
        error = %redact(&full.to_string()),
        causes = ?causes,
        "an error hidden from a Spark Connect client"
    );
}

/// [`status_of`] with `errorId` set to `error_id` in the `ErrorInfo`
/// metadata (Spark's enriched errors, `FetchErrorDetails`).
pub(crate) fn status_with_id(error: &KrishivError, error_id: Option<&str>) -> Status {
    let full = error;
    let error = match error_id {
        Some(id) => error.for_client_with_id(id),
        None => error.for_client(),
    };
    log_hidden(error.error_id(), full);
    let error = error.error();
    let class = error.error_class();
    let java = java_exception(error);
    let classes: Vec<&str> = match &java {
        Some((chain, _)) => chain.clone(),
        None => exception_classes(class, error.message_parameters()).to_vec(),
    };
    let mut metadata = BTreeMap::new();
    metadata.insert("classes".to_owned(), json_array(&classes));
    // A Java exception has no SQLSTATE, error class or parameters.
    if java.is_none() {
        if let Some(state) = error.sql_state() {
            metadata.insert("sqlState".to_owned(), state.to_owned());
        }
        // Spark leaves both out when the parameters exceed
        // `spark.connect.grpc.maxMetadataSize` (1024 by default).
        let parameters = json_object(error.message_parameters());
        if utf16_len(&parameters) <= MAX_METADATA_SIZE {
            metadata.insert("errorClass".to_owned(), class.name().to_owned());
            metadata.insert("messageParameters".to_owned(), parameters);
        }
    }
    if let Some(id) = error_id {
        metadata.insert("errorId".to_owned(), id.to_owned());
    }
    let info = ErrorInfo {
        reason: classes.first().copied().unwrap_or_default().to_owned(),
        domain: "org.apache.spark".to_owned(),
        metadata,
    };
    // Spark sends INTERNAL for every SparkThrowable; a session limit is a
    // refusal before admission (threat model T-D4), RESOURCE_EXHAUSTED; an
    // authorization refusal is PERMISSION_DENIED (ADR 0046 §8), and so is a refused
    // act-as request (P3-T061 §4.2 rule 1).
    let code = match class {
        ErrorClass::KrishivSessionLimit
        | ErrorClass::KrishivOperationLimit
        | ErrorClass::KrishivArtifactLimit => Code::ResourceExhausted,
        ErrorClass::KrishivInsufficientPermissions
        | ErrorClass::KrishivAuthImpersonationDenied
        | ErrorClass::KrishivComputeRunRequired => Code::PermissionDenied,
        // MCP-E3: the platform's session-open check did not answer; the client may retry.
        ErrorClass::KrishivComputeAccessCheckUnavailable => Code::Unavailable,
        _ => Code::Internal,
    };
    let message = match &java {
        Some((_, text)) => abbreviate(text, MAX_MESSAGE),
        None => abbreviate(&client_message(error), MAX_MESSAGE),
    };
    let details = RpcStatus {
        code: code as i32,
        message: message.clone(),
        details: vec![prost_types::Any {
            type_url: ERROR_INFO_TYPE.to_owned(),
            value: info.encode_to_vec(),
        }],
    };
    Status::with_details(code, message, details.encode_to_vec().into())
}

/// `details`, the encoded `google.rpc.Status` of a gRPC status, with `traceId` in its `ErrorInfo`
/// metadata; `None` when it holds no `ErrorInfo` (Flight SQL errors carry no details).
#[expect(
    clippy::disallowed_methods,
    reason = "decodes this server's own flat status messages, never a client's bytes"
)]
pub(crate) fn details_with_trace_id(details: &[u8], trace_id: &str) -> Option<Vec<u8>> {
    let mut status = RpcStatus::decode(details).ok()?;
    let any = status
        .details
        .iter_mut()
        .find(|any| any.type_url == ERROR_INFO_TYPE)?;
    let mut info = ErrorInfo::decode(any.value.as_slice()).ok()?;
    info.metadata
        .insert("traceId".to_owned(), trace_id.to_owned());
    any.value = info.encode_to_vec();
    Some(status.encode_to_vec())
}

/// The `ErrorInfo` metadata of an encoded `google.rpc.Status`; `None` when it holds none.
#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "decodes this server's own flat status messages, never a client's bytes"
)]
pub(crate) fn error_info_metadata(details: &[u8]) -> Option<BTreeMap<String, String>> {
    let status = RpcStatus::decode(details).ok()?;
    let any = status
        .details
        .iter()
        .find(|any| any.type_url == ERROR_INFO_TYPE)?;
    Some(ErrorInfo::decode(any.value.as_slice()).ok()?.metadata)
}

/// The `Any` type URL of [`ErrorInfo`].
const ERROR_INFO_TYPE: &str = "type.googleapis.com/google.rpc.ErrorInfo";

/// Spark's `spark.connect.grpc.maxMetadataSize` default, in UTF-16 units
/// (Java string length).
const MAX_METADATA_SIZE: usize = 1024;

/// The longest status message Spark sends (`extractErrorMessage`).
const MAX_MESSAGE: usize = 2048;

/// The message a client gets: the error's own, and for a refused path the settings that open paths
/// on a server. The sentence is fixed, so it tells nothing about the path.
pub(crate) fn client_message(error: &KrishivError) -> String {
    let mut message = error.to_string();
    let refused_path = error.error_class() == ErrorClass::KrishivInsufficientPermissions
        && error
            .message_parameters()
            .iter()
            .any(|(name, value)| *name == "securable" && value.starts_with("path '"));
    if refused_path {
        message.push_str(
            " A server also refuses, for every role, a path outside krishiv.io.local.allowedRoots \
             and krishiv.io.objectStore.allowedPrefixes.",
        );
    }
    message
}

fn utf16_len(s: &str) -> usize {
    s.chars().map(char::len_utf16).sum()
}

/// Spark's `abbreviate(s, len)`: `s` if it fits in `len` UTF-16 units,
/// else its first `len - 3` units and `...`.
fn abbreviate(s: &str, len: usize) -> String {
    if utf16_len(s) <= len {
        return s.to_owned();
    }
    let mut out = String::new();
    let mut used = 0;
    for c in s.chars() {
        let w = c.len_utf16();
        if used + w > len - 3 {
            break;
        }
        used += w;
        out.push(c);
    }
    out.push_str("...");
    out
}

/// A JSON array of strings (Jackson's compact form).
fn json_array(items: &[&str]) -> String {
    serde_json::Value::from(items.to_vec()).to_string()
}

/// A JSON object of string values.
fn json_object(pairs: &[(&'static str, String)]) -> String {
    let map: serde_json::Map<String, serde_json::Value> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), serde_json::Value::from(v.as_str())))
        .collect();
    serde_json::Value::Object(map).to_string()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod client_message_tests {
    use krishiv_common::error::{KrishivError, KrishivInsufficientPermissions};

    use super::client_message;

    fn refusal(securable: &str) -> KrishivError {
        KrishivInsufficientPermissions {
            principal: "`ann`".to_owned(),
            privilege: "MODIFY".to_owned(),
            securable: securable.to_owned(),
        }
        .into()
    }

    #[test]
    fn a_refused_path_names_the_settings_that_open_paths() {
        let path = client_message(&refusal("path 'file:/data/out'"));
        assert!(path.contains("krishiv.io.local.allowedRoots"), "{path}");
        let table = client_message(&refusal("TABLE `t`"));
        assert!(!table.contains("krishiv.io."), "{table}");
    }
}
