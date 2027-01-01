// SPDX-License-Identifier: Apache-2.0
//! Tests of the gRPC status an error maps to.

use krishiv_common::error::{
    InternalError, InvalidHandleSessionClosed, KrishivError, KrishivQueryKilled,
    KrishivQueryTimeout, KrishivSessionLimit,
};
use prost::Message;
use tonic::Code;

use super::{ErrorInfo, RpcStatus, status_of};

#[expect(
    clippy::disallowed_methods,
    reason = "the test reads back a message it built itself"
)]
fn details(status: &tonic::Status) -> (RpcStatus, ErrorInfo) {
    let rpc = RpcStatus::decode(status.details()).expect("google.rpc.Status");
    let info = ErrorInfo::decode(rpc.details[0].value.as_slice()).expect("ErrorInfo");
    (rpc, info)
}

#[test]
fn an_invalid_handle_is_sent_as_sparks_sql_exception() {
    let e: KrishivError = InvalidHandleSessionClosed {
        handle: "abc".to_owned(),
    }
    .into();
    let status = status_of(&e);
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(status.message(), e.to_string());
    assert!(
        status
            .message()
            .starts_with("[INVALID_HANDLE.SESSION_CLOSED] ")
    );
    let (rpc, info) = details(&status);
    assert_eq!(rpc.code, Code::Internal as i32);
    assert_eq!(rpc.message, status.message());
    assert_eq!(
        rpc.details[0].type_url,
        "type.googleapis.com/google.rpc.ErrorInfo"
    );
    assert_eq!(info.reason, "org.apache.spark.SparkSQLException");
    assert_eq!(info.domain, "org.apache.spark");
    assert_eq!(
        info.metadata["classes"],
        r#"["org.apache.spark.SparkSQLException","java.sql.SQLException","java.lang.Exception","java.lang.Throwable","java.lang.Object"]"#
    );
    assert_eq!(info.metadata["errorClass"], "INVALID_HANDLE.SESSION_CLOSED");
    // The vendored 4.2.0 registry's SQLSTATE (4.3.0 moves it to 08003).
    assert_eq!(info.metadata["sqlState"], "HY000");
    assert_eq!(e.sql_state(), Some("HY000"));
    assert_eq!(info.metadata["messageParameters"], r#"{"handle":"abc"}"#);
}

#[test]
fn a_session_limit_is_resource_exhausted() {
    let e: KrishivError = KrishivSessionLimit {
        limit_name: "krishiv.connect.maxSessions".to_owned(),
        limit: "2".to_owned(),
    }
    .into();
    let status = status_of(&e);
    assert_eq!(status.code(), Code::ResourceExhausted);
    let (rpc, info) = details(&status);
    assert_eq!(rpc.code, Code::ResourceExhausted as i32);
    assert_eq!(info.reason, "org.apache.spark.SparkException");
    assert_eq!(info.metadata["errorClass"], "KRISHIV_SESSION_LIMIT");
    assert_eq!(info.metadata["sqlState"], "53400");
}

#[test]
fn parameters_are_json_escaped() {
    let e: KrishivError = InvalidHandleSessionClosed {
        handle: "a\"b\\c\n".to_owned(),
    }
    .into();
    let (_, info) = details(&status_of(&e));
    let parsed: serde_json::Value =
        serde_json::from_str(&info.metadata["messageParameters"]).expect("json");
    assert_eq!(parsed["handle"], "a\"b\\c\n");
}

#[test]
fn a_long_handle_is_bounded_as_spark_bounds_it() {
    let e: KrishivError = InvalidHandleSessionClosed {
        handle: "h".repeat(5000),
    }
    .into();
    let status = status_of(&e);
    assert_eq!(status.message().chars().count(), 2048);
    assert!(status.message().ends_with("..."));
    let (rpc, info) = details(&status);
    assert_eq!(rpc.message, status.message());
    // Parameters past 1024 bytes: errorClass and messageParameters left out.
    assert!(!info.metadata.contains_key("errorClass"));
    assert!(!info.metadata.contains_key("messageParameters"));
    assert!(info.metadata.contains_key("sqlState"));
}

#[test]
fn exception_classes_pick_the_python_exception_spark_would_raise() {
    use krishiv_common::error::ErrorClass;

    use super::exception_classes;
    let first = |c: ErrorClass| exception_classes(c, &[])[0];
    assert_eq!(
        first(ErrorClass::WindowFunctionNotAllowedInClause),
        "org.apache.spark.sql.AnalysisException"
    );
    assert_eq!(
        first(ErrorClass::InvalidCursorDisconnected),
        "org.apache.spark.SparkSQLException"
    );
    assert_eq!(
        first(ErrorClass::ConnectInvalidPlanPlanSizeLargerThanMax),
        "org.apache.spark.SparkSQLException"
    );
    assert_eq!(
        first(ErrorClass::ConnectInvalidPlanInvalidOneOfFieldNotSet),
        "org.apache.spark.sql.connect.common.InvalidPlanInput"
    );
    // A Python UDTF's non-struct return type: the planner's `InvalidPlanInput`, not the 42K09
    // `AnalysisException` the SQLSTATE would give.
    assert_eq!(
        first(ErrorClass::InvalidSchemaTypeNonStruct),
        "org.apache.spark.sql.connect.common.InvalidPlanInput"
    );
    assert_eq!(
        first(ErrorClass::KrishivOperationLimit),
        "org.apache.spark.SparkException"
    );
    // A null config value is Spark's `require`: PySpark raises `IllegalArgumentException`.
    let null_value = [(
        "confRequirement",
        "value cannot be null for key: spark.sql.ansi.enabled".to_owned(),
    )];
    assert_eq!(
        exception_classes(ErrorClass::InvalidConfValueRequirement, &null_value)[0],
        "java.lang.IllegalArgumentException"
    );
    // A typed requirement (`spark.sql.shuffle.partitions = 0`) is `configRequirementError`.
    let typed = [(
        "confRequirement",
        "The shuffle partition number must be positive.".to_owned(),
    )];
    assert_eq!(
        exception_classes(ErrorClass::InvalidConfValueRequirement, &typed)[0],
        "org.apache.spark.SparkIllegalArgumentException"
    );
    // A rejected value of a Spark key: `SparkIllegalArgumentException`.
    for c in [
        ErrorClass::InvalidConfValueTypeMismatch,
        ErrorClass::InvalidConfValueOutOfRangeOfOptions,
    ] {
        assert_eq!(first(c), "org.apache.spark.SparkIllegalArgumentException");
    }
    assert_eq!(
        first(ErrorClass::OperationCanceled),
        "org.apache.spark.SparkSQLException"
    );
    // Spark raises both artifact errors as `SparkRuntimeException`
    // (PySpark's `SparkRuntimeException`, not `AnalysisException`).
    for c in [
        ErrorClass::ArtifactAlreadyExists,
        ErrorClass::InvalidArtifactPath,
    ] {
        assert_eq!(first(c), "org.apache.spark.SparkRuntimeException");
    }
    assert_eq!(
        first(ErrorClass::KrishivArtifactLimit),
        "org.apache.spark.SparkException"
    );
    // `CAST_INVALID_INPUT` by its target type, as Spark 4.3.0 picks it.
    for (target, expected) in [
        ("\"INT\"", "org.apache.spark.SparkNumberFormatException"),
        (
            "\"DECIMAL(10,2)\"",
            "org.apache.spark.SparkNumberFormatException",
        ),
        ("\"BOOLEAN\"", "org.apache.spark.SparkRuntimeException"),
        ("\"DATE\"", "org.apache.spark.SparkDateTimeException"),
        (
            "\"TIMESTAMP_NTZ\"",
            "org.apache.spark.SparkDateTimeException",
        ),
        ("\"TIME(6)\"", "org.apache.spark.SparkDateTimeException"),
    ] {
        let parameters = [("targetType", target.to_owned())];
        assert_eq!(
            exception_classes(ErrorClass::CastInvalidInput, &parameters)[0],
            expected,
            "{target}"
        );
    }
    // Classes whose SQLSTATE does not say what Spark throws.
    for (class, expected) in [
        (
            ErrorClass::InvalidParameterValueRegexGroupIndex,
            "org.apache.spark.SparkRuntimeException",
        ),
        (
            ErrorClass::InvalidTimezone,
            "org.apache.spark.SparkDateTimeException",
        ),
        (
            ErrorClass::MalformedRecordInParsingWithoutSuggestion,
            "org.apache.spark.SparkException",
        ),
        (
            ErrorClass::FailedReadFileNoHint,
            "org.apache.spark.SparkException",
        ),
        (
            ErrorClass::KrishivObjectStoreRequestFailed,
            "org.apache.spark.SparkException",
        ),
        (
            ErrorClass::ScalarSubqueryTooManyRows,
            "org.apache.spark.SparkException",
        ),
        (
            ErrorClass::StarGroupByPos,
            "org.apache.spark.sql.AnalysisException",
        ),
        (
            ErrorClass::UnsupportedTimeType,
            "org.apache.spark.sql.AnalysisException",
        ),
        (
            ErrorClass::WindowFunctionFrameNotOrdered,
            "org.apache.spark.sql.AnalysisException",
        ),
    ] {
        assert_eq!(first(class), expected, "{}", class.name());
    }
    assert_eq!(
        exception_classes(ErrorClass::DivideByZero, &[])[1],
        "java.lang.ArithmeticException"
    );
    assert_eq!(
        exception_classes(ErrorClass::KrishivInvalidOperationTag, &[])[1],
        "java.lang.IllegalArgumentException"
    );
    // A circular `${name}` reference is `ConfigReader.substitute`'s `require`.
    assert_eq!(
        first(ErrorClass::KrishivSubstitutionCircularReference),
        "java.lang.IllegalArgumentException"
    );
    assert_eq!(
        exception_classes(ErrorClass::KrishivUnsupportedFeature, &[])[1],
        "java.lang.UnsupportedOperationException"
    );
    assert_eq!(
        first(ErrorClass::UnresolvedColumnWithSuggestion),
        "org.apache.spark.sql.AnalysisException"
    );
    assert_eq!(
        first(ErrorClass::ParseSyntaxError),
        "org.apache.spark.sql.catalyst.parser.ParseException"
    );
    // A delay of `withWatermark` that is no interval: `AnalysisException` in Spark 4.2.0 and 4.3.0 (golden
    // `streaming/watermark`), which its SQLSTATE 22006 does not say.
    assert_eq!(
        first(ErrorClass::CannotParseInterval),
        "org.apache.spark.sql.AnalysisException"
    );
    // SQL-18: unnamed errors by their number range (no SQLSTATE).
    assert_eq!(
        first(ErrorClass::LegacyErrorTemp1035),
        "org.apache.spark.sql.AnalysisException"
    );
    assert_eq!(
        first(ErrorClass::LegacyErrorTemp0035),
        "org.apache.spark.sql.catalyst.parser.ParseException"
    );
    // Every list ends as ErrorUtils.allClasses ends it.
    for c in [ErrorClass::DivideByZero, ErrorClass::InvalidHandleFormat] {
        let list = exception_classes(c, &[]);
        assert_eq!(
            &list[list.len() - 3..],
            &[
                "java.lang.Exception",
                "java.lang.Throwable",
                "java.lang.Object"
            ]
        );
    }
}

#[test]
fn an_operation_limit_is_resource_exhausted() {
    let e: KrishivError = krishiv_common::error::KrishivOperationLimit {
        limit_name: "krishiv.connect.maxOperationsPerSession".to_owned(),
        limit: "1".to_owned(),
    }
    .into();
    assert_eq!(status_of(&e).code(), Code::ResourceExhausted);
}

/// ADR 0046 §8: an authorization refusal is `PERMISSION_DENIED`, with the
/// same `ErrorInfo` as every other error.
#[test]
fn insufficient_permissions_is_permission_denied() {
    let e: KrishivError = krishiv_common::error::KrishivInsufficientPermissions {
        principal: "ann".to_owned(),
        privilege: "SET".to_owned(),
        securable: "configuration `krishiv.resultCache.ttl`".to_owned(),
    }
    .into();
    let status = status_of(&e);
    assert_eq!(status.code(), Code::PermissionDenied);
    let (rpc, info) = details(&status);
    assert_eq!(rpc.code, Code::PermissionDenied as i32);
    assert_eq!(
        info.metadata["errorClass"],
        "KRISHIV_INSUFFICIENT_PERMISSIONS"
    );
    assert_eq!(info.metadata["sqlState"], "42501");
}

/// P3-T061 §4.2 rule 1: a refused act-as request is `PERMISSION_DENIED` too.
#[test]
fn impersonation_denied_is_permission_denied() {
    let e: KrishivError = krishiv_common::error::KrishivAuthImpersonationDenied {}.into();
    let status = status_of(&e);
    assert_eq!(status.code(), Code::PermissionDenied);
    let (_, info) = details(&status);
    assert_eq!(
        info.metadata["errorClass"],
        "KRISHIV_AUTH_IMPERSONATION_DENIED"
    );
    assert_eq!(info.metadata["sqlState"], "42501");
}

#[test]
fn a_python_udf_error_is_sparks_python_exception_and_a_crash_a_spark_exception() {
    use krishiv_common::error::{KrishivPythonWorkerExited, PythonException};
    let e: KrishivError = PythonException {
        msg: "An exception was thrown from the Python worker".to_owned(),
        traceback: "Traceback (most recent call last):\nValueError: boom".to_owned(),
    }
    .into();
    let status = status_of(&e);
    assert_eq!(status.code(), Code::Internal);
    assert!(
        status.message().starts_with("[PYTHON_EXCEPTION] "),
        "{}",
        status.message()
    );
    assert!(status.message().contains("ValueError: boom"));
    let (_, info) = details(&status);
    assert_eq!(info.reason, "org.apache.spark.api.python.PythonException");
    assert_eq!(
        info.metadata["classes"],
        r#"["org.apache.spark.api.python.PythonException","java.lang.RuntimeException","java.lang.Exception","java.lang.Throwable","java.lang.Object"]"#
    );
    assert_eq!(info.metadata["sqlState"], "38000");
    assert_eq!(info.metadata["errorClass"], "PYTHON_EXCEPTION");
    let crashed: KrishivError = KrishivPythonWorkerExited {
        reason: "killed by signal 9".to_owned(),
    }
    .into();
    let (_, info) = details(&status_of(&crashed));
    assert_eq!(info.reason, "org.apache.spark.SparkException");
    assert_eq!(info.metadata["errorClass"], "KRISHIV_PYTHON_WORKER_EXITED");
}

#[test]
fn a_timeout_and_a_kill_are_sparks_sql_exception_with_their_own_class() {
    let timeout: KrishivError = KrishivQueryTimeout {
        query_id: "q1".to_owned(),
        limit: "300ms".to_owned(),
        setting: "krishiv.query.maxExecutionTime".to_owned(),
        advice: String::new(),
    }
    .into();
    let killed: KrishivError = KrishivQueryKilled {
        query_id: "q2".to_owned(),
        reason: "an operator cancelled it".to_owned(),
    }
    .into();
    let scan: KrishivError = krishiv_common::error::KrishivQueryScanLimit {
        query_id: "q3".to_owned(),
        bytes_read: "2048".to_owned(),
        limit: "1024".to_owned(),
        setting: "krishiv.query.maxScanBytes".to_owned(),
        advice: String::new(),
    }
    .into();
    let result: KrishivError = krishiv_common::error::KrishivQueryResultLimit {
        query_id: "q4".to_owned(),
        limit: "10".to_owned(),
        unit: "rows".to_owned(),
        setting: "perQueryResultRowsLimit".to_owned(),
    }
    .into();
    for (e, class) in [
        (timeout, "KRISHIV_QUERY_TIMEOUT"),
        (killed, "KRISHIV_QUERY_KILLED"),
        (scan, "KRISHIV_QUERY_SCAN_LIMIT"),
        (result, "KRISHIV_QUERY_RESULT_LIMIT"),
    ] {
        let (_, info) = details(&status_of(&e));
        assert_eq!(info.reason, "org.apache.spark.SparkSQLException");
        assert_eq!(info.metadata["errorClass"], class);
        assert_eq!(info.metadata["sqlState"], "HY008");
    }
}

/// Collects the fields of the `krishiv::connect` events on the thread it is the default of.
#[derive(Clone, Default)]
struct ConnectLog(std::sync::Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        use std::fmt::Write as _;
        let _ = write!(self.0, "{}={value} ", field.name());
    }
}

impl tracing::Subscriber for ConnectLog {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() == "krishiv::connect" {
            let mut fields = Fields(String::new());
            event.record(&mut fields);
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((*event.metadata().level(), fields.0));
        }
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// Queue row (SK5 dbt spike): an `INTERNAL_ERROR` reaches the client as
/// `*********(redacted)`; its text must be in the server log, at a level the
/// `INFO`-fixed logs keep, under the id the client gets, with its cause and
/// with secrets in either redacted.
#[test]
fn an_error_hidden_from_the_client_is_logged_at_warn_with_its_id_and_cause() {
    let log = ConnectLog::default();
    let _guard = tracing::subscriber::set_default(log.clone());
    let error: KrishivError = InternalError {
        message: "union child 1 has 2 columns, expected 3".to_owned(),
    }
    .into();
    let error = error.with_cause(
        InternalError {
            message: "read s3://key:topsecret@bucket/x failed".to_owned(),
        }
        .into(),
    );
    let status = super::status_with_id(&error, Some("id-1"));
    assert!(
        !status.message().contains("union child"),
        "the client still gets the redacted form: {}",
        status.message()
    );
    let events = log.0.lock().expect("log").clone();
    assert_eq!(events.len(), 1, "{events:?}");
    let (level, fields) = &events[0];
    assert_eq!(*level, tracing::Level::WARN);
    assert!(fields.contains("error_id=id-1"), "{fields}");
    assert!(fields.contains("error_class=INTERNAL_ERROR"), "{fields}");
    assert!(
        fields.contains("union child 1 has 2 columns, expected 3"),
        "{fields}"
    );
    assert!(fields.contains("bucket/x failed"), "{fields}");
    assert!(!fields.contains("topsecret"), "{fields}");

    // A user's own error is not logged here (the client sees all of it).
    let user: KrishivError = KrishivQueryTimeout {
        query_id: "q1".to_owned(),
        limit: "300ms".to_owned(),
        setting: "krishiv.query.maxExecutionTime".to_owned(),
        advice: String::new(),
    }
    .into();
    let _ = status_of(&user);
    assert_eq!(log.0.lock().expect("log").len(), 1);
}

/// Spark 4.2.0 `ErrorUtils.buildStatusFromThrowable` of `format_string('%+ d', 1)`
/// and `unbase64('a')` (nightly-e DFS-3 probe): the Java message alone and
/// only `classes`.
#[test]
fn a_java_exception_spark_raises_without_a_class_is_sent_as_java_s() {
    let e: KrishivError = krishiv_common::error::KrishivInvalidFormatString {
        exception: "java.util.IllegalFormatFlagsException".to_owned(),
        reason: "Flags = '+ '".to_owned(),
    }
    .into();
    let status = status_of(&e);
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(status.message(), "Flags = '+ '");
    let (_, info) = details(&status);
    assert_eq!(info.reason, "java.util.IllegalFormatFlagsException");
    assert_eq!(
        info.metadata["classes"],
        r#"["java.util.IllegalFormatFlagsException","java.util.IllegalFormatException","java.lang.IllegalArgumentException","java.lang.RuntimeException","java.lang.Exception","java.lang.Throwable","java.lang.Object"]"#
    );
    assert_eq!(info.metadata.len(), 1, "{:?}", info.metadata);

    let e: KrishivError = krishiv_common::error::KrishivInvalidBase64Input {
        reason: "Last unit does not have enough valid bits".to_owned(),
    }
    .into();
    let status = status_of(&e);
    assert_eq!(
        status.message(),
        "Last unit does not have enough valid bits"
    );
    let (_, info) = details(&status);
    assert_eq!(info.reason, "java.lang.IllegalArgumentException");
    assert_eq!(
        info.metadata["classes"],
        r#"["java.lang.IllegalArgumentException","java.lang.RuntimeException","java.lang.Exception","java.lang.Throwable","java.lang.Object"]"#
    );
    assert_eq!(info.metadata.len(), 1, "{:?}", info.metadata);
}
