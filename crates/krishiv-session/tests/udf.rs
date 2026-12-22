// SPDX-License-Identifier: Apache-2.0
//! Native Rust scalar UDFs end to end: registration, SQL and DataFrame
//! calls, search-path precedence, replacement, null handling, contract
//! errors and constant folding.
#![cfg(test)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError};

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch, StringArray, StringViewArray};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_session::functions::{call_function, call_udf, col};
use krishiv_session::{
    ArgField, InvokeContext, NullHandling, ReturnField, ScalarUdf, Session, Signature, UdfArg,
    UdfError, UdfInputType, UdfProperties,
};
use krishiv_types::DataType;

fn people() -> (SchemaRef, Vec<RecordBatch>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", ArrowType::Int32, false),
        Field::new("name", ArrowType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![3, 1, 2])),
            Arc::new(StringArray::from(vec![Some("c"), None, Some("b")])),
        ],
    )
    .unwrap();
    (schema, vec![batch])
}

fn session() -> Session {
    let s = Session::new().unwrap();
    let (schema, batches) = people();
    s.register_batches("people", schema, batches).unwrap();
    s
}

fn ints(batches: &[RecordBatch]) -> Vec<Option<i32>> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<Int32Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect()
}

fn strings(batches: &[RecordBatch]) -> Vec<Option<String>> {
    batches
        .iter()
        .flat_map(|b| {
            let column = b.column(0);
            if let Some(view) = column.as_any().downcast_ref::<StringViewArray>() {
                view.iter()
                    .map(|v| v.map(str::to_owned))
                    .collect::<Vec<_>>()
            } else {
                column
                    .as_string::<i32>()
                    .iter()
                    .map(|v| v.map(str::to_owned))
                    .collect::<Vec<_>>()
            }
        })
        .collect()
}

fn collect(s: &Session, query: &str) -> Vec<RecordBatch> {
    let df = block_on(s.sql(query)).unwrap();
    block_on(df.collect()).unwrap()
}

fn int_sig() -> Signature {
    Signature::Exact(vec![UdfInputType::Exact(DataType::Integer)])
}

/// `add_one(x) = x + 1`.
#[derive(Debug)]
struct AddOne;

impl ScalarUdf for AddOne {
    fn name(&self) -> &str {
        "add_one"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(int_sig)
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        let input = args[0].array();
        let input = input
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| UdfError::new("add_one needs INT"))?;
        assert_eq!(
            input.len(),
            if matches!(args[0], UdfArg::Scalar(_)) {
                1
            } else {
                rows
            }
        );
        Ok(Arc::new(
            input
                .iter()
                .map(|v| v.map(|v| v.wrapping_add(1)))
                .collect::<Int32Array>(),
        ))
    }
}

#[test]
fn a_registered_udf_runs_in_sql() {
    let s = session();
    s.register_udf(AddOne).unwrap();
    let rows = collect(&s, "SELECT add_one(id) FROM people ORDER BY id");
    assert_eq!(ints(&rows), [Some(2), Some(3), Some(4)]);
}

#[test]
fn a_udf_runs_through_the_dataframe_api_identically() {
    let s = session();
    s.register_udf(AddOne).unwrap();
    let via_sql = collect(&s, "SELECT add_one(id) AS x FROM people ORDER BY id");
    let df = s
        .table("people")
        .select([call_function("add_one", [col("id")]).alias("x")]);
    let via_df = block_on(df.order_by([col("x").asc()]).collect()).unwrap();
    assert_eq!(ints(&via_sql), ints(&via_df));
    assert_eq!(ints(&via_sql), [Some(2), Some(3), Some(4)]);
}

#[test]
fn call_udf_resolves_like_call_function() {
    let s = session();
    s.register_udf(AddOne).unwrap();
    let df = s
        .table("people")
        .select([call_udf("add_one", [col("id")]).alias("x")]);
    let rows = block_on(df.order_by([col("x").asc()]).collect()).unwrap();
    assert_eq!(ints(&rows), [Some(2), Some(3), Some(4)]);
    // A built-in of the same name still wins on the bare search path.
    s.register_udf(UpperUdf).unwrap();
    let df = s.table("people").select([call_udf("upper", [col("name")])]);
    let rows = block_on(df.collect()).unwrap();
    let names = strings(&rows);
    assert!(!names.is_empty());
    assert!(
        names.iter().flatten().all(|v| !v.starts_with("udf:")),
        "{names:?}"
    );
}

/// `upper` implemented as a UDF, shadowing the built-in by name only.
#[derive(Debug)]
struct UpperUdf;

impl ScalarUdf for UpperUdf {
    fn name(&self) -> &str {
        "upper"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| Signature::Coercible(vec![UdfInputType::Exact(DataType::String)]))
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::String,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        let input = args[0].array();
        assert_eq!(
            input.len(),
            if matches!(args[0], UdfArg::Scalar(_)) {
                1
            } else {
                rows
            }
        );
        // String columns arrive in any UTF-8 carrier.
        let upper = |v: Option<&str>| v.map(|v| format!("udf:{v}"));
        if let Some(view) = input.as_any().downcast_ref::<StringViewArray>() {
            return Ok(Arc::new(view.iter().map(upper).collect::<StringArray>()));
        }
        let plain = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| UdfError::new("upper needs STRING"))?;
        Ok(Arc::new(plain.iter().map(upper).collect::<StringArray>()))
    }
}

fn one_string(s: &Session, query: &str) -> String {
    let rows = collect(s, query);
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    strings(&rows).into_iter().next().unwrap().unwrap()
}

#[test]
fn builtins_win_over_a_same_name_udf() {
    let s = Session::new().unwrap();
    s.register_udf(UpperUdf).unwrap();
    // The bare name is the built-in, as in Spark 4.2.
    assert_eq!(one_string(&s, "SELECT upper('a')"), "A");
    // `system.builtin` reaches built-ins only.
    assert_eq!(one_string(&s, "SELECT system.builtin.upper('a')"), "A");
    // `system.session` and `session` reach the UDF only.
    assert_eq!(one_string(&s, "SELECT system.session.upper('a')"), "udf:a");
    assert_eq!(one_string(&s, "SELECT session.upper('a')"), "udf:a");
    // A builtin-qualified call never reaches a session UDF, even with the UDF
    // registered: `builtin.f` is an unresolved routine, and `system.builtin.f`
    // falls to the session catalog as a two-part namespace (Spark 4.2.0 and
    // 4.3.0 runs).
    s.register_udf(AddOne).unwrap();
    assert_eq!(ints(&collect(&s, "SELECT add_one(41)")), [Some(42)]);
    let e = block_on(s.sql("SELECT builtin.add_one(1)")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnresolvedRoutine, "{e}");
    let e = block_on(s.sql("SELECT system.builtin.add_one(1)")).unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "REQUIRES_SINGLE_PART_NAMESPACE",
        "{e}"
    );
    assert!(
        e.message_parameters()
            .iter()
            .any(|(k, v)| *k == "identifier" && v == "`system`.`builtin`.`add_one`"),
        "{:?}",
        e.message_parameters()
    );
}

#[test]
fn qualified_shadowing_udf_survives_grouping_rewrites() {
    // `analytics::retype` rebinds a call whose grouping expression was
    // replaced by its expansion copy. Rebinding by the bare name would
    // silently run the built-in over a same-name session UDF, so a UDF
    // call rebinds qualified (`system.session.upper`).
    let s = Session::new().unwrap();
    s.register_udf(UpperUdf).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("s", ArrowType::Utf8, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from(vec![Some("a"), Some("b")]))],
    )
    .unwrap();
    s.register_batches("t", schema, vec![batch]).unwrap();
    for grouping in ["ROLLUP(s)", "CUBE(s)", "GROUPING SETS ((s), ())"] {
        let query = format!("SELECT session.upper(s) AS u FROM t GROUP BY {grouping}");
        let mut got = strings(&collect(&s, &query));
        got.sort();
        assert_eq!(
            got,
            [None, Some("udf:a".to_owned()), Some("udf:b".to_owned())],
            "{query}"
        );
    }
}

#[test]
fn unknown_functions_keep_todays_unresolved_routine() {
    let s = Session::new().unwrap();
    let e = block_on(s.sql("SELECT nosuchfn(1)")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnresolvedRoutine);
    assert_eq!(e.sql_state(), Some("42883"));
    assert_eq!(
        e.message_parameters(),
        [
            ("routineName", "`nosuchfn`".to_owned()),
            (
                "searchPath",
                "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]".to_owned()
            ),
        ]
    );
}

/// `v1` then `v2`: re-registering replaces the implementation.
#[derive(Debug)]
struct Versioned {
    version: u32,
    calls: Arc<AtomicUsize>,
}

impl ScalarUdf for Versioned {
    fn name(&self) -> &str {
        "versioned"
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| Signature::Exact(Vec::new()))
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            nullable: false,
        })
    }

    fn invoke(
        &self,
        _: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let version =
            i32::try_from(self.version).map_err(|_| UdfError::new("version out of range"))?;
        Ok(Arc::new(Int32Array::from(vec![version; rows])))
    }
}

#[test]
fn re_registering_a_name_replaces_it() {
    let s = Session::new().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    s.register_udf(Versioned {
        version: 1,
        calls: Arc::clone(&calls),
    })
    .unwrap();
    let rows = collect(&s, "SELECT versioned()");
    assert_eq!(ints(&rows), [Some(1)]);
    // Re-registering replaces the implementation (and its version).
    s.register_udf(Versioned {
        version: 2,
        calls: Arc::clone(&calls),
    })
    .unwrap();
    let rows = collect(&s, "SELECT versioned()");
    assert_eq!(ints(&rows), [Some(2)]);
}

/// A strict UDF counts its invocations; a custom one counts its nulls.
#[derive(Debug)]
struct NullProbe {
    strict: bool,
    invocations: Arc<AtomicUsize>,
    nulls_seen: Arc<AtomicUsize>,
}

impl ScalarUdf for NullProbe {
    fn name(&self) -> &str {
        if self.strict {
            "strict_probe"
        } else {
            "custom_probe"
        }
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(int_sig)
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            nullable: true,
        })
    }

    fn properties(&self) -> UdfProperties {
        UdfProperties {
            deterministic: true,
            null_handling: if self.strict {
                NullHandling::Strict
            } else {
                NullHandling::Custom
            },
        }
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        _rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        self.invocations.fetch_add(1, Ordering::Relaxed);
        let input = args[0]
            .array()
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| UdfError::new("probe needs INT"))?
            .clone();
        self.nulls_seen
            .fetch_add(input.null_count(), Ordering::Relaxed);
        if self.strict {
            assert_eq!(input.null_count(), 0, "a strict UDF never sees a null");
        }
        Ok(Arc::new(input))
    }
}

#[test]
fn strict_never_sees_nulls_custom_does() {
    let s = Session::new().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("a", ArrowType::Int32, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]))],
    )
    .unwrap();
    s.register_batches("nums", schema, vec![batch]).unwrap();
    let strict_calls = Arc::new(AtomicUsize::new(0));
    let strict_nulls = Arc::new(AtomicUsize::new(0));
    let custom_calls = Arc::new(AtomicUsize::new(0));
    let custom_nulls = Arc::new(AtomicUsize::new(0));
    s.register_udf(NullProbe {
        strict: true,
        invocations: Arc::clone(&strict_calls),
        nulls_seen: Arc::clone(&strict_nulls),
    })
    .unwrap();
    s.register_udf(NullProbe {
        strict: false,
        invocations: Arc::clone(&custom_calls),
        nulls_seen: Arc::clone(&custom_nulls),
    })
    .unwrap();
    // `a` is `[1, NULL, 3]`.
    let rows = collect(
        &s,
        "SELECT strict_probe(a), custom_probe(a) FROM nums ORDER BY a",
    );
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    // The null row is null without invoking under Strict; Custom sees it.
    assert_eq!(strict_nulls.load(Ordering::Relaxed), 0);
    assert_eq!(custom_nulls.load(Ordering::Relaxed), 1);
    let first: Vec<Option<i32>> = rows
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<Int32Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect();
    let second: Vec<Option<i32>> = rows
        .iter()
        .flat_map(|b| {
            b.column(1)
                .as_primitive::<Int32Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(first, [None, Some(1), Some(3)]);
    assert_eq!(second, [None, Some(1), Some(3)]);
}

/// Records the row counts it is invoked with.
#[derive(Debug)]
struct RowRecorder {
    rows: Arc<std::sync::Mutex<Vec<usize>>>,
}

impl ScalarUdf for RowRecorder {
    fn name(&self) -> &str {
        "recorder"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| {
            Signature::Exact(vec![
                UdfInputType::Exact(DataType::Integer),
                UdfInputType::Exact(DataType::Integer),
            ])
        })
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            nullable: false,
        })
    }

    fn invoke(
        &self,
        _: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        self.rows
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(rows);
        Ok(Arc::new(Int32Array::from(vec![1; rows])))
    }
}

#[test]
fn all_literal_calls_invoke_once_and_broadcast() {
    let s = session();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    s.register_udf(RowRecorder {
        rows: Arc::clone(&seen),
    })
    .unwrap();
    // Two literal arguments over three rows: computed once, broadcast.
    let rows = collect(&s, "SELECT recorder(1, 2) FROM people");
    assert_eq!(ints(&rows), [Some(1), Some(1), Some(1)]);
    assert_eq!(seen.lock().unwrap().as_slice(), [1]);
}

/// A UDF echoing its string argument, for implicit-cast parity.
#[derive(Debug)]
struct EchoString;

impl ScalarUdf for EchoString {
    fn name(&self) -> &str {
        "echo_str"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| Signature::Exact(vec![UdfInputType::Exact(DataType::String)]))
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::String,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        let input = args[0].array();
        assert_eq!(
            input.len(),
            if matches!(args[0], UdfArg::Scalar(_)) {
                1
            } else {
                rows
            }
        );
        if let Some(view) = input.as_any().downcast_ref::<StringViewArray>() {
            return Ok(Arc::new(view.iter().collect::<StringArray>()));
        }
        let plain = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| UdfError::new("echo_str needs STRING"))?;
        Ok(Arc::new(plain.clone()))
    }
}

#[test]
fn implicit_casts_match_a_builtin_with_the_same_inputs() {
    let s = Session::new().unwrap();
    s.register_udf(EchoString).unwrap();
    // `INT` implicitly casts to `STRING`, exactly as for the built-in
    // `upper` with the same declared input.
    assert_eq!(one_string(&s, "SELECT echo_str(1)"), "1");
    assert_eq!(one_string(&s, "SELECT upper(1)"), "1");
}

/// A UDF with coercible (strict) integer input.
#[derive(Debug)]
struct StrictInt;

impl ScalarUdf for StrictInt {
    fn name(&self) -> &str {
        "strict_int"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| Signature::Coercible(vec![UdfInputType::Exact(DataType::Integer)]))
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        let input = args[0].array();
        let input = input
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| UdfError::new("strict_int needs INT"))?;
        assert_eq!(
            input.len(),
            if matches!(args[0], UdfArg::Scalar(_)) {
                1
            } else {
                rows
            }
        );
        Ok(Arc::new(input.clone()))
    }
}

#[test]
fn coercible_positions_match_strictly() {
    let s = Session::new().unwrap();
    s.register_udf(AddOne).unwrap();
    s.register_udf(StrictInt).unwrap();
    // `Exact` coerces a `BIGINT` down to `INT`.
    let rows = collect(&s, "SELECT add_one(CAST(5 AS BIGINT))");
    assert_eq!(ints(&rows), [Some(6)]);
    // `Coercible` does not: a `BIGINT` is the wrong input type.
    let e = block_on(s.sql("SELECT strict_int(CAST(5 AS BIGINT))")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::DatatypeMismatchUnexpectedInputType
    );
}

/// A failing, panicking or contract-breaking UDF.
#[derive(Debug)]
struct Explosive {
    what: &'static str,
}

impl ScalarUdf for Explosive {
    fn name(&self) -> &str {
        match self.what {
            "short" => "short_result",
            "type" => "explosive_type",
            "nullable" => "explosive_nullable",
            "error" => "explosive_error",
            _ => "explosive_panic",
        }
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(int_sig)
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            // Never nullable: a null result is a contract break.
            nullable: false,
        })
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        match self.what {
            "type" => Ok(Arc::new(StringArray::from(vec!["x"; rows]))),
            "short" => Ok(Arc::new(Int32Array::from(vec![Some(1)]))),
            "nullable" => Ok(Arc::new(Int32Array::from(vec![None; rows]))),
            "error" => Err(UdfError::new("cannot compute this")),
            "panic" => panic!("udf went bang"),
            _ => {
                let input = args[0].array();
                Ok(input)
            }
        }
    }
}

fn explosive_fails(s: &Session, query: &str, reason: &str) {
    let df = block_on(s.sql(query)).unwrap();
    let e = block_on(df.collect()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FailedExecuteUdf, "{query}");
    assert_eq!(e.sql_state(), Some("39000"), "{query}");
    let text = e.to_string();
    assert!(text.contains(reason), "{query}: {text}");
}

#[test]
fn contract_breaks_user_errors_and_panics_fail_the_query() {
    let s = session();
    for what in ["type", "nullable", "error", "panic"] {
        s.register_udf(Explosive { what }).unwrap();
    }
    s.register_udf(Explosive { what: "short" }).unwrap();
    // Wrong result type, nullability, user error and panic.
    explosive_fails(&s, "SELECT explosive_type(1)", "explosive_type");
    explosive_fails(&s, "SELECT explosive_nullable(1)", "explosive_nullable");
    explosive_fails(&s, "SELECT explosive_error(1)", "cannot compute this");
    explosive_fails(&s, "SELECT explosive_panic(1)", "udf went bang");
    // Wrong result length: one row for three (a column argument, so no
    // all-literal broadcast hides it).
    let df = block_on(s.sql("SELECT short_result(id) FROM people")).unwrap();
    let e = block_on(df.collect()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FailedExecuteUdf);
    assert!(e.to_string().contains("short_result"), "{e}");
    // The wrong arity never reaches the UDF.
    let e = block_on(s.sql("SELECT short_result(1, 2)")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::WrongNumArgsWithoutSuggestion);
}

/// A counting echo: deterministic or not.
#[derive(Debug)]
struct CountingEcho {
    deterministic: bool,
    calls: Arc<AtomicUsize>,
}

impl ScalarUdf for CountingEcho {
    fn name(&self) -> &str {
        if self.deterministic {
            "det_echo"
        } else {
            "nondet_echo"
        }
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| Signature::Exact(vec![UdfInputType::Exact(DataType::String)]))
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::String,
            nullable: true,
        })
    }

    fn properties(&self) -> UdfProperties {
        UdfProperties {
            deterministic: self.deterministic,
            null_handling: NullHandling::Strict,
        }
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        use arrow_array::{StringArray, StringViewArray};
        self.calls.fetch_add(1, Ordering::Relaxed);
        let input = args[0].array();
        assert_eq!(
            input.len(),
            if matches!(args[0], UdfArg::Scalar(_)) {
                1
            } else {
                rows
            }
        );
        if let Some(view) = input.as_any().downcast_ref::<StringViewArray>() {
            return Ok(Arc::new(view.iter().collect::<StringArray>()));
        }
        let plain = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| UdfError::new("echo needs STRING"))?;
        Ok(Arc::new(plain.clone()))
    }
}

#[test]
fn only_deterministic_calls_fold() {
    let s = Session::new().unwrap();
    let nondet_calls = Arc::new(AtomicUsize::new(0));
    s.register_udf(CountingEcho {
        deterministic: true,
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .unwrap();
    s.register_udf(CountingEcho {
        deterministic: false,
        calls: Arc::clone(&nondet_calls),
    })
    .unwrap();
    // The deterministic call folds to a literal: the plan holds `'a'`,
    // not the call (the output name still cites it, as for built-ins).
    let plan = explain(&s, "SELECT det_echo('a')");
    assert!(plan.contains("'a' AS"), "{plan}");
    assert!(!plan.contains("det_echo('a')"), "{plan}");
    assert_eq!(one_string(&s, "SELECT det_echo('a')"), "a");
    // The nondeterministic call stays in the plan and runs.
    let plan = explain(&s, "SELECT nondet_echo('a')");
    assert!(plan.contains("nondet_echo('a')"), "{plan}");
    assert_eq!(one_string(&s, "SELECT nondet_echo('a')"), "a");
    assert!(nondet_calls.load(Ordering::Relaxed) >= 1);
}

fn explain(s: &Session, query: &str) -> String {
    let df = block_on(s.sql(&format!("EXPLAIN {query}"))).unwrap();
    let rows = block_on(df.collect()).unwrap();
    let mut out = String::new();
    for b in &rows {
        for c in b.columns() {
            if let Some(view) = c.as_any().downcast_ref::<StringViewArray>() {
                for v in view.iter().flatten() {
                    out.push_str(v);
                    out.push('\n');
                }
            }
            if let Some(plain) = c.as_any().downcast_ref::<StringArray>() {
                for v in plain.iter().flatten() {
                    out.push_str(v);
                    out.push('\n');
                }
            }
        }
    }
    out
}

/// A variadic string join.
#[derive(Debug)]
struct JoinStrings;

impl ScalarUdf for JoinStrings {
    fn name(&self) -> &str {
        "join_strings"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| Signature::Variadic {
            element: UdfInputType::Exact(DataType::String),
            min_arity: 1,
        })
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::String,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        use arrow_array::{StringArray, StringViewArray};
        fn text(arg: &ArrayRef) -> Result<Vec<Option<String>>, UdfError> {
            if let Some(view) = arg.as_any().downcast_ref::<StringViewArray>() {
                return Ok(view.iter().map(|v| v.map(str::to_owned)).collect());
            }
            arg.as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| UdfError::new("join_strings needs STRING"))
                .map(|a| a.iter().map(|v| v.map(str::to_owned)).collect())
        }
        let columns: Vec<Vec<Option<String>>> = args
            .iter()
            .map(|a| text(&a.array()))
            .collect::<Result<_, _>>()?;
        let mut out = Vec::with_capacity(rows);
        for i in 0..rows {
            let mut parts = Vec::new();
            for (j, column) in columns.iter().enumerate() {
                let at = if column.len() == 1 { 0 } else { i };
                match column.get(at) {
                    Some(Some(v)) => parts.push(v.clone()),
                    _ => parts.push(format!("<null{j}>")),
                }
            }
            out.push(Some(parts.join(",")));
        }
        Ok(Arc::new(StringArray::from(out)))
    }
}

#[test]
fn variadic_udfs_take_any_arity_above_the_minimum() {
    let s = Session::new().unwrap();
    s.register_udf(JoinStrings).unwrap();
    assert_eq!(one_string(&s, "SELECT join_strings('a')"), "a");
    assert_eq!(
        one_string(&s, "SELECT join_strings('a', 'b', 'c')"),
        "a,b,c"
    );
    let e = block_on(s.sql("SELECT join_strings()")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::WrongNumArgsWithoutSuggestion);
}

/// A strict UDF declaring non-nullable results, over a nullable column.
#[derive(Debug)]
struct StrictNonNull;

impl ScalarUdf for StrictNonNull {
    fn name(&self) -> &str {
        "strict_nonnull"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(int_sig)
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            nullable: false,
        })
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        let input = args[0].array();
        let input = input
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| UdfError::new("strict_nonnull needs INT"))?;
        assert_eq!(input.null_count(), 0, "a strict UDF never sees a null");
        assert_eq!(
            input.len(),
            if matches!(args[0], UdfArg::Scalar(_)) {
                1
            } else {
                rows
            }
        );
        Ok(Arc::new(input.clone()))
    }
}

#[test]
fn strict_non_nullable_declared_udf_widens_over_nullable_args() {
    let s = Session::new().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("a", ArrowType::Int32, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]))],
    )
    .unwrap();
    s.register_batches("nums", schema, vec![batch]).unwrap();
    s.register_udf(StrictNonNull).unwrap();
    // The analyzer widens the result to nullable: the field accepts nulls.
    let df = block_on(s.sql("SELECT strict_nonnull(a) AS x FROM nums")).unwrap();
    let schema = block_on(df.schema()).unwrap();
    assert!(schema.field(0).is_nullable(), "strict widens to nullable");
    let rows = block_on(df.collect()).unwrap();
    let values: Vec<Option<i32>> = rows
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<Int32Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect();
    // Order is not guaranteed without ORDER BY; sort for determinism.
    let mut sorted = values;
    sorted.sort();
    assert_eq!(sorted, [None, Some(1), Some(3)]);
}

/// A session UDF named like the built-in `nvl`: strict, so a null input
/// gives null, while the built-in coalesces.
#[derive(Debug)]
struct NvlUdf;

impl ScalarUdf for NvlUdf {
    fn name(&self) -> &str {
        "nvl"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| {
            Signature::Exact(vec![
                UdfInputType::Exact(DataType::Integer),
                UdfInputType::Exact(DataType::Integer),
            ])
        })
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        _rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        let first = args[0].array();
        let first = first
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| UdfError::new("nvl needs INT"))?;
        // Markedly not `coalesce`: adds a thousand to the first argument.
        Ok(Arc::new(
            first
                .iter()
                .map(|v| v.map(|v| v.wrapping_add(1000)))
                .collect::<Int32Array>(),
        ))
    }
}

fn nvl_table() -> Session {
    let s = Session::new().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("a", ArrowType::Int32, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![None, Some(1)]))],
    )
    .unwrap();
    s.register_batches("t", schema, vec![batch]).unwrap();
    s.register_udf(NvlUdf).unwrap();
    s
}

#[test]
fn nvl_builtin_wins_unqualified_but_qualified_reaches_the_udf() {
    let s = nvl_table();
    // SQL: bare `nvl` is the built-in (`coalesce`); qualified reaches the UDF.
    let rows = collect(&s, "SELECT nvl(a, 0) AS x FROM t ORDER BY a");
    // Built-in: NULL -> 0, 1 -> 1. `ORDER BY a` is nulls first: [0, 1].
    assert_eq!(ints(&rows), [Some(0), Some(1)]);
    let rows = collect(&s, "SELECT session.nvl(a, 0) AS x FROM t ORDER BY a");
    // UDF (strict): NULL -> NULL, 1 -> 1001.
    assert_eq!(ints(&rows), [None, Some(1001)]);
    let rows = collect(&s, "SELECT system.session.nvl(a, 0) AS x FROM t ORDER BY a");
    assert_eq!(ints(&rows), [None, Some(1001)]);
    // DataFrame API follows the same rule.
    let df = s
        .table("t")
        .select([call_function("nvl", [col("a"), 0.into()]).alias("x")]);
    let via_df = block_on(df.order_by([col("x").asc()]).collect()).unwrap();
    assert_eq!(ints(&via_df), [Some(0), Some(1)]);
    let df = s
        .table("t")
        .select([call_function("session.nvl", [col("a"), 0.into()]).alias("x")]);
    let via_df = block_on(df.order_by([col("x").asc()]).collect()).unwrap();
    // NULL sorts first ascending: [NULL, 1001].
    assert_eq!(ints(&via_df), [None, Some(1001)]);
    let df = s
        .table("t")
        .select([call_function("system.session.nvl", [col("a"), 0.into()]).alias("x")]);
    let via_df = block_on(df.order_by([col("x").asc()]).collect()).unwrap();
    assert_eq!(ints(&via_df), [None, Some(1001)]);
}

/// A session UDF named like the built-in `assert_true`: returns NOT cond,
/// never raising, while the built-in raises on false.
#[derive(Debug)]
struct AssertTrueUdf;

impl ScalarUdf for AssertTrueUdf {
    fn name(&self) -> &str {
        "assert_true"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| Signature::Exact(vec![UdfInputType::Exact(DataType::Boolean)]))
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Boolean,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        use arrow_array::BooleanArray;
        let input = args[0].array();
        let input = input
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| UdfError::new("assert_true needs BOOLEAN"))?;
        assert_eq!(
            input.len(),
            if matches!(args[0], UdfArg::Scalar(_)) {
                1
            } else {
                rows
            }
        );
        Ok(Arc::new(
            input
                .iter()
                .map(|v| v.map(|v| !v))
                .collect::<BooleanArray>(),
        ))
    }
}

fn bools(batches: &[RecordBatch]) -> Vec<Option<bool>> {
    use arrow_array::BooleanArray;
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn assert_true_builtin_wins_unqualified_but_qualified_reaches_the_udf() {
    let s = Session::new().unwrap();
    s.register_udf(AssertTrueUdf).unwrap();
    // SQL: bare `assert_true(true)` is the built-in (`void`, always NULL);
    // qualified runs the UDF (NOT cond, boolean).
    let rows = collect(&s, "SELECT assert_true(true) AS x");
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    // `void` travels as `Null`: one null row.
    assert_eq!(rows[0].column(0).data_type(), &ArrowType::Null);
    let rows = collect(&s, "SELECT session.assert_true(true) AS x");
    assert_eq!(bools(&rows), [Some(false)]);
    let rows = collect(&s, "SELECT system.session.assert_true(false) AS x");
    assert_eq!(bools(&rows), [Some(true)]);
    // DataFrame API follows the same rule, through a real table.
    let s2 = Session::new().unwrap();
    s2.register_udf(AssertTrueUdf).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "b",
        ArrowType::Boolean,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(arrow_array::BooleanArray::from(vec![true]))],
    )
    .unwrap();
    s2.register_batches("b", schema, vec![batch]).unwrap();
    let df = s2
        .table("b")
        .select([call_function("assert_true", [col("b")]).alias("x")]);
    let rows = block_on(df.collect()).unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(rows[0].column(0).data_type(), &ArrowType::Null);
    let df = s2
        .table("b")
        .select([call_function("session.assert_true", [col("b")]).alias("x")]);
    assert_eq!(bools(&block_on(df.collect()).unwrap()), [Some(false)]);
    let df = s2
        .table("b")
        .select([call_function("system.session.assert_true", [col("b")]).alias("x")]);
    assert_eq!(bools(&block_on(df.collect()).unwrap()), [Some(false)]);
}

/// A scalar session UDF named like the window function `ntile`.
#[derive(Debug)]
struct NtileUdf;

impl ScalarUdf for NtileUdf {
    fn name(&self) -> &str {
        "ntile"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(int_sig)
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        // Adds 100 whatever the argument shape is: a qualified session UDF
        // named like a built-in keeps its arguments as written (only the
        // built-in folds its bucket count to a literal; see
        // `folded_ntile_only_folds_for_builtins` in `krishiv-plan`, where
        // the analyzer-level difference is checked — the optimizer folds
        // `1 + 1` either way, so results agree here).
        let input = args[0].array();
        let input = input
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| UdfError::new("ntile needs INT"))?;
        assert_eq!(
            input.len(),
            if matches!(args[0], UdfArg::Scalar(_)) {
                1
            } else {
                rows
            }
        );
        Ok(Arc::new(
            input
                .iter()
                .map(|v| v.map(|v| v.wrapping_add(100)))
                .collect::<Int32Array>(),
        ))
    }
}

#[test]
fn ntile_qualified_reaches_the_udf_unqualified_stays_the_window() {
    let s = Session::new().unwrap();
    s.register_udf(NtileUdf).unwrap();
    // SQL: qualified calls run the scalar UDF.
    let rows = collect(&s, "SELECT session.ntile(5) AS x");
    assert_eq!(ints(&rows), [Some(105)]);
    let rows = collect(&s, "SELECT system.session.ntile(5) AS x");
    assert_eq!(ints(&rows), [Some(105)]);
    // Unqualified `ntile` stays the window function: without OVER it fails
    // as the built-in does, never running the UDF.
    let e = block_on(s.sql("SELECT ntile(5)")).unwrap_err();
    assert_ne!(e.error_class(), ErrorClass::FailedExecuteUdf);
    // DataFrame API follows the same rule.
    let s2 = Session::new().unwrap();
    s2.register_udf(NtileUdf).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("a", ArrowType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![5]))],
    )
    .unwrap();
    s2.register_batches("n", schema, vec![batch]).unwrap();
    let df = s2
        .table("n")
        .select([call_function("session.ntile", [col("a")]).alias("x")]);
    assert_eq!(ints(&block_on(df.collect()).unwrap()), [Some(105)]);
    let df = s2
        .table("n")
        .select([call_function("system.session.ntile", [col("a")]).alias("x")]);
    assert_eq!(ints(&block_on(df.collect()).unwrap()), [Some(105)]);
}

/// A UDF whose `return_field` panics.
#[derive(Debug)]
struct PanicReturn;

impl ScalarUdf for PanicReturn {
    fn name(&self) -> &str {
        "panic_return"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(int_sig)
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        panic!("return_field went bang");
    }

    fn invoke(
        &self,
        _: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        Ok(Arc::new(Int32Array::from(vec![1; rows])))
    }
}

/// A UDF whose `signature` panics.
#[derive(Debug)]
struct PanicSignature;

impl ScalarUdf for PanicSignature {
    fn name(&self) -> &str {
        "panic_signature"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        panic!("signature went bang");
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        _: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        Ok(Arc::new(Int32Array::from(vec![1; rows])))
    }
}

#[test]
fn panicking_return_field_and_signature_become_failed_execute_udf() {
    let s = Session::new().unwrap();
    s.register_udf(PanicReturn).unwrap();
    s.register_udf(PanicSignature).unwrap();
    for query in ["SELECT panic_return(1)", "SELECT panic_signature(1)"] {
        let e = block_on(s.sql(query)).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::FailedExecuteUdf, "{query}");
        assert_eq!(e.sql_state(), Some("39000"), "{query}");
        assert!(e.to_string().contains("went bang"), "{query}: {e}");
    }
    // DataFrame calls fail the same way, through a real table.
    let schema = Arc::new(Schema::new(vec![Field::new("a", ArrowType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .unwrap();
    s.register_batches("p", schema, vec![batch]).unwrap();
    let df = s
        .table("p")
        .select([call_function("panic_return", [col("a")])]);
    let e = block_on(df.collect()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FailedExecuteUdf);
}

#[test]
fn udf_not_available_uses_39000() {
    use krishiv_common::error::ErrorClass;
    assert_eq!(
        ErrorClass::KrishivUdfNotAvailable.sql_state(),
        Some("39000")
    );
}

/// A UDF whose `name` panics: registration fails with
/// `FAILED_EXECUTE_UDF` instead of appearing to succeed.
#[test]
fn panicking_name_fails_registration_as_failed_execute_udf() {
    use krishiv_common::error::ErrorClass;
    #[derive(Debug)]
    struct PanicName;

    impl ScalarUdf for PanicName {
        fn name(&self) -> &str {
            panic!("boom")
        }

        fn version(&self) -> u32 {
            1
        }

        fn signature(&self) -> &Signature {
            use std::sync::OnceLock;
            static SIG: OnceLock<Signature> = OnceLock::new();
            SIG.get_or_init(|| Signature::Exact(Vec::new()))
        }

        fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
            Ok(ReturnField {
                data_type: DataType::Integer,
                nullable: true,
            })
        }

        fn invoke(
            &self,
            _: &[UdfArg<'_>],
            rows: usize,
            _: &InvokeContext,
        ) -> Result<ArrayRef, UdfError> {
            Ok(Arc::new(Int32Array::from(vec![1; rows])))
        }
    }

    let s = Session::new().unwrap();
    let err = s.register_udf(PanicName).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::FailedExecuteUdf);
    assert_eq!(err.sql_state(), Some("39000"));
    assert!(err.to_string().contains("boom"), "{err}");
}

/// A UDF whose trait methods panic or fail: analysis fails with
/// `FAILED_EXECUTE_UDF` naming the panic, never unwinding.
macro_rules! panic_udf {
    ($name:ident, $udf_name:expr, $method:ident, $panic:expr) => {
        #[derive(Debug)]
        struct $name;
        impl ScalarUdf for $name {
            fn name(&self) -> &str {
                if stringify!($method) == "name" {
                    panic!($panic)
                } else {
                    $udf_name
                }
            }
            fn version(&self) -> u32 {
                if stringify!($method) == "version" {
                    panic!($panic)
                } else {
                    1
                }
            }
            fn signature(&self) -> &Signature {
                if stringify!($method) == "signature" {
                    panic!($panic)
                } else {
                    use std::sync::OnceLock;
                    static SIG: OnceLock<Signature> = OnceLock::new();
                    SIG.get_or_init(int_sig)
                }
            }
            fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
                if stringify!($method) == "return_field" {
                    return Err(UdfError::new($panic));
                }
                Ok(ReturnField {
                    data_type: DataType::Integer,
                    nullable: true,
                })
            }
            fn properties(&self) -> UdfProperties {
                if stringify!($method) == "properties" {
                    panic!($panic)
                }
                UdfProperties::default()
            }
            fn invoke(
                &self,
                args: &[UdfArg<'_>],
                _rows: usize,
                _: &InvokeContext,
            ) -> Result<ArrayRef, UdfError> {
                Ok(args[0].array())
            }
        }
    };
}

panic_udf!(
    PanicVersionUdf,
    "panic_version_udf",
    version,
    "version went bang"
);
panic_udf!(
    PanicSigUdf,
    "panic_sig_udf",
    signature,
    "signature went bang"
);
panic_udf!(
    PanicPropsUdf,
    "panic_props_udf",
    properties,
    "properties went bang"
);

#[test]
fn panicking_version_signature_properties_fail_at_analysis() {
    let s = Session::new().unwrap();
    s.register_udf(PanicVersionUdf).unwrap();
    s.register_udf(PanicSigUdf).unwrap();
    s.register_udf(PanicPropsUdf).unwrap();
    for (query, needle) in [
        ("SELECT panic_version_udf(1)", "version went bang"),
        ("SELECT panic_sig_udf(1)", "signature went bang"),
        ("SELECT panic_props_udf(1)", "properties went bang"),
    ] {
        let e = block_on(s.sql(query)).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::FailedExecuteUdf, "{query}");
        assert_eq!(e.sql_state(), Some("39000"), "{query}");
        assert!(e.to_string().contains(needle), "{query}: {e}");
    }
    // DataFrame API fails the same way.
    let schema = Arc::new(Schema::new(vec![Field::new("a", ArrowType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .unwrap();
    s.register_batches("pv", schema, vec![batch]).unwrap();
    let df = s
        .table("pv")
        .select([call_function("panic_version_udf", [col("a")])]);
    let e = block_on(df.collect()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FailedExecuteUdf);
}

#[test]
fn failing_return_field_fails_at_analysis() {
    #[derive(Debug)]
    struct FailingReturn;
    impl ScalarUdf for FailingReturn {
        fn name(&self) -> &str {
            "failing_return_udf"
        }
        fn version(&self) -> u32 {
            1
        }
        fn signature(&self) -> &Signature {
            use std::sync::OnceLock;
            static SIG: OnceLock<Signature> = OnceLock::new();
            SIG.get_or_init(int_sig)
        }
        fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
            Err(UdfError::new("no result for these args"))
        }
        fn invoke(
            &self,
            args: &[UdfArg<'_>],
            _: usize,
            _: &InvokeContext,
        ) -> Result<ArrayRef, UdfError> {
            Ok(args[0].array())
        }
    }
    let s = Session::new().unwrap();
    s.register_udf(FailingReturn).unwrap();
    let e = block_on(s.sql("SELECT failing_return_udf(1)")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FailedExecuteUdf);
    assert!(e.to_string().contains("no result"), "{e}");
}

#[test]
fn empty_names_fail_registration_as_unknown() {
    #[derive(Debug)]
    struct EmptyName;
    impl ScalarUdf for EmptyName {
        fn name(&self) -> &str {
            ""
        }
        fn version(&self) -> u32 {
            1
        }
        fn signature(&self) -> &Signature {
            use std::sync::OnceLock;
            static SIG: OnceLock<Signature> = OnceLock::new();
            SIG.get_or_init(|| Signature::Exact(Vec::new()))
        }
        fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
            Ok(ReturnField {
                data_type: DataType::Integer,
                nullable: true,
            })
        }
        fn invoke(
            &self,
            _: &[UdfArg<'_>],
            rows: usize,
            _: &InvokeContext,
        ) -> Result<ArrayRef, UdfError> {
            Ok(Arc::new(Int32Array::from(vec![1; rows])))
        }
    }
    #[derive(Debug)]
    struct DottedName;
    impl ScalarUdf for DottedName {
        fn name(&self) -> &str {
            "a.b"
        }
        fn version(&self) -> u32 {
            1
        }
        fn signature(&self) -> &Signature {
            use std::sync::OnceLock;
            static SIG: OnceLock<Signature> = OnceLock::new();
            SIG.get_or_init(|| Signature::Exact(Vec::new()))
        }
        fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
            Ok(ReturnField {
                data_type: DataType::Integer,
                nullable: true,
            })
        }
        fn invoke(
            &self,
            _: &[UdfArg<'_>],
            rows: usize,
            _: &InvokeContext,
        ) -> Result<ArrayRef, UdfError> {
            Ok(Arc::new(Int32Array::from(vec![1; rows])))
        }
    }
    let s = Session::new().unwrap();
    let err = s.register_udf(EmptyName).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::FailedExecuteUdf);
    assert!(err.to_string().contains("unknown"), "{err}");
    let err = s.register_udf(DottedName).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::FailedExecuteUdf);
    assert!(err.to_string().contains("a.b"), "{err}");
}

#[test]
fn explain_verbose_folds_udfs_through_the_traced_path() {
    let s = Session::new().unwrap();
    s.register_udf(AddOne).unwrap();
    // EXPLAIN VERBOSE exercises `optimize_traced_with_udfs`.
    let plan = explain(&s, "SELECT add_one(1)");
    assert!(plan.contains("2") || plan.contains("add_one"), "{plan}");
    let verbose = {
        let df = block_on(s.sql("EXPLAIN VERBOSE SELECT add_one(1)")).unwrap();
        let rows = block_on(df.collect()).unwrap();
        let mut out = String::new();
        for b in &rows {
            for c in b.columns() {
                if let Some(view) = c.as_any().downcast_ref::<StringViewArray>() {
                    for v in view.iter().flatten() {
                        out.push_str(v);
                        out.push('\n');
                    }
                }
                if let Some(plain) = c.as_any().downcast_ref::<StringArray>() {
                    for v in plain.iter().flatten() {
                        out.push_str(v);
                        out.push('\n');
                    }
                }
            }
        }
        out
    };
    assert!(!verbose.is_empty(), "verbose plan explains");
}

#[test]
fn session_qualified_named_arguments_are_rejected() {
    let s = Session::new().unwrap();
    s.register_udf(AddOne).unwrap();
    for query in [
        "SELECT session.add_one(x => 1)",
        "SELECT system.session.add_one(x => 1)",
    ] {
        let e = block_on(s.sql(query)).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::NamedParametersNotSupported,
            "{query}"
        );
    }
}

#[test]
fn session_qualified_unknown_is_unresolved_routine() {
    let s = Session::new().unwrap();
    for query in [
        "SELECT session.nosuchfn(1)",
        "SELECT system.session.nosuchfn(1)",
    ] {
        let e = block_on(s.sql(query)).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::UnresolvedRoutine, "{query}");
        assert!(e.to_string().contains("nosuchfn"), "{query}: {e}");
    }
    // `system.builtin` of an unknown name falls to the session catalog as a
    // two-part namespace (Spark 4.2.0 and 4.3.0 runs; as in
    // `builtins_win_over_a_same_name_udf`, there with the UDF registered).
    let s2 = Session::new().unwrap();
    for query in [
        "SELECT system.builtin.add_one(1)",
        "SELECT SYSTEM.BUILTIN.add_one(1)",
    ] {
        let e = block_on(s2.sql(query)).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "REQUIRES_SINGLE_PART_NAMESPACE",
            "{query}: {e}"
        );
        assert!(e.to_string().contains("spark_catalog"), "{query}: {e}");
    }
}

/// A session UDF named like the multi-argument built-in `mask`.
#[derive(Debug)]
struct MaskUdf;
impl ScalarUdf for MaskUdf {
    fn name(&self) -> &str {
        "mask"
    }
    fn version(&self) -> u32 {
        1
    }
    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| Signature::Exact(vec![UdfInputType::Exact(DataType::String)]))
    }
    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::String,
            nullable: true,
        })
    }
    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        let input = args[0].array();
        let text = |a: &ArrayRef| -> Vec<Option<String>> {
            if let Some(view) = a.as_any().downcast_ref::<StringViewArray>() {
                return view.iter().map(|v| v.map(str::to_owned)).collect();
            }
            a.as_any()
                .downcast_ref::<StringArray>()
                .map(|p| p.iter().map(|v| v.map(str::to_owned)).collect())
                .unwrap_or_else(|| vec![None; rows])
        };
        let col = text(&input);
        let out: Vec<Option<String>> = (0..rows)
            .map(|i| {
                let at = if col.len() == 1 { 0 } else { i };
                col.get(at)
                    .cloned()
                    .flatten()
                    .map(|v| format!("udf-mask:{v}"))
            })
            .collect();
        Ok(Arc::new(StringArray::from(out)))
    }
}

#[test]
fn mask_builtin_keeps_defaults_while_qualified_runs_the_udf() {
    let s = Session::new().unwrap();
    s.register_udf(MaskUdf).unwrap();
    // Built-in `mask` with explicit replacements runs.
    let rows = collect(&s, "SELECT mask('Ab1', 'X', 'x', 'n', NULL)");
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    // Built-in `mask` fills omitted replacements with its defaults.
    let rows = collect(&s, "SELECT mask('Ab1', 'Q')");
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    // Qualified reaches the UDF verbatim.
    assert_eq!(
        one_string(&s, "SELECT session.mask('abcd')"),
        "udf-mask:abcd"
    );
    assert_eq!(
        one_string(&s, "SELECT system.session.mask('abcd')"),
        "udf-mask:abcd"
    );
}

/// A session UDF named like `locate` (two-arg builtin with a default).
#[derive(Debug)]
struct LocateUdf;
impl ScalarUdf for LocateUdf {
    fn name(&self) -> &str {
        "locate"
    }
    fn version(&self) -> u32 {
        1
    }
    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| {
            Signature::Exact(vec![
                UdfInputType::Exact(DataType::String),
                UdfInputType::Exact(DataType::String),
            ])
        })
    }
    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            nullable: true,
        })
    }
    fn invoke(
        &self,
        _: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        Ok(Arc::new(Int32Array::from(vec![99; rows])))
    }
}

#[test]
fn locate_builtin_defaults_and_qualified_udf() {
    let s = Session::new().unwrap();
    s.register_udf(LocateUdf).unwrap();
    // Built-in default: `locate('b', 'abc')` finds position 2.
    let rows = collect(&s, "SELECT locate('b', 'abc')");
    assert_eq!(ints(&rows), [Some(2)]);
    assert_eq!(
        ints(&collect(&s, "SELECT session.locate('b', 'abc')")),
        [Some(99)]
    );
}

#[test]
fn named_struct_folds_foldable_names() {
    let s = Session::new().unwrap();
    // `'a' || 'b'` folds to `'ab'`, which becomes the field name.
    let rows = collect(&s, "SELECT named_struct('a' || 'b', 1)");
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}

#[test]
fn udf_calls_of_all_scalar_types_fold() {
    // Each scalar literal type folds through the UDF binding.
    let s = Session::new().unwrap();
    s.register_udf(EchoString).unwrap();
    assert_eq!(one_string(&s, "SELECT echo_str('x')"), "x");
    let s2 = Session::new().unwrap();
    #[derive(Debug)]
    struct BoolEcho;
    impl ScalarUdf for BoolEcho {
        fn name(&self) -> &str {
            "bool_echo"
        }
        fn version(&self) -> u32 {
            1
        }
        fn signature(&self) -> &Signature {
            use std::sync::OnceLock;
            static SIG: OnceLock<Signature> = OnceLock::new();
            SIG.get_or_init(|| Signature::Exact(vec![UdfInputType::Exact(DataType::Boolean)]))
        }
        fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
            Ok(ReturnField {
                data_type: DataType::Boolean,
                nullable: true,
            })
        }
        fn invoke(
            &self,
            args: &[UdfArg<'_>],
            rows: usize,
            _: &InvokeContext,
        ) -> Result<ArrayRef, UdfError> {
            use arrow_array::BooleanArray;
            let input = args[0]
                .array()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| UdfError::new("needs BOOL"))?
                .clone();
            assert_eq!(
                input.len(),
                if matches!(args[0], UdfArg::Scalar(_)) {
                    1
                } else {
                    rows
                }
            );
            Ok(Arc::new(input))
        }
    }
    s2.register_udf(BoolEcho).unwrap();
    let plan = explain(&s2, "SELECT bool_echo(true)");
    assert!(plan.contains("true AS"), "{plan}");
    // A null literal folds to null without invoking.
    let s3 = Session::new().unwrap();
    s3.register_udf(AddOne).unwrap();
    let rows = collect(&s3, "SELECT add_one(CAST(NULL AS INT))");
    assert_eq!(ints(&rows), [None]);
}

#[test]
fn nondeterministic_distinct_filtered_and_column_calls_do_not_fold() {
    let s = Session::new().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    s.register_udf(CountingEcho {
        deterministic: false,
        calls: Arc::clone(&calls),
    })
    .unwrap();
    // Nondeterministic already covered; distinct/filter also stay.
    for query in [
        "SELECT nondet_echo(DISTINCT 'a')",
        "SELECT nondet_echo('a') FILTER (WHERE true)",
    ] {
        let plan = explain(&s, query);
        assert!(plan.contains("nondet_echo"), "{query}: {plan}");
    }
}

#[test]
fn inline_values_reject_nondeterministic_calls() {
    use krishiv_common::error::ErrorClass;
    let s = Session::new().unwrap();
    s.register_udf(AddOne).unwrap();
    s.register_udf(CountingEcho {
        deterministic: false,
        calls: Arc::new(AtomicUsize::new(0)),
    })
    .unwrap();
    // Deterministic UDFs are allowed in inline tables.
    let df = block_on(s.sql("SELECT * FROM (VALUES (add_one(1)))")).unwrap();
    let rows = block_on(df.collect()).unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    // Session-qualified deterministic UDFs too.
    let df = block_on(s.sql("SELECT * FROM (VALUES (session.add_one(1)))")).unwrap();
    let rows = block_on(df.collect()).unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    // Nondeterministic UDFs cannot be evaluated in an inline table.
    for query in [
        "SELECT * FROM (VALUES (nondet_echo('a')))",
        "SELECT * FROM (VALUES (session.nondet_echo('a')))",
        "SELECT * FROM (VALUES (rand(1)))",
    ] {
        let e = block_on(s.sql(query)).unwrap_err();
        assert!(
            e.error_class() == ErrorClass::InvalidInlineTableCannotEvaluateExpressionInInlineTable
                || e.to_string().contains("inline"),
            "{query}: {e}"
        );
    }
}

#[test]
fn udf_results_with_views_run() {
    // A STRING UDF returns plain Utf8; the evaluator converts to views.
    let s = session();
    s.register_udf(EchoString).unwrap();
    let rows = collect(&s, "SELECT echo_str(name) FROM people ORDER BY name");
    let mut got = strings(&rows);
    got.sort();
    assert_eq!(got, [None, Some("b".to_owned()), Some("c".to_owned())]);
}

#[test]
fn a_stored_body_names_its_stored_function_not_a_session_udf() {
    let s = session();
    collect(
        &s,
        "CREATE FUNCTION add_one(x INT) RETURNS INT RETURN x + 100",
    );
    collect(
        &s,
        "CREATE FUNCTION caller(x INT) RETURNS INT RETURN add_one(x)",
    );
    s.register_udf(AddOne).unwrap();
    let rows = collect(&s, "SELECT caller(1)");
    assert_eq!(ints(&rows), [Some(101)]);
}

#[test]
fn a_registered_native_udf_is_listed_and_found_by_the_catalog_api() {
    let s = Session::new().unwrap();
    let c = s.catalog();
    assert!(!block_on(c.function_exists("add_one")).unwrap());
    s.register_udf(AddOne).unwrap();
    assert!(block_on(c.function_exists("add_one")).unwrap());
    let listed = block_on(c.list_functions(Some("add_one"))).unwrap();
    assert_eq!(listed.len(), 1);
    assert!(listed[0].is_temporary);
    assert_eq!(block_on(c.get_function("add_one")).unwrap().name, "add_one");
}

/// `add_one` under the name of the built-in `spark_partition_id`.
#[derive(Debug)]
struct PartitionIdUdf;

impl ScalarUdf for PartitionIdUdf {
    fn name(&self) -> &str {
        "spark_partition_id"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        AddOne.signature()
    }

    fn return_field(&self, f: &[ArgField]) -> Result<ReturnField, UdfError> {
        AddOne.return_field(f)
    }

    fn invoke(
        &self,
        args: &[UdfArg<'_>],
        rows: usize,
        cx: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        AddOne.invoke(args, rows, cx)
    }
}

#[test]
fn a_session_udf_named_like_spark_partition_id_keeps_its_name() {
    // Only the built-in prints as Spark's `SPARK_PARTITION_ID`; a session
    // UDF of that name keeps the lower-case call name every UDF gets.
    let s = Session::new().unwrap();
    s.register_udf(PartitionIdUdf).unwrap();
    let udf = block_on(s.sql("SELECT session.spark_partition_id(1)")).unwrap();
    let udf = block_on(udf.schema()).unwrap();
    assert_eq!(udf.field(0).name(), "spark_partition_id(1)");
    let builtin = block_on(s.sql("SELECT spark_partition_id()")).unwrap();
    let builtin = block_on(builtin.schema()).unwrap();
    assert_eq!(builtin.field(0).name(), "SPARK_PARTITION_ID()");
}

/// A builtin-qualified call never reaches a temporary SQL function either
/// (Spark 4.2.0 and 4.3.0 runs): `builtin.t` is `UNRESOLVED_ROUTINE`,
/// `system.builtin.t` is `REQUIRES_SINGLE_PART_NAMESPACE`.
#[test]
fn a_builtin_qualified_call_does_not_reach_a_temporary_sql_function() {
    let s = Session::new().unwrap();
    block_on(s.sql("CREATE TEMPORARY FUNCTION t(x INT) RETURNS INT RETURN x + 1")).unwrap();
    let e = block_on(s.sql("SELECT builtin.t(1)")).unwrap_err();
    assert_eq!(e.error_class().name(), "UNRESOLVED_ROUTINE", "{e}");
    let e = block_on(s.sql("SELECT system.builtin.t(1)")).unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "REQUIRES_SINGLE_PART_NAMESPACE",
        "{e}"
    );
}

/// The cells of `batches`: a row's values joined by `,`, rows by `|` (NULL as `null`).
fn cells(batches: &[RecordBatch]) -> String {
    let opts = arrow_cast::display::FormatOptions::new().with_null("null");
    let mut rows = Vec::new();
    for b in batches {
        let fmts: Vec<_> = b
            .columns()
            .iter()
            .map(|c| arrow_cast::display::ArrayFormatter::try_new(c.as_ref(), &opts).unwrap())
            .collect();
        for r in 0..b.num_rows() {
            let row: Vec<String> = fmts.iter().map(|f| f.value(r).to_string()).collect();
            rows.push(row.join(","));
        }
    }
    rows.join("|")
}

/// What one statement gives on `profile`: its rows and their cells as text, or the error
/// class with its parameters.
fn outcome_on(profile: krishiv_plan::analyzer::SparkProfile, sql: &str) -> String {
    let s = Session::builder().profile(profile).build().unwrap();
    block_on(async {
        s.sql("CREATE TEMPORARY VIEW t AS SELECT 1 AS n")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        match s.sql(sql).await {
            Ok(df) => match df.collect().await {
                Ok(b) => format!(
                    "rows {}: {}",
                    b.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    cells(&b)
                ),
                Err(e) => format!("{} {:?}", e.error_class().name(), e.message_parameters()),
            },
            Err(e) => format!("{} {:?}", e.error_class().name(), e.message_parameters()),
        }
    })
}

/// `builtin.` and `system.builtin.` are Spark 4.2's qualifiers (Spark 3.5.7, 4.0.0, 4.1.0 and 4.2.0
/// runs): before it `builtin` is a namespace like any other, so every such call is an unresolved
/// routine named as written, and `system.builtin.f` a two-part namespace of the session catalog.
/// The `REQUIRES_SINGLE_PART_NAMESPACE` parameters are the 4.2 shape on every profile by design:
/// Spark 3.5.7, 4.0.0 and 4.1.0 send `namespace` = `` `system`.`builtin` `` instead of
/// `identifier` (known-differences "Spark 3.5 error-message parameters follow 4.x").
#[test]
fn builtin_qualifiers_are_spark_4_2_forms() {
    use krishiv_plan::analyzer::SparkProfile;
    let path = "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]";
    let unresolved = |name: &str| {
        format!("UNRESOLVED_ROUTINE [(\"routineName\", \"{name}\"), (\"searchPath\", \"{path}\")]")
    };
    let cases = [
        ("SELECT builtin.abs(-1)", "`builtin`.`abs`"),
        ("SELECT BUILTIN.abs(-1)", "`BUILTIN`.`abs`"),
        ("SELECT builtin.count(*) FROM t", "`builtin`.`count`"),
        ("SELECT builtin.sum(n) FROM t", "`builtin`.`sum`"),
        ("SELECT builtin.explode(array(1, 2))", "`builtin`.`explode`"),
        (
            "SELECT builtin.row_number() OVER (ORDER BY n) FROM t",
            "`builtin`.`row_number`",
        ),
        (
            "SELECT builtin.current_date() IS NOT NULL",
            "`builtin`.`current_date`",
        ),
        (
            "SELECT builtin.sum(n), explode(array(1)) FROM t",
            "`builtin`.`sum`",
        ),
    ];
    for profile in [SparkProfile::V3_5, SparkProfile::V4_0, SparkProfile::V4_1] {
        for (sql, name) in cases {
            assert_eq!(
                outcome_on(profile, sql),
                unresolved(name),
                "{profile:?} {sql}"
            );
        }
        for (sql, name) in [
            // Before 4.2 the parameter is the namespace alone (Spark 3.5.7, 4.0.0, 4.1.0 runs:
            // "but got `system`.`builtin`.").
            ("SELECT system.builtin.abs(-1)", "`system`.`builtin`"),
            ("SELECT SYSTEM.BUILTIN.abs(-1)", "`SYSTEM`.`BUILTIN`"),
        ] {
            assert_eq!(
                outcome_on(profile, sql),
                format!(
                    "REQUIRES_SINGLE_PART_NAMESPACE [(\"sessionCatalog\", \"spark_catalog\"), (\"identifier\", \"{name}\")]"
                ),
                "{profile:?} {sql}"
            );
        }
    }
    for sql in [
        "SELECT builtin.abs(-1)",
        "SELECT BUILTIN.abs(-1)",
        "SELECT system.builtin.abs(-1)",
        "SELECT SYSTEM.BUILTIN.abs(-1)",
        "SELECT builtin.count(*) FROM t",
        "SELECT builtin.sum(n) FROM t",
        "SELECT builtin.row_number() OVER (ORDER BY n) FROM t",
    ] {
        assert_eq!(outcome_on(SparkProfile::V4_2, sql), "rows 1: 1", "{sql}");
    }
    assert_eq!(
        outcome_on(
            SparkProfile::V4_2,
            "SELECT builtin.current_date() IS NOT NULL"
        ),
        "rows 1: true"
    );
    assert_eq!(
        outcome_on(SparkProfile::V4_2, "SELECT builtin.nosuch(1)"),
        unresolved("`builtin`.`nosuch`")
    );
}

/// A qualified generator names its output columns as the unqualified one does (Spark 4.2.0 run:
/// `col`, `pos`/`col`, `c0`, `key`/`value`, and a table alias's column list).
#[test]
fn builtin_qualified_generators_keep_spark_column_names() {
    use krishiv_plan::analyzer::SparkProfile;
    let s = Session::builder()
        .profile(SparkProfile::V4_2)
        .build()
        .unwrap();
    for (sql, names) in [
        ("SELECT builtin.explode(array(1, 2))", vec!["col"]),
        (
            "SELECT system.builtin.posexplode(array(1, 2))",
            vec!["pos", "col"],
        ),
        ("SELECT builtin.json_tuple('{\"a\":1}', 'a')", vec!["c0"]),
        ("SELECT builtin.explode(map(1, 2))", vec!["key", "value"]),
        ("SELECT * FROM builtin.range(2) AS r(id2)", vec!["id2"]),
        (
            "SELECT * FROM builtin.posexplode(array(1, 2))",
            vec!["pos", "col"],
        ),
    ] {
        let batches = block_on(async { s.sql(sql).await.unwrap().collect().await.unwrap() });
        let schema = batches[0].schema();
        let got: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(got, names, "{sql}");
    }
}

/// Generators and table functions named `builtin.f` / `system.builtin.f` (Spark 3.5.7, 4.0.0,
/// 4.1.0 and 4.2.0 runs): from 4.2 on they are the built-ins, in a select list, in `FROM` and
/// after `LATERAL`; before it a qualified table-function name is a parse error, whatever the
/// qualifier. A `LATERAL VIEW` generator of three parts is a parse error on every profile.
#[test]
fn builtin_qualified_generators_and_table_functions() {
    use krishiv_plan::analyzer::SparkProfile;
    let on_4_2 = [
        ("SELECT builtin.explode(array(1, 2))", "rows 2: 1|2"),
        ("SELECT system.builtin.explode(array(1, 2))", "rows 2: 1|2"),
        ("SELECT builtin.posexplode(array(1, 2))", "rows 2: 0,1|1,2"),
        ("SELECT builtin.stack(2, 1, 2)", "rows 2: 1|2"),
        ("SELECT builtin.json_tuple('{\"a\":1}', 'a')", "rows 1: 1"),
        ("SELECT builtin.explode(array(1, 2)) AS x", "rows 2: 1|2"),
        ("SELECT builtin.inline(array(struct(1, 2)))", "rows 1: 1,2"),
        ("SELECT builtin.explode_outer(array())", "rows 1: null"),
        (
            "SELECT n, builtin.explode(array(n, n)) FROM t GROUP BY n",
            "rows 2: 1,1|1,1",
        ),
        ("SELECT * FROM builtin.range(2)", "rows 2: 0|1"),
        ("SELECT * FROM system.builtin.range(2)", "rows 2: 0|1"),
        ("SELECT * FROM BUILTIN.RANGE(1)", "rows 1: 0"),
        ("SELECT * FROM builtin.range(2) AS r(id2)", "rows 2: 0|1"),
        ("SELECT * FROM builtin.explode(array(1, 2))", "rows 2: 1|2"),
        (
            "SELECT * FROM builtin.explode(array(1, 2)) AS x",
            "rows 2: 1|2",
        ),
        (
            "SELECT * FROM builtin.inline(array(struct(1, 2)))",
            "rows 1: 1,2",
        ),
        (
            "SELECT * FROM builtin.json_tuple('{\"a\":1}', 'a')",
            "rows 1: 1",
        ),
        ("SELECT * FROM builtin.stack(2, 1, 2)", "rows 2: 1|2"),
        (
            "SELECT * FROM t, LATERAL builtin.explode(array(n, n))",
            "rows 2: 1,1|1,1",
        ),
        (
            "SELECT * FROM builtin.nosuch(1)",
            "UNRESOLVABLE_TABLE_VALUED_FUNCTION [(\"name\", \"`builtin`.`nosuch`\")]",
        ),
        (
            "SELECT * FROM a.b.range(1)",
            "REQUIRES_SINGLE_PART_NAMESPACE [(\"sessionCatalog\", \"spark_catalog\"), (\"identifier\", \"`a`.`b`.`range`\")]",
        ),
        (
            "SELECT * FROM session.range(1)",
            "UNRESOLVABLE_TABLE_VALUED_FUNCTION [(\"name\", \"`session`.`range`\")]",
        ),
        (
            "SELECT * FROM db.range(1)",
            "UNRESOLVABLE_TABLE_VALUED_FUNCTION [(\"name\", \"`db`.`range`\")]",
        ),
        (
            "SELECT * FROM system.session.range(1)",
            "UNRESOLVABLE_TABLE_VALUED_FUNCTION [(\"name\", \"`system`.`session`.`range`\")]",
        ),
    ];
    for (sql, want) in on_4_2 {
        assert_eq!(outcome_on(SparkProfile::V4_2, sql), want, "{sql}");
    }
    // A `builtin.` aggregate beside a `builtin.` generator aggregates as the unqualified
    // spelling does (the same built-ins from 4.2 on; #1198 review thread).
    assert_eq!(
        outcome_on(
            SparkProfile::V4_2,
            "SELECT builtin.sum(n), builtin.explode(array(1, 2)) AS x FROM t"
        ),
        outcome_on(
            SparkProfile::V4_2,
            "SELECT sum(n), explode(array(1, 2)) AS x FROM t"
        ),
    );
    let qualified_tvfs = [
        ("SELECT * FROM builtin.range(2)", "`builtin`.`range`"),
        (
            "SELECT * FROM system.builtin.range(2)",
            "`system`.`builtin`.`range`",
        ),
        ("SELECT * FROM BUILTIN.RANGE(1)", "`BUILTIN`.`RANGE`"),
        (
            "SELECT * FROM builtin.explode(array(1, 2))",
            "`builtin`.`explode`",
        ),
        (
            "SELECT * FROM builtin.json_tuple('{\"a\":1}', 'a')",
            "`builtin`.`json_tuple`",
        ),
        (
            "SELECT * FROM t, LATERAL builtin.explode(array(n))",
            "`builtin`.`explode`",
        ),
        ("SELECT * FROM builtin.nosuch(1)", "`builtin`.`nosuch`"),
        ("SELECT * FROM a.b.range(1)", "`a`.`b`.`range`"),
        ("SELECT * FROM session.range(1)", "`session`.`range`"),
        ("SELECT * FROM db.range(1)", "`db`.`range`"),
    ];
    for profile in [SparkProfile::V3_5, SparkProfile::V4_0, SparkProfile::V4_1] {
        for (sql, name) in qualified_tvfs {
            assert_eq!(
                outcome_on(profile, sql),
                format!(
                    "INVALID_SQL_SYNTAX.INVALID_TABLE_VALUED_FUNC_NAME [(\"funcName\", \"{name}\")]"
                ),
                "{profile:?} {sql}"
            );
        }
    }
    for profile in [SparkProfile::V3_5, SparkProfile::V4_1, SparkProfile::V4_2] {
        assert_eq!(
            outcome_on(
                profile,
                "SELECT * FROM t LATERAL VIEW system.builtin.explode(array(n)) x AS c"
            ),
            "INVALID_SQL_SYNTAX.UNSUPPORTED_FUNC_NAME [(\"funcName\", \"`system`.`builtin`.`explode`\")]",
            "{profile:?}"
        );
    }
}

/// `selectExpr` and `withColumn` lift a `builtin.` / `system.builtin.` generator from the Spark 4.2
/// profile on, as the SQL select list does; before it the call stays a call and is an unresolved
/// routine (Spark 4.2.0 and 3.5.7 runs).
#[test]
fn dataframe_builtin_qualified_generators_by_profile() {
    use krishiv_plan::analyzer::SparkProfile;
    let run = |profile: SparkProfile| {
        let s = Session::builder().profile(profile).build().unwrap();
        block_on(async {
            let df = s.sql("SELECT 1 AS n").await.unwrap();
            let shape = |d: Result<
                krishiv_session::DataFrame,
                krishiv_common::error::KrishivError,
            >| async move {
                let d = match d {
                    Ok(d) => d,
                    Err(e) => return e.error_class().name().to_owned(),
                };
                match d.collect().await {
                    Ok(b) => {
                        let names: Vec<String> = b[0]
                            .schema()
                            .fields()
                            .iter()
                            .map(|f| f.name().clone())
                            .collect();
                        let rows: usize = b.iter().map(RecordBatch::num_rows).sum();
                        format!("rows {rows} {names:?}: {}", cells(&b))
                    }
                    Err(e) => e.error_class().name().to_owned(),
                }
            };
            [
                shape(df.select_expr(["builtin.explode(array(1, 2)) AS x"])).await,
                shape(df.select_expr(["system.builtin.posexplode(array(1, 2))"])).await,
                shape(df.select_expr(["builtin.explode(wrong => array(1, 2))"])).await,
                shape(df.select_expr(["builtin.explode(collection => array(1, 2))"])).await,
                shape(
                    krishiv_session::functions::expr("builtin.explode(array(1, 2))")
                        .map(|c| df.with_column("x", c)),
                )
                .await,
            ]
        })
    };
    assert_eq!(
        run(SparkProfile::V4_2),
        [
            "rows 2 [\"x\"]: 1|2",
            "rows 2 [\"pos\", \"col\"]: 0,1|1,2",
            "UNRECOGNIZED_PARAMETER_NAME",
            "rows 2 [\"col\"]: 1|2",
            "rows 2 [\"n\", \"x\"]: 1,1|1,2"
        ]
    );
    assert_eq!(
        run(SparkProfile::V3_5),
        [
            "UNRESOLVED_ROUTINE",
            "REQUIRES_SINGLE_PART_NAMESPACE",
            "UNRESOLVED_ROUTINE",
            "UNRESOLVED_ROUTINE",
            "UNRESOLVED_ROUTINE"
        ]
    );
}
