// SPDX-License-Identifier: Apache-2.0
//! Session functions: Spark's built-ins plus the session's registered
//! native Rust UDFs, scalar and aggregate.
//!
//! A [`SessionFunctions`] wraps the built-in [`BuiltinFunctions`] (or a
//! custom registry) and the session's [`UdfLibrary`]. Bare names resolve
//! built-ins first (Spark's search path: `system.builtin` before
//! `system.session`), so registering a name like `upper` does not shadow
//! the built-in; `system.builtin.f` reaches built-ins only, while
//! `system.session.f` and `session.f` reach UDFs only. Unknown names keep
//! today's `UNRESOLVED_ROUTINE`.

use std::sync::Arc;

use krishiv_common::error::{FailedExecuteUdf, KrishivError};
use krishiv_plan::analyzer::{
    ArgType, Arity, BuiltinFunctions, CallTypes, FunctionEntry, FunctionLookup, FunctionRegistry,
    InputType, Inputs, SparkProfile,
};
use krishiv_plan::{FunctionId, FunctionKind};

use crate::python_udfs::PythonUdfLibrary;
use crate::wasm_udfs::WasmUdfLibrary;
use krishiv_udf_sdk::{
    AggregateUdf, ArgField, NullHandling, ScalarUdf, Signature, UdfInputType, UdfLibrary,
    guard_call,
};

/// The function registry of a session: built-ins plus its UDFs.
#[derive(Clone)]
pub struct SessionFunctions {
    inner: Arc<dyn FunctionRegistry>,
    udfs: Arc<UdfLibrary>,
    /// The session's Python UDFs (design P2-T059): a registered name
    /// resolves here before the native Rust UDFs.
    python: Arc<PythonUdfLibrary>,
    /// The session's WebAssembly functions; a name resolves here after the Python UDFs.
    wasm: Arc<WasmUdfLibrary>,
}

impl std::fmt::Debug for SessionFunctions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionFunctions")
            .field("udfs", &self.udfs)
            .finish_non_exhaustive()
    }
}

impl SessionFunctions {
    /// Built-ins plus `udfs`.
    #[must_use]
    pub fn new(udfs: Arc<UdfLibrary>) -> Self {
        Self {
            inner: Arc::new(BuiltinFunctions::new()),
            udfs,
            python: Arc::new(PythonUdfLibrary::new()),
            wasm: Arc::default(),
        }
    }

    /// `inner` plus `udfs` (for sessions with a custom registry). Names
    /// arrive lower-cased, as Spark resolves function names
    /// case-insensitively.
    #[must_use]
    pub fn with_registry(inner: Arc<dyn FunctionRegistry>, udfs: Arc<UdfLibrary>) -> Self {
        Self {
            inner,
            udfs,
            python: Arc::new(PythonUdfLibrary::new()),
            wasm: Arc::default(),
        }
    }

    /// The same registry resolving the Python UDFs of `python`.
    #[must_use]
    pub fn with_python(mut self, python: Arc<PythonUdfLibrary>) -> Self {
        self.python = python;
        self
    }

    /// The same registry resolving the WebAssembly functions of `wasm`.
    #[must_use]
    pub(crate) fn with_wasm(mut self, wasm: Arc<WasmUdfLibrary>) -> Self {
        self.wasm = wasm;
        self
    }

    /// The session's Python UDF library.
    #[must_use]
    pub fn python(&self) -> &Arc<PythonUdfLibrary> {
        &self.python
    }

    /// The session's UDF library.
    #[must_use]
    pub fn library(&self) -> &Arc<UdfLibrary> {
        &self.udfs
    }

    /// The [`FunctionEntry`] of the UDF named `name` (already lower-case),
    /// or [`FunctionLookup::NotFound`]. A signature form the engine does
    /// not implement is [`FunctionLookup::KnownUnsupported`], as for a
    /// built-in it lacks. Every UDF trait call goes through
    /// [`guard_call`], so a panicking `signature`, `properties`,
    /// `return_field` or `version` becomes `FAILED_EXECUTE_UDF` rather
    /// than unwinding the analyzer.
    fn udf_entry(&self, name: &str) -> FunctionLookup {
        if let Some(entry) = self.python.entry(name).or_else(|| self.wasm.entry(name)) {
            return FunctionLookup::Found(entry);
        }
        let Some(udf) = self.udfs.get(name) else {
            return match self.udfs.get_aggregate(name) {
                Some(udaf) => aggregate_entry(name, &udaf),
                None => FunctionLookup::NotFound,
            };
        };
        // `version` is part of the plan identity: a panic fails the call
        // rather than the analyzer.
        let version = match guard_call(name, "version", || udf.version()) {
            Ok(v) => v,
            Err(e) => return FunctionLookup::Found(failing_entry(name, 0, "unknown", e.message())),
        };
        let signature = match guard_call(name, "signature", || udf.signature().clone()) {
            Ok(s) => s,
            Err(e) => {
                return FunctionLookup::Found(failing_entry(name, version, "unknown", e.message()));
            }
        };
        let Some((arity, inputs)) = signature_parts(&signature) else {
            return FunctionLookup::KnownUnsupported;
        };
        let properties = match guard_call(name, "properties", || udf.properties()) {
            Ok(p) => p,
            Err(e) => {
                return FunctionLookup::Found(failing_entry(
                    name,
                    version,
                    &signature.inputs_sql(),
                    e.message(),
                ));
            }
        };
        let strict = matches!(properties.null_handling, NullHandling::Strict);
        let deterministic = properties.deterministic;
        let entry_udf = Arc::clone(&udf);
        let entry_name = name.to_owned();
        let signature_sql = signature.inputs_sql();
        let result = Arc::new(move |call: &CallTypes<'_>| {
            let fields: Vec<ArgField> = call
                .args()
                .iter()
                .map(|a| ArgField {
                    data_type: a.data_type.clone(),
                    nullable: a.nullable,
                })
                .collect();
            // A strict UDF never sees a null row (null inputs give null
            // without invoking), so its result is nullable whenever any
            // argument may be null, even when it declares non-nullable
            // results.
            let any_nullable = fields.iter().any(|f| f.nullable);
            let widen = strict && any_nullable;
            let entry_name = entry_name.clone();
            let signature_sql = signature_sql.clone();
            match guard_call(&entry_name, "return_field", || {
                entry_udf.return_field(&fields)
            }) {
                Ok(Ok(r)) => Ok(ArgType {
                    data_type: Some(r.data_type),
                    nullable: r.nullable || widen,
                }),
                Ok(Err(e)) | Err(e) => Err(KrishivError::from(FailedExecuteUdf {
                    function_name: entry_name,
                    signature: signature_sql,
                    result: "unknown".to_owned(),
                    reason: e.message().to_owned(),
                })),
            }
        });
        FunctionLookup::Found(FunctionEntry {
            id: FunctionId::Udf {
                name: name.to_owned(),
                version,
            },
            kind: FunctionKind::Scalar,
            arity,
            inputs,
            result,
            deterministic,
        })
    }
}

/// The [`FunctionEntry`] of the aggregate UDF `udaf` registered as `name`
/// (ADR 0045): an [`FunctionKind::Aggregate`] entry whose result is the
/// UDF's [`return_field`](AggregateUdf::return_field), as declared (an
/// aggregate's nullability does not follow its arguments'). Every trait
/// call is guarded as for scalar UDFs.
fn aggregate_entry(name: &str, udaf: &Arc<dyn AggregateUdf>) -> FunctionLookup {
    let version = match guard_call(name, "version", || udaf.version()) {
        Ok(v) => v,
        Err(e) => return FunctionLookup::Found(failing_entry(name, 0, "unknown", e.message())),
    };
    let signature = match guard_call(name, "signature", || udaf.signature().clone()) {
        Ok(s) => s,
        Err(e) => {
            return FunctionLookup::Found(failing_entry(name, version, "unknown", e.message()));
        }
    };
    let Some((arity, inputs)) = signature_parts(&signature) else {
        return FunctionLookup::KnownUnsupported;
    };
    let properties = match guard_call(name, "properties", || udaf.properties()) {
        Ok(p) => p,
        Err(e) => {
            return FunctionLookup::Found(failing_entry(
                name,
                version,
                &signature.inputs_sql(),
                e.message(),
            ));
        }
    };
    let entry_udf = Arc::clone(udaf);
    let entry_name = name.to_owned();
    let signature_sql = signature.inputs_sql();
    let result = Arc::new(move |call: &CallTypes<'_>| {
        let fields: Vec<ArgField> = call
            .args()
            .iter()
            .map(|a| ArgField {
                data_type: a.data_type.clone(),
                nullable: a.nullable,
            })
            .collect();
        let failed = |reason: &str| {
            KrishivError::from(FailedExecuteUdf {
                function_name: entry_name.clone(),
                signature: signature_sql.clone(),
                result: "unknown".to_owned(),
                reason: reason.to_owned(),
            })
        };
        // The state must be describable too: a UDF without state for these
        // arguments fails at analysis, not on a worker.
        match guard_call(&entry_name, "state_fields", || {
            entry_udf.state_fields(&fields)
        }) {
            Ok(Ok(state)) if state.is_empty() => {
                return Err(failed("state_fields declared no state column"));
            }
            Ok(Ok(_)) => {}
            Ok(Err(e)) | Err(e) => return Err(failed(e.message())),
        }
        match guard_call(&entry_name, "return_field", || {
            entry_udf.return_field(&fields)
        }) {
            Ok(Ok(r)) => Ok(ArgType {
                data_type: Some(r.data_type),
                nullable: r.nullable,
            }),
            Ok(Err(e)) | Err(e) => Err(failed(e.message())),
        }
    });
    FunctionLookup::Found(FunctionEntry {
        id: FunctionId::Udf {
            name: name.to_owned(),
            version,
        },
        kind: FunctionKind::Aggregate,
        arity,
        inputs,
        result,
        deterministic: properties.deterministic,
    })
}

/// A UDF entry that always fails with `FAILED_EXECUTE_UDF`: what a UDF
/// whose `signature`, `properties` or `version` panics resolves to, so
/// the panic surfaces as an error at analysis rather than unwinding it.
fn failing_entry(name: &str, version: u32, signature: &str, reason: &str) -> FunctionEntry {
    let entry_name = name.to_owned();
    let signature_sql = signature.to_owned();
    let reason = reason.to_owned();
    let result = Arc::new(move |_: &CallTypes<'_>| {
        Err(KrishivError::from(FailedExecuteUdf {
            function_name: entry_name.clone(),
            signature: signature_sql.clone(),
            result: "unknown".to_owned(),
            reason: reason.clone(),
        }))
    });
    FunctionEntry {
        id: FunctionId::Udf {
            name: name.to_owned(),
            version,
        },
        kind: FunctionKind::Scalar,
        arity: Arity::any(),
        inputs: Inputs::Any,
        result,
        // Never folded, moved or duplicated: the error surfaces at execution.
        deterministic: false,
    }
}

/// Whether `a` and `b` name the same qualifier, ASCII case-insensitively
/// (function names are).
fn same(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

impl FunctionRegistry for SessionFunctions {
    fn lookup(&self, name: &[String], profile: SparkProfile) -> FunctionLookup {
        // An unregistered Python UDF's call (`session.<encoded>`), decoded
        // as written: its definition is case-sensitive.
        if let [q, f] = name
            && same(q, "session")
            && let Some((def, version)) = crate::python_udfs::decode_anonymous(f)
        {
            return FunctionLookup::Found(crate::python_udfs::entry_of(&def, version));
        }
        let lower: Vec<String> = name.iter().map(|p| krishiv_types::fold_name(p)).collect();
        match lower.as_slice() {
            [f] => match self.inner.lookup(std::slice::from_ref(f), profile) {
                // Built-ins win over a same-name session UDF.
                FunctionLookup::Found(entry) => FunctionLookup::Found(entry),
                FunctionLookup::KnownUnsupported => FunctionLookup::KnownUnsupported,
                // Not found (or a future registry answer): a UDF may be.
                FunctionLookup::NotFound | _ => self.udf_entry(f),
            },
            // `session.f`: UDFs only.
            [q, f] if same(q, "session") => self.udf_entry(f),
            // `system.builtin.f`: built-ins only.
            [s, q, f] if same(s, "system") && same(q, "builtin") => {
                match self.inner.lookup(std::slice::from_ref(f), profile) {
                    FunctionLookup::Found(entry) => FunctionLookup::Found(entry),
                    other => other,
                }
            }
            // `system.session.f`: UDFs only.
            [s, q, f] if same(s, "system") && same(q, "session") => self.udf_entry(f),
            _ => FunctionLookup::NotFound,
        }
    }

    fn spark_deterministic(&self, name: &str) -> Option<bool> {
        if let Some(known) = self.inner.spark_deterministic(name) {
            return Some(known);
        }
        if let Some(entry) = self.python.get(name) {
            return Some(entry.def.deterministic);
        }
        if let Some(def) = self.wasm.get(name) {
            return Some(def.deterministic);
        }
        if let Some(udf) = self.udfs.get(name) {
            return guard_call(name, "properties", || udf.properties())
                .ok()
                .map(|p| p.deterministic);
        }
        let udaf = self.udfs.get_aggregate(name)?;
        guard_call(name, "properties", || udaf.properties())
            .ok()
            .map(|p| p.deterministic)
    }

    fn rejects_distinct(&self, name: &str) -> bool {
        self.udfs.get_aggregate(name).is_some_and(|udaf| {
            guard_call(name, "properties", || udaf.properties()).is_ok_and(|p| !p.distinct)
        })
    }

    fn resolve_udf(&self, name: &str, version: u32) -> Option<Arc<dyn ScalarUdf>> {
        self.udfs.get_versioned(name, version)
    }

    fn version(&self) -> u64 {
        self.inner
            .version()
            .wrapping_add(self.udfs.version().wrapping_mul(0x9E37_79B9_7F4A_7C15))
            .wrapping_add(self.python.version().wrapping_mul(0xC2B2_AE3D_27D4_EB4F))
            .wrapping_add(self.wasm.version().wrapping_mul(0x1656_67B1_9E37_79F9))
    }
}

/// The [`Arity`] and [`Inputs`] of `signature`: the analyzer's implicit
/// casts come from these, so a UDF casts like a built-in with the same
/// declared inputs. [`Signature::Coercible`] positions match strictly
/// (like [`InputType::Strict`]); the other forms map as written. `None`
/// for a signature form the engine does not implement yet.
fn signature_parts(signature: &Signature) -> Option<(Arity, Inputs)> {
    match signature {
        Signature::Exact(types) => {
            let mapped = types.iter().map(to_input).collect::<Option<Vec<_>>>()?;
            Some((
                exact_arity(types.len(), types.len().to_string()),
                Inputs::Expects(mapped),
            ))
        }
        Signature::Coercible(types) => {
            let mapped = types
                .iter()
                .map(|t| to_input(t).map(to_strict))
                .collect::<Option<Vec<_>>>()?;
            Some((
                exact_arity(types.len(), types.len().to_string()),
                Inputs::Expects(mapped),
            ))
        }
        Signature::Variadic { element, min_arity } => {
            let mut counts = [false; Arity::PROBED + 1];
            for (n, slot) in counts.iter_mut().enumerate() {
                *slot = n >= *min_arity;
            }
            Some((
                Arity::new(counts, signature.arity_text()),
                Inputs::Expects(vec![to_input(element)?]),
            ))
        }
        // A future signature form: not implemented here.
        _ => None,
    }
}

/// [`Arity`] accepting exactly `n` arguments (`WRONG_NUM_ARGS`
/// otherwise). Argument counts above [`Arity::PROBED`] are not
/// representable; such a signature never matches (see
/// [`Signature::accepts`]).
pub(crate) fn exact_arity(n: usize, expected: String) -> Arity {
    let mut counts = [false; Arity::PROBED + 1];
    if n <= Arity::PROBED {
        counts[n] = true;
    }
    Arity::new(counts, expected)
}

/// [`Signature::Exact`] positions of a [`Signature::Coercible`] match
/// strictly.
fn to_strict(input: InputType) -> InputType {
    match input {
        InputType::Exact(t) => InputType::Strict(t),
        other => other,
    }
}

/// A UDF input type as the analyzer's coercion sees it. `None` for a
/// form the engine does not implement yet.
fn to_input(t: &UdfInputType) -> Option<InputType> {
    Some(match t {
        UdfInputType::Any => InputType::Any,
        UdfInputType::Exact(t) => InputType::Exact(t.clone()),
        UdfInputType::Strict(t) => InputType::Strict(t.clone()),
        UdfInputType::Numeric { intervals } => InputType::Numeric {
            intervals: *intervals,
        },
        UdfInputType::OneOf(types) => InputType::OneOf(types.clone()),
        // A future input-type form: not implemented here.
        _ => return None,
    })
}

/// `FAILED_EXECUTE_UDF` for a refused registration: the UDF's lower-case
/// name (`unknown` when it has none or panics) and the refusal.
pub(crate) fn registration_error(
    name: Result<String, krishiv_udf_sdk::UdfError>,
    e: &krishiv_udf_sdk::UdfError,
) -> krishiv_common::error::KrishivError {
    let name = name
        .map(|n| n.to_lowercase())
        .ok()
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| "unknown".to_owned());
    krishiv_functions::scalar::failed_execute(&name, "unknown", "unknown", e.message())
}

#[cfg(test)]
mod tests {
    use krishiv_plan::analyzer::BuiltinFunctions;
    use krishiv_types::DataType;

    use super::*;

    #[derive(Debug)]
    struct Doubles {
        version: u32,
    }

    impl ScalarUdf for Doubles {
        fn name(&self) -> &str {
            "doubles"
        }

        fn version(&self) -> u32 {
            self.version
        }

        fn signature(&self) -> &Signature {
            use std::sync::OnceLock;
            static SIG: OnceLock<Signature> = OnceLock::new();
            SIG.get_or_init(|| Signature::Coercible(vec![UdfInputType::Exact(DataType::Integer)]))
        }

        fn return_field(
            &self,
            _: &[ArgField],
        ) -> Result<krishiv_udf_sdk::ReturnField, krishiv_udf_sdk::UdfError> {
            Ok(krishiv_udf_sdk::ReturnField {
                data_type: DataType::Integer,
                nullable: true,
            })
        }

        fn invoke(
            &self,
            _: &[krishiv_udf_sdk::UdfArg<'_>],
            _: usize,
            _: &krishiv_udf_sdk::InvokeContext,
        ) -> Result<arrow_array::ArrayRef, krishiv_udf_sdk::UdfError> {
            Err(krishiv_udf_sdk::UdfError::new("test only"))
        }
    }

    fn functions() -> SessionFunctions {
        SessionFunctions::new(Arc::new(UdfLibrary::new()))
    }

    /// A UDF named like a built-in, for the precedence tests.
    #[derive(Debug)]
    struct UpperShadow;

    impl ScalarUdf for UpperShadow {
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

        fn return_field(
            &self,
            _: &[ArgField],
        ) -> Result<krishiv_udf_sdk::ReturnField, krishiv_udf_sdk::UdfError> {
            Ok(krishiv_udf_sdk::ReturnField {
                data_type: DataType::String,
                nullable: true,
            })
        }

        fn invoke(
            &self,
            _: &[krishiv_udf_sdk::UdfArg<'_>],
            _: usize,
            _: &krishiv_udf_sdk::InvokeContext,
        ) -> Result<arrow_array::ArrayRef, krishiv_udf_sdk::UdfError> {
            Err(krishiv_udf_sdk::UdfError::new("test only"))
        }
    }

    #[test]
    fn bare_names_prefer_builtins() {
        let f = functions();
        // `upper` is a built-in: with no UDF registered, the built-in wins.
        let found = f.lookup(&["upper".to_owned()], SparkProfile::V4_2);
        assert!(matches!(found, FunctionLookup::Found(_)));
        // Registering `upper` does not shadow it.
        f.library().register(Arc::new(UpperShadow)).unwrap();
        let found = f.lookup(&["upper".to_owned()], SparkProfile::V4_2);
        assert!(matches!(
            found,
            FunctionLookup::Found(FunctionEntry {
                id: FunctionId::Registry { .. },
                ..
            })
        ));
        // But `system.session.upper` reaches the UDF.
        let found = f.lookup(
            &[
                "system".to_owned(),
                "session".to_owned(),
                "upper".to_owned(),
            ],
            SparkProfile::V4_2,
        );
        assert!(matches!(
            found,
            FunctionLookup::Found(FunctionEntry {
                id: FunctionId::Udf { .. },
                ..
            })
        ));
        // And `system.builtin.upper` reaches the built-in only.
        let found = f.lookup(
            &[
                "system".to_owned(),
                "builtin".to_owned(),
                "upper".to_owned(),
            ],
            SparkProfile::V4_2,
        );
        assert!(matches!(
            found,
            FunctionLookup::Found(FunctionEntry {
                id: FunctionId::Registry { .. },
                ..
            })
        ));
        // `session.upper` reaches the UDF only.
        let found = f.lookup(
            &["session".to_owned(), "upper".to_owned()],
            SparkProfile::V4_2,
        );
        assert!(matches!(
            found,
            FunctionLookup::Found(FunctionEntry {
                id: FunctionId::Udf { .. },
                ..
            })
        ));
    }

    #[test]
    fn resolutions_carry_name_and_version() {
        let f = functions();
        assert!(matches!(
            f.lookup(&["doubles".to_owned()], SparkProfile::V4_2),
            FunctionLookup::NotFound
        ));
        f.library()
            .register(Arc::new(Doubles { version: 2 }))
            .unwrap();
        let entry = match f.lookup(&["DOUBLES".to_owned()], SparkProfile::V4_2) {
            FunctionLookup::Found(entry) => entry,
            other => panic!("a registered UDF resolves, not {other:?}"),
        };
        assert_eq!(
            entry.id,
            FunctionId::Udf {
                name: "doubles".to_owned(),
                version: 2,
            }
        );
        assert_eq!(entry.kind, FunctionKind::Scalar);
        assert!(entry.arity.accepts(1) && !entry.arity.accepts(2));
        assert!(entry.deterministic);
        assert!(f.resolve_udf("doubles", 2).is_some());
        assert!(f.resolve_udf("doubles", 1).is_none());
        // Re-registering replaces and bumps the registry version.
        let before = f.version();
        f.library()
            .register(Arc::new(Doubles { version: 3 }))
            .unwrap();
        assert!(f.version() != before);
        let FunctionLookup::Found(entry) = f.lookup(&["doubles".to_owned()], SparkProfile::V4_2)
        else {
            panic!("a re-registered UDF resolves");
        };
        assert_eq!(
            entry.id,
            FunctionId::Udf {
                name: "doubles".to_owned(),
                version: 3,
            }
        );
        assert!(f.resolve_udf("doubles", 2).is_none());
    }

    #[test]
    fn unknown_and_qualified_builtins_resolve_as_before() {
        let f = functions();
        assert!(matches!(
            f.lookup(&["nosuchfn".to_owned()], SparkProfile::V4_2),
            FunctionLookup::NotFound
        ));
        // `system.builtin.nosuchfn` is not found either (built-ins only).
        assert!(matches!(
            f.lookup(
                &[
                    "system".to_owned(),
                    "builtin".to_owned(),
                    "nosuchfn".to_owned()
                ],
                SparkProfile::V4_2,
            ),
            FunctionLookup::NotFound
        ));
        // Anything else qualified is not found.
        assert!(matches!(
            f.lookup(&["mydb".to_owned(), "myfn".to_owned()], SparkProfile::V4_2,),
            FunctionLookup::NotFound
        ));
        assert!(matches!(
            f.lookup(
                &[
                    "a".to_owned(),
                    "b".to_owned(),
                    "c".to_owned(),
                    "d".to_owned()
                ],
                SparkProfile::V4_2
            ),
            FunctionLookup::NotFound
        ));
        // Spark's determinism table still answers.
        assert_eq!(f.spark_deterministic("upper"), Some(true));
        let plain = BuiltinFunctions::new();
        assert_eq!(f.version(), plain.version().wrapping_add(0));
    }

    #[test]
    fn debug_names_the_library() {
        let f = functions();
        let text = format!("{f:?}");
        assert!(text.contains("SessionFunctions"), "{text}");
    }

    /// UDFs whose trait methods panic resolve to failing entries, and the
    /// determinism table answers from the UDFs.
    #[derive(Debug)]
    struct PanicVersion;
    impl ScalarUdf for PanicVersion {
        fn name(&self) -> &str {
            "panic_version"
        }
        fn version(&self) -> u32 {
            panic!("version went bang")
        }
        fn signature(&self) -> &Signature {
            use std::sync::OnceLock;
            static SIG: OnceLock<Signature> = OnceLock::new();
            SIG.get_or_init(|| Signature::Exact(vec![UdfInputType::Exact(DataType::Integer)]))
        }
        fn return_field(
            &self,
            _: &[ArgField],
        ) -> Result<krishiv_udf_sdk::ReturnField, krishiv_udf_sdk::UdfError> {
            Ok(krishiv_udf_sdk::ReturnField {
                data_type: DataType::Integer,
                nullable: true,
            })
        }
        fn invoke(
            &self,
            _: &[krishiv_udf_sdk::UdfArg<'_>],
            _: usize,
            _: &krishiv_udf_sdk::InvokeContext,
        ) -> Result<arrow_array::ArrayRef, krishiv_udf_sdk::UdfError> {
            Err(krishiv_udf_sdk::UdfError::new("test only"))
        }
    }

    #[derive(Debug)]
    struct PanicSig;
    impl ScalarUdf for PanicSig {
        fn name(&self) -> &str {
            "panic_sig"
        }
        fn version(&self) -> u32 {
            1
        }
        fn signature(&self) -> &Signature {
            panic!("signature went bang")
        }
        fn return_field(
            &self,
            _: &[ArgField],
        ) -> Result<krishiv_udf_sdk::ReturnField, krishiv_udf_sdk::UdfError> {
            Ok(krishiv_udf_sdk::ReturnField {
                data_type: DataType::Integer,
                nullable: true,
            })
        }
        fn invoke(
            &self,
            _: &[krishiv_udf_sdk::UdfArg<'_>],
            _: usize,
            _: &krishiv_udf_sdk::InvokeContext,
        ) -> Result<arrow_array::ArrayRef, krishiv_udf_sdk::UdfError> {
            Err(krishiv_udf_sdk::UdfError::new("test only"))
        }
    }

    #[derive(Debug)]
    struct PanicProps;
    impl ScalarUdf for PanicProps {
        fn name(&self) -> &str {
            "panic_props"
        }
        fn version(&self) -> u32 {
            1
        }
        fn signature(&self) -> &Signature {
            use std::sync::OnceLock;
            static SIG: OnceLock<Signature> = OnceLock::new();
            SIG.get_or_init(|| Signature::Exact(vec![UdfInputType::Exact(DataType::Integer)]))
        }
        fn return_field(
            &self,
            _: &[ArgField],
        ) -> Result<krishiv_udf_sdk::ReturnField, krishiv_udf_sdk::UdfError> {
            Ok(krishiv_udf_sdk::ReturnField {
                data_type: DataType::Integer,
                nullable: true,
            })
        }
        fn properties(&self) -> krishiv_udf_sdk::UdfProperties {
            panic!("properties went bang")
        }
        fn invoke(
            &self,
            _: &[krishiv_udf_sdk::UdfArg<'_>],
            _: usize,
            _: &krishiv_udf_sdk::InvokeContext,
        ) -> Result<arrow_array::ArrayRef, krishiv_udf_sdk::UdfError> {
            Err(krishiv_udf_sdk::UdfError::new("test only"))
        }
    }

    #[derive(Debug)]
    struct FailingReturn;
    impl ScalarUdf for FailingReturn {
        fn name(&self) -> &str {
            "failing_return"
        }
        fn version(&self) -> u32 {
            1
        }
        fn signature(&self) -> &Signature {
            use std::sync::OnceLock;
            static SIG: OnceLock<Signature> = OnceLock::new();
            SIG.get_or_init(|| Signature::Exact(vec![UdfInputType::Exact(DataType::Integer)]))
        }
        fn return_field(
            &self,
            _: &[ArgField],
        ) -> Result<krishiv_udf_sdk::ReturnField, krishiv_udf_sdk::UdfError> {
            Err(krishiv_udf_sdk::UdfError::new("no result"))
        }
        fn invoke(
            &self,
            _: &[krishiv_udf_sdk::UdfArg<'_>],
            _: usize,
            _: &krishiv_udf_sdk::InvokeContext,
        ) -> Result<arrow_array::ArrayRef, krishiv_udf_sdk::UdfError> {
            Err(krishiv_udf_sdk::UdfError::new("test only"))
        }
    }

    #[test]
    fn panicking_and_failing_udfs_fail_at_analysis() {
        use krishiv_common::error::ErrorClass;
        let f = functions();
        for (udf, needle, deterministic) in [
            (
                Arc::new(PanicVersion) as Arc<dyn ScalarUdf>,
                "version went bang",
                Some(true),
            ),
            (
                Arc::new(PanicSig) as Arc<dyn ScalarUdf>,
                "signature went bang",
                Some(true),
            ),
            (
                Arc::new(PanicProps) as Arc<dyn ScalarUdf>,
                "properties went bang",
                None,
            ),
        ] {
            let name = udf.name().to_lowercase();
            f.library().register(udf).unwrap();
            let FunctionLookup::Found(entry) =
                f.lookup(std::slice::from_ref(&name), SparkProfile::V4_2)
            else {
                panic!("{name} resolves");
            };
            let call = CallTypes::new(&[], &[]);
            let result = (entry.result)(&call).unwrap_err();
            assert_eq!(result.error_class(), ErrorClass::FailedExecuteUdf, "{name}");
            assert!(result.to_string().contains(needle), "{name}: {result}");
            // Determinism is unknown only when `properties` panics.
            assert_eq!(f.spark_deterministic(&name), deterministic, "{name}");
        }
        // A `return_field` failure also fails at analysis.
        f.library().register(Arc::new(FailingReturn)).unwrap();
        let FunctionLookup::Found(entry) =
            f.lookup(&["failing_return".to_owned()], SparkProfile::V4_2)
        else {
            panic!("failing_return resolves");
        };
        let call = CallTypes::new(&[], &[]);
        let err = (entry.result)(&call).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::FailedExecuteUdf);
        assert!(err.to_string().contains("no result"), "{err}");
    }

    #[test]
    fn determinism_comes_from_the_udf_when_builtins_are_silent() {
        let f = functions();
        f.library()
            .register(Arc::new(Doubles { version: 2 }))
            .unwrap();
        assert_eq!(f.spark_deterministic("doubles"), Some(true));
        assert_eq!(f.spark_deterministic("nosuch"), None);
    }

    #[test]
    fn input_forms_map_as_the_analyzer_coerces() {
        use krishiv_plan::analyzer::{InputType, Inputs};
        // Every current input form maps (future forms do not).
        assert!(matches!(
            super::to_input(&UdfInputType::Any),
            Some(InputType::Any)
        ));
        assert!(matches!(
            super::to_input(&UdfInputType::Exact(DataType::Integer)),
            Some(InputType::Exact(_))
        ));
        assert!(matches!(
            super::to_input(&UdfInputType::Strict(DataType::Integer)),
            Some(InputType::Strict(_))
        ));
        assert!(matches!(
            super::to_input(&UdfInputType::Numeric { intervals: false }),
            Some(InputType::Numeric { .. })
        ));
        assert!(matches!(
            super::to_input(&UdfInputType::Numeric { intervals: true }),
            Some(InputType::Numeric { .. })
        ));
        assert!(matches!(
            super::to_input(&UdfInputType::OneOf(vec![DataType::Integer])),
            Some(InputType::OneOf(_))
        ));
        // Coercible positions match strictly.
        assert!(matches!(
            super::to_strict(InputType::Exact(DataType::Integer)),
            InputType::Strict(_)
        ));
        assert!(matches!(super::to_strict(InputType::Any), InputType::Any));
        // Exact and coercible arities, and variadic tails.
        let (arity, inputs) =
            super::signature_parts(&Signature::Exact(vec![UdfInputType::Any])).unwrap();
        assert!(arity.accepts(1) && !arity.accepts(2));
        assert!(matches!(inputs, Inputs::Expects(_)));
        let (arity, _) =
            super::signature_parts(&Signature::Coercible(vec![UdfInputType::Any])).unwrap();
        assert!(arity.accepts(1));
        let (arity, inputs) = super::signature_parts(&Signature::Variadic {
            element: UdfInputType::Any,
            min_arity: 1,
        })
        .unwrap();
        assert!(!arity.accepts(0) && arity.accepts(2));
        assert!(matches!(inputs, Inputs::Expects(_)));
        // The fixtures expose their contracts.
        let doubles = Doubles { version: 2 };
        assert!(doubles.return_field(&[]).is_ok());
        assert!(
            doubles
                .invoke(
                    &[],
                    0,
                    &krishiv_udf_sdk::InvokeContext {
                        partition: 0,
                        ansi: true,
                        time_zone: None,
                    }
                )
                .is_err()
        );
        let shadow = UpperShadow;
        assert!(shadow.return_field(&[]).is_ok());
        assert!(
            shadow
                .invoke(
                    &[],
                    0,
                    &krishiv_udf_sdk::InvokeContext {
                        partition: 0,
                        ansi: true,
                        time_zone: None,
                    }
                )
                .is_err()
        );
    }
}
