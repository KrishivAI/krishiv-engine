// SPDX-License-Identifier: Apache-2.0
//! `CREATE TEMPORARY FUNCTION ... LANGUAGE JAVASCRIPT | TYPESCRIPT AS '<function body>'`: from the
//! body to the setup payload of the JavaScript module, which then runs as any WebAssembly function.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray};
use arrow_schema::DataType as ArrowType;
use krishiv_common::error::KrishivError;
use krishiv_ext_js::{Language, Script, TYPESCRIPT_MODULE, check_argument, wrap};
use krishiv_ext_wasm::{Registration, WasmFunction, WasmHost};
use krishiv_functions::scalar::failed_execute;
use tokio::sync::Mutex;

use crate::wasm_udfs::Declared;

/// Memory and time of the module that removes types; it handles one function body.
const STRIP_MEMORY: usize = 128 << 20;
const STRIP_TIME: Duration = Duration::from_secs(30);

/// The setup payload of the function `declared` with `body`.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a type without a JavaScript form or a parameter that is not a
/// JavaScript name; `FAILED_EXECUTE_UDF` for TypeScript that does not parse.
pub(crate) async fn setup(
    host: &WasmHost,
    language: Language,
    declared: &Declared,
    body: &str,
) -> Result<Vec<u8>, KrishivError> {
    let Declared {
        name,
        params,
        result,
    } = declared;
    for (_, t) in params {
        check_argument(t)?;
    }
    check_argument(result)?;
    let names: Vec<&str> = params.iter().map(|(name, _)| name.as_str()).collect();
    let source = wrap(&names, body)?;
    let script = match language {
        Language::JavaScript => Script::from_javascript(source),
        Language::TypeScript => Script::from_stripped(name, &strip(host, name, source).await?)?,
    };
    script.payload(name, result)
}

/// The answer of the TypeScript module for `source`.
async fn strip(host: &WasmHost, name: &str, source: String) -> Result<String, KrishivError> {
    // Compiled once for the process, as the host is: compiling takes longer than any body.
    static MODULE: Mutex<Option<WasmFunction>> = Mutex::const_new(None);
    let module = {
        let mut module = MODULE.lock().await;
        match &*module {
            Some(loaded) => loaded.clone(),
            None => {
                let udf = Registration {
                    memory: STRIP_MEMORY,
                    batch_time: STRIP_TIME,
                    ..Registration::new(TYPESCRIPT_MODULE)
                };
                module.insert(host.load("typescript", &udf).await?).clone()
            }
        }
    };
    let failed = |reason: &str| failed_execute(name, "", "", reason);
    let source: ArrayRef = Arc::new(StringArray::from(vec![source]));
    let args =
        RecordBatch::try_from_iter([("source", source)]).map_err(|e| failed(&e.to_string()))?;
    let answer = host.call_once(name, &module, args, ArrowType::Utf8).await?;
    let answer = answer.as_string_opt::<i32>();
    match answer {
        Some(a) if a.len() == 1 && a.is_valid(0) => Ok(a.value(0).to_owned()),
        _ => Err(failed("the TypeScript module gave no answer")),
    }
}
