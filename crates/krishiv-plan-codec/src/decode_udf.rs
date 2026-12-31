// SPDX-License-Identifier: Apache-2.0
//! A WebAssembly UDF's identity from its wire form (kept out of `decode.rs`,
//! which is at the file-size cap).

use krishiv_plan::FunctionId;

use crate::error::{Result, corrupt};
use crate::proto as pb;

/// The identity of a `LANGUAGE WASM` function a call names.
pub(crate) fn wasm(u: &pb::WasmUdfFunction) -> Result<FunctionId> {
    Ok(FunctionId::WasmUdf {
        name: u.name.clone(),
        version: u32::try_from(u.version)
            .map_err(|_| corrupt("a WebAssembly UDF version out of range"))?,
        digest: u.digest[..]
            .try_into()
            .map_err(|_| corrupt("a WebAssembly UDF digest that is not 32 bytes"))?,
    })
}
