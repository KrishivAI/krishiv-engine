// SPDX-License-Identifier: Apache-2.0
//! The hash functions' analysis signatures: `hash` and `xxhash64` take any
//! columns and are never NULL; the digests take `binary` (a string is cast
//! to it).

use krishiv_common::error::{DatatypeMismatchHashMapType, KrishivError};
use krishiv_types::DataType;

use super::defs::{Spec, exact, scalar, typed};
use crate::signature::{ArgType, CallTypes, Inputs};

/// Whether `t` is or holds a map, in an array, a map or a struct (Spark's
/// `hasMapType`).
fn has_map(t: &DataType) -> bool {
    match t {
        DataType::Map(_) => true,
        DataType::Array(a) => has_map(a.element_type()),
        DataType::Struct(s) => s.fields().iter().any(|f| has_map(f.data_type())),
        _ => false,
    }
}

/// Spark's `HashExpression.checkInputDataTypes`: the same maps may hash
/// differently, so an argument holding one is refused unless
/// `spark.sql.legacy.allowHashOnMapType` is set.
///
/// # Errors
/// `DATATYPE_MISMATCH.HASH_MAP_TYPE`.
fn check_no_map(name: &str, c: &CallTypes<'_>) -> Result<(), KrishivError> {
    if c.allow_hash_on_map() || !(0..c.args().len()).any(|i| c.data_type(i).is_some_and(has_map)) {
        return Ok(());
    }
    let args: Vec<String> = (0..c.args().len())
        .map(|i| c.sql(i).unwrap_or_default())
        .collect();
    Err(DatatypeMismatchHashMapType {
        sql_expr: format!("\"{name}({})\"", args.join(", ")),
        function_name: format!("`{name}`"),
    }
    .into())
}

fn hash(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    check_no_map("hash", c)?;
    Ok(ArgType::new(DataType::Integer, false))
}

fn xxhash64(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    check_no_map("xxhash64", c)?;
    Ok(ArgType::new(DataType::Long, false))
}

fn digest(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    typed(DataType::String, c)
}

fn crc32(c: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    typed(DataType::Long, c)
}

/// `sha2` is NULL for a bit length it does not know.
fn sha2(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(DataType::String, true))
}

fn hmac(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(DataType::Binary, true))
}

pub(super) fn specs() -> Vec<Spec> {
    let binary = Inputs::Expects(vec![exact(DataType::Binary)]);
    let mut out = scalar(&["hash"], &Inputs::Any, hash);
    out.extend(scalar(&["xxhash64"], &Inputs::Any, xxhash64));
    out.extend(scalar(&["md5", "sha", "sha1"], &binary, digest));
    out.extend(scalar(&["crc32"], &binary, crc32));
    // `hmac(key, message[, algorithm])` (Spark 4.3): binary keys and messages, a string algorithm; NULL on a
    // NULL argument.
    out.extend(scalar(
        &["hmac"],
        &Inputs::Expects(vec![
            exact(DataType::Binary),
            exact(DataType::Binary),
            exact(DataType::String),
        ]),
        hmac,
    ));
    out.extend(scalar(
        &["sha2"],
        &Inputs::Expects(vec![exact(DataType::Binary), exact(DataType::Integer)]),
        sha2,
    ));
    out
}
