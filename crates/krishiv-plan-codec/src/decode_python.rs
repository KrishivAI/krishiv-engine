// SPDX-License-Identifier: Apache-2.0
//! A Python relation node's UDF, frame sides and result from their wire form (kept out of `decode.rs`, which is at the
//! file-size cap).

use krishiv_exec::physical::{PythonFrameSide, PythonOutputColumn, PythonRelationPlan};
use krishiv_plan::PythonEvalType;

use crate::decode::{required, spark_type, usizes};
use crate::error::{Result, corrupt};
use crate::proto as pb;

/// A Python relation node's UDF, frame sides and declared result.
pub(crate) fn python_relation(p: &pb::PythonRelation) -> Result<PythonRelationPlan> {
    let u = required(&p.udf, "a Python relation UDF identity")?;
    if !u.arg_names.is_empty() {
        return Err(corrupt("a Python relation UDF with argument names"));
    }
    let udf = krishiv_plan::PythonUdfRef {
        name: u.name.clone(),
        version: u32::try_from(u.version)
            .map_err(|_| corrupt("a Python UDF version out of range"))?,
        eval_type: PythonEvalType::from_code(u.eval_type)
            .ok_or_else(|| corrupt("an unknown Python UDF eval type"))?,
        thread_safe: u.thread_safe,
        deterministic: p.deterministic,
    };
    let sides = p
        .sides
        .iter()
        .map(|s| {
            if s.names.len() != s.columns.len() || s.types.len() != s.columns.len() {
                return Err(corrupt("a Python frame side of uneven lengths"));
            }
            Ok(PythonFrameSide {
                columns: usizes(&s.columns)?,
                names: s.names.clone(),
                types: s.types.iter().map(spark_type).collect::<Result<_>>()?,
            })
        })
        .collect::<Result<_>>()?;
    let output = p
        .output
        .iter()
        .map(|c| {
            Ok(PythonOutputColumn {
                name: c.name.clone(),
                data_type: spark_type(required(&c.data_type, "a Python result type")?)?,
                nullable: c.nullable,
            })
        })
        .collect::<Result<_>>()?;
    Ok(PythonRelationPlan { udf, sides, output })
}
