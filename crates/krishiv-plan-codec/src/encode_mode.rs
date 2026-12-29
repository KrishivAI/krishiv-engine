// SPDX-License-Identifier: Apache-2.0
//! The wire form of how the value of a `mode` is made in its call.

use arrow_schema::DataType;
use krishiv_exec::aggregate::{AggregateFunction, BuiltValue};

use crate::error::{CodecError, Result};
use crate::proto as pb;

/// The `mode_value` of `function`: set for a `ModeBuilt` only.
pub(crate) fn mode_value(
    function: &AggregateFunction,
    arg_type: &DataType,
) -> Result<Vec<pb::ModeValue>> {
    match function {
        // The planner makes a plain `Mode`, and the decoder refuses this.
        AggregateFunction::ModeBuilt {
            value: BuiltValue::Read,
        } => Err(CodecError::Unsupported(
            "a built mode of a value that is read".to_owned(),
        )),
        AggregateFunction::ModeBuilt { value } if !value.fits(arg_type) => Err(
            CodecError::Unsupported("a built mode value that its type cannot have".to_owned()),
        ),
        AggregateFunction::ModeBuilt { value } => {
            let mut nodes = Vec::new();
            wire(value, &mut nodes);
            Ok(nodes)
        }
        _ => Ok(Vec::new()),
    }
}

/// Appends `value` in preorder; `fits` above bounds how deep it nests.
fn wire(value: &BuiltValue, nodes: &mut Vec<pb::ModeValue>) {
    let (kind, parts) = match value {
        BuiltValue::Read => (pb::ModeValueKind::Read, &[][..]),
        BuiltValue::Literal => (pb::ModeValueKind::Literal, &[][..]),
        BuiltValue::Parts(parts) => (pb::ModeValueKind::Parts, &parts[..]),
    };
    nodes.push(pb::ModeValue {
        kind: kind as i32,
        // `fits` has matched them with the fields of an Arrow type.
        parts: u32::try_from(parts.len()).unwrap_or(u32::MAX),
    });
    for part in parts {
        wire(part, nodes);
    }
}
