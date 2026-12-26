// SPDX-License-Identifier: Apache-2.0
//! A function's identity in the canonical encoding.

use super::Encoder;
use crate::FunctionId;

/// The tag of a Python UDF's identity: no native UDF version reaches it.
const PYTHON_TAG: u32 = u32::MAX;
/// The tag of a model call's identity.
const AI_TAG: u32 = u32::MAX - 1;

impl Encoder<'_, '_> {
    /// A function's identity in a key: its canonical name, never a registry
    /// id (see `FunctionId`), and for a UDF its version, so a re-registered
    /// UDF never shares a key with the version it replaced. Kept out of line
    /// so the recursive expression encoder's frame stays small.
    #[inline(never)]
    pub(super) fn function_id(&mut self, id: &FunctionId) {
        self.str(id.name());
        match id {
            FunctionId::Udf { version, .. } => self.u32(*version),
            FunctionId::PythonUdf {
                version,
                eval_type,
                thread_safe,
                ..
            } => {
                // A tag no Rust UDF key has, so the two never share a key.
                self.u32(PYTHON_TAG);
                self.u32(*version);
                self.u32(eval_type.code().unsigned_abs());
                self.u32(u32::from(*thread_safe));
            }
            FunctionId::Ai(call) => {
                self.u32(AI_TAG);
                self.str(&call.identity());
            }
            FunctionId::Builtin(_) | FunctionId::Registry { .. } => {}
        }
    }
}
