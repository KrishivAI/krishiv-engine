// SPDX-License-Identifier: Apache-2.0
//! The canonical encoding of a function's identity.

use krishiv_common::secret::{OptionValue, SecretUrl};

use super::Encoder;
use crate::{AiCall, FunctionId};

/// The tag of a model call's identity: neither a WebAssembly nor a Python UDF key has it.
const AI_TAG: u32 = u32::MAX - 2;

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
                arg_names,
                ..
            } => {
                // A tag no Rust UDF key has, so the two never share a key.
                self.u32(u32::MAX);
                self.u32(*version);
                self.u32(eval_type.code().unsigned_abs());
                self.u32(u32::from(*thread_safe));
                // Only a call by name writes names: a positional call keeps
                // the key it had. The tag is no argument count, which is what
                // follows a positional call.
                if !arg_names.is_empty() {
                    self.u32(u32::MAX);
                    self.len(arg_names.len());
                    for name in arg_names {
                        self.bool(name.is_some());
                        self.str(name.as_deref().unwrap_or_default());
                    }
                }
            }
            FunctionId::WasmUdf {
                version, digest, ..
            } => {
                // A tag neither a Rust nor a Python UDF key has.
                self.u32(u32::MAX - 1);
                self.u32(*version);
                self.bytes(digest);
            }
            FunctionId::Ai(call) => {
                self.u32(AI_TAG);
                self.ai_call(call);
            }
            FunctionId::Builtin(_) | FunctionId::Registry { .. } => {}
        }
    }

    /// What a model call asks for besides its name, which says the function and the `try_` form.
    fn ai_call(&mut self, call: &AiCall) {
        self.u32(call.template_version);
        self.call_text(&call.model);
        self.bool(call.response_format.is_some());
        if let Some(format) = &call.response_format {
            self.call_text(format);
        }
        self.len(call.options.len());
        for (key, value) in &call.options {
            self.call_text(key);
            self.option_value(&crate::ai::call_option_value(key, value));
        }
    }

    /// A text of a model call: the credentials of a URL enter as keyed fingerprints, as in a
    /// string literal.
    fn call_text(&mut self, s: &str) {
        self.option_value(
            &SecretUrl::parse(s).map_or_else(|| OptionValue::Plain(s.to_owned()), OptionValue::Url),
        );
    }
}
