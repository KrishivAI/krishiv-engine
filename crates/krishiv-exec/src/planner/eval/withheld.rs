// SPDX-License-Identifier: Apache-2.0
//! The expressions of an access policy (E14, design `0.3.3-E14-row-filters-masks.md` §3): an error
//! of a row filter or column mask names a value of a row the reader may not see, so the reader is
//! told `KRISHIV_INSUFFICIENT_PERMISSIONS` and the error itself goes to the audit log only.
//!
//! Only a whole compiled expression is wrapped, never its parts: a `try_*` call or a lazy branch
//! of the policy still sees the errors it handles.

use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::DataType as ArrowType;
use krishiv_common::error::{ErrorClass, KrishivError, KrishivInsufficientPermissions};
use krishiv_plan::Expr;
use krishiv_plan::analyzer::{Privilege, Securable};

use super::{Input, PhysExpr, Value, compile};
use crate::error::Result;

/// [`compile`] of a whole expression (an operator's, not an operand): what a policy's expression
/// raises, now or at run time, is withheld.
pub(crate) fn compile_root(e: &Expr, input: Input<'_>) -> Result<Arc<dyn PhysExpr>> {
    if !e.is_of_policy() {
        return compile(e, input);
    }
    let user = Arc::clone(&input.env.user);
    let inner = compile(e, input).map_err(|error| withhold(&user, error))?;
    Ok(Arc::new(Withheld { inner, user }))
}

/// What the reader is told of `error`. A cancellation and a lack of memory say nothing of a row
/// and decide how the query ends, so they pass.
pub(crate) fn withhold(user: &str, error: KrishivError) -> KrishivError {
    if matches!(
        error.error_class(),
        ErrorClass::OperationCanceled
            | ErrorClass::UnableToAcquireMemory
            | ErrorClass::KrishivQueryAbortedOutOfMemory
    ) {
        return error;
    }
    let principal = krishiv_common::names::quote_parts(&[user.to_owned()]);
    tracing::warn!(
        target: "krishiv::audit",
        principal = %principal,
        error_class = error.error_class().name(),
        error = %error,
        decision = "deny",
        "a read under a row filter or column mask raised an error"
    );
    KrishivInsufficientPermissions {
        principal,
        privilege: Privilege::Select.to_string(),
        // Not the table: the write guard of a filtered read names the same securable.
        securable: Securable::System("filtered_read".to_owned()).to_string(),
    }
    .into()
}

/// A policy's expression; its values are the inner expression's.
struct Withheld {
    inner: Arc<dyn PhysExpr>,
    user: Arc<str>,
}

impl fmt::Debug for Withheld {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<policy>")
    }
}

impl PhysExpr for Withheld {
    fn data_type(&self) -> &ArrowType {
        self.inner.data_type()
    }
    fn nullable(&self) -> bool {
        self.inner.nullable()
    }
    fn eval(&self, batch: &RecordBatch, partition: u32) -> Result<Value> {
        self.inner
            .eval(batch, partition)
            .map_err(|error| withhold(&self.user, error))
    }
    fn is_constant(&self) -> bool {
        self.inner.is_constant()
    }
    fn columns_read(&self) -> Option<&[bool]> {
        self.inner.columns_read()
    }
}
