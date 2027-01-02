// SPDX-License-Identifier: Apache-2.0
//! The calls of a [`PhysNode::AiEval`](super::PhysNode::AiEval) (design
//! `ai-async-call-impl.md` §3).

use std::sync::Arc;

use krishiv_plan::{AttrId, Expr, ExprNode, ai_call};
use krishiv_types::DataType;

use crate::error::{Result, internal};
use crate::planner::in_mode;

/// One call of an `AiEval`: what is asked, of which rows, and the attribute
/// of the column the answers go to.
#[derive(Debug, Clone, PartialEq)]
pub struct AiCallPlan {
    /// The call: a `FunctionId::Ai` function over expressions of the input.
    pub call: Arc<Expr>,
    /// The ANSI mode its arguments are evaluated in (`None`: the query's).
    pub ansi: Option<bool>,
    /// True on the rows that send a request (`None`: every row). The other
    /// rows evaluate no argument, so an argument cannot fail on them.
    pub guard: Option<Arc<Expr>>,
    /// The attribute of its output column.
    pub output: AttrId,
}

impl AiCallPlan {
    /// The arguments as the operator compiles them, each in the call's ANSI
    /// mode. The guard's conditions carry their own mode.
    ///
    /// # Errors
    /// `call` is not a model call, or an argument has no type.
    pub(crate) fn arguments(&self) -> Result<Vec<Arc<Expr>>> {
        let Some((_, f)) = ai_call(&self.call) else {
            return Err(internal("an AiEval call is not a model call".to_owned()));
        };
        f.args
            .iter()
            .map(|arg| {
                let data_type = match &arg.node {
                    ExprNode::Literal(l) => l.data_type().unwrap_or(DataType::Null),
                    _ => arg.resolved_type().ok_or_else(|| {
                        internal("a model call's argument has no type".to_owned())
                    })?,
                };
                Ok(in_mode(arg, self.ansi, &data_type))
            })
            .collect()
    }

    /// Everything the operator evaluates over its input: the guard, if there
    /// is one, then the arguments.
    ///
    /// # Errors
    /// As [`Self::arguments`].
    pub(crate) fn inputs(&self) -> Result<Vec<Arc<Expr>>> {
        let mut out: Vec<Arc<Expr>> = self.guard.iter().cloned().collect();
        out.extend(self.arguments()?);
        Ok(out)
    }
}
