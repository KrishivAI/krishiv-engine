// SPDX-License-Identifier: Apache-2.0
//! [`DefinitionHasher`]: the hash of what a part of a streaming query computes. A checkpoint
//! stores these hashes and a later release compares them, so the bytes written here are a stored
//! format: enum values are spelled out, never `Debug` text, and the tests pin values.

use std::collections::HashMap;

use krishiv_types::DataType;
use twox_hash::XxHash3_128;

use super::{Definition, Encoder};
use crate::{AttrId, Expr, ExprNode, ResolvedExpr};

/// A hash over tagged parts that two runs of one query agree on: attribute ids, output names and
/// nullability are no part of it, and a column stands for what it holds, not for its position.
///
/// Every part is written with its length or a fixed width, so two lists of parts never give the
/// same bytes. A Python function counts by its name and how it is called, not by its code.
#[derive(Debug)]
pub struct DefinitionHasher(Encoder);

impl DefinitionHasher {
    /// A hash of the kind `tag`.
    #[must_use]
    pub fn new(tag: &str) -> Self {
        let mut encoder = Encoder {
            semantic: true,
            fingerprint: true,
            definition: Some(Definition {
                columns: HashMap::new(),
                unknown: false,
            }),
            ..Encoder::default()
        };
        encoder.tag(tag);
        Self(encoder)
    }

    /// Adds a number.
    #[must_use]
    pub fn number(mut self, v: u64) -> Self {
        self.0.num(v);
        self
    }

    /// Adds bytes.
    #[must_use]
    pub fn bytes(mut self, v: &[u8]) -> Self {
        self.0.num(v.len() as u64);
        self.0.out.extend_from_slice(v);
        self
    }

    /// Adds another definition's hash.
    #[must_use]
    pub fn hash(mut self, v: u128) -> Self {
        self.0.out.extend_from_slice(&v.to_le_bytes());
        self
    }

    /// Adds a type, without its nullability.
    #[must_use]
    pub fn data_type(mut self, v: &DataType) -> Self {
        self.0.data_type(v);
        self
    }

    /// The hash.
    #[must_use]
    pub fn finish(self) -> u128 {
        XxHash3_128::oneshot(&self.0.out)
    }

    /// The hash of the bound expression `e`, whose input columns hold `columns`. A column alone,
    /// renamed or not, has the hash it holds. `None` when `e` reads a column that is not in
    /// `columns`.
    #[must_use]
    pub fn expr(e: &Expr, columns: &HashMap<AttrId, u128>) -> Option<u128> {
        let e = unaliased(e);
        if let ExprNode::Resolved(ResolvedExpr::Column(c)) = &e.node {
            return columns.get(&c.id).copied();
        }
        let mut hasher = Self::new("expr");
        if let Some(definition) = &mut hasher.0.definition {
            definition.columns = columns.iter().map(|(id, held)| (id.0, *held)).collect();
        }
        hasher.0.expr(e, 0);
        let unknown = (hasher.0.definition.as_ref()).is_some_and(|d| d.unknown);
        (!unknown).then(|| hasher.finish())
    }
}

/// `e` without the names around it.
pub(super) fn unaliased(mut e: &Expr) -> &Expr {
    while let ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) = &e.node {
        e = expr;
    }
    e
}
