// SPDX-License-Identifier: Apache-2.0
//! Validation of `STREAM` relations.

use super::*;
use crate::ast::StreamRelation;

impl Checker<'_> {
    pub(super) fn stream_relation(&self, stream: &StreamRelation) -> R {
        self.factor_kind(&stream.relation)?;
        if let Some(w) = &stream.watermark {
            self.expr(&w.expr)?;
            self.expr(&w.delay)?;
        }
        Ok(())
    }
}
