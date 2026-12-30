// SPDX-License-Identifier: Apache-2.0
//! `ALTER PIPELINE name OWNER TO owner`.

use super::super::{PR, Parser};
use crate::ast::{AlterPipeline, Statement};
use crate::lexer::Sym;

impl Parser<'_> {
    /// `name OWNER TO [USER: | SERVICE:] owner`, after `ALTER PIPELINE`.
    pub(super) fn alter_pipeline(&mut self, start: usize) -> PR<Statement> {
        let mut name = self.word_or_string()?;
        while self.eat_sym(Sym::Dot) {
            name.push('.');
            name.push_str(&self.any_ident()?.value);
        }
        self.expect_kw("OWNER")?;
        self.expect_kw("TO")?;
        // `user` and `service` alone are names; with a colon they say the kind.
        let typed = self.any_kw_at(0, &["USER", "SERVICE"]) && self.sym_at(1, Sym::Colon);
        let service = typed && self.kw_at(0, "SERVICE");
        if typed {
            self.bump();
            self.bump();
        }
        let owner = self.word_or_string()?;
        let span = self.span_from(start);
        self.command_end()?;
        Ok(Statement::AlterPipeline(AlterPipeline {
            name,
            service,
            owner,
            span,
        }))
    }

    /// A non-empty identifier or string literal.
    fn word_or_string(&mut self) -> PR<String> {
        let word = match self.string_lit() {
            Some(s) => s,
            None => self.any_ident()?.value,
        };
        if word.is_empty() {
            return self.fail();
        }
        Ok(word)
    }
}
