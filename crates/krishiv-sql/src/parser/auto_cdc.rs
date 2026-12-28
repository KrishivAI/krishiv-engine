// SPDX-License-Identifier: Apache-2.0
//! `STREAM` reads: `STREAM t`, `STREAM(t)` and their `WATERMARK` clause.

use super::*;
use crate::ast::{StreamRelation, StreamWatermark};

/// The words a join starts with, and the words that may follow one of them before the joined table.
const JOIN_PREFIX: [&str; 9] = [
    "NATURAL", "INNER", "CROSS", "LEFT", "RIGHT", "FULL", "SEMI", "ANTI", "ASOF",
];
const AFTER_JOIN_PREFIX: [&str; 9] = [
    "JOIN", "OUTER", "INNER", "LEFT", "RIGHT", "FULL", "SEMI", "ANTI", "ASOF",
];

/// The words that, right after `STREAM`, say that `STREAM` is the name of a table: no relation starts with them there.
const AFTER_TABLE_STREAM: [&str; 15] = [
    "AS",
    "WHERE",
    "JOIN",
    "ON",
    "UNION",
    "EXCEPT",
    "INTERSECT",
    "MINUS",
    "HAVING",
    "LIMIT",
    "OFFSET",
    "WINDOW",
    "LATERAL",
    "SELECT",
    "INSERT",
];

impl Parser<'_> {
    /// `STREAM t`, `STREAM(t)` or `STREAM f(..)`; `None`, with nothing read, when the word is the name of a table or a
    /// table function.
    pub(super) fn stream_relation(&mut self) -> PR<Option<TableFactorKind>> {
        if !self.opts.stream_relations || !self.kw_at(0, "STREAM") {
            return Ok(None);
        }
        let parens = self.sym_at(1, Sym::LParen);
        if !parens && (!self.is_ident_at(1, true) || self.stream_is_a_table()) {
            return Ok(None);
        }
        let checkpoint = self.checkpoint();
        match self.stream_source(parens) {
            Ok(Some(relation)) => {
                self.commit(checkpoint);
                Ok(Some(TableFactorKind::Stream(Box::new(relation))))
            }
            Ok(None) => {
                self.restore(checkpoint);
                Ok(None)
            }
            // `STREAM(a, b)` calls a table function named `STREAM`.
            Err(Fail::Syntax) if parens => {
                self.restore(checkpoint);
                Ok(None)
            }
            Err(e) => {
                self.commit(checkpoint);
                Err(e)
            }
        }
    }

    /// Whether the word after `STREAM` continues a query over a table named `STREAM`.
    fn stream_is_a_table(&self) -> bool {
        self.any_kw_at(1, &AFTER_TABLE_STREAM)
            // `stream LEFT [OUTER] JOIN u`, `stream NATURAL LEFT JOIN u`, `stream CROSS JOIN u`.
            || (self.any_kw_at(1, &JOIN_PREFIX) && self.any_kw_at(2, &AFTER_JOIN_PREFIX))
            || (self.any_kw_at(1, &["ORDER", "GROUP", "CLUSTER", "DISTRIBUTE", "SORT"])
                && self.kw_at(2, "BY"))
            || (self.any_kw_at(
                1,
                &["VERSION", "TIMESTAMP", "SYSTEM_VERSION", "SYSTEM_TIME"],
            ) && self.kw_at(2, "AS")
                && self.kw_at(3, "OF"))
            || (self.any_kw_at(1, &["PIVOT", "UNPIVOT", "TABLESAMPLE", "USING"])
                && self.sym_at(2, Sym::LParen))
    }

    /// The relation after `STREAM`. `None` when it is a table function and the version has no streams of them.
    fn stream_source(&mut self, parens: bool) -> PR<Option<StreamRelation>> {
        self.bump();
        if parens {
            self.bump();
        }
        let start = self.start();
        let name = self.ddl_name()?;
        let (mut kind, call) = if self.sym_at(0, Sym::LParen) {
            if !self.opts.qualified_temp_functions {
                return Ok(None);
            }
            (self.table_function_call(name)?, true)
        } else {
            let (temporal, options) = (None, Vec::new());
            let kind = match name {
                DdlName::Parts(name) => TableFactorKind::Table {
                    name,
                    temporal,
                    options,
                },
                DdlName::Dynamic(name) => TableFactorKind::DynamicTable {
                    name,
                    temporal,
                    options,
                },
            };
            (kind, false)
        };
        let span = self.span_from(start);
        if parens {
            self.expect_sym(Sym::RParen)?;
        }
        if !call {
            let read = self.table_options()?;
            if let TableFactorKind::Table { options, .. }
            | TableFactorKind::DynamicTable { options, .. } = &mut kind
            {
                *options = read;
            }
        }
        let watermark = self.stream_watermark()?;
        let relation = TableFactor {
            kind,
            sample: None,
            alias: None,
            span,
        };
        Ok(Some(StreamRelation {
            relation,
            watermark,
        }))
    }

    /// `WATERMARK expr [AS name] DELAY OF interval`; without the rest, `WATERMARK` is the alias of the relation.
    fn stream_watermark(&mut self) -> PR<Option<StreamWatermark>> {
        if !self.kw_at(0, "WATERMARK") {
            return Ok(None);
        }
        let checkpoint = self.checkpoint();
        match self.watermark_clause() {
            Ok(watermark) => {
                self.commit(checkpoint);
                Ok(Some(watermark))
            }
            Err(Fail::Syntax) => {
                self.restore(checkpoint);
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    fn watermark_clause(&mut self) -> PR<StreamWatermark> {
        let start = self.start();
        self.bump();
        let expr = self.expr()?;
        let name = if self.eat_kw("AS") {
            Some(self.any_ident()?)
        } else {
            None
        };
        self.expect_kw("DELAY")?;
        self.expect_kw("OF")?;
        let delay = self.expr()?;
        Ok(StreamWatermark {
            expr,
            name,
            delay,
            span: self.span_from(start),
        })
    }

    /// The call of a table function, from its `(`.
    pub(super) fn table_function_call(&mut self, name: DdlName) -> PR<TableFactorKind> {
        self.bump();
        let args = self.function_args(true)?;
        self.expect_sym(Sym::RParen)?;
        let (name, dynamic_name) = match name {
            DdlName::Parts(name) => (name, None),
            DdlName::Dynamic(d) => {
                let word = Span::new(d.span.start, d.span.start + "IDENTIFIER".len());
                (self.identifier_word(word), Some(d))
            }
        };
        let builtin =
            dynamic_name.is_none() && self.opts.qualified_temp_functions && name.names_builtin();
        Ok(TableFactorKind::TableFunction {
            name,
            dynamic_name,
            args,
            builtin,
        })
    }
}
