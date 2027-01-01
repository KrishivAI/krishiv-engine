// SPDX-License-Identifier: Apache-2.0
//! `STREAM` reads and the `AUTO CDC` parameters of `CREATE FLOW` and `CREATE STREAMING TABLE`.
//!
//! The behaviour is recorded from Spark's own parser by `tests/scripts/gen_auto_cdc_parser_goldens.py`.

use super::*;
use crate::ast::{
    AutoCdc, AutoCdcInto, ColumnSelection, FunctionArg, StreamRelation, StreamWatermark,
};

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

    /// The `)` of a table function's call, with the `extra input` hint Spark gives a token in the
    /// way. `STREAM(name x)` and `STREAM(f(1) x)` have none: they may be a `STREAM` read as well.
    fn close_table_function(&mut self, name: &DdlName, args: &[FunctionArg]) -> PR<()> {
        if let ([arg], DdlName::Parts(name)) = (args, name)
            && self.opts.stream_relations
            && arg.name.is_none()
            && matches!(
                arg.expr.kind,
                ExprKind::Column(_) | ExprKind::Function { .. }
            )
            && let [word] = name.parts.as_slice()
            && !word.quoted
            && word.value.eq_ignore_ascii_case("STREAM")
        {
            return self.expect_sym(Sym::RParen);
        }
        let how = if args.len() >= 2 || (args.len() == 1 && self.sym_at(1, Sym::Comma)) {
            Close::Extra
        } else {
            Close::Drop
        };
        self.expect_closing(Sym::RParen, how)
    }

    /// The call of a table function, from its `(`.
    pub(super) fn table_function_call(&mut self, name: DdlName) -> PR<TableFactorKind> {
        self.bump();
        let args = self.function_args(true)?;
        self.close_table_function(&name, &args)?;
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

    /// `AUTO CDC INTO target <parameters>`, the body of a flow.
    pub(super) fn auto_cdc_into(&mut self) -> PR<AutoCdcInto> {
        self.expect_kw("AUTO")?;
        self.expect_kw("CDC")?;
        self.expect_kw_or_missing("INTO", "'INTO'", true)?;
        let target = self.ddl_name()?;
        let params = self.auto_cdc_params()?;
        Ok(AutoCdcInto { target, params })
    }

    /// `FLOW AUTO CDC <parameters>`, the tail of `CREATE STREAMING TABLE`.
    pub(super) fn auto_cdc_tail(&mut self) -> PR<AutoCdc> {
        self.expect_kw("FLOW")?;
        self.expect_kw("AUTO")?;
        self.expect_kw("CDC")?;
        self.auto_cdc_params()
    }

    /// `FROM source KEYS (..)`, then the other clauses in any order.
    fn auto_cdc_params(&mut self) -> PR<AutoCdc> {
        let start = self.start();
        self.expect_kw_or_missing("FROM", "'FROM'", true)?;
        let outer = std::mem::replace(&mut self.cdc_source, true);
        let source = self.table_factor();
        self.cdc_source = outer;
        let source = source?;
        let keys = self.auto_cdc_keys()?;
        let (mut delete_when, mut sequence_by, mut scd_type) = (None, None, None);
        let (mut columns, mut track_history) = (None, None);
        let mut duplicate_clause = None;
        loop {
            let repeated = if self.eat_kw("APPLY") {
                self.expect_kw("AS")?;
                self.expect_kw("DELETE")?;
                self.expect_kw("WHEN")?;
                let old = delete_when.replace(self.expr()?);
                old.is_some().then_some("APPLY AS DELETE WHEN")
            } else if self.eat_kw("SEQUENCE") {
                self.expect_kw("BY")?;
                let old = sequence_by.replace(self.expr()?);
                old.is_some().then_some("SEQUENCE BY")
            } else if self.eat_kw("COLUMNS") {
                let old = columns.replace(self.column_selection()?);
                old.is_some().then_some("COLUMNS")
            } else if self.eat_kw("STORED") {
                self.expect_kw("AS")?;
                self.expect_kw("SCD")?;
                self.expect_kw("TYPE")?;
                let old = scd_type.replace(self.integer_text()?);
                old.is_some().then_some("STORED AS SCD TYPE")
            } else if self.eat_kw("TRACK") {
                self.expect_kw("HISTORY")?;
                self.expect_kw("ON")?;
                let old = track_history.replace(self.column_selection()?);
                old.is_some().then_some("TRACK HISTORY ON")
            } else {
                break;
            };
            duplicate_clause = duplicate_clause.or(repeated);
        }
        Ok(AutoCdc {
            source,
            keys,
            delete_when,
            sequence_by,
            columns,
            scd_type,
            track_history,
            duplicate_clause,
            span: self.span_from(start),
        })
    }

    /// `KEYS (a, b)`. Without a list of names after it, Spark reads `KEYS` as the alias of the source.
    fn auto_cdc_keys(&mut self) -> PR<Vec<Ident>> {
        if !self.kw_at(0, "KEYS") {
            return self.fail();
        }
        let checkpoint = self.checkpoint();
        self.bump();
        match self.ident_list() {
            Ok(keys) => {
                self.commit(checkpoint);
                Ok(keys)
            }
            Err(Fail::Syntax) => {
                self.restore(checkpoint);
                self.bump();
                if self.sym_at(0, Sym::LParen) {
                    self.missing = Some((self.pos, "'KEYS'"));
                }
                self.fail()
            }
            Err(e) => Err(e),
        }
    }

    /// `(a, b)` or `* EXCEPT (a, b)`.
    fn column_selection(&mut self) -> PR<ColumnSelection> {
        if self.eat_sym(Sym::Star) {
            self.expect_kw("EXCEPT")?;
            return Ok(ColumnSelection::Except(self.ident_list()?));
        }
        Ok(ColumnSelection::Only(self.ident_list()?))
    }
}
