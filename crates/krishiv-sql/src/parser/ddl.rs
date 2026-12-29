// SPDX-License-Identifier: Apache-2.0
//! Command statement parsers: `ALTER`, `SHOW`, `DESCRIBE`, `INSERT`,
//! `DELETE`, `UPDATE`, `MERGE`, `TRUNCATE`, `CACHE`, `REFRESH`, `ANALYZE`,
//! `MSCK`/`REPAIR`, `ADD`/`LIST`, and the `CREATE`/`DROP VIEW` shapes the
//! legacy temporary-view parsers cannot express.
//!
//! Parsing only: every tree here is syntax (names resolved and literals
//! checked in [`crate::validate`], like the rest); there is no lowering
//! for these statements.
//! Errors Spark raises while parsing (`PARSE_SYNTAX_ERROR`, the
//! `DESCRIBE` classes, `_LEGACY_ERROR_TEMP_0035`, ...) are raised here or
//! in validation with Spark's class and SQLSTATE.

use super::metric_view::ViewHead;
use super::{Close, Fail, PR, Parser};
use crate::ast::{
    AddResource, AlterColumnAction, AlterNamespace, AlterNamespaceAction, AlterPipeline,
    AlterTable, AlterTableAction, AlterView, AlterViewAction, Analyze, AnalyzeColumns,
    AnalyzeTables, Cache, CacheKind, Call, ChangeColumnAction, ColumnDef, ColumnName,
    CreatePermanentView, DdlName, Delete, Describe, DescribeKind, DescribeMode, DirectoryFormat,
    DropPermanentView, FunctionScope, Ident, Insert, InsertClause, InsertDirectory, ListResource,
    LoadData, Merge, MergeAction, MergeClause, MergeInsert, MergeMatched, MergeSource,
    NamespaceKind, NumKind, PartitionSpec, PartitionSpecPart, PartitionWithLocation,
    PermanentViewColumn, Query, RefDef, RefMode, Refresh, RefreshKind, Relation, RelationExt,
    Repair, RepairAction, ResourceType, SchemaBinding, SchemaBindingClause, SetExprKind, Show,
    ShowKind, ShowPattern, Span, SqlSecurity, Statement, TableAlias, Truncate, Update,
    UpdateAssignment,
};
use krishiv_common::error::{
    LegacyErrorTemp0035, LegacyErrorTemp0064, MergeInsertValueCountMismatch, MergeWithoutWhen,
};

use crate::error::{self, ParseError};
use crate::lexer::{Sym, TokenKind};

impl<'s> Parser<'s> {
    /// An `ALTER`, `SHOW`, `DESCRIBE`, `INSERT`, `DELETE`, `UPDATE`,
    /// `MERGE`, `TRUNCATE`, `CACHE`, `UNCACHE`, `CLEAR`, `REFRESH`,
    /// `ANALYZE`, `MSCK`, `REPAIR`, `ADD` or `LIST` statement.
    pub(crate) fn command_statement(&mut self) -> PR<Statement> {
        if self.kw_at(0, "ALTER") {
            self.alter_command()
        } else if self.kw_at(0, "COMMENT") {
            self.comment_on_command()
        } else if self.kw_at(0, "SHOW") {
            self.show_command()
        } else if self.kw_at(0, "DESC") || self.kw_at(0, "DESCRIBE") {
            self.describe_command()
        } else if self.kw_at(0, "INSERT") {
            self.insert_command()
        } else if self.kw_at(0, "LOAD") {
            self.load_data_command()
        } else if self.kw_at(0, "DELETE") {
            self.delete_command()
        } else if self.kw_at(0, "UPDATE") {
            self.update_command()
        } else if self.kw_at(0, "MERGE") {
            self.merge_command()
        } else if self.kw_at(0, "TRUNCATE") {
            self.truncate_command()
        } else if self.any_kw_at(0, &["CACHE", "UNCACHE", "CLEAR"]) {
            self.cache_command()
        } else if self.kw_at(0, "REFRESH") {
            self.refresh_command()
        } else if self.kw_at(0, "CALL") {
            self.call_command()
        } else if self.kw_at(0, "ANALYZE") {
            self.analyze_command()
        } else if self.kw_at(0, "MSCK") || self.kw_at(0, "REPAIR") {
            self.repair_command()
        } else if self.kw_at(0, "ADD") || self.kw_at(0, "LIST") {
            self.resource_command()
        } else {
            self.fail()
        }
    }

    /// `IF NOT EXISTS`, if written.
    fn eat_if_not_exists(&mut self) -> bool {
        if self.kw_at(0, "IF") && self.kw_at(1, "NOT") && self.kw_at(2, "EXISTS") {
            self.pos += 3;
            true
        } else {
            false
        }
    }

    /// `IF EXISTS`, if written.
    fn eat_if_exists(&mut self) -> bool {
        if self.kw_at(0, "IF") && self.kw_at(1, "EXISTS") {
            self.pos += 2;
            true
        } else {
            false
        }
    }

    /// Whether a query starts here (`SELECT`, `WITH`, `VALUES`, `FROM` or a
    /// parenthesized query).
    fn query_starts(&self) -> bool {
        self.any_kw_at(0, &["SELECT", "WITH", "VALUES", "FROM"])
            || (self.sym_at(0, Sym::LParen) && self.query_follows(1))
    }

    /// A rename target: a table name, except that the legacy identifier
    /// mode rejects a computed name there (Spark reports the `(`), as it
    /// does for column names.
    fn rename_target(&mut self) -> PR<DdlName> {
        if self.opts.legacy_identifier_clause {
            self.table_name().map(DdlName::Parts)
        } else {
            self.ddl_name()
        }
    }

    /// `kw`, or a syntax error here with ANTLR's "missing" hint when the
    /// token here could follow it (`follows`).
    pub(super) fn expect_kw_or_missing(
        &mut self,
        kw: &'static str,
        display: &'static str,
        follows: bool,
    ) -> PR<()> {
        if self.eat_kw(kw) {
            return Ok(());
        }
        if follows {
            self.missing = Some((self.pos, display));
        }
        self.fail()
    }

    /// Whether a name starts here (the token after a missing keyword that
    /// a name follows).
    fn name_here(&self) -> bool {
        matches!(self.kind(0), Some(TokenKind::Word | TokenKind::QuotedIdent))
    }

    /// `[AS] alias`: any identifier but `terminator` (`UPDATE t x SET ...`
    /// names `x`, while `UPDATE t SET ...` has no alias).
    fn stmt_alias(&mut self, terminator: &str) -> PR<Option<crate::ast::Ident>> {
        if self.eat_kw("AS") {
            return self.any_ident().map(Some);
        }
        // Spark's `tableAlias` takes any identifier but the clause keyword
        // that follows (`UPDATE t c1 = 2` names `t` `c1`, then wants
        // `SET`).
        if self.is_ident_at(0, true)
            && !self.kw_at(0, terminator)
            && !(self.kw_at(0, "WITH") && self.sym_at(1, Sym::LParen))
        {
            return self.any_ident().map(Some);
        }
        Ok(None)
    }

    /// `PARTITION (key [= value], ...)` with the `PARTITION` keyword.
    fn partition_spec(&mut self) -> PR<PartitionSpec> {
        let start = self.start();
        self.expect_kw("PARTITION")?;
        let spec = self.partition_spec_body(start)?;
        Ok(spec)
    }

    /// `(key [= value], ...)` after `PARTITION`.
    fn partition_spec_body(&mut self, start: usize) -> PR<PartitionSpec> {
        self.expect_sym(Sym::LParen)?;
        let parts = self.comma_sep(|p| {
            let start = p.start();
            let key = p.name_part(true)?;
            // `partitionVal: identifier (EQ constant)? | identifier EQ DEFAULT`.
            let value = if p.eat_sym(Sym::Eq) {
                Some(p.constant_or_default()?)
            } else {
                None
            };
            Ok(PartitionSpecPart {
                key,
                value,
                span: p.span_from(start),
            })
        })?;
        self.expect_closing(Sym::RParen, Close::List(parts.len()))?;
        Ok(PartitionSpec {
            parts,
            span: self.span_from(start),
        })
    }

    // ---- COMMENT ON ---------------------------------------------------

    /// `COMMENT ON TABLE|SCHEMA name IS 'comment' | NULL`, an `ALTER` that sets the comment.
    fn comment_on_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            p.expect_kw("COMMENT")?;
            p.expect_kw("ON")?;
            if p.any_kw_at(0, &["DATABASE", "SCHEMA", "NAMESPACE"]) {
                let kind = p.namespace_kind()?;
                let name = p.ddl_name()?;
                p.expect_kw("IS")?;
                let comment = p.comment_value()?;
                let span = p.span_from(start);
                p.command_end()?;
                return Ok(Statement::AlterNamespace(AlterNamespace {
                    kind,
                    name,
                    action: AlterNamespaceAction::SetComment(comment),
                    span,
                }));
            }
            if p.eat_kw("COLUMN") {
                // `COMMENT ON COLUMN table.column IS ...` (Spark 4.3): the last part is the column.
                let written = p.ddl_name()?;
                let name_span = written.span();
                let DdlName::Parts(mut parts) = written else {
                    return p.fail();
                };
                if parts.parts.len() < 2 {
                    return Self::fatal(error::comment_on_column_incorrect_identifier(name_span));
                }
                let Some(column) = parts.parts.pop() else {
                    return p.fail();
                };
                if let Some(last) = parts.parts.last() {
                    parts.span.end = last.span.end;
                }
                p.expect_kw("IS")?;
                // `IS NULL` removes the comment; `IS ''` sets the empty one.
                let comment = p.comment_value()?;
                let span = p.span_from(start);
                p.command_end()?;
                return Ok(Statement::AlterTable(Box::new(AlterTable {
                    table: DdlName::Parts(parts),
                    action: AlterTableAction::CommentOnColumns {
                        columns: vec![(ColumnName::Ident(column), comment)],
                        list_form: false,
                    },
                    span,
                })));
            }
            p.expect_kw("TABLE")?;
            let table = p.ddl_name()?;
            if p.eat_kw("COLUMN") {
                // `COMMENT ON TABLE t COLUMN (c1 IS 'x', c2 IS NULL, ...)` (Spark 4.3).
                let columns = p.paren_list(|p| {
                    let column = p.column_name()?;
                    p.expect_kw("IS")?;
                    Ok((column, p.comment_value()?))
                })?;
                let span = p.span_from(start);
                p.command_end()?;
                return Ok(Statement::AlterTable(Box::new(AlterTable {
                    table,
                    action: AlterTableAction::CommentOnColumns {
                        columns,
                        list_form: true,
                    },
                    span,
                })));
            }
            p.expect_kw("IS")?;
            let comment = p.comment_value()?;
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::AlterTable(Box::new(AlterTable {
                table,
                action: AlterTableAction::SetComment(comment),
                span,
            })))
        })
    }

    /// The value of `COMMENT ON ... IS`: a string, or `NULL` for none.
    fn comment_value(&mut self) -> PR<Option<String>> {
        if self.eat_kw("NULL") {
            Ok(None)
        } else {
            Ok(Some(self.string_after()?))
        }
    }

    // ---- ALTER --------------------------------------------------------

    /// `ALTER TABLE ...`, `ALTER VIEW ...` or `ALTER
    /// DATABASE|SCHEMA|NAMESPACE ...`.
    fn alter_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            p.expect_kw("ALTER")?;
            if p.kw_at(0, "TABLE") {
                p.bump();
                let table = p.ddl_name()?;
                let action = p.alter_table_action(start)?;
                let span = p.span_from(start);
                p.command_end()?;
                Ok(Statement::AlterTable(Box::new(AlterTable {
                    table,
                    action,
                    span,
                })))
            } else if p.kw_at(0, "VIEW") {
                p.bump();
                let name = p.ddl_name()?;
                let action = p.alter_view_action()?;
                let span = p.span_from(start);
                p.command_end()?;
                Ok(Statement::AlterView(Box::new(AlterView {
                    name,
                    action,
                    span,
                })))
            } else if p.any_kw_at(0, &["DATABASE", "SCHEMA", "NAMESPACE"]) {
                let kind = p.namespace_kind()?;
                let name = p.ddl_name()?;
                let action = p.alter_namespace_action()?;
                let span = p.span_from(start);
                p.command_end()?;
                Ok(Statement::AlterNamespace(AlterNamespace {
                    kind,
                    name,
                    action,
                    span,
                }))
            } else if p.kw_at(0, "PIPELINE") {
                p.bump();
                p.alter_pipeline(start)
            } else {
                p.fail()
            }
        })
    }

    /// `name OWNER TO [USER: | SERVICE:] owner`, after `ALTER PIPELINE`.
    fn alter_pipeline(&mut self, start: usize) -> PR<Statement> {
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

    /// The action of an `ALTER TABLE`, after the table name
    /// (`statement_start` is the statement's start, where Spark reports a
    /// bare `CHANGE`).
    fn alter_table_action(&mut self, statement_start: usize) -> PR<AlterTableAction> {
        let start = self.start();
        if self.eat_kw("ADD") {
            // `ADD [COLUMN|COLUMNS] ...` or `ADD [IF NOT EXISTS]
            // PARTITION ...`.
            if self.eat_kw("COLUMN") || self.eat_kw("COLUMNS") {
                return self.alter_add_columns();
            }
            if self.at_constraint() {
                return self.table_constraint().map(AlterTableAction::AddConstraint);
            }
            let if_not_exists = self.eat_if_not_exists();
            let mut parts = Vec::new();
            loop {
                let start = self.start();
                self.expect_kw("PARTITION")?;
                let spec = self.partition_spec_body(start)?;
                let location = if self.eat_kw("LOCATION") {
                    Some(self.string_after()?)
                } else {
                    None
                };
                parts.push(PartitionWithLocation {
                    spec,
                    location,
                    span: self.span_from(start),
                });
                if !self.kw_at(0, "PARTITION") {
                    break;
                }
            }
            return Ok(AlterTableAction::AddPartition {
                if_not_exists,
                parts,
                span: self.span_from(start),
            });
        }
        if self.kw_at(0, "CLUSTER") && self.kw_at(1, "BY") {
            self.pos += 2;
            if self.eat_kw("NONE") {
                return Ok(AlterTableAction::ClusterBy(Vec::new()));
            }
            return Ok(AlterTableAction::ClusterBy(
                self.paren_list(Self::column_path)?,
            ));
        }
        if self.kw_at(0, "CREATE") || self.kw_at(0, "REPLACE") {
            return self.alter_create_ref(start);
        }
        if (self.kw_at(0, "DROP")) && (self.kw_at(1, "BRANCH") || self.kw_at(1, "TAG")) {
            self.pos += 1;
            let tag = self.eat_kw("TAG");
            if !tag {
                self.expect_kw("BRANCH")?;
            }
            let if_exists = self.eat_if_exists();
            let name = self.ident()?;
            return Ok(AlterTableAction::DropRef {
                tag,
                name,
                if_exists,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("DROP") {
            // `DROP [COLUMN|COLUMNS] ...` or `DROP [IF EXISTS] PARTITION
            // ..., PARTITION ... [PURGE]`.
            if self.eat_kw("COLUMN") || self.eat_kw("COLUMNS") {
                return self.alter_drop_columns();
            }
            if self.opts.table_constraints && self.eat_kw("CONSTRAINT") {
                let if_exists = self.eat_if_exists();
                let name = self.name_part(true)?;
                // No constraint depends on another here, so both words mean the same.
                let _ = self.eat_kw("RESTRICT") || self.eat_kw("CASCADE");
                return Ok(AlterTableAction::DropConstraint {
                    name,
                    if_exists,
                    span: self.span_from(start),
                });
            }
            let if_exists = self.eat_if_exists();
            let specs = self.comma_sep(Self::partition_spec)?;
            let purge = self.eat_kw("PURGE");
            return Ok(AlterTableAction::DropPartition {
                if_exists,
                specs,
                purge,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("RENAME") {
            // `RENAME TO name` or `RENAME COLUMN from TO to` (`COLUMN` is
            // required, as in Spark's grammar).
            if self.eat_kw("TO") {
                return Ok(AlterTableAction::RenameTo {
                    name: self.rename_target()?,
                    span: self.span_from(start),
                });
            }
            self.expect_kw("COLUMN")?;
            let from = self.column_path()?;
            self.expect_kw("TO")?;
            let to = self.column_name()?;
            return Ok(AlterTableAction::RenameColumn {
                from,
                to,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("CHANGE") {
            // `CHANGE [COLUMN] name ...`: a bare name is
            // `_LEGACY_ERROR_TEMP_0035`, as in Spark.
            self.eat_kw("COLUMN");
            let name = self.column_path()?;
            if self.eat_kw("TYPE") {
                let data_type = self.data_type()?;
                return Ok(AlterTableAction::ChangeColumn {
                    name,
                    action: ChangeColumnAction::Type(data_type),
                    span: self.span_from(start),
                });
            }
            if self.eat_kw("COMMENT") {
                let comment = self.string_after()?;
                return Ok(AlterTableAction::ChangeColumn {
                    name,
                    action: ChangeColumnAction::Comment(comment),
                    span: self.span_from(start),
                });
            }
            if self.eat_kw("FIRST") {
                return Ok(AlterTableAction::ChangeColumn {
                    name,
                    action: ChangeColumnAction::First,
                    span: self.span_from(start),
                });
            }
            if self.eat_kw("AFTER") {
                let column = self.column_name()?;
                return Ok(AlterTableAction::ChangeColumn {
                    name,
                    action: ChangeColumnAction::After(column),
                    span: self.span_from(start),
                });
            }
            if self.kw_at(0, "SET") && self.kw_at(1, "NOT") && self.kw_at(2, "NULL") {
                self.pos += 3;
                return Ok(AlterTableAction::ChangeColumn {
                    name,
                    action: ChangeColumnAction::SetNotNull,
                    span: self.span_from(start),
                });
            }
            if self.kw_at(0, "DROP") && self.kw_at(1, "NOT") && self.kw_at(2, "NULL") {
                self.pos += 3;
                return Ok(AlterTableAction::ChangeColumn {
                    name,
                    action: ChangeColumnAction::DropNotNull,
                    span: self.span_from(start),
                });
            }
            return Self::fatal(error::legacy_error_temp_0035(
                "ALTER TABLE table CHANGE COLUMN requires a TYPE, a SET/DROP, a COMMENT, or a FIRST/AFTER"
                    .to_owned(),
                self.span_from(statement_start),
            ));
        }
        if self.eat_kw("ALTER") {
            // `ALTER [COLUMN] name ...`.
            self.eat_kw("COLUMN");
            let name = self.column_path()?;
            if self.eat_kw("COMMENT") {
                let comment = self.string_after()?;
                return Ok(AlterTableAction::AlterColumn {
                    name,
                    action: AlterColumnAction::Comment(comment),
                    span: self.span_from(start),
                });
            }
            if self.kw_at(0, "SET") && self.kw_at(1, "NOT") && self.kw_at(2, "NULL") {
                self.pos += 3;
                return Ok(AlterTableAction::AlterColumn {
                    name,
                    action: AlterColumnAction::SetNotNull,
                    span: self.span_from(start),
                });
            }
            if self.kw_at(0, "DROP") && self.kw_at(1, "NOT") && self.kw_at(2, "NULL") {
                self.pos += 3;
                return Ok(AlterTableAction::AlterColumn {
                    name,
                    action: AlterColumnAction::DropNotNull,
                    span: self.span_from(start),
                });
            }
            if self.kw_at(0, "SET") && self.kw_at(1, "DEFAULT") {
                self.pos += 2;
                let default = self.expr()?;
                return Ok(AlterTableAction::AlterColumn {
                    name,
                    action: AlterColumnAction::SetDefault(default),
                    span: self.span_from(start),
                });
            }
            if self.kw_at(0, "DROP") && self.kw_at(1, "DEFAULT") {
                self.pos += 2;
                return Ok(AlterTableAction::AlterColumn {
                    name,
                    action: AlterColumnAction::DropDefault,
                    span: self.span_from(start),
                });
            }
            return self.fail();
        }
        if self.eat_kw("SET") {
            if self.eat_kw("TBLPROPERTIES") {
                return Ok(AlterTableAction::SetTblProperties(
                    self.property_list(false)?,
                ));
            }
            if self.eat_kw("SERDEPROPERTIES") {
                return Ok(AlterTableAction::SetSerdeProperties(
                    self.property_list(false)?,
                ));
            }
            if self.eat_kw("LOCATION") {
                return Ok(AlterTableAction::SetLocation(self.string_after()?));
            }
            return self.fail();
        }
        if self.eat_kw("UNSET") {
            self.expect_kw("TBLPROPERTIES")?;
            let if_exists = self.eat_if_exists();
            let keys = self.property_list(false)?;
            return Ok(AlterTableAction::UnsetTblProperties {
                if_exists,
                keys,
                span: self.span_from(start),
            });
        }
        if self.kw_at(0, "PARTITION") {
            // `PARTITION ... RENAME TO PARTITION ...` or `PARTITION ...
            // SET LOCATION '...'`.
            let from = self.partition_spec()?;
            if self.kw_at(0, "RENAME") && self.kw_at(1, "TO") {
                self.pos += 2;
                let to = self.partition_spec()?;
                return Ok(AlterTableAction::RenamePartition {
                    from,
                    to,
                    span: self.span_from(start),
                });
            }
            if !self.eat_kw("SET") {
                return self.fail();
            }
            if self.eat_kw("SERDEPROPERTIES") {
                let properties = self.property_list(false)?;
                return Ok(AlterTableAction::SetPartitionSerdeProperties {
                    partition: from,
                    properties,
                    span: self.span_from(start),
                });
            }
            if self.eat_kw("LOCATION") {
                let location = self.string_after()?;
                return Ok(AlterTableAction::SetPartitionLocation {
                    partition: from,
                    location,
                    span: self.span_from(start),
                });
            }
            return self.fail();
        }
        if self.kw_at(0, "RECOVER") && self.kw_at(1, "PARTITIONS") {
            self.pos += 2;
            return Ok(AlterTableAction::RecoverPartitions);
        }
        self.fail()
    }

    /// `CREATE [OR REPLACE] BRANCH|TAG [IF NOT EXISTS] name ..` and `REPLACE BRANCH|TAG name ..`
    /// (Iceberg's `IcebergSqlExtensions.g4`, same in 1.10.0 and 1.12.0).
    fn alter_create_ref(&mut self, start: usize) -> PR<AlterTableAction> {
        let replace_only = self.kw_at(0, "REPLACE");
        self.pos += 1;
        let or_replace = !replace_only && self.kw_at(0, "OR") && self.kw_at(1, "REPLACE");
        if or_replace {
            self.pos += 2;
        }
        let tag = if self.eat_kw("TAG") {
            true
        } else {
            self.expect_kw("BRANCH")?;
            false
        };
        let if_not_exists = !replace_only && !or_replace && self.eat_if_not_exists();
        let mode = match (replace_only, or_replace, if_not_exists) {
            (true, ..) => RefMode::Replace,
            (_, true, _) => RefMode::CreateOrReplace,
            (_, _, true) => RefMode::IfNotExists,
            _ => RefMode::Create,
        };
        let name = self.ident()?;
        let (mut as_of, mut retain_ms, mut min_snapshots, mut max_snapshot_age_ms) =
            (None, None, None, None);
        if self.kw_at(0, "AS") && self.kw_at(1, "OF") && self.kw_at(2, "VERSION") {
            self.pos += 3;
            as_of = Some(self.signed_long()?);
        }
        if self.eat_kw("RETAIN") {
            retain_ms = Some(self.ref_age()?);
        }
        if !tag && self.kw_at(0, "WITH") && self.kw_at(1, "SNAPSHOT") && self.kw_at(2, "RETENTION")
        {
            self.pos += 3;
            // `[<n> SNAPSHOTS] [<n> <unit>]`: at least one, each once, in this order.
            let minus = usize::from(self.sym_at(0, Sym::Minus));
            if self.kw_at(minus + 1, "SNAPSHOTS") {
                let n = self.signed_long()?;
                self.pos += 1;
                min_snapshots = Some(i32::try_from(n).or_else(|_| self.fail())?);
            }
            if min_snapshots.is_none()
                || self.sym_at(0, Sym::Minus)
                || self.kind(0) == Some(TokenKind::Number(NumKind::Int))
            {
                max_snapshot_age_ms = Some(self.ref_age()?);
            }
        }
        Ok(AlterTableAction::CreateRef(RefDef {
            tag,
            mode,
            name,
            as_of,
            retain_ms,
            min_snapshots,
            max_snapshot_age_ms,
            span: self.span_from(start),
        }))
    }

    /// An integer with an optional `-` (Iceberg's `number`); the commit refuses the values it
    /// cannot take, with Iceberg's texts.
    fn signed_long(&mut self) -> PR<i64> {
        let negative = self.sym_at(0, Sym::Minus);
        self.pos += usize::from(negative);
        let digits = self.integer_text()?;
        let sign = if negative { "-" } else { "" };
        format!("{sign}{digits}").parse().or_else(|_| self.fail())
    }

    /// `<n> DAYS|HOURS|MINUTES`, in milliseconds, saturating as Java's `TimeUnit.toMillis`.
    fn ref_age(&mut self) -> PR<i64> {
        let n = self.signed_long()?;
        let unit: i64 = if self.eat_kw("DAYS") {
            86_400_000
        } else if self.eat_kw("HOURS") {
            3_600_000
        } else if self.eat_kw("MINUTES") {
            60_000
        } else {
            return self.fail();
        };
        Ok(n.saturating_mul(unit))
    }

    /// `ADD [COLUMN|COLUMNS]` columns: a parenthesized list, or the columns separated by commas
    /// (`qualifiedColTypeWithPositionList`, which dbt-spark sends as `add columns a int, b string`).
    fn alter_add_columns(&mut self) -> PR<AlterTableAction> {
        let columns = if self.sym_at(0, Sym::LParen) {
            self.paren_list(Self::positioned_column)?
        } else {
            self.comma_sep(Self::positioned_column)?
        };
        let (defs, positions) = columns.into_iter().unzip();
        Ok(AlterTableAction::AddColumns(defs, positions))
    }

    /// A column of `ADD COLUMNS` with its optional `FIRST` or `AFTER column`, among its descriptors in any order
    /// (a repeat is flagged on the column, which the validator reports as Spark does in its analysis).
    fn positioned_column(&mut self) -> PR<(ColumnDef, Option<ChangeColumnAction>)> {
        let start = self.start();
        let mut position = None;
        let mut def = self.table_column_at(Some(&mut position))?;
        def.span = self.span_from(start);
        Ok((def, position))
    }

    /// `DROP [COLUMN|COLUMNS]` columns: one column or a parenthesized
    /// list.
    fn alter_drop_columns(&mut self) -> PR<AlterTableAction> {
        let if_exists = self.eat_if_exists();
        if self.sym_at(0, Sym::LParen) {
            Ok(AlterTableAction::DropColumns(
                self.paren_list(Self::column_path)?,
                if_exists,
            ))
        } else {
            Ok(AlterTableAction::DropColumns(
                vec![self.column_path()?],
                if_exists,
            ))
        }
    }

    /// The action of an `ALTER VIEW`, after the view name.
    fn alter_view_action(&mut self) -> PR<AlterViewAction> {
        let start = self.start();
        // `WITH SCHEMA` followed by a binding mode; otherwise `WITH` starts a query's CTEs, one of
        // which may be named `SCHEMA` (Spark 4.2.1 run, 2026-11-21).
        if self.kw_at(0, "WITH")
            && self.kw_at(1, "SCHEMA")
            && self.any_kw_at(2, &["BINDING", "EVOLUTION", "COMPENSATION", "TYPE"])
        {
            let binding = self.schema_binding()?;
            return Ok(AlterViewAction::SetSchemaBinding(binding));
        }
        // `ALTER VIEW identifierReference AS? query` (Spark's `alterViewQuery`): without `AS`, a
        // `WITH` starts the query's CTEs, and `TABLE t` is a query too.
        if self.eat_kw("AS") || self.query_starts() || self.kw_at(0, "TABLE") {
            let query = Box::new(self.query()?);
            return Ok(AlterViewAction::SetQuery {
                query,
                schema_binding: None,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("SET") {
            self.expect_kw("TBLPROPERTIES")?;
            return Ok(AlterViewAction::SetTblProperties(
                self.property_list(false)?,
            ));
        }
        if self.eat_kw("UNSET") {
            self.expect_kw("TBLPROPERTIES")?;
            let if_exists = self.eat_if_exists();
            let keys = self.property_list(false)?;
            return Ok(AlterViewAction::UnsetTblProperties {
                if_exists,
                keys,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("RENAME") {
            self.expect_kw("TO")?;
            return Ok(AlterViewAction::RenameTo {
                name: self.rename_target()?,
                span: self.span_from(start),
            });
        }
        // `ADD` starts `ADD PARTITION` in Spark's `ALTER VIEW` grammar: the error is at the word after it.
        if self.kw_at(0, "ADD") {
            self.pos += 1;
        }
        self.fail()
    }

    /// The action of an `ALTER DATABASE|SCHEMA|NAMESPACE`, after the name.
    fn alter_namespace_action(&mut self) -> PR<AlterNamespaceAction> {
        if self.eat_kw("SET") {
            if self.eat_kw("PROPERTIES") || self.eat_kw("DBPROPERTIES") {
                return Ok(AlterNamespaceAction::SetProperties(
                    self.property_list(false)?,
                ));
            }
            if self.eat_kw("LOCATION") {
                return Ok(AlterNamespaceAction::SetLocation(self.string_after()?));
            }
            return self.fail();
        }
        if self.default_collation_at() {
            self.pos += 2;
            let collation = self.table_name()?;
            return Ok(AlterNamespaceAction::DefaultCollation(collation));
        }
        self.fail()
    }

    /// `WITH SCHEMA ...` on a view, at its `WITH`: `BINDING`, `EVOLUTION`,
    /// `COMPENSATION` or `TYPE EVOLUTION`.
    fn schema_binding(&mut self) -> PR<SchemaBindingClause> {
        let start = self.start();
        self.pos += 2;
        let mode = if self.eat_kw("BINDING") {
            SchemaBinding::Binding
        } else if self.eat_kw("EVOLUTION") {
            SchemaBinding::Evolution
        } else if self.eat_kw("COMPENSATION") {
            SchemaBinding::Compensation
        } else if self.kw_at(0, "TYPE") && self.kw_at(1, "EVOLUTION") {
            self.pos += 2;
            SchemaBinding::TypeEvolution
        } else {
            return self.fail();
        };
        Ok(SchemaBindingClause {
            mode,
            span: self.span_from(start),
        })
    }

    // ---- CREATE/DROP VIEW (full grammar) ---------------------------------

    /// `CREATE [OR REPLACE] [GLOBAL] [TEMPORARY] VIEW ...`: every view
    /// shape the legacy temporary-view parser cannot express (a permanent
    /// view, or a temporary view with a qualified or computed name, a
    /// datasource provider, or the `GLOBAL` qualifier). The legacy parser
    /// runs first; this is its fallback.
    pub(crate) fn create_full_view_command(&mut self, start: usize) -> PR<Statement> {
        self.nested(|p| {
            p.expect_kw("CREATE")?;
            let or_replace = if p.kw_at(0, "OR") && p.kw_at(1, "REPLACE") {
                p.pos += 2;
                true
            } else {
                false
            };
            let global = p.eat_kw("GLOBAL");
            let temporary = p.eat_kw("TEMP") || p.eat_kw("TEMPORARY");
            if global && !temporary {
                return p.fail();
            }
            p.expect_kw("VIEW")?;
            let if_not_exists = p.eat_if_not_exists();
            let name = p.ddl_name()?;
            // Spark has two rules: `createTempViewUsing` (temporary, no
            // `IF NOT EXISTS`, typed columns, `USING`) and `createView`
            // (untyped columns, `AS query`). ANTLR picks the first by the
            // first column: a typed one reads a typed list.
            // `createTempViewUsing` names the view with `tableIdentifier`
            // (at most two parts).
            let using_name = match &name {
                DdlName::Parts(n) => n.parts.len() <= 2,
                DdlName::Dynamic(_) => true,
            };
            let typed = temporary && !if_not_exists && using_name && p.view_column_typed();
            let columns = if p.sym_at(0, Sym::LParen) {
                p.paren_list(|p| p.full_view_column(typed, temporary && !if_not_exists))?
            } else {
                Vec::new()
            };
            let using_rule = typed
                || (temporary
                    && !if_not_exists
                    && using_name
                    && columns.is_empty()
                    && p.kw_at(0, "USING"));
            let mut view = CreatePermanentView {
                or_replace,
                global,
                temporary,
                if_not_exists,
                name,
                columns,
                collation: None,
                using: None,
                options: Vec::new(),
                comment: None,
                tblproperties: Vec::new(),
                schema_binding: None,
                security: None,
                partitioned_on: false,
                duplicate_clause: None,
                query: None,
                span: Span::new(start, start),
            };
            if using_rule {
                if !p.kw_at(0, "USING") {
                    p.missing = Some((p.pos, "'USING'"));
                    return p.fail();
                }
                p.bump();
                view.using = Some(p.table_name()?);
                if p.eat_kw("OPTIONS") {
                    view.options = p.property_list(true)?;
                }
            } else if temporary {
                p.view_tail(&mut view)?;
            } else {
                // `createView` or `createMetricView`: ANTLR reads on until one
                // alternative is left, so the reading that gets further decides (a
                // tie keeps the view's error).
                let head_end = p.pos;
                let save = p.checkpoint();
                match p.view_tail(&mut view) {
                    Err(Fail::Syntax) => {}
                    other => {
                        p.commit(save);
                        other?;
                        return p.finish_full_view(view, start);
                    }
                }
                let view_far = p.far;
                p.restore(save);
                let save = p.checkpoint();
                let head = ViewHead {
                    start,
                    or_replace: view.or_replace,
                    if_not_exists: view.if_not_exists,
                    name: view.name.clone(),
                    columns: view.columns.clone(),
                };
                match p.metric_view_tail(head) {
                    Err(Fail::Syntax) if p.far <= view_far => {
                        p.restore(save);
                        p.pos = head_end;
                        p.view_tail(&mut view)?;
                    }
                    other => {
                        p.commit(save);
                        return other;
                    }
                }
            }
            p.finish_full_view(view, start)
        })
    }

    /// `createView`'s clauses and `AS query`.
    fn view_tail(&mut self, view: &mut CreatePermanentView) -> PR<()> {
        self.view_clauses(view)?;
        self.expect_kw("AS")?;
        view.query = Some(Box::new(self.query()?));
        Ok(())
    }

    fn finish_full_view(&mut self, mut view: CreatePermanentView, start: usize) -> PR<Statement> {
        view.span = self.span_from(start);
        self.command_end()?;
        Ok(Statement::CreatePermanentView(Box::new(view)))
    }

    /// Whether the column list here (if any) starts with a typed column:
    /// a name followed by anything but `,`, `)` or `COMMENT`.
    fn view_column_typed(&self) -> bool {
        if !self.sym_at(0, Sym::LParen) {
            return false;
        }
        let after = if self.kw_at(1, "IDENTIFIER") && self.sym_at(2, Sym::LParen) {
            match self.closers.get(self.pos + 2) {
                Some(&close) if close != usize::MAX => close + 1 - self.pos,
                _ => return false,
            }
        } else {
            2
        };
        !(self.sym_at(after, Sym::Comma)
            || self.sym_at(after, Sym::RParen)
            || self.kw_at(after, "COMMENT"))
    }

    /// `createView`'s clauses, in any order: `COMMENT`, `WITH SCHEMA`,
    /// `DEFAULT COLLATION`, `PARTITIONED ON (...)`, `TBLPROPERTIES`, and on a
    /// permanent view Krishiv's `SQL SECURITY INVOKER | DEFINER` (P3-T062
    /// §2.4; no Spark statement has `SQL` here, so nothing Spark parses
    /// changes). A clause written twice is recorded for validation (Spark
    /// checks after parsing).
    fn view_clauses(&mut self, view: &mut CreatePermanentView) -> PR<()> {
        // In Spark's check order, with how often each was written.
        let mut seen = [
            ("COMMENT", 0u8),
            ("DEFAULT COLLATION", 0),
            ("WITH SCHEMA", 0),
            ("PARTITIONED ON", 0),
            ("TBLPROPERTIES", 0),
            ("SQL SECURITY", 0),
        ];
        loop {
            let clause = if self.eat_kw("COMMENT") {
                view.comment = Some(self.string_after()?);
                0
            } else if self.default_collation_at() {
                self.pos += 2;
                view.collation = Some(self.table_name()?);
                1
            } else if self.kw_at(0, "WITH") {
                // ANTLR takes `schemaBinding` on `WITH` alone: anything but `SCHEMA` after it
                // fails there.
                if !self.kw_at(1, "SCHEMA") {
                    self.bump();
                    return self.fail();
                }
                view.schema_binding = Some(self.schema_binding()?);
                2
            } else if self.kw_at(0, "PARTITIONED") && self.kw_at(1, "ON") {
                self.pos += 2;
                self.paren_list(Self::any_ident)?;
                view.partitioned_on = true;
                3
            } else if self.eat_kw("TBLPROPERTIES") {
                view.tblproperties = self.property_list(false)?;
                4
            } else if !view.temporary && self.kw_at(0, "SQL") && self.kw_at(1, "SECURITY") {
                self.pos += 2;
                view.security = Some(if self.eat_kw("INVOKER") {
                    SqlSecurity::Invoker
                } else {
                    self.expect_kw("DEFINER")?;
                    SqlSecurity::Definer
                });
                5
            } else {
                break;
            };
            if let Some(entry) = seen.get_mut(clause) {
                entry.1 = entry.1.saturating_add(1);
            }
        }
        view.duplicate_clause = seen.iter().find(|(_, n)| *n > 1).map(|(c, _)| *c);
        Ok(())
    }

    /// A column of a [`CreatePermanentView`] list: `name type [NOT NULL]
    /// [COMMENT '...']` in a `typed` list (`colTypeList`), else `name
    /// [COMMENT '...']`. A type in an untyped list fails where it stands
    /// (as "extra input" when `extra_hint`: ANTLR's recovery in a
    /// temporary view's list); an untyped column in a typed list fails
    /// after its name.
    fn full_view_column(&mut self, typed: bool, extra_hint: bool) -> PR<PermanentViewColumn> {
        let start = self.start();
        let name = self.column_name()?;
        let ends = |p: &Self| p.sym_at(0, Sym::Comma) || p.sym_at(0, Sym::RParen);
        let (data_type, not_null) = if typed {
            if ends(self) {
                return self.fail();
            }
            let t = self.data_type()?;
            let not_null = if self.kw_at(0, "NOT") && self.kw_at(1, "NULL") {
                self.pos += 2;
                true
            } else {
                false
            };
            (Some(t), not_null)
        } else {
            if !(ends(self) || self.kw_at(0, "COMMENT")) {
                if extra_hint {
                    self.extra = Some(self.pos);
                }
                return self.fail();
            }
            (None, false)
        };
        let comment = if self.eat_kw("COMMENT") {
            Some(self.string_after()?)
        } else {
            None
        };
        Ok(PermanentViewColumn {
            name,
            data_type,
            not_null,
            comment,
            span: self.span_from(start),
        })
    }

    /// `DROP VIEW [IF EXISTS] name` with a qualified or computed name (the
    /// legacy parser takes one plain part; this is its fallback).
    pub(crate) fn drop_full_view_command(&mut self, start: usize) -> PR<Statement> {
        self.nested(|p| {
            p.expect_kw("VIEW")?;
            let if_exists = p.eat_if_exists();
            let name = p.ddl_name()?;
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::DropPermanentView(DropPermanentView {
                if_exists,
                name,
                span,
            }))
        })
    }

    // ---- SHOW ------------------------------------------------------------

    /// `SHOW ...`.
    fn show_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            p.expect_kw("SHOW")?;
            let kind = p.show_kind()?;
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::Show(Show { kind, span }))
        })
    }

    /// `[AS JSON]` closing a `SHOW TABLES`, `SHOW TABLE EXTENDED` or `SHOW PARTITIONS`.
    fn show_as_json(&mut self) -> bool {
        // Spark 4.3 grammar only: under 4.2 `AS` is a syntax error at the end of the statement.
        if self.opts.spark_4_3_grammar && self.kw_at(0, "AS") && self.kw_at(1, "JSON") {
            self.pos += 2;
            true
        } else {
            false
        }
    }

    /// What a `SHOW` shows, after the `SHOW` keyword.
    fn show_kind(&mut self) -> PR<ShowKind> {
        let start = self.start();
        if self.eat_kw("TABLES") {
            let namespace = self.show_namespace()?;
            let pattern = self.show_pattern_opt()?;
            let as_json = self.show_as_json();
            return Ok(ShowKind::Tables {
                namespace,
                pattern,
                as_json,
                span: self.span_from(start),
            });
        }
        if self.kw_at(0, "TABLE") && self.kw_at(1, "EXTENDED") {
            // `SHOW TABLE EXTENDED` names one table: the pattern is
            // required, as in Spark.
            self.pos += 2;
            let namespace = self.show_namespace()?;
            let pattern = self.show_pattern_req()?;
            let partition = if self.kw_at(0, "PARTITION") {
                Some(self.partition_spec()?)
            } else {
                None
            };
            let as_json = self.show_as_json();
            return Ok(ShowKind::TableExtended {
                namespace,
                pattern,
                partition,
                as_json,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("VIEWS") {
            let namespace = self.show_namespace()?;
            let pattern = self.show_pattern_opt()?;
            return Ok(ShowKind::Views {
                namespace,
                pattern,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("COLUMNS") {
            // `SHOW COLUMNS {FROM | IN} table [{FROM | IN} namespace]`.
            if !(self.eat_kw("FROM") || self.eat_kw("IN")) {
                return self.fail();
            }
            let table = self.ddl_name()?;
            let namespace = self.show_namespace()?;
            return Ok(ShowKind::Columns {
                table,
                namespace,
                span: self.span_from(start),
            });
        }
        if self.kw_at(0, "DATABASES") || self.kw_at(0, "SCHEMAS") || self.kw_at(0, "NAMESPACES") {
            let kind = if self.eat_kw("DATABASES") {
                NamespaceKind::Database
            } else if self.eat_kw("SCHEMAS") {
                NamespaceKind::Schema
            } else {
                self.expect_kw("NAMESPACES")?;
                NamespaceKind::Namespace
            };
            let namespace = self.show_namespace()?;
            let pattern = self.show_pattern_opt()?;
            return Ok(ShowKind::Namespaces {
                kind,
                namespace,
                pattern,
                span: self.span_from(start),
            });
        }
        if self.kw_at(0, "CREATE") && self.kw_at(1, "TABLE") {
            self.pos += 2;
            let name = self.ddl_name()?;
            let serde = if self.kw_at(0, "AS") && self.kw_at(1, "SERDE") {
                self.pos += 2;
                true
            } else {
                false
            };
            return Ok(ShowKind::CreateTable {
                name,
                serde,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("TBLPROPERTIES") {
            let name = self.ddl_name()?;
            let (key, key_span) = if self.eat_sym(Sym::LParen) {
                let start = self.start();
                let key = if let Some(lit) = self.string_lit() {
                    lit
                } else {
                    self.any_ident()?.value
                };
                let span = self.span_from(start);
                self.expect_closing(Sym::RParen, Close::DropOrInsert)?;
                (Some(key), Some(span))
            } else {
                (None, None)
            };
            return Ok(ShowKind::TblProperties {
                name,
                key,
                key_span,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("PARTITIONS") {
            let name = self.ddl_name()?;
            let partition = if self.kw_at(0, "PARTITION") {
                Some(self.partition_spec()?)
            } else {
                None
            };
            let as_json = self.show_as_json();
            return Ok(ShowKind::Partitions {
                name,
                partition,
                as_json,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("CATALOGS") {
            let pattern = self.show_pattern_opt()?;
            return Ok(ShowKind::Catalogs {
                pattern,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("CURRENT") {
            let kind = self.namespace_kind()?;
            return Ok(ShowKind::CurrentNamespace {
                kind,
                span: self.span_from(start),
            });
        }
        self.show_functions()
    }

    /// `SHOW [scope.] [USER|SYSTEM|ALL] FUNCTIONS [LIKE pattern]
    /// [{FROM | IN} namespace]`.
    fn show_functions(&mut self) -> PR<ShowKind> {
        let start = self.start();
        // A computed scope is rejected where it stands, as in Spark.
        if self.kw_at(0, "IDENTIFIER") && self.sym_at(1, Sym::LParen) {
            self.pos += 1;
            return self.fail();
        }
        let mut scope = None;
        if !self.kw_at(0, "FUNCTIONS")
            && !(self.any_kw_at(0, &["USER", "SYSTEM", "ALL"]) && self.kw_at(1, "FUNCTIONS"))
        {
            scope = Some(self.table_name()?);
        }
        // A one-part scope naming a function scope reads as the scope.
        let mut system = None;
        if let Some(name) = &scope
            && name.parts.len() == 1
        {
            let word = name.parts[0].value.to_ascii_uppercase();
            system = match word.as_str() {
                "USER" => Some(FunctionScope::User),
                "SYSTEM" => Some(FunctionScope::System),
                "ALL" => Some(FunctionScope::All),
                _ => None,
            };
            if system.is_some() {
                scope = None;
            }
        }
        if system.is_none() {
            for (word, kind) in [
                ("USER", FunctionScope::User),
                ("SYSTEM", FunctionScope::System),
                ("ALL", FunctionScope::All),
            ] {
                if self.eat_kw(word) {
                    system = Some(kind);
                    break;
                }
            }
        }
        self.expect_kw("FUNCTIONS")?;
        // The namespace reads before the pattern; the pattern is a string
        // or (Spark's legacy form) a dotted name.
        let namespace = self.show_namespace()?;
        let pattern_start = self.start();
        let like = self.eat_kw("LIKE");
        let mut pattern = None;
        let mut legacy_pattern = None;
        if let Some(text) = self.string_lit() {
            pattern = Some(ShowPattern {
                like,
                pattern: text,
                span: self.span_from(pattern_start),
            });
        } else if like || !self.item_end_at(0) {
            legacy_pattern = Some(self.table_name()?);
        }
        Ok(ShowKind::Functions {
            scope,
            system,
            namespace,
            pattern,
            legacy_pattern,
            span: self.span_from(start),
        })
    }

    /// `[{FROM | IN} name]`: the namespace of a `SHOW`.
    fn show_namespace(&mut self) -> PR<Option<DdlName>> {
        if (self.kw_at(0, "FROM") || self.kw_at(0, "IN")) && !self.kw_at(1, "FUNCTIONS") {
            self.bump();
            self.ddl_name().map(Some)
        } else {
            Ok(None)
        }
    }

    /// `[LIKE] 'pattern'`, if one starts here.
    fn show_pattern_opt(&mut self) -> PR<Option<ShowPattern>> {
        let start = self.start();
        let like = self.eat_kw("LIKE");
        if let Some(pattern) = self.string_lit() {
            Ok(Some(ShowPattern {
                like,
                pattern,
                span: self.span_from(start),
            }))
        } else if like {
            self.fail()
        } else {
            Ok(None)
        }
    }

    /// `[LIKE] 'pattern'` (required, as for `SHOW TABLE EXTENDED`).
    fn show_pattern_req(&mut self) -> PR<ShowPattern> {
        let start = self.start();
        let like = self.eat_kw("LIKE");
        match self.string_lit() {
            Some(pattern) => Ok(ShowPattern {
                like,
                pattern,
                span: self.span_from(start),
            }),
            None => self.fail(),
        }
    }

    // ---- DESCRIBE --------------------------------------------------------

    /// `DESCRIBE ...` (`DESC` for `DESCRIBE`).
    fn describe_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            if !(p.eat_kw("DESC") || p.eat_kw("DESCRIBE")) {
                return p.fail();
            }
            let kind = p.describe_kind()?;
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::Describe(Describe { kind, span }))
        })
    }

    /// What a `DESCRIBE` describes, after the `DESCRIBE` keyword.
    fn describe_kind(&mut self) -> PR<DescribeKind> {
        let start = self.start();
        if self.eat_kw("FUNCTION") {
            let extended = self.eat_kw("EXTENDED") || self.eat_kw("FORMATTED");
            let name = self.ddl_name()?;
            return Ok(DescribeKind::Function {
                extended,
                name,
                span: self.span_from(start),
            });
        }
        if self.any_kw_at(0, &["DATABASE", "SCHEMA", "NAMESPACE"]) {
            let kind = self.namespace_kind()?;
            let extended = self.eat_kw("EXTENDED") || self.eat_kw("FORMATTED");
            let name = self.ddl_name()?;
            return Ok(DescribeKind::Namespace {
                kind,
                extended,
                name,
                span: self.span_from(start),
            });
        }
        if self.eat_kw("QUERY") {
            let query_start = self.start();
            let query = Box::new(self.query()?);
            return Ok(DescribeKind::Query {
                query,
                span: self.span_from(query_start),
            });
        }
        if self.eat_kw("TABLE") {
            return self.describe_table();
        }
        // `DESCRIBE HISTORY name [LIMIT n]`, taken only when it is the whole statement: otherwise the
        // statement is a table named `history` (`DESCRIBE history PARTITION (..)`, `.. AS JSON`) and is
        // read again as one. `DESCRIBE history c` is the history of `c`, as in Delta's grammar (Spark
        // would read the column `c` of the table `history`: known-differences.md).
        if self.kw_at(0, "HISTORY")
            && (matches!(self.kind(1), Some(TokenKind::Word | TokenKind::QuotedIdent))
                || (self.opts.double_quoted_identifiers
                    && matches!(self.kind(1), Some(TokenKind::DoubleQuoted))))
        {
            let at = self.checkpoint();
            self.pos += 1;
            if let Some(found) = self.describe_history_rest(start)? {
                self.commit(at);
                return Ok(found);
            }
            self.restore(at);
        }
        if self.query_starts() {
            let query_start = self.start();
            let query = Box::new(self.query()?);
            return Ok(DescribeKind::Query {
                query,
                span: self.span_from(query_start),
            });
        }
        self.describe_table()
    }

    /// What follows `DESCRIBE HISTORY`: the table and an optional `LIMIT n`, only when nothing else
    /// follows in the statement; `None` leaves the cursor for the caller to restore.
    fn describe_history_rest(&mut self, start: usize) -> PR<Option<DescribeKind>> {
        let table = match self.ddl_name() {
            Ok(table) => table,
            Err(fatal @ Fail::Fatal(_)) => return Err(fatal),
            Err(_) => return Ok(None),
        };
        let limit = if self.eat_kw("LIMIT") {
            match self.expr() {
                Ok(expr) => Some(Box::new(expr)),
                Err(fatal @ Fail::Fatal(_)) => return Err(fatal),
                Err(_) => return Ok(None),
            }
        } else {
            None
        };
        if !self.item_end_at(0) {
            return Ok(None);
        }
        Ok(Some(DescribeKind::History {
            table,
            limit,
            span: self.span_from(start),
        }))
    }

    /// `[EXTENDED|FORMATTED] table [PARTITION ...] [column] [AS JSON]`.
    fn describe_table(&mut self) -> PR<DescribeKind> {
        let start = self.start();
        let mode = if self.eat_kw("EXTENDED") {
            Some(DescribeMode::Extended)
        } else if self.eat_kw("FORMATTED") {
            Some(DescribeMode::Formatted)
        } else {
            None
        };
        let table = self.ddl_name()?;
        let partition = if self.kw_at(0, "PARTITION") {
            Some(self.partition_spec()?)
        } else {
            None
        };
        // `AS JSON` reads before any column.
        if self.kw_at(0, "AS") && self.kw_at(1, "JSON") {
            self.pos += 2;
            return Ok(DescribeKind::Table {
                mode,
                table,
                partition,
                column: Vec::new(),
                as_json: true,
                span: self.span_from(start),
            });
        }
        // `describeColName`: a dotted name (a nested field).
        let mut column = Vec::new();
        if !(self.kw_at(0, "JSON") || self.item_end_at(0)) {
            column.push(self.column_name()?);
            while self.eat_sym(Sym::Dot) {
                column.push(self.column_name()?);
            }
        }
        let as_json = if self.kw_at(0, "AS") && self.kw_at(1, "JSON") {
            self.pos += 2;
            true
        } else {
            false
        };
        Ok(DescribeKind::Table {
            mode,
            table,
            partition,
            column,
            as_json,
            span: self.span_from(start),
        })
    }

    // ---- INSERT ----------------------------------------------------------

    // ---- DELETE / UPDATE / MERGE / TRUNCATE ------------------------------

    /// `TRUNCATE TABLE name [PARTITION ...]`.
    fn truncate_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            p.expect_kw("TRUNCATE")?;
            let follows = p.name_here();
            p.expect_kw_or_missing("TABLE", "'TABLE'", follows)?;
            let table = p.ddl_name()?;
            let partition = if p.kw_at(0, "PARTITION") {
                Some(p.partition_spec()?)
            } else {
                None
            };
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::Truncate(Truncate {
                table,
                partition,
                span,
            }))
        })
    }

    // ---- CACHE / REFRESH / ANALYZE / MSCK / ADD / LIST -------------------

    /// `CACHE ...`, `UNCACHE ...` or `CLEAR CACHE`.
    fn cache_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            let kind = if p.eat_kw("CACHE") {
                let kind_start = p.start();
                let lazy = p.eat_kw("LAZY");
                p.expect_kw("TABLE")?;
                let name = p.ddl_name()?;
                let mut options = Vec::new();
                if p.eat_kw("OPTIONS") {
                    options = p.property_list(true)?;
                }
                let query = if p.eat_kw("AS") || p.query_starts() {
                    Some(Box::new(p.query()?))
                } else {
                    None
                };
                CacheKind::Cache {
                    lazy,
                    name,
                    options,
                    query,
                    span: p.span_from(kind_start),
                }
            } else if p.eat_kw("UNCACHE") {
                let kind_start = p.start();
                let follows = p.name_here();
                p.expect_kw_or_missing("TABLE", "'TABLE'", follows)?;
                let if_exists = p.eat_if_exists();
                let name = p.ddl_name()?;
                CacheKind::Uncache {
                    if_exists,
                    name,
                    span: p.span_from(kind_start),
                }
            } else if p.eat_kw("CLEAR") {
                p.expect_kw("CACHE")?;
                CacheKind::Clear
            } else {
                return p.fail();
            };
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::Cache(Cache { kind, span }))
        })
    }

    /// `CALL name([args])`.
    fn call_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            p.expect_kw("CALL")?;
            let name = p.ddl_name()?;
            p.expect_sym(Sym::LParen)?;
            let args = p.function_args(false)?;
            p.expect_sym(Sym::RParen)?;
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::Call(Call { name, args, span }))
        })
    }

    /// `REFRESH ...`.
    fn refresh_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            p.expect_kw("REFRESH")?;
            let kind_start = p.start();
            // A Krishiv extension (ADR 0018). Spark reads these words as a resource path with spaces in it,
            // which it refuses.
            if p.kw_at(0, "MATERIALIZED") && p.kw_at(1, "VIEW") {
                p.pos += 2;
                let name = p.ddl_name()?;
                let full = p.eat_kw("FULL");
                let kind = RefreshKind::MaterializedView {
                    name,
                    full,
                    span: p.span_from(kind_start),
                };
                let span = p.span_from(start);
                p.command_end()?;
                return Ok(Statement::Refresh(Refresh { kind, span }));
            }
            // `REFRESH TABLE|FUNCTION name` only when the name ends the
            // statement; anything else is `refreshResource`, which takes
            // the rest of the text (`REFRESH TABLE t ASYNC` is a path).
            let save = p.checkpoint();
            let table = p.eat_kw("TABLE");
            if table || p.eat_kw("FUNCTION") {
                match p.ddl_name() {
                    Ok(name)
                        if (0..)
                            .map_while(|n| p.kind(n))
                            .all(|k| k == TokenKind::Sym(Sym::Semi)) =>
                    {
                        p.commit(save);
                        let span = p.span_from(kind_start);
                        let kind = if table {
                            RefreshKind::Table { name, span }
                        } else {
                            RefreshKind::Function { name, span }
                        };
                        let span = p.span_from(start);
                        p.command_end()?;
                        return Ok(Statement::Refresh(Refresh { kind, span }));
                    }
                    Err(Fail::Fatal(e)) => return Err(Fail::Fatal(e)),
                    _ => p.restore(save),
                }
            } else {
                p.restore(save);
            }
            let kind = {
                // One string literal is the path; anything else is the
                // rest of the statement as an unquoted path, which must be
                // non-empty and hold no whitespace (Spark's
                // `extractUnquotedResourcePath`).
                let string_alone =
                    matches!(p.kind(0), Some(TokenKind::String | TokenKind::DoubleQuoted))
                        && (1..)
                            .map_while(|n| p.kind(n))
                            .all(|k| k == TokenKind::Sym(Sym::Semi));
                let path = if string_alone {
                    p.string_after()?
                } else {
                    let after = p
                        .toks
                        .get(p.pos.wrapping_sub(1))
                        .map_or(0, |t| t.span.range().end);
                    let (end, end_byte) = p.raw_end();
                    let path = p
                        .src
                        .get(after..end_byte)
                        .unwrap_or_default()
                        .trim_matches(|c: char| c <= ' ')
                        .to_owned();
                    p.pos = end;
                    let message = if path.is_empty() {
                        Some(
                            "Resource paths cannot be empty in REFRESH statements. \
                             Use / to match everything",
                        )
                    } else if path.contains([' ', '\n', '\r', '\t']) {
                        Some(
                            "REFRESH statements cannot contain ' ', '\\n', '\\r', '\\t' \
                             inside unquoted resource paths",
                        )
                    } else {
                        None
                    };
                    if let Some(msg) = message {
                        return Self::fatal(ParseError {
                            error: LegacyErrorTemp0064 {
                                msg: msg.to_owned(),
                            }
                            .into(),
                            span: p.span_from(start),
                        });
                    }
                    path
                };
                RefreshKind::Path {
                    path,
                    span: p.span_from(kind_start),
                }
            };
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::Refresh(Refresh { kind, span }))
        })
    }

    /// `ANALYZE TABLE name [PARTITION ...] COMPUTE STATISTICS ...`.
    fn analyze_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            p.expect_kw("ANALYZE")?;
            if p.eat_kw("TABLES") {
                return p.analyze_tables(start);
            }
            p.expect_kw("TABLE")?;
            let table = p.ddl_name()?;
            let partition = if p.kw_at(0, "PARTITION") {
                Some(p.partition_spec()?)
            } else {
                None
            };
            p.expect_kw("COMPUTE")?;
            p.analyze_statistics()?;
            let mut noscan = false;
            let mut unexpected = None;
            let mut columns = AnalyzeColumns::All;
            // `FOR` starts a column list only before `ALL` or `COLUMNS`; alone it is the word in
            // `NOSCAN`'s place, as in Spark's grammar.
            if p.kw_at(0, "FOR") && p.any_kw_at(1, &["ALL", "COLUMNS"]) {
                p.bump();
                if p.eat_kw("ALL") {
                    let follows = p.kind(0).is_none();
                    p.expect_kw_or_missing("COLUMNS", "'COLUMNS'", follows)?;
                    columns = AnalyzeColumns::ForAll;
                } else {
                    p.expect_kw("COLUMNS")?;
                    let mut names = vec![p.name_part(true)?];
                    while p.eat_sym(Sym::Comma) {
                        names.push(p.name_part(true)?);
                    }
                    columns = AnalyzeColumns::ForColumns(names);
                }
            } else {
                (noscan, unexpected) = p.analyze_option()?;
            }
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::Analyze(Analyze {
                table,
                partition,
                noscan,
                unexpected,
                columns,
                span,
            }))
        })
    }

    /// The rest of `ANALYZE TABLES`, after those two words.
    fn analyze_tables(&mut self, start: usize) -> PR<Statement> {
        let namespace = if self.eat_kw("FROM") || self.eat_kw("IN") {
            Some(self.ddl_name()?)
        } else {
            None
        };
        // ANTLR drops one word in the way of `COMPUTE`, or inserts it before `STATISTICS`.
        if !self.kw_at(0, "COMPUTE") && self.kw_at(1, "COMPUTE") {
            self.extra = Some(self.pos);
        }
        let follows = self.kw_at(0, "STATISTICS");
        self.expect_kw_or_missing("COMPUTE", "'COMPUTE'", follows)?;
        self.analyze_statistics()?;
        let (noscan, unexpected) = self.analyze_option()?;
        let span = self.span_from(start);
        self.command_end()?;
        Ok(Statement::AnalyzeTables(AnalyzeTables {
            namespace,
            noscan,
            unexpected,
            span,
        }))
    }

    /// The `STATISTICS` of `COMPUTE STATISTICS`.
    fn analyze_statistics(&mut self) -> PR<()> {
        let follows = matches!(self.kind(0), None | Some(TokenKind::Sym(Sym::Semi)))
            || self.any_kw_at(0, &["NOSCAN", "FOR"]);
        self.expect_kw_or_missing("STATISTICS", "'STATISTICS'", follows)
    }

    /// The identifier that may follow `COMPUTE STATISTICS`: whether it is `NOSCAN`, else the word.
    fn analyze_option(&mut self) -> PR<(bool, Option<Ident>)> {
        if !self.is_ident_at(0, true) {
            return Ok((false, None));
        }
        let word = self.any_ident()?;
        Ok(if word.value.eq_ignore_ascii_case("noscan") {
            (true, None)
        } else {
            (false, Some(word))
        })
    }

    /// `MSCK REPAIR TABLE ...` or `REPAIR TABLE ...`.
    fn repair_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            let msck = p.eat_kw("MSCK");
            p.expect_kw("REPAIR")?;
            let follows = p.name_here();
            p.expect_kw_or_missing("TABLE", "'TABLE'", follows)?;
            let table = p.ddl_name()?;
            let action = if p.eat_kw("ADD") {
                p.expect_kw("PARTITIONS")?;
                Some(RepairAction::Add)
            } else if p.eat_kw("DROP") {
                p.expect_kw("PARTITIONS")?;
                Some(RepairAction::Drop)
            } else if p.eat_kw("SYNC") {
                p.expect_kw("PARTITIONS")?;
                Some(RepairAction::Sync)
            } else {
                None
            };
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::Repair(Repair {
                msck,
                table,
                action,
                span,
            }))
        })
    }

    /// `ADD|LIST kind paths`: Spark reads the kind as any identifier and
    /// the rest of the statement as raw text, split into quoted and
    /// unquoted paths (`SparkSqlAstBuilder.visitManageResource`).
    fn resource_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            let add = p.eat_kw("ADD");
            if !add && !p.eat_kw("LIST") {
                return p.fail();
            }
            let word = p.any_ident()?;
            let (end, end_byte) = p.raw_end();
            let rest = p
                .src
                .get(word.span.range().end..end_byte)
                .unwrap_or_default();
            let paths = resource_paths(rest);
            p.pos = end;
            let span = p.span_from(start);
            let kind = match word.value.to_ascii_lowercase().as_str() {
                "jar" | "jars" => ResourceType::Jar,
                "file" | "files" => ResourceType::File,
                "archive" | "archives" => ResourceType::Archive,
                other => {
                    let op = if add { "ADD" } else { "LIST" };
                    return Self::fatal(ParseError {
                        error: LegacyErrorTemp0035 {
                            message: format!("{op} with resource type '{other}'"),
                        }
                        .into(),
                        span,
                    });
                }
            };
            if add {
                Ok(Statement::AddResource(AddResource { kind, paths, span }))
            } else {
                Ok(Statement::ListResource(ListResource { kind, paths, span }))
            }
        })
    }
}

/// The paths of an `ADD`/`LIST` resource command's raw argument text, as
/// Spark's `"(".*?[^\\]"|'.*?[^\\]'|[^ \n\r\t"']+)"` finds them in the
/// trimmed text: a quoted path is unescaped, an unquoted one kept as is.
fn resource_paths(raw: &str) -> Vec<String> {
    let s: Vec<char> = raw.trim_matches(|c: char| c <= ' ').chars().collect();
    let is_space = |c: char| matches!(c, ' ' | '\n' | '\r' | '\t');
    let mut out = Vec::new();
    let mut i = 0;
    while let Some(&c) = s.get(i) {
        if c == '"' || c == '\'' {
            // `q.*?[^\\]q`: the first closing quote after at least one
            // character that is not preceded by a backslash; `.` stops at
            // a line break.
            let mut k = i + 1;
            let mut end = None;
            while let Some(&ck) = s.get(k) {
                if ck != '\\' && s.get(k + 1) == Some(&c) {
                    end = Some(k + 1);
                    break;
                }
                if matches!(ck, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}') {
                    break;
                }
                k += 1;
            }
            if let Some(end) = end {
                let quoted: String = s.get(i..=end).unwrap_or_default().iter().collect();
                out.push(crate::lexer::unescape_string(&quoted, true, false));
                i = end + 1;
            } else {
                i += 1;
            }
        } else if is_space(c) {
            i += 1;
        } else {
            let run: String = s
                .get(i..)
                .unwrap_or_default()
                .iter()
                .take_while(|&&ch| !is_space(ch) && ch != '"' && ch != '\'')
                .collect();
            i += run.chars().count();
            out.push(run);
        }
    }
    out
}

mod data;
