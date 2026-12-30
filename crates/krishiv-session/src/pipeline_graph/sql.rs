// SPDX-License-Identifier: Apache-2.0
//! Pipeline definitions written in SQL: one file of `CREATE STREAMING TABLE`, `CREATE MATERIALIZED VIEW`,
//! `CREATE VIEW`, `CREATE FLOW`, `SET` and `USE` statements, registered into a [`PipelineGraphBuilder`]
//! (Spark's `SqlGraphRegistrationContext`).
//!
//! As in Spark, every statement is parsed before the first is registered, so a syntax error registers
//! nothing, while a statement the graph refuses leaves the earlier ones registered. `SET` and `USE` hold
//! for the rest of their file only.

use std::collections::BTreeMap;

use krishiv_common::error::{
    KrishivError, MultipartFlowNameNotSupported, PipelineSqlGraphElementRegistrationError,
};
use krishiv_common::names::{check_column_name_duplication, quote_parts};
use krishiv_sql::ast::{
    AutoCdc, ColumnDef, ColumnName, ColumnSelection, CreateFlow, CreatePermanentView,
    CreatePipelineDataset, CreateTable, DdlName, Expr, ExprKind, FlowBody, Ident, IncrementalMode,
    Insert, Literal, PartitionField, PartitionFieldKind, PermanentViewColumn, PipelineDatasetKind,
    Query, RefreshSchedule, Set, SetKind, Span, Statement, TableElement, TableOption, TimeZone,
    Use,
};
use krishiv_sql::lexer::{Sym, TokenKind, tokenize};
use krishiv_sql::{ParserOptions, parse_multipart_identifier, parse_statement, redact_sql};
use krishiv_types::{Metadata, StructField, StructType};

use super::nodes::node_name;
use super::{
    AutoCdcSpec, CdcColumns, CdcExpr, FlowQuery, GraphFlow, GraphName, GraphTable, GraphTableKind,
    GraphView, NameScope, PipelineGraphBuilder, ScdType, SourceLocation,
};

/// Registers the definitions of the SQL file `path`, whose text is `text`.
///
/// # Errors
/// The parser's error for text that does not parse (nothing is registered), or
/// `PIPELINE_SQL_GRAPH_ELEMENT_REGISTRATION_ERROR` for a statement a pipeline does not take (the statements
/// before it stay registered).
pub fn register_sql(
    builder: &mut PipelineGraphBuilder,
    path: &str,
    text: &str,
    parser: &ParserOptions,
) -> Result<(), KrishivError> {
    let mut statements = Vec::new();
    for (line, sql) in split_statements(text) {
        let statement = parse_statement(sql, parser).map_err(|e| e.error)?;
        statements.push((Origin { path, line, sql }, statement));
    }
    let mut file = SqlFile {
        scope: builder.scope().clone(),
        sql_conf: BTreeMap::new(),
        builder,
        parser,
    };
    for (origin, statement) in &statements {
        file.register(origin, statement)?;
    }
    Ok(())
}

/// The statements of `text`, each from its first token that is not a comment up to the semicolon, with the
/// line Spark reports for it. Statements of only blanks and comments are left out.
///
/// Spark counts lines up to an offset it adds up from the statements it kept, so each statement left out
/// moves the reported line of the later ones up by its own length. The line is part of the error text, so
/// it is the same here.
fn split_statements(text: &str) -> Vec<(usize, &str)> {
    let mut statements = Vec::new();
    // Where the current piece starts and its first token (bytes), and the UTF-16 units left out so far:
    // Spark's offsets count UTF-16 units.
    let (mut piece, mut start, mut left_out) = (0, None, 0);
    let line_at = |start: usize, left_out: usize| {
        let end = text[..start].encode_utf16().count() - left_out;
        text.encode_utf16()
            .take(end)
            .filter(|unit| *unit == u16::from(b'\n'))
            .count()
            + 1
    };
    for token in tokenize(text) {
        if matches!(token.kind, TokenKind::Sym(Sym::Semi)) {
            match start.take() {
                Some(start) => {
                    statements.push((line_at(start, left_out), &text[start..token.span.start]));
                }
                None => left_out += text[piece..token.span.end].encode_utf16().count(),
            }
            piece = token.span.end;
        } else if start.is_none() && !token.kind.is_trivia() {
            start = Some(token.span.start);
        }
    }
    if let Some(start) = start {
        statements.push((line_at(start, left_out), &text[start..]));
    }
    statements
}

/// Spark's answer to a flow that is neither an insert nor an Auto CDC.
const UNKNOWN_FLOW: &str =
    "Unknown flow type. Only INSERT INTO and AUTO CDC INTO flows are supported.";

/// The `PRIMARY KEY` of a materialized view's maintenance clauses. A deployment keeps no other one, so a
/// clause that asks for more than the default is refused rather than dropped.
fn maintenance(
    origin: &Origin<'_>,
    dataset: &CreatePipelineDataset,
) -> Result<Vec<String>, KrishivError> {
    let Some(view) = &dataset.maintenance else {
        return Ok(Vec::new());
    };
    let refused = if let Some(clause) = view.duplicate_clause {
        Some(format!("A second {clause} clause"))
    } else if !matches!(view.refresh, None | Some(RefreshSchedule::Manual)) {
        Some("A REFRESH schedule".to_owned())
    } else if !matches!(view.incremental, None | Some(IncrementalMode::Auto)) {
        Some("INCREMENTAL ALWAYS or NEVER".to_owned())
    } else if view.on_definition_change_error {
        Some("ON DEFINITION CHANGE ERROR".to_owned())
    } else {
        None
    };
    match refused {
        Some(clause) => Err(origin.refuse(format!(
            "{clause} is not supported in a pipeline definition"
        ))),
        None => Ok(view
            .primary_key
            .iter()
            .map(|key| key.value.clone())
            .collect()),
    }
}

/// Where a statement was written.
struct Origin<'a> {
    path: &'a str,
    line: usize,
    sql: &'a str,
}

impl Origin<'_> {
    fn refuse(&self, message: impl Into<String>) -> KrishivError {
        PipelineSqlGraphElementRegistrationError {
            message: message.into(),
            offending_query: format!("\nOffending query:\n{}\n", redact_sql(self.sql)),
            code_location: format!("Query defined at {}:{}", self.path, self.line),
        }
        .into()
    }

    fn unsupported(&self, node: &str) -> KrishivError {
        self.refuse(format!("Unsupported plan {node} parsed from SQL query"))
    }

    fn location(&self) -> SourceLocation {
        SourceLocation {
            file: Some(self.path.to_owned()),
            line: u32::try_from(self.line).ok(),
        }
    }

    fn query(&self, query: &Query) -> FlowQuery {
        FlowQuery::Sql(self.text(query.span))
    }

    /// The text of this statement at `span`.
    fn text(&self, span: Span) -> String {
        self.sql
            .get(span.start..span.end)
            .unwrap_or(self.sql)
            .to_owned()
    }
}

/// The state of one file: what its `USE` and `SET` statements changed so far.
struct SqlFile<'a> {
    builder: &'a mut PipelineGraphBuilder,
    parser: &'a ParserOptions,
    scope: NameScope,
    sql_conf: BTreeMap<String, String>,
}

impl SqlFile<'_> {
    fn register(&mut self, origin: &Origin<'_>, statement: &Statement) -> Result<(), KrishivError> {
        match statement {
            Statement::Set(set) => self.set(origin, set),
            Statement::Use(command) => self.use_namespace(origin, command),
            Statement::CreatePermanentView(view) => self.view(origin, view),
            Statement::CreateView(view) => {
                let columns = view
                    .columns
                    .iter()
                    .map(|column| column.name.value.clone())
                    .collect::<Vec<_>>();
                let parts = vec![view.name.value.clone()];
                self.temporary_view(origin, parts, None, &columns, &view.query)
            }
            Statement::CreatePipelineDataset(dataset) => self.dataset(origin, dataset),
            Statement::CreateFlow(flow) => self.flow(origin, flow),
            other => Err(origin.unsupported(node_name(other))),
        }
    }

    fn set(&mut self, origin: &Origin<'_>, set: &Set) -> Result<(), KrishivError> {
        // Spark raises these two as classless `RuntimeException`s.
        match &set.kind {
            SetKind::Assign { key, value, .. } => {
                self.sql_conf.insert(key.clone(), value.clone());
                Ok(())
            }
            SetKind::TimeZone {
                zone: TimeZone::Named(zone),
                ..
            } => {
                self.sql_conf
                    .insert("spark.sql.session.timeZone".to_owned(), zone.clone());
                Ok(())
            }
            SetKind::TimeZone { .. } => Err(origin
                .refuse("SET TIME ZONE LOCAL is not supported in a pipeline: name the time zone")),
            SetKind::Show { .. } | SetKind::Verbose => {
                Err(origin.refuse("Invalid SET command without value"))
            }
            _ => Err(origin.refuse("Invalid SET command without key-value pair")),
        }
    }

    fn use_namespace(&mut self, origin: &Origin<'_>, command: &Use) -> Result<(), KrishivError> {
        if command.kind.is_none() {
            return Err(origin.unsupported("SetCatalogAndNamespace"));
        }
        let mut parts = self.name_parts(origin, &command.name)?;
        match (parts.len(), parts.pop()) {
            (1, Some(database)) => self.scope.database = database,
            (2, Some(database)) => {
                self.scope.database = database;
                self.scope.catalog = parts.remove(0);
            }
            (_, last) => {
                // Spark raises this one as a classless `SparkException`.
                parts.extend(last);
                return Err(origin.refuse(format!(
                    "Invalid schema identifier provided on USE command: {}",
                    quote_parts(&parts)
                )));
            }
        }
        Ok(())
    }

    fn dataset(
        &mut self,
        origin: &Origin<'_>,
        dataset: &CreatePipelineDataset,
    ) -> Result<(), KrishivError> {
        let table = &dataset.table;
        let name = GraphName::qualified(self.name_parts(origin, &table.name)?, &self.scope)?;
        // A graph table keeps neither, so a statement that names them is not taken without them.
        if table.location.is_some() {
            return Err(origin.refuse("LOCATION is not supported for a pipeline dataset"));
        }
        if !table.options.is_empty() {
            return Err(origin.refuse("OPTIONS is not supported for a pipeline dataset"));
        }
        let has_columns = table
            .elements
            .iter()
            .any(|element| matches!(element, TableElement::Column(_)));
        if dataset.auto_cdc.is_some() && has_columns {
            return Err(origin.refuse(
                "Explicit column lists are not supported for AUTO CDC streaming tables; omit the column list and let schema be inferred from the flow.",
            ));
        }
        let (partition_cols, clustering_columns) = organization(origin, table)?;
        let primary_key = maintenance(origin, dataset)?;
        let graph_table = GraphTable {
            name: name.clone(),
            kind: match dataset.kind {
                PipelineDatasetKind::MaterializedView => GraphTableKind::MaterializedView,
                PipelineDatasetKind::StreamingTable => GraphTableKind::StreamingTable,
                _ => return Err(origin.unsupported("Command")),
            },
            schema: self.schema(origin, table)?,
            format: table.using.as_ref().map(|format| {
                format
                    .parts
                    .iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join(".")
            }),
            partition_cols,
            clustering_columns,
            primary_key,
            properties: options_of(&table.tblproperties, origin.sql),
            comment: table.comment.clone(),
            location: origin.location(),
        };
        self.builder.add_table(graph_table);
        if let Some(params) = &dataset.auto_cdc {
            return self.auto_cdc_flow(origin, name.clone(), name, params);
        }
        if let Some(query) = &table.as_query {
            self.implicit_flow(origin, name, query);
        }
        Ok(())
    }

    fn view(
        &mut self,
        origin: &Origin<'_>,
        view: &CreatePermanentView,
    ) -> Result<(), KrishivError> {
        let parts = self.name_parts(origin, &view.name)?;
        let Some(query) = &view.query else {
            return Err(origin.unsupported("CreateTempViewUsing"));
        };
        let columns = column_names(origin, &view.columns)?;
        if view.temporary {
            return self.temporary_view(origin, parts, view.comment.clone(), &columns, query);
        }
        let name = GraphName::qualified(parts, &self.scope)?;
        self.builder.add_view(GraphView {
            name: name.clone(),
            persisted: true,
            properties: options_of(&view.tblproperties, origin.sql),
            comment: view.comment.clone(),
            location: origin.location(),
        });
        self.view_flow(origin, name, &columns, query);
        Ok(())
    }

    fn temporary_view(
        &mut self,
        origin: &Origin<'_>,
        parts: Vec<String>,
        comment: Option<String>,
        columns: &[String],
        query: &Query,
    ) -> Result<(), KrishivError> {
        if parts.len() != 1 {
            // Spark's own class for this is missing from its error file, so it answers an internal error.
            return Err(origin.refuse(format!(
                "Temporary view with multipart name '{}' is not supported.",
                quote_parts(&parts)
            )));
        }
        let name = GraphName::unqualified(parts);
        self.builder.add_view(GraphView {
            name: name.clone(),
            persisted: false,
            properties: BTreeMap::new(),
            comment,
            location: origin.location(),
        });
        self.view_flow(origin, name, columns, query);
        Ok(())
    }

    /// The flow of a view, whose declared columns rename its query's output. A count that does
    /// not match the query's fails analysis, as any table alias list does.
    fn view_flow(
        &mut self,
        origin: &Origin<'_>,
        name: GraphName,
        columns: &[String],
        query: &Query,
    ) {
        let mut flow = origin.query(query);
        if let FlowQuery::Sql(text) = &mut flow
            && !columns.is_empty()
        {
            let aliases: Vec<String> = columns
                .iter()
                .map(|column| format!("`{}`", column.replace('`', "``")))
                .collect();
            // The newlines keep a trailing `--` comment from swallowing the rest.
            *text = format!(
                "SELECT * FROM (\n{text}\n) AS __krishiv_view({})",
                aliases.join(", ")
            );
        }
        self.add_flow(origin, name.clone(), name, flow);
    }

    /// The flow a dataset's own query is.
    fn implicit_flow(&mut self, origin: &Origin<'_>, name: GraphName, query: &Query) {
        self.add_flow(origin, name.clone(), name, origin.query(query));
    }

    fn add_flow(
        &mut self,
        origin: &Origin<'_>,
        name: GraphName,
        target: GraphName,
        query: FlowQuery,
    ) {
        self.builder.add_flow(GraphFlow {
            name,
            target,
            query,
            scope: self.scope.clone(),
            sql_conf: self.sql_conf.clone(),
            location: origin.location(),
        });
    }

    fn flow(&mut self, origin: &Origin<'_>, flow: &CreateFlow) -> Result<(), KrishivError> {
        let parts = self.name_parts(origin, &flow.name)?;
        if parts.len() != 1 {
            return Err(MultipartFlowNameNotSupported {
                flow_name: parts.join("."),
            }
            .into());
        }
        let name = GraphName::qualified(parts, &self.scope)?;
        match &flow.body {
            FlowBody::Insert(insert) => self.insert_flow(origin, name, insert),
            FlowBody::AutoCdc(flow) => {
                let target = self.name_parts(origin, &flow.target)?;
                let target = GraphName::qualified(target, &self.scope)?;
                self.auto_cdc_flow(origin, name, target, &flow.params)
            }
            _ => Err(origin.refuse(UNKNOWN_FLOW)),
        }
    }

    fn auto_cdc_flow(
        &mut self,
        origin: &Origin<'_>,
        name: GraphName,
        target: GraphName,
        params: &AutoCdc,
    ) -> Result<(), KrishivError> {
        let scd_type = match params.scd_type.as_deref() {
            Some("2") => ScdType::Type2,
            _ => ScdType::Type1,
        };
        if params.track_history.is_some() && scd_type != ScdType::Type2 {
            return Err(origin.refuse("AUTO CDC TRACK HISTORY requires STORED AS SCD TYPE 2."));
        }
        // The parser refuses a flow without `SEQUENCE BY`.
        let Some(sequence_by) = &params.sequence_by else {
            return Err(origin.refuse(UNKNOWN_FLOW));
        };
        let expr = |expr: &Expr| CdcExpr::Sql(origin.text(expr.span));
        let spec = AutoCdcSpec {
            source: origin.text(params.source.span),
            keys: names(&params.keys),
            sequence_by: expr(sequence_by),
            delete_when: params.delete_when.as_ref().map(expr),
            columns: params.columns.as_ref().map(selection),
            scd_type,
            track_history: params.track_history.as_ref().map(selection),
            case_sensitive: self.parser.case_sensitive,
        };
        self.add_flow(origin, name, target, FlowQuery::AutoCdc(Box::new(spec)));
        Ok(())
    }

    fn insert_flow(
        &mut self,
        origin: &Origin<'_>,
        name: GraphName,
        insert: &Insert,
    ) -> Result<(), KrishivError> {
        let [insert] = insert.clauses.as_slice() else {
            return Err(origin.refuse(UNKNOWN_FLOW));
        };
        let refusals = [
            (
                insert.partition.is_some(),
                "Partition spec may not be specified for flow target.",
            ),
            (
                !insert.columns.is_empty(),
                "Column schema may not be specified for flow target.",
            ),
            (insert.overwrite, "INSERT OVERWRITE flows not supported."),
            (
                insert.if_not_exists,
                "IF NOT EXISTS not supported for flows.",
            ),
            (!insert.by_name, "Only INSERT INTO by name flows supported."),
        ];
        if let Some((_, message)) = refusals.iter().find(|(refused, _)| *refused) {
            return Err(origin.refuse(*message));
        }
        let target = GraphName::qualified(self.name_parts(origin, &insert.name)?, &self.scope)?;
        self.add_flow(origin, name, target, origin.query(&insert.query));
        Ok(())
    }

    /// The parts of a name, `IDENTIFIER('a.b')` included.
    fn name_parts(&self, origin: &Origin<'_>, name: &DdlName) -> Result<Vec<String>, KrishivError> {
        let name = match name {
            DdlName::Parts(name) => name.clone(),
            DdlName::Dynamic(dynamic) => match &dynamic.expr.kind {
                ExprKind::Literal(Literal::String(text)) => {
                    parse_multipart_identifier(text, self.parser).map_err(|e| e.error)?
                }
                _ => {
                    return Err(origin
                        .refuse("IDENTIFIER() takes a string literal in a pipeline definition"));
                }
            },
            _ => return Err(origin.refuse("Unsupported name in a pipeline definition")),
        };
        Ok(name.parts.into_iter().map(|part| part.value).collect())
    }

    /// The columns a dataset was written with, if any.
    fn schema(
        &self,
        origin: &Origin<'_>,
        table: &CreateTable,
    ) -> Result<Option<StructType>, KrishivError> {
        let fields = table
            .elements
            .iter()
            .filter_map(|element| match element {
                TableElement::Column(column) => Some(field(origin, column)),
                _ => None,
            })
            .collect::<Result<Vec<_>, _>>()?;
        if fields.is_empty() {
            return Ok(None);
        }
        check_column_name_duplication(
            fields.iter().map(StructField::name),
            self.parser.case_sensitive,
        )?;
        Ok(Some(StructType::new(fields)))
    }
}

fn selection(columns: &ColumnSelection) -> CdcColumns {
    match columns {
        ColumnSelection::Only(columns) => CdcColumns::Only(names(columns)),
        ColumnSelection::Except(columns) => CdcColumns::Except(names(columns)),
    }
}

fn names(columns: &[Ident]) -> Vec<String> {
    columns.iter().map(|column| column.value.clone()).collect()
}

fn field(origin: &Origin<'_>, column: &ColumnDef) -> Result<StructField, KrishivError> {
    let ColumnName::Ident(name) = &column.name else {
        return Err(origin.refuse("A column of a pipeline dataset must have a plain name"));
    };
    if column.generated.is_some() || column.default.is_some() {
        return Err(origin.refuse(format!(
            "Column {} of a pipeline dataset may not have a default or generated value",
            quote_parts(std::slice::from_ref(&name.value))
        )));
    }
    let field = StructField::new(
        name.value.clone(),
        column.data_type.to_data_type()?,
        !column.not_null,
    );
    Ok(match &column.comment {
        Some(comment) => field.with_metadata(Metadata::with_comment(comment.clone())),
        None => field,
    })
}

/// The partition and clustering columns, which a pipeline takes only as plain top-level columns.
fn organization(
    origin: &Origin<'_>,
    table: &CreateTable,
) -> Result<(Vec<String>, Vec<String>), KrishivError> {
    let mut transform = None;
    let mut partitions = Vec::new();
    for PartitionField { kind, .. } in &table.partitioned_by {
        let name = match kind {
            PartitionFieldKind::Transform(t) if !t.args.is_empty() => {
                transform.get_or_insert(t.span);
                continue;
            }
            PartitionFieldKind::Transform(t) => match &t.name {
                DdlName::Parts(name) => name.parts.iter().map(|p| p.value.clone()).collect(),
                _ => Vec::new(),
            },
            PartitionFieldKind::Column(c) => match &c.name {
                ColumnName::Ident(name) => vec![name.value.clone()],
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        partitions.push(
            single(name)
                .ok_or_else(|| origin.refuse("Multipart partition identifier not allowed."))?,
        );
    }
    let mut clusters = Vec::new();
    for name in &table.cluster_by {
        let parts = name.parts.iter().map(|p| p.value.clone()).collect();
        clusters.push(
            single(parts)
                .ok_or_else(|| origin.refuse("Multipart cluster identifier not allowed."))?,
        );
    }
    if let Some(span) = transform {
        let text = origin.sql.get(span.start..span.end).unwrap_or_default();
        return Err(origin.refuse(format!("Invalid partitioning transform ({text})")));
    }
    Ok((partitions, clusters))
}

fn single(mut parts: Vec<String>) -> Option<String> {
    if parts.len() == 1 { parts.pop() } else { None }
}

/// The names a view declares for its columns.
fn column_names(
    origin: &Origin<'_>,
    columns: &[PermanentViewColumn],
) -> Result<Vec<String>, KrishivError> {
    columns
        .iter()
        .map(|column| match &column.name {
            ColumnName::Ident(ident) => Ok(ident.value.clone()),
            _ => Err(origin.unsupported("IDENTIFIER() column names")),
        })
        .collect()
}

/// Table properties as Spark keeps them: the key's parts joined with dots, the value's text unquoted.
fn options_of(options: &[TableOption], sql: &str) -> BTreeMap<String, String> {
    options
        .iter()
        .map(|option| {
            let key = option
                .key
                .parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join(".");
            let value = match option.value.as_ref().map(|v| (&v.kind, v.span)) {
                Some((ExprKind::Literal(Literal::String(text)), _)) => text.clone(),
                Some((_, span)) => sql
                    .get(span.start..span.end)
                    .unwrap_or_default()
                    .trim()
                    .to_owned(),
                None => String::new(),
            };
            (key, value)
        })
        .collect()
}
