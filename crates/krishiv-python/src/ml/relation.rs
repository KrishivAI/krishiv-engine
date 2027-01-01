// SPDX-License-Identifier: Apache-2.0
//! The query of a loader plan as a stored Spark Connect relation (ADR 0081).
//!
//! A plan file never holds a resolved plan or Python code. It holds the
//! unresolved query as the `Relation` message a Spark Connect client would
//! send, limited to what the loader can run: one Parquet file read with
//! projections and filters above it. [`encode`] is the inverse of
//! `krishiv_connect::translate` for exactly that part. Both directions hold
//! an accept-list: a field, a node or an expression this file does not name
//! is refused, never dropped.
//!
//! No `pyo3` here, so the tests compile it on its own (`ml/tests.rs`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_common::error::{
    KrishivError, KrishivMlLoaderInvalidPlanFile, KrishivUnsupportedFeature,
};
use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::translate::{TranslateConf, translate_relation};
use krishiv_connect::wire;
use krishiv_connect_server::execute::schema::proto_type;
use krishiv_plan::{
    CastMode, ColumnRef, Expr, ExprNode, FunctionCall, Literal, LogicalPlan, Plan, PlanId,
    PlanNode, ReadSource,
};
use krishiv_types::DataType;
use pb::expression::{self, ExprType, literal::LiteralType};
use pb::relation::RelType;
use prost::Message;

type Result<T> = std::result::Result<T, KrishivError>;

/// The options of a stored Parquet read, in lower case. Everything else is
/// refused, so an endpoint, a credential or a class name never gets into a
/// plan file or out of one.
const READ_OPTIONS: [&str; 13] = [
    "bloomfilter",
    "datetimerebasemode",
    "dictionaryfilter",
    "int96rebasemode",
    "latematerialization",
    "mergeschema",
    "nanostypesknown",
    "pageindex",
    "recursivefilelookup",
    "spark.sql.legacy.parquet.nanosaslong",
    "spark.sql.parquet.binaryasstring",
    "spark.sql.parquet.int96astimestamp",
    "timestampnanostypes",
];

/// A query as the bytes a plan file stores, with the plan those bytes decode
/// to. The plan hash covers the decoded plan, not the caller's, so that it
/// does not depend on whether SQL or a DataFrame method built the query.
#[derive(Debug)]
pub(crate) struct StoredQuery {
    /// The encoded `Relation`.
    pub(crate) bytes: Vec<u8>,
    /// The unresolved plan the bytes decode to.
    pub(crate) plan: Plan,
}

/// Encodes the unresolved query `root`.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a query the loader does not run, naming
/// the part.
pub(crate) fn encode(root: &LogicalPlan) -> Result<StoredQuery> {
    let bytes = relation(root)?.encode_to_vec();
    let plan = decode(&bytes)?;
    // What the decoder made must encode to the same bytes, or the file would
    // describe another query than the one the caller wrote.
    // `ReadSource` may gain a field `read` does not know: the sources are compared whole.
    if relation(plan.root())?.encode_to_vec() != bytes
        || source_of(root)? != source_of(plan.root())?
    {
        return Err(unsupported(
            "a query that does not keep its form in a loader plan file",
        ));
    }
    Ok(StoredQuery { bytes, plan })
}

/// The read under a chain of one-input nodes, its format in lower case.
fn source_of(root: &LogicalPlan) -> Result<Option<ReadSource>> {
    let mut node = root;
    while let Some(input) = input_of(&node.node)? {
        node = input;
    }
    let PlanNode::Read(source) = &node.node else {
        return Ok(None);
    };
    let mut source = source.clone();
    if let ReadSource::Files { format, .. } = &mut source {
        format.make_ascii_lowercase();
    }
    Ok(Some(source))
}

/// The paths the query reads, one a line: the table's identity in a plan file.
pub(crate) fn table_of(root: &LogicalPlan) -> Result<String> {
    match source_of(root)? {
        Some(ReadSource::Files { paths, .. }) => {
            let paths: Result<Vec<String>> = paths.iter().map(plain).collect();
            Ok(paths?.join("\n"))
        }
        _ => Err(unsupported(
            "a loader over anything but Parquet files (spark.read.parquet)",
        )),
    }
}

/// Whether the query has a filter, so that the rows of a row group have to be
/// counted by reading it.
pub(crate) fn drops_rows(root: &LogicalPlan) -> Result<bool> {
    let mut node = root;
    loop {
        if matches!(node.node, PlanNode::Filter { .. }) {
            return Ok(true);
        }
        match input_of(&node.node)? {
            Some(input) => node = input,
            None => return Ok(false),
        }
    }
}

/// Decodes a stored query. The message is checked against the accept-list
/// before anything is translated, so an inline function, local data or a
/// cached relation in an edited file is refused unread.
///
/// # Errors
/// `KRISHIV_ML_LOADER.INVALID_PLAN_FILE` for a message the loader does not
/// write.
pub(crate) fn decode(bytes: &[u8]) -> Result<Plan> {
    let message = wire::decode_relation(bytes)?;
    check_stored(&message)?;
    translate_relation(&message, &TranslateConf::default())
}

fn relation(root: &LogicalPlan) -> Result<pb::Relation> {
    // From the result down to the read.
    let mut chain = vec![root];
    let mut node = root;
    while let Some(input) = input_of(&node.node)? {
        chain.push(input);
        node = input;
    }
    let mut referenced = BTreeSet::new();
    for plan in &chain {
        for expr in expressions_of(&plan.node) {
            collect_plan_ids(expr, &mut referenced);
        }
    }
    // A session numbers its DataFrames, so the ids differ between two
    // processes with the same query. Only the ids a column refers to are
    // kept, numbered by their first place on the chain.
    let mut ids = BTreeMap::new();
    for id in chain.iter().filter_map(|plan| plan.origin.plan_id) {
        if referenced.contains(&id) && !ids.contains_key(&id) {
            let next = i64::try_from(ids.len()).unwrap_or(i64::MAX);
            ids.insert(id, next);
        }
    }
    if referenced.iter().any(|id| !ids.contains_key(id)) {
        return Err(unsupported(
            "a loader query with a column of a DataFrame that is not part of the query",
        ));
    }
    let mut encoded: Option<pb::Relation> = None;
    for plan in chain.into_iter().rev() {
        let rel_type = rel_type(&plan.node, encoded.take().map(Box::new), &ids)?;
        let plan_id = plan.origin.plan_id.and_then(|id| ids.get(&id).copied());
        encoded = Some(pb::Relation {
            common: plan_id.map(|id| pb::RelationCommon {
                plan_id: Some(id),
                ..Default::default()
            }),
            rel_type: Some(rel_type),
        });
    }
    encoded.ok_or_else(|| unsupported("a loader query without a table"))
}

/// The input of an accepted node; `None` for the read at the bottom.
fn input_of(node: &PlanNode) -> Result<Option<&LogicalPlan>> {
    match node {
        PlanNode::Read(_) => Ok(None),
        PlanNode::Project { input, .. }
        | PlanNode::WithColumns { input, .. }
        | PlanNode::Filter { input, .. }
        | PlanNode::SubqueryAlias { input, .. } => Ok(Some(input)),
        _ => Err(unsupported(
            "a loader query other than one Parquet read with projections and filters \
             (no join, aggregate, sort, limit, union, sample or SQL text; write the result to \
             Parquet and load that)",
        )),
    }
}

fn expressions_of(node: &PlanNode) -> Vec<&Expr> {
    match node {
        PlanNode::Project { exprs, .. } => exprs.iter().map(AsRef::as_ref).collect(),
        PlanNode::WithColumns { columns, .. } => columns.iter().map(|(_, e)| e.as_ref()).collect(),
        PlanNode::Filter { predicate, .. } => vec![predicate.as_ref()],
        _ => Vec::new(),
    }
}

/// The plan ids of the columns under `expr`. A node that is not accepted is
/// refused when it is encoded, so its columns do not matter here.
fn collect_plan_ids(expr: &Expr, into: &mut BTreeSet<PlanId>) {
    match &expr.node {
        ExprNode::Column(column) => into.extend(column.plan_id),
        ExprNode::Function(call) => {
            for arg in &call.args {
                collect_plan_ids(arg, into);
            }
        }
        ExprNode::Cast { expr, .. } | ExprNode::Alias { expr, .. } => collect_plan_ids(expr, into),
        _ => {}
    }
}

fn rel_type(
    node: &PlanNode,
    input: Option<Box<pb::Relation>>,
    ids: &BTreeMap<PlanId, i64>,
) -> Result<RelType> {
    Ok(match node {
        PlanNode::Read(source) => RelType::Read(read(source)?),
        PlanNode::Project { input: _, exprs } => RelType::Project(Box::new(pb::Project {
            input,
            expressions: exprs
                .iter()
                .map(|e| expression(e, ids))
                .collect::<Result<_>>()?,
        })),
        PlanNode::WithColumns { input: _, columns } => {
            RelType::WithColumns(Box::new(pb::WithColumns {
                input,
                aliases: columns
                    .iter()
                    .map(|(name, e)| alias(name, e, ids))
                    .collect::<Result<_>>()?,
            }))
        }
        PlanNode::Filter {
            input: _,
            predicate,
        } => RelType::Filter(Box::new(pb::Filter {
            input,
            condition: Some(expression(predicate, ids)?),
        })),
        PlanNode::SubqueryAlias {
            input: _,
            alias,
            columns,
        } => {
            if !columns.is_empty() {
                return Err(unsupported(
                    "a table alias with column names in a loader query",
                ));
            }
            RelType::SubqueryAlias(Box::new(pb::SubqueryAlias {
                input,
                alias: alias.clone(),
                qualifier: Vec::new(),
            }))
        }
        _ => return Err(unsupported("this relation in a loader query")),
    })
}

fn read(source: &ReadSource) -> Result<pb::Read> {
    let ReadSource::Files {
        format,
        paths,
        options,
        schema,
        time_travel,
        ..
    } = source
    else {
        return Err(unsupported(
            "a loader over anything but Parquet files (spark.read.parquet)",
        ));
    };
    if !format.eq_ignore_ascii_case("parquet") {
        return Err(unsupported(format!("a loader over {format} files")));
    }
    if time_travel.is_some() {
        return Err(unsupported("time travel in a loader query"));
    }
    for name in options.keys() {
        check_option(name).map_err(unsupported)?;
    }
    Ok(pb::Read {
        is_streaming: false,
        read_type: Some(pb::read::ReadType::DataSource(pb::read::DataSource {
            format: Some("parquet".to_owned()),
            schema: schema.as_ref().map(|s| DataType::Struct(s.clone()).json()),
            options: options
                .iter()
                .map(|(name, value)| Ok((name.clone(), plain(value)?)))
                .collect::<Result<_>>()?,
            paths: paths.iter().map(plain).collect::<Result<_>>()?,
            predicates: Vec::new(),
            source_name: None,
        })),
    })
}

fn check_option(name: &str) -> std::result::Result<(), String> {
    if READ_OPTIONS.contains(&name.to_ascii_lowercase().as_str()) {
        Ok(())
    } else {
        Err(format!("the read option {name} in a loader query"))
    }
}

/// The text of an option or a path. A credential is refused: the file would
/// have to hold it, or lose it.
fn plain(value: &OptionValue) -> Result<String> {
    match value {
        OptionValue::Plain(text) => Ok(text.clone()),
        OptionValue::Secret(SecretValue::Reference { .. }) => Err(unsupported(
            "a secret reference in the read of a loader query",
        )),
        _ => Err(unsupported(
            "a credential written into the read of a loader query (keep it in a secret scope and \
             name it in the session's storage settings with secret('scope', 'key'))",
        )),
    }
}

fn alias(name: &str, expr: &Expr, ids: &BTreeMap<PlanId, i64>) -> Result<expression::Alias> {
    Ok(expression::Alias {
        expr: Some(Box::new(expression(expr, ids)?)),
        name: vec![name.to_owned()],
        metadata: None,
    })
}

fn expression(expr: &Expr, ids: &BTreeMap<PlanId, i64>) -> Result<pb::Expression> {
    let expr_type = match &expr.node {
        ExprNode::Column(column) => ExprType::UnresolvedAttribute(attribute(column, ids)?),
        ExprNode::Literal(value) => ExprType::Literal(literal(value)?),
        ExprNode::Function(call) => ExprType::UnresolvedFunction(function(call, ids)?),
        ExprNode::Cast { expr, to, mode } => ExprType::Cast(Box::new(expression::Cast {
            expr: Some(Box::new(expression(expr, ids)?)),
            eval_mode: match mode {
                CastMode::Default => expression::cast::EvalMode::Unspecified,
                CastMode::Legacy => expression::cast::EvalMode::Legacy,
                CastMode::Ansi => expression::cast::EvalMode::Ansi,
                CastMode::Try => expression::cast::EvalMode::Try,
                _ => return Err(unsupported("this kind of cast in a loader query")),
            }
            .into(),
            cast_to_type: Some(expression::cast::CastToType::Type(proto_type(to)?)),
        })),
        ExprNode::Alias { expr, name } => ExprType::Alias(Box::new(alias(name, expr, ids)?)),
        ExprNode::Field { .. } => {
            return Err(unsupported(
                "getField on an expression in a loader query (write the dotted column name)",
            ));
        }
        ExprNode::Star(..) => {
            return Err(unsupported("* in a loader query (name the columns)"));
        }
        _ => {
            return Err(unsupported(
                "a loader query with an expression other than columns, literals, casts, aliases \
                 and one-row functions",
            ));
        }
    };
    Ok(pb::Expression {
        common: None,
        expr_type: Some(expr_type),
    })
}

fn attribute(
    column: &ColumnRef,
    ids: &BTreeMap<PlanId, i64>,
) -> Result<expression::UnresolvedAttribute> {
    let ColumnRef {
        name,
        plan_id,
        by_identifier,
        metadata,
    } = column;
    if *metadata {
        return Err(unsupported("metadataColumn() in a loader query"));
    }
    if *by_identifier {
        return Err(unsupported("IDENTIFIER() in a loader query"));
    }
    let plan_id = match plan_id {
        None => None,
        Some(id) => Some(*ids.get(id).ok_or_else(|| {
            unsupported("a loader query with a column of a DataFrame that is not part of it")
        })?),
    };
    Ok(expression::UnresolvedAttribute {
        // Every part is quoted. `names::quote_parts` is for messages: it
        // leaves out the generated name of a subquery.
        unparsed_identifier: name
            .iter()
            .map(|part| format!("`{}`", part.replace('`', "``")))
            .collect::<Vec<_>>()
            .join("."),
        plan_id,
        is_metadata_column: None,
    })
}

fn function(
    call: &FunctionCall,
    ids: &BTreeMap<PlanId, i64>,
) -> Result<expression::UnresolvedFunction> {
    let FunctionCall {
        name,
        qualifier,
        args,
        arg_names,
        distinct,
        filter,
        within_group,
        // How SQL text spelt the call: it changes messages, not values.
        sql_operator: _,
    } = call;
    if !qualifier.is_empty() {
        return Err(unsupported(format!(
            "the function {name} with a catalog or schema name in a loader query"
        )));
    }
    if *distinct || filter.is_some() || !within_group.is_empty() {
        return Err(unsupported("an aggregate in a loader query"));
    }
    if arg_names.iter().any(Option::is_some) {
        return Err(unsupported(format!(
            "named arguments of the function {name} in a loader query"
        )));
    }
    Ok(expression::UnresolvedFunction {
        function_name: name.clone(),
        arguments: args
            .iter()
            .map(|e| expression(e, ids))
            .collect::<Result<_>>()?,
        is_distinct: false,
        is_user_defined_function: false,
        is_internal: None,
    })
}

/// A literal with its whole type at the root, which is where the decoder
/// reads the type of nested members from.
fn literal(value: &Literal) -> Result<expression::Literal> {
    let data_type = match value {
        Literal::Decimal { data_type, .. } => Some(DataType::Decimal(*data_type)),
        Literal::YearMonthInterval { start, end, .. } => Some(DataType::YearMonthInterval {
            start: *start,
            end: *end,
        }),
        Literal::DayTimeInterval { start, end, .. } => Some(DataType::DayTimeInterval {
            start: *start,
            end: *end,
        }),
        Literal::Array { data_type, .. } => Some(DataType::Array(Arc::clone(data_type))),
        Literal::KeyValueMap { data_type, .. } => Some(DataType::Map(Arc::clone(data_type))),
        Literal::Struct { data_type, .. } => Some(DataType::Struct(data_type.as_ref().clone())),
        _ => None,
    };
    Ok(expression::Literal {
        data_type: data_type.as_ref().map(proto_type).transpose()?,
        literal_type: Some(literal_type(value)?),
    })
}

fn member(value: &Literal) -> Result<expression::Literal> {
    Ok(expression::Literal {
        data_type: None,
        literal_type: Some(literal_type(value)?),
    })
}

fn literal_type(value: &Literal) -> Result<LiteralType> {
    Ok(match value {
        Literal::Null(t) => LiteralType::Null(proto_type(t.as_ref().unwrap_or(&DataType::Null))?),
        Literal::Boolean(v) => LiteralType::Boolean(*v),
        Literal::Byte(v) => LiteralType::Byte(i32::from(*v)),
        Literal::Short(v) => LiteralType::Short(i32::from(*v)),
        Literal::Integer(v) => LiteralType::Integer(*v),
        Literal::Long(v) => LiteralType::Long(*v),
        Literal::Float(v) => LiteralType::Float(*v),
        Literal::Double(v) => LiteralType::Double(*v),
        Literal::Decimal {
            unscaled,
            data_type,
        } => LiteralType::Decimal(expression::literal::Decimal {
            value: decimal_text(*unscaled, usize::from(data_type.scale())),
            precision: Some(i32::from(data_type.precision())),
            scale: Some(i32::from(data_type.scale())),
        }),
        Literal::String(v) => LiteralType::String(v.clone()),
        Literal::Binary(v) => LiteralType::Binary(v.clone()),
        Literal::Date(v) => LiteralType::Date(*v),
        Literal::Timestamp(v) => LiteralType::Timestamp(*v),
        Literal::TimestampNtz(v) => LiteralType::TimestampNtz(*v),
        Literal::YearMonthInterval { months, .. } => LiteralType::YearMonthInterval(*months),
        Literal::DayTimeInterval { micros, .. } => LiteralType::DayTimeInterval(*micros),
        Literal::CalendarInterval {
            months,
            days,
            micros,
        } => LiteralType::CalendarInterval(expression::literal::CalendarInterval {
            months: *months,
            days: *days,
            microseconds: *micros,
        }),
        Literal::Array { elements, .. } => LiteralType::Array(expression::literal::Array {
            elements: elements.iter().map(member).collect::<Result<_>>()?,
            ..Default::default()
        }),
        Literal::KeyValueMap { entries, .. } => LiteralType::Map(expression::literal::Map {
            keys: entries
                .iter()
                .map(|(k, _)| member(k))
                .collect::<Result<_>>()?,
            values: entries
                .iter()
                .map(|(_, v)| member(v))
                .collect::<Result<_>>()?,
            ..Default::default()
        }),
        Literal::Struct { fields, .. } => LiteralType::Struct(expression::literal::Struct {
            elements: fields.iter().map(member).collect::<Result<_>>()?,
            ..Default::default()
        }),
        _ => return Err(unsupported("this kind of literal in a loader query")),
    })
}

/// `unscaled` with `scale` digits after the point, in plain notation.
fn decimal_text(unscaled: i128, scale: usize) -> String {
    let sign = if unscaled < 0 { "-" } else { "" };
    let digits = format!("{:0>width$}", unscaled.unsigned_abs(), width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    if scale == 0 {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fraction}")
    }
}

/// Refuses every message [`encode`] does not write.
fn check_stored(root: &pb::Relation) -> Result<()> {
    let mut relation = root;
    loop {
        let input = match &relation.rel_type {
            Some(RelType::Read(read)) => return check_stored_read(read),
            Some(RelType::Project(p)) => {
                p.expressions.iter().try_for_each(check_stored_expression)?;
                &p.input
            }
            Some(RelType::WithColumns(w)) => {
                w.aliases.iter().try_for_each(check_stored_alias)?;
                &w.input
            }
            Some(RelType::Filter(f)) => {
                check_stored_expression(present(f.condition.as_ref())?)?;
                &f.input
            }
            Some(RelType::SubqueryAlias(a)) => &a.input,
            _ => return Err(not_stored("a relation")),
        };
        relation = present(input.as_deref())?;
    }
}

fn check_stored_read(read: &pb::Read) -> Result<()> {
    let Some(pb::read::ReadType::DataSource(source)) = &read.read_type else {
        return Err(not_stored("a table"));
    };
    let parquet = source.format.as_deref() == Some("parquet");
    if read.is_streaming
        || !parquet
        || !source.predicates.is_empty()
        || source.source_name.is_some()
    {
        return Err(not_stored("a read"));
    }
    source
        .options
        .keys()
        .try_for_each(|name| check_option(name).map_err(|what| not_stored(&what)))
}

fn check_stored_alias(alias: &expression::Alias) -> Result<()> {
    if alias.name.len() != 1 || alias.metadata.is_some() {
        return Err(not_stored("an alias"));
    }
    check_stored_expression(present(alias.expr.as_deref())?)
}

fn check_stored_expression(expr: &pb::Expression) -> Result<()> {
    match &expr.expr_type {
        Some(ExprType::Literal(_) | ExprType::UnresolvedAttribute(_)) => Ok(()),
        Some(ExprType::UnresolvedFunction(f)) => {
            if f.is_distinct || f.is_user_defined_function || f.is_internal.is_some() {
                return Err(not_stored("a function call"));
            }
            f.arguments.iter().try_for_each(check_stored_expression)
        }
        Some(ExprType::Cast(c)) => check_stored_expression(present(c.expr.as_deref())?),
        Some(ExprType::Alias(a)) => check_stored_alias(a),
        _ => Err(not_stored("an expression")),
    }
}

fn present<T>(field: Option<T>) -> Result<T> {
    field.ok_or_else(|| not_stored("a missing part"))
}

fn not_stored(what: &str) -> KrishivError {
    KrishivMlLoaderInvalidPlanFile {
        reason: format!("its query holds {what} that a loader plan never stores"),
    }
    .into()
}

pub(crate) fn unsupported(feature: impl Into<String>) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.into(),
    }
    .into()
}
