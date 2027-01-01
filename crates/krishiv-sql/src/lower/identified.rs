// SPDX-License-Identifier: Apache-2.0
//! Lowering a statement whose `IDENTIFIER(..)` clauses the session substituted before parsing
//! (`krishiv-session` `identifier_clause.rs`): the substituted names' spans mark their columns
//! [`by_identifier`](krishiv_plan::ColumnRef::by_identifier), so the analyzer names a select
//! item of one as Spark names the clause (by the SQL of what it resolves to).

use krishiv_plan::{Origin, Plan, SourceId};

use super::{Lowerer, R, err};
use crate::ast::{Query, Span};

/// [`lower_with`](crate::lower_with) for a statement whose `IDENTIFIER(..)` clauses the caller
/// substituted before parsing: a column whose span is one of `identifier_spans` (the substituted
/// names, in the parsed text) is marked
/// [`ColumnRef::by_identifier`](krishiv_plan::ColumnRef::by_identifier), so the analyzer names
/// it as Spark names the clause.
///
/// # Errors
/// As for [`lower`](crate::lower).
pub fn lower_identified(
    query: &Query,
    source: SourceId,
    case_sensitive: bool,
    identifier_spans: &[Span],
) -> R<Plan> {
    let mut l = Lowerer::new(
        source,
        query.span,
        case_sensitive,
        identifier_spans.to_vec(),
    );
    let plan = l.query(query)?;
    Plan::try_new(plan).map_err(|e| err(e, query.span))
}

/// [`lower`](crate::lower) for the query of a pipeline's dataset or flow, where `STREAM t` is a read
/// of `t`: the plan names what the definition reads and has the schema it produces. Whether a read
/// is streaming stays in the definition's own text; [`lower_definition_streams`] tells it.
///
/// # Errors
/// As for [`lower`](crate::lower), and `KRISHIV_UNSUPPORTED_FEATURE` for a `WATERMARK` on a stream.
pub fn lower_definition(query: &Query, source: SourceId) -> R<Plan> {
    lower_definition_streams(query, source).map(|(plan, _)| plan)
}

/// [`lower_definition`], with the origin of every relation the definition reads through `STREAM`. A
/// streamed table is the plan's read node of that origin; an origin no read node has is that of a table function.
///
/// # Errors
/// As for [`lower_definition`].
pub fn lower_definition_streams(query: &Query, source: SourceId) -> R<(Plan, Vec<Origin>)> {
    let mut l = Lowerer::new(source, query.span, false, Vec::new());
    l.streams = Some(Vec::new());
    let plan = l.query(query)?;
    let plan = Plan::try_new(plan).map_err(|e| err(e, query.span))?;
    Ok((plan, l.streams.unwrap_or_default()))
}

impl Lowerer {
    pub(super) fn new(
        source: SourceId,
        root: Span,
        case_sensitive: bool,
        identifier_spans: Vec<Span>,
    ) -> Self {
        Self {
            source,
            depth: 0,
            root,
            windows: Vec::new(),
            recursive: 0,
            case_sensitive,
            identifier_spans,
            streams: None,
        }
    }

    /// Whether the column at `sp` is a name the session substituted for a clause, or such a name
    /// followed by field parts (`IDENTIFIER('c1').c2`, which Spark 4.2.0 names `c1.c2` while
    /// `(c1).c2` is `c2`).
    pub(super) fn by_identifier(&self, sp: Span) -> bool {
        // `Span`'s `==` ignores positions; compare the byte offsets. A substituted name is whole
        // identifier tokens, so a column starting where one starts holds it as leading parts.
        self.identifier_spans
            .iter()
            .any(|s| s.start == sp.start && s.end <= sp.end)
    }
}
