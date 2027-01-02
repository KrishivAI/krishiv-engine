// SPDX-License-Identifier: Apache-2.0
//! The hashes of a stream-stream join, and the rows of a stream-static one.

use std::collections::HashMap;

use arrow_schema::Schema;
use krishiv_common::error::KrishivError;
use krishiv_exec::JoinType;
use krishiv_exec::physical::{
    HashJoinPlan, Residual, StreamJoinBound, StreamJoinColumn, StreamJoinRange, StreamJoinSide,
    StreamJoinType, StreamSymmetricJoinPlan,
};
use krishiv_plan::DefinitionHasher;
use krishiv_types::DataType;

use super::{Definition, expr_hash, internal, low};
use crate::plan_check::OperatorHashes;

#[cfg(test)]
mod tests;

impl Definition {
    /// The hashes of the join `plan` of the rows `left` and `right`, and its own rows: the left columns, then the
    /// right ones unless it is a left semi join. The inputs and the keys are the lineage; which rows it returns and
    /// how long it keeps them are the detail.
    pub(crate) fn join(
        left: &Self,
        right: &Self,
        plan: &StreamSymmetricJoinPlan,
    ) -> Result<(OperatorHashes, Self), KrishivError> {
        let part = |hasher: DefinitionHasher, side: &Self, key: StreamJoinColumn| {
            // 0 for the whole column, else one more than its field.
            let field = key.field.map_or(0, |at| at as u64 + 1);
            Ok::<_, KrishivError>(hasher.hash(side.column(key.column)?).number(field))
        };
        let mut lineage = DefinitionHasher::new("join")
            .hash(left.rows)
            .hash(right.rows)
            .number(plan.keys.len() as u64);
        for key in &plan.keys {
            lineage = part(lineage, left, key.left)?;
            lineage = part(lineage, right, key.right)?;
            lineage = lineage.number(u64::from(key.null_safe));
        }
        let lineage = lineage.finish();

        let mut detail = DefinitionHasher::new("join-rows").number(join_number(plan.join_type));
        for (rows, side) in [(left, &plan.left), (right, &plan.right)] {
            detail = rows.side(detail, side)?;
            // The state holds whole rows, and those already in it keep the values of the old expressions.
            detail = detail.number(rows.columns.len() as u64);
            for column in &rows.columns {
                detail = detail.hash(*column);
            }
        }
        detail = match plan.bound {
            StreamJoinBound::Key(at) => detail.number(0).number(at as u64),
            StreamJoinBound::Time { left, right } => range(range(detail.number(1), left), right),
        };
        let mut columns = left.columns.clone();
        columns.extend(&right.columns);
        let both = Self {
            rows: lineage,
            columns,
        };
        let detail = both.conjuncts(detail, plan.residual.as_ref())?.finish();

        let hashes = OperatorHashes {
            lineage: low(lineage),
            detail: low(detail),
        };
        // Another join type or condition returns other rows, so an operator above has another input.
        let rows = DefinitionHasher::new("joined")
            .hash(lineage)
            .hash(detail)
            .finish();
        let mut columns = both.columns;
        if plan.join_type == StreamJoinType::LeftSemi {
            columns.truncate(left.columns.len());
        }
        Ok((hashes, Self { rows, columns }))
    }

    /// The rows of the join `plan` of these, the rows of a stream, with a table whose columns are `table`. The table
    /// goes by the names and types of its columns: a restart reads it again, and may find another one.
    pub(crate) fn static_join(
        &self,
        plan: &HashJoinPlan,
        table: &Schema,
    ) -> Result<Self, KrishivError> {
        let mut seen: HashMap<u128, u64> = HashMap::new();
        let table = (table.fields().iter())
            .map(|field| {
                let column = DefinitionHasher::new("static-column")
                    .bytes(field.name().as_bytes())
                    .data_type(&DataType::from_arrow_field(field)?)
                    .finish();
                // Two columns of one name and type are told apart by their order.
                let nth = seen.entry(column).or_default();
                *nth += 1;
                Ok(DefinitionHasher::new("static-nth")
                    .hash(column)
                    .number(*nth)
                    .finish())
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        let mut rows = DefinitionHasher::new("static-join")
            .hash(self.rows)
            .number(static_join_number(plan.join_type)?)
            .number(u64::from(plan.single_match))
            .number(plan.probe_keys.len() as u64);
        let keys = plan.probe_keys.iter().zip(&plan.build_keys);
        for ((probe, build), null_safe) in keys.zip(&plan.null_safe) {
            let build = table.get(*build).copied();
            let build = build.ok_or_else(|| internal("a join key its static side lacks"))?;
            rows = rows
                .hash(self.column(*probe)?)
                .hash(build)
                .number(u64::from(*null_safe));
        }
        let both = Self {
            rows: 0,
            columns: self.columns.iter().copied().chain(table).collect(),
        };
        let rows = both.conjuncts(rows, plan.residual.as_ref())?.finish();
        let columns = match plan.join_type {
            JoinType::Inner | JoinType::LeftOuter => both.columns,
            JoinType::Existence => {
                let exists = DefinitionHasher::new("static-exists").hash(rows).finish();
                self.columns.iter().copied().chain([exists]).collect()
            }
            _ => self.columns.clone(),
        };
        Ok(Self { rows, columns })
    }

    fn side(
        &self,
        hasher: DefinitionHasher,
        side: &StreamJoinSide,
    ) -> Result<DefinitionHasher, KrishivError> {
        let hasher = match side.time {
            None => hasher.number(0),
            Some(time) => hasher
                .number(1)
                .hash(self.column(time.column)?)
                .number(u64::from(time.window))
                .number(u64::from(time.late))
                .number(u64::from(time.keep_null)),
        };
        self.conjuncts(hasher, side.predicate.as_ref())
    }

    fn conjuncts(
        &self,
        hasher: DefinitionHasher,
        residual: Option<&Residual>,
    ) -> Result<DefinitionHasher, KrishivError> {
        let Some(residual) = residual else {
            return Ok(hasher.number(0));
        };
        let by_id = self.by_id(&residual.layout)?;
        let mut hasher = hasher.number(residual.conjuncts.len() as u64);
        for conjunct in &residual.conjuncts {
            hasher = hasher.hash(expr_hash(conjunct, &by_id)?);
        }
        Ok(hasher)
    }
}

fn range(hasher: DefinitionHasher, range: StreamJoinRange) -> DefinitionHasher {
    [range.lower, range.upper]
        .into_iter()
        .fold(hasher, |hasher, end| match end {
            None => hasher.number(0),
            Some(end) => hasher
                .number(1)
                .number(end.offset_us.cast_unsigned())
                .number(u64::from(end.strict)),
        })
}

/// The type of a stream-static join in the hashes, which are stored.
fn static_join_number(join: JoinType) -> Result<u64, KrishivError> {
    Ok(match join {
        JoinType::Inner => 0,
        JoinType::LeftOuter => 1,
        JoinType::LeftSemi => 2,
        JoinType::LeftAnti => 3,
        JoinType::NullAwareAnti => 4,
        JoinType::Existence => 5,
        _ => return Err(internal("a stream-static join that returns static rows")),
    })
}

/// The join type in the hashes, which are stored: never the enum's own order.
const fn join_number(join: StreamJoinType) -> u64 {
    match join {
        StreamJoinType::Inner => 0,
        StreamJoinType::LeftOuter => 1,
        StreamJoinType::RightOuter => 2,
        StreamJoinType::FullOuter => 3,
        StreamJoinType::LeftSemi => 4,
    }
}
