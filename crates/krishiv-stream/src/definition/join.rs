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

use super::{Column, Definition, expr_hash, internal, low, window_sizes};
use crate::plan_check::OperatorHashes;

#[cfg(test)]
mod tests;

/// One of the two hashes of a [`Column`].
type Pick = fn(&Column) -> u128;

impl Definition {
    /// The hashes of the join `plan` of the rows `left` and `right`, and its own rows: the left columns, then the
    /// right ones unless it is a left semi join. The inputs and the keys are the lineage; which rows it returns and
    /// how long it keeps them are the detail, with the sizes of the tumbling windows either side reads.
    pub(crate) fn join(
        left: &Self,
        right: &Self,
        plan: &StreamSymmetricJoinPlan,
    ) -> Result<(OperatorHashes, Self), KrishivError> {
        let part = |hasher: DefinitionHasher, side: &Self, key: StreamJoinColumn| {
            // 0 for the whole column, else one more than its field.
            let field = key.field.map_or(0, |at| at as u64 + 1);
            Ok::<_, KrishivError>(hasher.hash(side.column(key.column)?.hash).number(field))
        };
        let mut lineage = DefinitionHasher::new("join")
            .hash(left.rows.hash)
            .hash(right.rows.hash)
            .number(plan.keys.len() as u64);
        for key in &plan.keys {
            lineage = part(lineage, left, key.left)?;
            lineage = part(lineage, right, key.right)?;
            lineage = lineage.number(u64::from(key.null_safe));
        }
        let lineage = lineage.finish();

        let mut columns = left.columns.clone();
        columns.extend(&right.columns);
        let both = Self {
            rows: Column::of(lineage),
            columns,
        };
        let detail = window_sizes(
            both.join_rows([left, right], plan, |column| column.exact)?,
            [left.rows, right.rows],
        );
        let hashes = OperatorHashes {
            lineage: low(lineage),
            detail: low(detail.finish()),
        };
        // Another join type or condition returns other rows, so an operator above has another input. The sizes of the
        // windows are told by this operator.
        let returned = both.join_rows([left, right], plan, |column| column.hash)?;
        let rows = DefinitionHasher::new("joined")
            .hash(lineage)
            .hash(returned.finish())
            .finish();
        let rows = Column::of(rows);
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
                let column = DefinitionHasher::new("static-nth")
                    .hash(column)
                    .number(*nth);
                Ok(Column::of(column.finish()))
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        let both = Self {
            rows: self.rows,
            columns: self.columns.iter().copied().chain(table).collect(),
        };
        let rows = Column {
            hash: both.static_rows(self.columns.len(), plan, |column| column.hash)?,
            exact: both.static_rows(self.columns.len(), plan, |column| column.exact)?,
        };
        let columns = match plan.join_type {
            JoinType::Inner | JoinType::LeftOuter => both.columns,
            JoinType::Existence => {
                let exists =
                    rows.map(|rows| DefinitionHasher::new("static-exists").hash(rows).finish());
                self.columns.iter().copied().chain([exists]).collect()
            }
            _ => self.columns.clone(),
        };
        Ok(Self { rows, columns })
    }

    /// Which rows the stream-static join `plan` returns; `self` holds the rows of the stream and the columns of both
    /// sides, those of the table from `table` on.
    fn static_rows(
        &self,
        table: usize,
        plan: &HashJoinPlan,
        pick: Pick,
    ) -> Result<u128, KrishivError> {
        let mut rows = DefinitionHasher::new("static-join")
            .hash(pick(&self.rows))
            .number(static_join_number(plan.join_type)?)
            .number(u64::from(plan.single_match))
            .number(plan.probe_keys.len() as u64);
        let keys = plan.probe_keys.iter().zip(&plan.build_keys);
        for ((probe, build), null_safe) in keys.zip(&plan.null_safe) {
            rows = rows
                .hash(pick(&self.column(*probe)?))
                .hash(pick(&self.column(table + build)?))
                .number(u64::from(*null_safe));
        }
        Ok(self.conjuncts(rows, plan.residual.as_ref(), pick)?.finish())
    }

    /// Which rows the join `plan` of `sides` returns and how long it keeps them; `self` holds the columns of both.
    fn join_rows(
        &self,
        sides: [&Self; 2],
        plan: &StreamSymmetricJoinPlan,
        pick: Pick,
    ) -> Result<DefinitionHasher, KrishivError> {
        let mut detail = DefinitionHasher::new("join-rows").number(join_number(plan.join_type));
        for (rows, side) in sides.into_iter().zip([&plan.left, &plan.right]) {
            detail = rows.side(detail, side, pick)?;
            // The state holds whole rows, and those already in it keep the values of the old expressions.
            detail = detail.number(rows.columns.len() as u64);
            detail = (rows.columns.iter().map(pick)).fold(detail, DefinitionHasher::hash);
        }
        detail = match plan.bound {
            StreamJoinBound::Key(at) => detail.number(0).number(at as u64),
            StreamJoinBound::Time { left, right } => range(range(detail.number(1), left), right),
        };
        self.conjuncts(detail, plan.residual.as_ref(), pick)
    }

    fn side(
        &self,
        hasher: DefinitionHasher,
        side: &StreamJoinSide,
        pick: Pick,
    ) -> Result<DefinitionHasher, KrishivError> {
        let hasher = match side.time {
            None => hasher.number(0),
            Some(time) => hasher
                .number(1)
                .hash(pick(&self.column(time.column)?))
                .number(u64::from(time.window))
                .number(u64::from(time.late))
                .number(u64::from(time.keep_null)),
        };
        self.conjuncts(hasher, side.predicate.as_ref(), pick)
    }

    fn conjuncts(
        &self,
        hasher: DefinitionHasher,
        residual: Option<&Residual>,
        pick: Pick,
    ) -> Result<DefinitionHasher, KrishivError> {
        let Some(residual) = residual else {
            return Ok(hasher.number(0));
        };
        let by_id = self.by_id(&residual.layout)?;
        let mut hasher = hasher.number(residual.conjuncts.len() as u64);
        for conjunct in &residual.conjuncts {
            hasher = hasher.hash(pick(&expr_hash(conjunct, &by_id)?));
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
