// SPDX-License-Identifier: Apache-2.0
//! The hashes of a stream-stream join.

use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{
    Residual, StreamJoinBound, StreamJoinColumn, StreamJoinRange, StreamJoinSide, StreamJoinType,
    StreamSymmetricJoinPlan,
};
use krishiv_plan::DefinitionHasher;

use super::{Column, Definition, expr_hash, low, window_sizes};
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
