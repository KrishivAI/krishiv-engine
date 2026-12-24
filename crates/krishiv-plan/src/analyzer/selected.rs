// SPDX-License-Identifier: Apache-2.0
//! Bind's tables: which version of a table a read names ([`Selected`]), the evaluated
//! `TIMESTAMP AS OF` clauses, and what each (name, version) is bound to ([`Tables`]).
//!
//! An evaluated clause is found again by its expression, never by its address: a text whose lowering
//! depends on the tables' columns is lowered again once they are loaded (`bind::bind`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use krishiv_common::secret::OptionValue;

use super::bind::BoundTable;
use crate::{Expr, TableVersionSpec, TimeTravel};

/// The version of a table a read names.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum Selected {
    /// A read without a clause or a reference option.
    Current,
    /// A version or an evaluated timestamp, with the read's reference options if it has any.
    Spec(TableVersionSpec),
    /// A clause that did not evaluate: refused once the table is known to exist.
    Unevaluated,
}

/// What each table read is bound to, by name parts as written and version.
#[derive(Debug, Default)]
pub(super) struct Tables {
    by_name: HashMap<Vec<String>, Vec<(Selected, BoundTable)>>,
    /// The `TIMESTAMP AS OF` expressions evaluated so far; `None` for one that did not fold.
    timestamps: Vec<(Arc<Expr>, Option<i64>)>,
}

impl Tables {
    /// The version `travel`, a read's clause, and its reference options name.
    pub(super) fn selected(
        &self,
        travel: Option<&TimeTravel>,
        options: &BTreeMap<String, OptionValue>,
    ) -> Selected {
        let clause = match travel {
            None => None,
            Some(TimeTravel::Spec(spec)) => Some(spec.clone()),
            Some(TimeTravel::Timestamp(e)) => match self.evaluated(e) {
                Some(Some(micros)) => Some(TableVersionSpec::TimestampMicros(micros)),
                _ => return Selected::Unevaluated,
            },
            Some(_) => return Selected::Unevaluated,
        };
        TableVersionSpec::with_reference_options(clause, options)
            .map_or(Selected::Current, Selected::Spec)
    }

    /// The kept evaluation of `e`: `None` when it was never evaluated.
    pub(super) fn evaluated(&self, e: &Arc<Expr>) -> Option<Option<i64>> {
        self.timestamps
            .iter()
            .find(|(k, _)| Arc::ptr_eq(k, e) || k == e)
            .map(|(_, micros)| *micros)
    }

    /// Keeps the evaluation of `e`.
    pub(super) fn keep_evaluated(&mut self, e: Arc<Expr>, micros: Option<i64>) {
        self.timestamps.push((e, micros));
    }

    /// What a read of `name` with the clause `travel` and `options` is bound to.
    pub(super) fn read(
        &self,
        name: &[String],
        travel: Option<&TimeTravel>,
        options: &BTreeMap<String, OptionValue>,
    ) -> Option<&BoundTable> {
        self.get(name, &self.selected(travel, options))
    }

    /// What `name` at `selected` is bound to.
    pub(super) fn get(&self, name: &[String], selected: &Selected) -> Option<&BoundTable> {
        self.by_name
            .get(name)?
            .iter()
            .find(|(s, _)| s == selected)
            .map(|(_, bound)| bound)
    }

    /// Binds `name` at `selected`.
    pub(super) fn insert(&mut self, name: &[String], selected: Selected, bound: BoundTable) {
        self.by_name
            .entry(name.to_vec())
            .or_default()
            .push((selected, bound));
    }

    /// Every bound table.
    pub(super) fn values(&self) -> impl Iterator<Item = &BoundTable> {
        self.by_name.values().flatten().map(|(_, bound)| bound)
    }
}
