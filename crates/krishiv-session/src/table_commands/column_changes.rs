// SPDX-License-Identifier: Apache-2.0
//! The column changes that one `ALTER TABLE ... CHANGE COLUMN` action asks for.

use krishiv_common::error::Result;
use krishiv_sql::ast::{ChangeColumnAction, DataTypeSpec};

use super::{ColumnChange, unsupported};

/// The changes of `action`, in the order they are applied: the Hive form changes the type, then the
/// comment, then the position.
pub(super) fn column_changes(action: &ChangeColumnAction) -> Result<Vec<ColumnChange>> {
    let typed = |t: &DataTypeSpec| {
        t.to_column_type()
            .map(|(ty, declared)| ColumnChange::Type(ty, declared))
    };
    Ok(match action {
        ChangeColumnAction::Type(t) => vec![typed(t)?],
        ChangeColumnAction::Comment(c) => vec![ColumnChange::Comment(Some(c.clone()))],
        ChangeColumnAction::First | ChangeColumnAction::After(_) => vec![ColumnChange::Position],
        ChangeColumnAction::SetNotNull | ChangeColumnAction::DropNotNull => {
            vec![ColumnChange::Nullability]
        }
        ChangeColumnAction::Hive {
            data_type,
            comment,
            position,
        } => {
            let mut changes = vec![typed(data_type)?];
            changes.extend(comment.clone().map(|c| ColumnChange::Comment(Some(c))));
            changes.extend(position.as_ref().map(|_| ColumnChange::Position));
            changes
        }
        _ => return Err(unsupported("this CHANGE COLUMN")),
    })
}
