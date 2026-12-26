// SPDX-License-Identifier: Apache-2.0
//! The transform a statement names for a partition field or a sort field (`bucket(16, id)`, `ts`): the part of
//! Spark's `Transform` that `ALTER TABLE … PARTITION FIELD` and `ALTER TABLE … WRITE ORDERED BY` carry to a catalog.
//! The format gives the names their meaning; nothing here is checked against a table.

use std::fmt;

use crate::expr::{NullOrdering, SortDirection};

/// A transform as written: `name(arguments)`, or a bare column, which is `identity` of it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FieldTransform {
    /// The transform's name as written; `identity` for a bare column.
    pub name: String,
    /// Its arguments, in the order written.
    pub args: Vec<TransformArg>,
}

/// One argument of a [`FieldTransform`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TransformArg {
    /// A column, as a path.
    Column(Vec<String>),
    /// An integer literal: a width.
    Integer(i64),
    /// Any other literal, as Spark prints it.
    Other(String),
}

/// One field of a table's write order.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WriteOrderField {
    /// What is sorted by.
    pub transform: FieldTransform,
    /// The direction.
    pub direction: SortDirection,
    /// Where nulls go.
    pub nulls: NullOrdering,
}

impl FieldTransform {
    /// The transform `name(args)`.
    #[must_use]
    pub fn new(name: impl Into<String>, args: Vec<TransformArg>) -> Self {
        Self {
            name: name.into(),
            args,
        }
    }

    /// A bare column.
    #[must_use]
    pub fn identity(path: Vec<String>) -> Self {
        Self::new("identity", vec![TransformArg::Column(path)])
    }

    /// The columns the arguments name.
    pub fn columns(&self) -> impl Iterator<Item = &[String]> {
        self.args.iter().filter_map(|arg| match arg {
            TransformArg::Column(path) => Some(path.as_slice()),
            TransformArg::Integer(_) | TransformArg::Other(_) => None,
        })
    }
}

impl WriteOrderField {
    /// The sort field of `transform`.
    #[must_use]
    pub fn new(transform: FieldTransform, direction: SortDirection, nulls: NullOrdering) -> Self {
        Self {
            transform,
            direction,
            nulls,
        }
    }
}

/// Spark's `Transform.describe()`.
impl fmt::Display for FieldTransform {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(", self.name)?;
        for (i, arg) in self.args.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{arg}")?;
        }
        f.write_str(")")
    }
}

impl fmt::Display for TransformArg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Column(path) => {
                for (i, part) in path.iter().enumerate() {
                    if i > 0 {
                        f.write_str(".")?;
                    }
                    write_part(f, part)?;
                }
                Ok(())
            }
            Self::Integer(n) => write!(f, "{n}"),
            Self::Other(text) => f.write_str(text),
        }
    }
}

/// Spark's `quoteIfNeeded` (4.0 and later): a part is bare when it is letters, digits and `_` and does not start with
/// a digit. Spark 3.5 quotes only a part of digits alone.
fn write_part(f: &mut fmt::Formatter<'_>, part: &str) -> fmt::Result {
    let word = part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if word && part.starts_with(|c: char| !c.is_ascii_digit()) {
        f.write_str(part)
    } else {
        write!(f, "`{}`", part.replace('`', "``"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_transform_prints_as_spark_describes_it() {
        let column =
            |parts: &[&str]| TransformArg::Column(parts.iter().map(|p| (*p).to_owned()).collect());
        let t = FieldTransform::new(
            "bucket",
            vec![
                TransformArg::Integer(16),
                column(&["p", "a b", "1", "x`"]),
                TransformArg::Other("'s'".into()),
            ],
        );
        assert_eq!(t.to_string(), "bucket(16, p.`a b`.`1`.`x```, 's')");
        assert_eq!(t.columns().count(), 1);
        for (part, printed) in [
            ("1abc", "`1abc`"),
            ("_abc", "_abc"),
            ("abc1", "abc1"),
            ("", "``"),
        ] {
            let t = FieldTransform::new("days", vec![column(&[part])]);
            assert_eq!(t.to_string(), format!("days({printed})"));
        }
        assert_eq!(
            FieldTransform::identity(vec!["id".into()]),
            FieldTransform::new("identity", vec![column(&["id"])])
        );
    }
}
