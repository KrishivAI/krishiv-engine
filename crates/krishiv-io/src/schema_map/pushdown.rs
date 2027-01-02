// SPDX-License-Identifier: Apache-2.0

//! Predicates on the table's columns rewritten for the file's columns, or
//! dropped where the file cannot answer them.

use arrow_schema::DataType;

use super::{Resolver, Retyped, nanos_cut, retype};
use crate::request::{ColumnPath, PushdownExpr};

impl Resolver {
    /// The file path, file type and table type of the table column `path`;
    /// `Some(None)` when it is missing in the file and so NULL; `None` when it
    /// cannot be resolved (ambiguous, not a struct path), is missing but has a
    /// default, or is read floored to a lower nanosecond precision or by the
    /// rules for changed types (no predicate is pushed onto it).
    pub(super) fn resolve_path(
        &self,
        path: &ColumnPath,
    ) -> Option<Option<(ColumnPath, DataType, DataType)>> {
        let mut tchildren = self.table.fields().clone();
        let mut fchildren = self.file.fields().clone();
        let mut out = Vec::with_capacity(path.0.len());
        let mut types = None;
        for (i, name) in path.0.iter().enumerate() {
            if i > 0 {
                let Some((DataType::Struct(tc), DataType::Struct(fc))) = types.take() else {
                    return None;
                };
                tchildren = tc;
                fchildren = fc;
            }
            let tf = tchildren.iter().find(|f| f.name() == name)?;
            // The file does not hold the rescued values.
            if i == 0 && self.is_rescued(name) {
                return None;
            }
            let Ok(found) = self.find(&fchildren, tf, i == 0) else {
                return None;
            };
            let Some(j) = found else {
                // The file's rows hold the default, which is not NULL and no
                // file column: nothing is pushed onto it.
                if tf.metadata().contains_key(crate::INITIAL_DEFAULT_KEY) {
                    return None;
                }
                return Some(None);
            };
            let ff = &fchildren[j];
            // A column read floored to the table precision is compared on
            // its floored values, which the file does not hold: a literal
            // or runtime filter of the table precision would drop rows
            // whose stored digits it cuts, so nothing is pushed onto it
            // (IS [NOT] NULL would be sound, since flooring keeps nulls, but
            // is refused too, to keep the one gate simple).
            if nanos_cut(tf, ff).is_some() {
                return None;
            }
            // Likewise a number read as another type: the file's order and
            // equality are not those of the values read.
            if i == 0 && self.changed(tf, ff) {
                return None;
            }
            // A value read as NULL because it is rescued has statistics in
            // the file that say otherwise.
            if self.rescued.is_some() && !matches!(self.resolve(tf, ff, &[], false), Ok(Some(_))) {
                return None;
            }
            out.push(ff.name().clone());
            types = Some((tf.data_type().clone(), ff.data_type().clone()));
        }
        let (t, f) = types?;
        Some(Some((ColumnPath(out), f, t)))
    }

    pub(super) fn map_predicate(&self, expr: &PushdownExpr) -> Option<PushdownExpr> {
        self.map_node(&expr.to_nnf())
    }

    fn map_node(&self, e: &PushdownExpr) -> Option<PushdownExpr> {
        use PushdownExpr as P;
        match e {
            P::Constant(b) => Some(P::Constant(*b)),
            P::And(xs) => {
                let mapped: Vec<P> = xs.iter().filter_map(|x| self.map_node(x)).collect();
                (!mapped.is_empty()).then_some(P::And(mapped))
            }
            P::Or(xs) => xs
                .iter()
                .map(|x| self.map_node(x))
                .collect::<Option<Vec<_>>>()
                .map(P::Or),
            P::Not(x) => self.map_node(x).map(|m| P::Not(Box::new(m))),
            P::IsNull(c) => Some(match self.resolve_path(c)? {
                None => P::Constant(true),
                Some((fc, ..)) => P::IsNull(fc),
            }),
            P::IsNotNull(c) => Some(match self.resolve_path(c)? {
                None => P::Constant(false),
                Some((fc, ..)) => P::IsNotNull(fc),
            }),
            P::Cmp {
                column,
                op,
                value,
                collation,
            } => {
                let Some((fc, ft, tt)) = self.resolve_path(column)? else {
                    return Some(P::Constant(false));
                };
                Some(match retype(value, &tt, &ft, *op)? {
                    Retyped::Exact(v) => P::Cmp {
                        column: fc,
                        op: *op,
                        value: v,
                        collation: collation.clone(),
                    },
                    Retyped::Always => P::IsNotNull(fc),
                    Retyped::Never => P::Constant(false),
                })
            }
            P::In {
                column,
                values,
                collation,
            } => {
                let Some((fc, ft, tt)) = self.resolve_path(column)? else {
                    return Some(P::Constant(false));
                };
                let mut kept = Vec::with_capacity(values.len());
                for v in values {
                    match retype(v, &tt, &ft, crate::request::CmpOp::Eq)? {
                        Retyped::Exact(v) => kept.push(v),
                        Retyped::Never => {}
                        Retyped::Always => return None,
                    }
                }
                Some(if kept.is_empty() {
                    P::Constant(false)
                } else {
                    P::In {
                        column: fc,
                        values: kept,
                        collation: collation.clone(),
                    }
                })
            }
            P::Membership { column, filter } => {
                let Some((fc, ft, _)) = self.resolve_path(column)? else {
                    return Some(P::Constant(filter.keys.nulls_pass()));
                };
                // Values are cast to the key type; a file type that does
                // not widen to it is not filtered.
                crate::runtime_filter::widens_to(&ft, filter.keys.key_type()).then(|| {
                    P::Membership {
                        column: fc,
                        filter: filter.clone(),
                    }
                })
            }
            P::Contains {
                column,
                needle,
                collation,
            } => {
                let Some((fc, ft, _)) = self.resolve_path(column)? else {
                    return Some(P::Constant(false));
                };
                matches!(
                    ft,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
                .then(|| P::Contains {
                    column: fc,
                    needle: needle.clone(),
                    collation: collation.clone(),
                })
            }
            P::StartsWith {
                column,
                prefix,
                collation,
            } => {
                let Some((fc, ft, _)) = self.resolve_path(column)? else {
                    return Some(P::Constant(false));
                };
                matches!(
                    ft,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
                .then(|| P::StartsWith {
                    column: fc,
                    prefix: prefix.clone(),
                    collation: collation.clone(),
                })
            }
        }
    }
}
