// SPDX-License-Identifier: Apache-2.0
//! How the columns of a row fit the table it names: what is cast, what the table must gain first,
//! and what is a conflict.
//!
//! [`fit`] compares the rows' columns with a table's schema. It returns the way to write them, or
//! the changes that the table needs first; after `ALTER TABLE` the caller loads the table and asks
//! again, so a change that another writer made in between is seen. A table column is never
//! dropped, renamed, narrowed or made optional. Tables with column defaults never come here: they
//! are refused when their schema is read ([`super::super::types`]).

use iceberg::spec::{NestedField, PrimitiveType, StructType as TableStruct, Type};
use krishiv_common::error::{KrishivError, KrishivStreamDynamicSchemaConflict};
use krishiv_plan::analyzer::TableChange;
use krishiv_types::{ArrayType, DataType, MapType, StructField, StructType};

use super::super::types::spark_type;

/// How the rows fit the table.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Fit {
    /// The rows can be written: the table's columns, in the table's order.
    Ready(Vec<Column>),
    /// The table must change first.
    Evolve(Vec<TableChange>),
}

/// Where a table column's values come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Column {
    /// The rows' column; `None` writes NULL.
    pub(crate) from: Option<usize>,
    /// The table forbids NULL here but the rows' type allows it: a NULL is a conflict.
    pub(crate) check_null: bool,
    /// The conversion of the values.
    pub(crate) convert: Convert,
}

/// The conversion of one value to the table's type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Convert {
    /// The same type.
    Keep,
    /// A cast to the table's wider type; it cannot lose anything.
    Cast,
    /// A struct, field by field.
    Struct(Vec<Column>),
    /// The elements of an array.
    List(Box<Column>),
    /// The keys and values of a map.
    Map(Box<Column>, Box<Column>),
}

/// A difference that the sink does not resolve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Conflict {
    /// The column, its parts joined by dots.
    pub(crate) column: String,
    /// What the table has there.
    pub(crate) table: String,
    /// What the rows have there.
    pub(crate) rows: String,
}

impl Conflict {
    pub(super) fn new(path: &[String], table: impl Into<String>, rows: impl Into<String>) -> Self {
        Self {
            column: path.join("."),
            table: table.into(),
            rows: rows.into(),
        }
    }

    /// The error of a query without a dead letter table.
    pub(crate) fn into_error(self, table: &str) -> KrishivError {
        KrishivStreamDynamicSchemaConflict {
            table: table.to_owned(),
            column: self.column,
            table_type: self.table,
            input_type: self.rows,
        }
        .into()
    }
}

/// What the comparison depends on besides the two schemas.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Rules {
    /// `spark.sql.caseSensitive`.
    pub(crate) case_sensitive: bool,
    /// `dynamicMaxColumnsPerTable`: fields at every level count. A table that has more already is
    /// still written; only adding and creating stop.
    pub(crate) max_columns: usize,
}

impl Rules {
    /// The rules for the dead-letter table: the sink itself gives its columns, so the limit on
    /// the columns that the data brings is not for it.
    pub(crate) fn for_dead_letter(self) -> Self {
        Self {
            max_columns: usize::MAX,
            ..self
        }
    }
}

/// Fits rows of type `rows` to the columns `table`.
///
/// # Errors
/// The first [`Conflict`], in the order of the table's columns, then of the rows' new columns.
pub(crate) fn fit(table: &TableStruct, rows: &StructType, rules: Rules) -> Result<Fit, Conflict> {
    let mut walk = Walk::new(rules, table_fields(table));
    let columns = walk.columns(table, rows)?;
    Ok(if walk.changes.is_empty() {
        Fit::Ready(columns)
    } else {
        Fit::Evolve(walk.changes)
    })
}

/// The columns of a table that the sink creates for rows of type `rows`: all optional.
///
/// # Errors
/// A [`Conflict`] for two columns with one name, or a type that Iceberg does not have.
pub(crate) fn created(rows: &StructType, rules: Rules) -> Result<StructType, Conflict> {
    Walk::new(rules, 0).new_struct(rows)
}

/// The fields of a struct at every level, without list elements, map keys and map values.
fn table_fields(t: &TableStruct) -> usize {
    fn below(t: &Type) -> usize {
        match t {
            Type::Struct(s) => table_fields(s),
            Type::List(l) => below(&l.element_field.field_type),
            Type::Map(m) => below(&m.key_field.field_type) + below(&m.value_field.field_type),
            Type::Primitive(_) | Type::Variant(_) => 0,
        }
    }
    t.fields().iter().map(|f| 1 + below(&f.field_type)).sum()
}

struct Walk {
    rules: Rules,
    /// The fields of the table, with those that are added.
    fields: usize,
    /// The column that is compared; table columns by the table's spelling.
    path: Vec<String>,
    /// Inside a map key, which cannot change.
    in_key: bool,
    changes: Vec<TableChange>,
}

impl Walk {
    fn new(rules: Rules, fields: usize) -> Self {
        Self {
            rules,
            fields,
            path: Vec::new(),
            in_key: false,
            changes: Vec::new(),
        }
    }

    /// Counts a new field at the current path.
    fn count(&mut self) -> Result<(), Conflict> {
        self.fields += 1;
        if self.fields > self.rules.max_columns {
            return Err(Conflict::new(
                &self.path,
                format!(
                    "no room (dynamicMaxColumnsPerTable is {})",
                    self.rules.max_columns
                ),
                "a new column",
            ));
        }
        Ok(())
    }

    fn at<T>(
        &mut self,
        name: &str,
        f: impl FnOnce(&mut Self) -> Result<T, Conflict>,
    ) -> Result<T, Conflict> {
        self.path.push(name.to_owned());
        let out = f(self);
        self.path.pop();
        out
    }

    fn same_name(&self, a: &str, b: &str) -> bool {
        a == b || (!self.rules.case_sensitive && a.to_lowercase() == b.to_lowercase())
    }

    fn columns(&mut self, table: &TableStruct, rows: &StructType) -> Result<Vec<Column>, Conflict> {
        self.unique(rows)?;
        let mut used = vec![false; rows.fields().len()];
        let mut out = Vec::with_capacity(table.fields().len());
        for column in table.fields() {
            let from = rows
                .fields()
                .iter()
                .position(|r| self.same_name(r.name(), &column.name));
            let taken = from.and_then(|i| used.get_mut(i));
            // Two table columns that differ only in case, in a session that ignores case.
            let twice = taken.is_some_and(|u| std::mem::replace(u, true));
            let field = from.and_then(|i| rows.fields().get(i));
            out.push(self.at(&column.name, |w| {
                if twice {
                    return Err(Conflict::new(
                        &w.path,
                        "more than one column of this name",
                        "one column",
                    ));
                }
                match field {
                    Some(r) => w.column(column, from, r.data_type(), r.nullable()),
                    None if column.required => Err(Conflict::new(
                        &w.path,
                        format!("{} NOT NULL", table_text(&column.field_type)),
                        "no column",
                    )),
                    None => Ok(Column {
                        from: None,
                        check_null: false,
                        convert: Convert::Keep,
                    }),
                }
            })?);
        }
        for (r, _) in rows.fields().iter().zip(&used).filter(|(_, used)| !**used) {
            self.at(r.name(), |w| w.add(r))?;
        }
        Ok(out)
    }

    /// Refuses two fields of the rows with one name.
    fn unique(&mut self, rows: &StructType) -> Result<(), Conflict> {
        let mut seen = std::collections::HashSet::new();
        for r in rows.fields() {
            let key = if self.rules.case_sensitive {
                r.name().to_owned()
            } else {
                r.name().to_lowercase()
            };
            if !seen.insert(key) {
                return self.at(r.name(), |w| {
                    Err(Conflict::new(
                        &w.path,
                        "at most one column of this name",
                        "more than one",
                    ))
                });
            }
        }
        Ok(())
    }

    fn add(&mut self, field: &StructField) -> Result<(), Conflict> {
        if self.in_key {
            return Err(Conflict::new(
                &self.path,
                "a map key, which cannot change",
                field.data_type().sql(),
            ));
        }
        self.count()?;
        let data_type = self.new_type(field.data_type())?;
        self.changes.push(TableChange::AddColumn {
            path: self.path.clone(),
            data_type,
            declared: None,
            nullable: true,
            comment: None,
            position: None,
            default: None,
        });
        Ok(())
    }

    fn column(
        &mut self,
        column: &NestedField,
        from: Option<usize>,
        rows: &DataType,
        nullable: bool,
    ) -> Result<Column, Conflict> {
        Ok(Column {
            from,
            check_null: column.required && nullable,
            convert: self.convert(&column.field_type, rows)?,
        })
    }

    fn convert(&mut self, table: &Type, rows: &DataType) -> Result<Convert, Conflict> {
        match (table, rows) {
            (Type::Struct(t), DataType::Struct(r)) => Ok(Convert::Struct(self.columns(t, r)?)),
            (Type::List(t), DataType::Array(r)) => {
                let element = self.at("element", |w| {
                    w.column(
                        &t.element_field,
                        Some(0),
                        r.element_type(),
                        r.contains_null(),
                    )
                })?;
                Ok(Convert::List(Box::new(element)))
            }
            (Type::Map(t), DataType::Map(r)) => {
                let outer = std::mem::replace(&mut self.in_key, true);
                let key = self.at("key", |w| {
                    w.column(&t.key_field, Some(0), r.key_type(), false)
                });
                self.in_key = outer;
                let key = key?;
                let value = self.at("value", |w| {
                    w.column(
                        &t.value_field,
                        Some(1),
                        r.value_type(),
                        r.value_contains_null(),
                    )
                })?;
                Ok(Convert::Map(Box::new(key), Box::new(value)))
            }
            (Type::Variant(_), DataType::Variant) => Ok(Convert::Keep),
            (Type::Primitive(t), r) => match leaf(t, r) {
                Leaf::Keep => Ok(Convert::Keep),
                Leaf::Cast => Ok(Convert::Cast),
                Leaf::Widen if !self.in_key => {
                    self.changes.push(TableChange::UpdateColumnType {
                        path: self.path.clone(),
                        data_type: r.clone(),
                        declared: None,
                    });
                    Ok(Convert::Keep)
                }
                Leaf::Widen | Leaf::Differs => Err(self.differs(table, r)),
            },
            _ => Err(self.differs(table, rows)),
        }
    }

    fn differs(&self, table: &Type, rows: &DataType) -> Conflict {
        Conflict::new(&self.path, table_text(table), rows.sql())
    }

    fn new_struct(&mut self, rows: &StructType) -> Result<StructType, Conflict> {
        self.unique(rows)?;
        let fields = rows
            .fields()
            .iter()
            .map(|r| {
                let ty = self.at(r.name(), |w| {
                    w.count()?;
                    w.new_type(r.data_type())
                })?;
                Ok(StructField::new(r.name(), ty, true))
            })
            .collect::<Result<Vec<_>, Conflict>>()?;
        Ok(StructType::new(fields))
    }

    /// The type of a new column: as the rows have it, with Iceberg's `int` for the smaller
    /// integers and every nested field optional.
    fn new_type(&mut self, rows: &DataType) -> Result<DataType, Conflict> {
        Ok(match rows {
            DataType::Byte | DataType::Short | DataType::Integer => DataType::Integer,
            DataType::Boolean
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::String
            | DataType::Binary => rows.clone(),
            DataType::Struct(s) => DataType::Struct(self.new_struct(s)?),
            DataType::Array(a) => {
                let element = self.at("element", |w| w.new_type(a.element_type()))?;
                DataType::Array(std::sync::Arc::new(ArrayType::new(element, true)))
            }
            DataType::Map(m) => {
                let key = self.at("key", |w| w.new_type(m.key_type()))?;
                let value = self.at("value", |w| w.new_type(m.value_type()))?;
                DataType::Map(std::sync::Arc::new(MapType::new(key, value, true)))
            }
            other => {
                return Err(Conflict::new(
                    &self.path,
                    "no Iceberg type for it",
                    other.sql(),
                ));
            }
        })
    }
}

/// How a value without fields fits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leaf {
    Keep,
    Cast,
    /// The table's type widens to the rows' type (Iceberg's `isPromotionAllowed`).
    Widen,
    Differs,
}

fn leaf(table: &PrimitiveType, rows: &DataType) -> Leaf {
    use PrimitiveType as P;
    match (table, rows) {
        (P::Boolean, DataType::Boolean)
        | (P::Int, DataType::Integer)
        | (P::Long, DataType::Long)
        | (P::Float, DataType::Float)
        | (P::Double, DataType::Double)
        | (P::Date, DataType::Date)
        | (P::Timestamp, DataType::TimestampNtz)
        | (P::Timestamptz, DataType::Timestamp)
        | (P::String, DataType::String)
        | (P::Binary, DataType::Binary) => Leaf::Keep,
        (P::Int, DataType::Byte | DataType::Short)
        | (P::Long, DataType::Byte | DataType::Short | DataType::Integer)
        | (P::Double, DataType::Float) => Leaf::Cast,
        (P::Int, DataType::Long) | (P::Float, DataType::Double) => Leaf::Widen,
        (P::Decimal { precision, scale }, DataType::Decimal(r))
            if *scale == u32::from(r.scale()) =>
        {
            match u32::from(r.precision()).cmp(precision) {
                std::cmp::Ordering::Equal => Leaf::Keep,
                std::cmp::Ordering::Less => Leaf::Cast,
                std::cmp::Ordering::Greater => Leaf::Widen,
            }
        }
        // The types iceberg-rust 0.11.0 has no variants for (`types.rs`).
        (table, DataType::Null | DataType::Geometry { .. } | DataType::Geography { .. })
            if spark_type(&Type::Primitive(table.clone())).is_ok_and(|t| t == *rows) =>
        {
            Leaf::Keep
        }
        _ => Leaf::Differs,
    }
}

/// `t` in SQL, or as Iceberg writes a type that Spark does not have. `uuid` and `fixed` keep
/// their names: Spark reads them as `STRING` and `BINARY`, which would hide the difference.
fn table_text(t: &Type) -> String {
    match t {
        Type::Primitive(PrimitiveType::Uuid | PrimitiveType::Fixed(_)) => t.to_string(),
        _ => spark_type(t).map_or_else(|_| t.to_string(), |s| s.sql()),
    }
}

#[cfg(test)]
mod tests;
