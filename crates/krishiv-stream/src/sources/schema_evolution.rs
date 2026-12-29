// SPDX-License-Identifier: Apache-2.0
//! How the schema of a `cloudFiles` source starts and grows: the `schemaEvolutionMode` values,
//! `schemaHints`, and the merge that adds newly found columns to a schema.
//!
//! The behaviour is the one the public page documents (read 2026-12-24):
//! <https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema>.
//! Where the page says nothing, the choice made here is stated at the item. The versions a source
//! stores are in [`schema_log`](super::schema_log).

use krishiv_common::error::{
    KrishivError, KrishivInvalidFormatOptionValue, KrishivStreamNewColumns,
};
use krishiv_exec::Result;
use krishiv_types::stream::SourceId;
use krishiv_types::{
    ArrayType, DataType, MapType, StructField, StructType, equals_ignore_case, parse_data_type,
};

const MODE: &str = "cloudFiles.schemaEvolutionMode";
const HINTS: &str = "cloudFiles.schemaHints";

/// What a source does with a column its schema does not have (`cloudFiles.schemaEvolutionMode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaEvolutionMode {
    /// The query fails once, with the wider schema stored; started again, it continues with it.
    AddNewColumns,
    /// The query fails until the schema is changed or the file is removed.
    FailOnNewColumns,
    /// The column is ignored.
    None,
}

impl SchemaEvolutionMode {
    /// The mode an option value names. Without a value it is `none` when the user gave a schema
    /// and `addNewColumns` when not.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for an unknown or unsupported mode, and for
    /// `addNewColumns` with a user schema.
    pub fn parse(value: Option<&str>, user_schema: bool) -> Result<Self> {
        let Some(value) = value else {
            return Ok(if user_schema {
                Self::None
            } else {
                Self::AddNewColumns
            });
        };
        let is = |name: &str| value.eq_ignore_ascii_case(name);
        if is("addNewColumns") {
            if user_schema {
                return Err(invalid(
                    MODE,
                    value,
                    "it cannot be used with a schema given by the user; give the columns as \
                     cloudFiles.schemaHints instead",
                ));
            }
            Ok(Self::AddNewColumns)
        } else if is("failOnNewColumns") {
            Ok(Self::FailOnNewColumns)
        } else if is("none") {
            Ok(Self::None)
        } else if is("rescue") || is("addNewColumnsWithTypeWidening") {
            Err(invalid(MODE, value, "this mode is not supported yet"))
        } else {
            Err(invalid(
                MODE,
                value,
                "it must be one of addNewColumns, failOnNewColumns, none",
            ))
        }
    }
}

/// The error of a [`SchemaEvolutionMode::FailOnNewColumns`] source that met `columns`.
#[must_use]
pub fn new_columns_error(source: SourceId, batch: u64, columns: &[String]) -> KrishivError {
    KrishivStreamNewColumns {
        source_id: source.to_string(),
        batch: batch.to_string(),
        columns: columns.join(", "),
    }
    .into()
}

/// A schema with the new columns of the data added ([`merge_new_columns`]).
#[derive(Debug, Clone, PartialEq)]
pub struct Merged {
    /// The current schema, with every added column at the end of its struct.
    pub schema: StructType,
    /// The paths of the added columns, quoted where a name needs it.
    pub added: Vec<String>,
    /// The columns that cannot be added: path and reason.
    pub refused: Vec<(String, String)>,
}

/// Adds to `current` the columns only `inferred` has, nullable and at the end.
///
/// A column that exists keeps its name, place and type, whatever type `inferred` has for it. With
/// `case_sensitive`, a name that differs from an existing one only by case is refused; without,
/// it is the same column.
///
/// The public page does not say what happens to a new field inside a struct: here it is added at
/// the end of that struct, also below arrays and map values. Map keys never change.
#[must_use]
pub fn merge_new_columns(
    current: &StructType,
    inferred: &StructType,
    case_sensitive: bool,
) -> Merged {
    let mut merge = Merge {
        case_sensitive,
        added: Vec::new(),
        refused: Vec::new(),
    };
    let schema = merge.structs(current, inferred, "");
    Merged {
        schema,
        added: merge.added,
        refused: merge.refused,
    }
}

struct Merge {
    case_sensitive: bool,
    added: Vec<String>,
    refused: Vec<(String, String)>,
}

impl Merge {
    fn structs(&mut self, current: &StructType, inferred: &StructType, parent: &str) -> StructType {
        let mut fields = current.fields().to_vec();
        for new in inferred.fields() {
            let path = join(parent, new.name());
            if new.name().is_empty() {
                self.refused.push((path, "its name is empty".to_owned()));
                continue;
            }
            let at = position(&fields, new.name());
            match at.and_then(|i| fields.get_mut(i)) {
                Some(old) if !self.case_sensitive || old.name() == new.name() => {
                    let merged = self.types(old.data_type(), new.data_type(), &path);
                    *old = with_type(old, old.name(), merged, old.nullable());
                }
                Some(old) => self.refused.push((
                    path,
                    format!("it differs from `{}` only by case", old.name()),
                )),
                None => {
                    self.added.push(path);
                    fields.push(with_type(
                        new,
                        new.name(),
                        new.data_type().as_nullable(),
                        true,
                    ));
                }
            }
        }
        StructType::new(fields)
    }

    fn types(&mut self, current: &DataType, inferred: &DataType, path: &str) -> DataType {
        match (current, inferred) {
            (DataType::Struct(c), DataType::Struct(i)) => self.structs(c, i, path).into(),
            (DataType::Array(c), DataType::Array(i)) => {
                let path = join(path, "element");
                let element = self.types(c.element_type(), i.element_type(), &path);
                ArrayType::new(element, c.contains_null()).into()
            }
            (DataType::Map(c), DataType::Map(i)) => {
                let path = join(path, "value");
                let value = self.types(c.value_type(), i.value_type(), &path);
                MapType::new(c.key_type().clone(), value, c.value_contains_null()).into()
            }
            _ => current.clone(),
        }
    }
}

/// The parsed `cloudFiles.schemaHints`: types the user knows, put over the inferred ones.
///
/// A list of `path type [COMMENT 'text']`, split by commas. A path names a column, a field of a
/// struct, or `element`, `key` and `value` of arrays and maps: `users.element.id INT`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SchemaHints(Vec<Hint>);

#[derive(Debug, Clone, PartialEq)]
struct Hint {
    text: String,
    path: Vec<String>,
    /// The hinted type, nullable at every depth, with the comment as metadata.
    field: StructField,
    commented: bool,
}

impl SchemaHints {
    /// Parses the option value; a blank one has no hints.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE`, naming the hint, when one is malformed, or when two
    /// are for the same column or one is for a part of the other's column.
    pub fn parse(text: &str) -> Result<Self> {
        let mut hints: Vec<Hint> = Vec::new();
        if text.trim().is_empty() {
            return Ok(Self::default());
        }
        for part in split_top_level(text)? {
            let hint = Hint::parse(part.trim())?;
            let overlaps = |other: &Hint| {
                hint.path
                    .iter()
                    .zip(&other.path)
                    .all(|(a, b)| equals_ignore_case(a, b))
            };
            if let Some(other) = hints.iter().find(|h| overlaps(h)) {
                let reason = format!("it is for the same column as the hint '{}'", other.text);
                return Err(hint.invalid(&reason));
            }
            hints.push(hint);
        }
        Ok(Self(hints))
    }

    /// `inferred` with the hinted types. Names match ignoring case and take the hint's case; a
    /// hinted column the data does not have is added at the end.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a path that leads through a column the data does
    /// not have, or into a type without such a part.
    pub fn apply(&self, inferred: &StructType) -> Result<StructType> {
        self.0.iter().try_fold(inferred.clone(), |schema, hint| {
            hint.in_struct(&schema, &hint.path)
        })
    }

    /// Whether a hint is for a part of the column `name`, so the column has to stay nested.
    #[must_use]
    pub fn reach_into(&self, name: &str) -> bool {
        self.0.iter().any(|hint| {
            hint.path.len() > 1
                && hint
                    .path
                    .first()
                    .is_some_and(|n| equals_ignore_case(n, name))
        })
    }
}

impl Hint {
    fn parse(text: &str) -> Result<Self> {
        let bad = |reason: &str| invalid(HINTS, text, reason);
        let (path, rest) = parse_path(text).map_err(bad)?;
        if !rest.starts_with(|c: char| c.is_whitespace() || c == ':') {
            return Err(bad(
                "expected a column path and a type; a name with other characters than letters, \
                 digits and _ needs backquotes",
            ));
        }
        let parsed = parse_data_type(&format!("STRUCT<h {rest}>"))
            .map_err(|e| bad("its type cannot be parsed").with_cause(e))?;
        let DataType::Struct(parsed) = parsed else {
            return Err(bad("expected a type"));
        };
        let [field] = parsed.fields() else {
            return Err(bad("expected one type"));
        };
        let field = with_type(field, "h", field.data_type().as_nullable(), true);
        let plain = StructField::new("h", field.data_type().clone(), true);
        Ok(Self {
            text: text.to_owned(),
            path,
            commented: field != plain,
            field,
        })
    }

    fn in_struct(&self, schema: &StructType, path: &[String]) -> Result<StructType> {
        let Some((name, rest)) = path.split_first() else {
            return Ok(schema.clone());
        };
        let mut fields = schema.fields().to_vec();
        let at = position(&fields, name);
        match at.and_then(|i| fields.get_mut(i)) {
            Some(old) if rest.is_empty() => *old = self.named(name),
            Some(old) => {
                let inner = self.in_type(old.data_type(), rest)?;
                *old = with_type(old, name, inner, old.nullable());
            }
            None if rest.is_empty() => fields.push(self.named(name)),
            None => {
                return Err(self.invalid(&format!(
                    "the data has no column `{name}` there; hint the whole type of the column"
                )));
            }
        }
        Ok(StructType::new(fields))
    }

    fn in_type(&self, current: &DataType, path: &[String]) -> Result<DataType> {
        let Some((step, rest)) = path.split_first() else {
            if self.commented {
                return Err(self.invalid("only a column or a field can have a comment"));
            }
            return Ok(self.field.data_type().clone());
        };
        let is = |name: &str| step.eq_ignore_ascii_case(name);
        match current {
            DataType::Struct(s) => Ok(self.in_struct(s, path)?.into()),
            DataType::Array(a) if is("element") => {
                let element = self.in_type(a.element_type(), rest)?;
                Ok(ArrayType::new(element, a.contains_null()).into())
            }
            DataType::Map(m) if is("key") => {
                let key = self.in_type(m.key_type(), rest)?;
                Ok(MapType::new(key, m.value_type().clone(), m.value_contains_null()).into())
            }
            DataType::Map(m) if is("value") => {
                let value = self.in_type(m.value_type(), rest)?;
                Ok(MapType::new(m.key_type().clone(), value, m.value_contains_null()).into())
            }
            other => Err(self.invalid(&format!(
                "the inferred type {} has no part `{step}`; hint the whole type of the column, or \
                 set cloudFiles.inferColumnTypes to true",
                other.sql()
            ))),
        }
    }

    fn named(&self, name: &str) -> StructField {
        with_type(&self.field, name, self.field.data_type().clone(), true)
    }

    fn invalid(&self, reason: &str) -> KrishivError {
        invalid(HINTS, &self.text, reason)
    }
}

/// The parts of `text` between the commas outside brackets and quotes.
fn split_top_level(text: &str) -> Result<Vec<&str>> {
    let mut parts = Vec::new();
    let (mut start, mut depth) = (0, 0_usize);
    let mut quote = None;
    let mut chars = text.char_indices();
    while let Some((i, c)) = chars.next() {
        match (quote, c) {
            // A doubled backquote closes and opens again, which reads the same.
            (Some(q), c) if c == q => quote = None,
            (Some('\'' | '"'), '\\') => {
                chars.next();
            }
            (None, '`' | '\'' | '"') => quote = Some(c),
            (None, '<' | '(') => depth += 1,
            (None, '>' | ')') => {
                depth = depth
                    .checked_sub(1)
                    .ok_or_else(|| invalid(HINTS, text, "a bracket is closed but not opened"))?;
            }
            (None, ',') if depth == 0 => {
                parts.extend(text.get(start..i));
                start = i + 1;
            }
            _ => {}
        }
    }
    if quote.is_some() || depth > 0 {
        return Err(invalid(HINTS, text, "a bracket or quote is not closed"));
    }
    parts.extend(text.get(start..));
    Ok(parts)
}

/// The dotted path `text` starts with, and the text after it.
fn parse_path(text: &str) -> std::result::Result<(Vec<String>, &str), &'static str> {
    let mut path = Vec::new();
    let mut rest = text;
    loop {
        let (name, after) = match rest.strip_prefix('`') {
            Some(quoted) => quoted_name(quoted).ok_or("a backquote is not closed")?,
            None => {
                let end = rest
                    .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                    .unwrap_or(rest.len());
                let (name, after) = rest.split_at(end);
                (name.to_owned(), after)
            }
        };
        if name.is_empty() {
            return Err("expected a column name");
        }
        path.push(name);
        match after.strip_prefix('.') {
            Some(next) => rest = next,
            None => return Ok((path, after)),
        }
    }
}

/// The name up to the closing backquote (a doubled one stands for itself), and the text after it.
fn quoted_name(text: &str) -> Option<(String, &str)> {
    let mut name = String::new();
    let mut rest = text;
    loop {
        let (part, after) = rest.split_once('`')?;
        name.push_str(part);
        match after.strip_prefix('`') {
            Some(next) => {
                name.push('`');
                rest = next;
            }
            None => return Some((name, after)),
        }
    }
}

/// Where the column `name` is: the exact name first, else the first that differs only by case.
pub(super) fn position(fields: &[StructField], name: &str) -> Option<usize> {
    let exact = fields.iter().position(|f| f.name() == name);
    exact.or_else(|| {
        fields
            .iter()
            .position(|f| equals_ignore_case(f.name(), name))
    })
}

pub(super) fn with_type(
    field: &StructField,
    name: &str,
    data_type: DataType,
    nullable: bool,
) -> StructField {
    StructField::new(name, data_type, nullable).with_metadata(field.metadata().clone())
}

/// `parent.name`, the name in backquotes when it is not a plain one.
fn join(parent: &str, name: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let name = if !name.is_empty() && name.chars().all(plain) {
        name.to_owned()
    } else {
        format!("`{}`", name.replace('`', "``"))
    };
    if parent.is_empty() {
        name
    } else {
        format!("{parent}.{name}")
    }
}

fn invalid(option: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{option}\""),
        format: "\"cloudFiles\"".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}
