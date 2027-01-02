// SPDX-License-Identifier: Apache-2.0
//! The column changes of an `ALTER TABLE`, applied in order to a working copy of the table's current schema (Iceberg's
//! `SchemaUpdate`, with the checks Spark's analyzer makes before it).
//!
//! A field that stays keeps its id; a new one takes the next id after the table's last. Names are matched as
//! `spark.sql.caseSensitive` says; ignoring case, a name that fits several fields is refused, as in Spark's
//! `StructType.findNestedField`.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use iceberg::spec::{
    ListType, Literal, MapType, NestedField, PrimitiveType, Schema, SchemaRef, StructType, Type,
    VariantType,
};
use krishiv_common::error::{
    AmbiguousColumnOrField, CannotUpdateFieldArrayType, CannotUpdateFieldIntervalType,
    CannotUpdateFieldMapType, CannotUpdateFieldStructType, ColumnAlreadyExists, FieldAlreadyExists,
    FieldNotFound, InvalidFieldName, KrishivError, LegacyErrorTemp2330, NotSupportedChangeColumn,
    UnresolvedColumnWithSuggestion,
};
use krishiv_common::names::quote_parts;
use krishiv_plan::analyzer::{ColumnPosition, TableChange, can_up_cast};
use krishiv_types::{DataType, equals_ignore_case};

use super::super::super::types::{later_primitive, spark_schema, spark_type};
use super::mapping::{Mapped, MappingEdits};
use super::{METRICS_COLUMN, unsupported, unsupported_change};

/// `ColumnPosition` may grow; a position this version does not know is refused.
const UNKNOWN_POSITION: &str = "a column position other than FIRST or AFTER";

/// A field of the working schema.
#[derive(Debug, Clone)]
struct Field {
    id: i32,
    name: String,
    required: bool,
    doc: Option<String>,
    node: Node,
    initial_default: Option<Literal>,
    write_default: Option<Literal>,
}

/// A field's type.
#[derive(Debug, Clone)]
enum Node {
    Primitive(PrimitiveType),
    Variant,
    Struct(Vec<Field>),
    List(Box<Field>),
    Map(Box<Field>, Box<Field>),
}

/// One step from a type into it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Field(usize),
    Element,
    Key,
    Value,
}

/// Why a path leads nowhere.
enum Miss {
    /// No field of that name.
    Missing,
    /// The first `n` names lead to something that has no such fields.
    NotStruct(usize),
    /// A name fits `n` fields.
    Ambiguous(usize),
}

impl Field {
    fn read(field: &NestedField) -> Self {
        Self {
            id: field.id,
            name: field.name.clone(),
            required: field.required,
            doc: field.doc.clone(),
            node: Node::read(&field.field_type),
            initial_default: field.initial_default.clone(),
            write_default: field.write_default.clone(),
        }
    }

    fn build(&self) -> NestedField {
        let mut field =
            NestedField::new(self.id, self.name.clone(), self.node.build(), self.required);
        field.doc.clone_from(&self.doc);
        field.initial_default.clone_from(&self.initial_default);
        field.write_default.clone_from(&self.write_default);
        field
    }

    /// The entry a name mapping gets for this field when it is new.
    fn mapped(&self) -> Mapped {
        let fields = match &self.node {
            Node::Primitive(_) | Node::Variant => None,
            Node::Struct(fields) => Some(fields.iter().map(Self::mapped).collect()),
            Node::List(element) => Some(vec![element.mapped()]),
            Node::Map(key, value) => Some(vec![key.mapped(), value.mapped()]),
        };
        Mapped {
            id: Some(self.id),
            names: vec![self.name.clone()],
            fields,
        }
    }
}

impl Node {
    fn read(ty: &Type) -> Self {
        match ty {
            Type::Primitive(p) => Self::Primitive(p.clone()),
            Type::Variant(_) => Self::Variant,
            Type::Struct(s) => Self::Struct(s.fields().iter().map(|f| Field::read(f)).collect()),
            Type::List(l) => Self::List(Box::new(Field::read(&l.element_field))),
            Type::Map(m) => Self::Map(
                Box::new(Field::read(&m.key_field)),
                Box::new(Field::read(&m.value_field)),
            ),
        }
    }

    fn build(&self) -> Type {
        match self {
            Self::Primitive(p) => Type::Primitive(p.clone()),
            Self::Variant => Type::Variant(VariantType),
            Self::Struct(fields) => Type::Struct(StructType::new(
                fields.iter().map(|f| f.build().into()).collect(),
            )),
            Self::List(element) => Type::List(ListType::new(element.build().into())),
            Self::Map(key, value) => {
                Type::Map(MapType::new(key.build().into(), value.build().into()))
            }
        }
    }

    fn child(&self, step: Step) -> Option<&Field> {
        match (self, step) {
            (Self::Struct(fields), Step::Field(i)) => fields.get(i),
            (Self::List(element), Step::Element) => Some(element),
            (Self::Map(key, _), Step::Key) => Some(key),
            (Self::Map(_, value), Step::Value) => Some(value),
            _ => None,
        }
    }

    fn child_mut(&mut self, step: Step) -> Option<&mut Field> {
        match (self, step) {
            (Self::Struct(fields), Step::Field(i)) => fields.get_mut(i),
            (Self::List(element), Step::Element) => Some(element),
            (Self::Map(key, _), Step::Key) => Some(key),
            (Self::Map(_, value), Step::Value) => Some(value),
            _ => None,
        }
    }

    /// The type `steps` lead to; no steps is this type.
    fn at(&self, steps: &[Step]) -> Option<&Self> {
        steps
            .iter()
            .try_fold(self, |node, step| node.child(*step).map(|f| &f.node))
    }

    fn at_mut(&mut self, steps: &[Step]) -> Option<&mut Self> {
        steps.iter().try_fold(self, |node, step| {
            node.child_mut(*step).map(|f| &mut f.node)
        })
    }

    fn locate(&self, path: &[String], case_sensitive: bool) -> Result<Vec<Step>, Miss> {
        let mut node = self;
        let mut steps = Vec::with_capacity(path.len());
        for (depth, name) in path.iter().enumerate() {
            let step = match node {
                Self::Struct(fields) => {
                    Step::Field(position(fields, name, case_sensitive)?.ok_or(Miss::Missing)?)
                }
                Self::List(_) if name == "element" => Step::Element,
                Self::Map(..) if name == "key" => Step::Key,
                Self::Map(..) if name == "value" => Step::Value,
                _ => return Err(Miss::NotStruct(depth)),
            };
            node = &node.child(step).ok_or(Miss::Missing)?.node;
            steps.push(step);
        }
        Ok(steps)
    }
}

/// The field called `name`; more than one is a [`Miss::Ambiguous`].
fn position(fields: &[Field], name: &str, case_sensitive: bool) -> Result<Option<usize>, Miss> {
    let fits = |f: &Field| f.name == name || (!case_sensitive && equals_ignore_case(&f.name, name));
    let mut found = fields.iter().enumerate().filter(|(_, f)| fits(f));
    let first = found.next().map(|(i, _)| i);
    match found.count() {
        0 => Ok(first),
        more => Err(Miss::Ambiguous(more + 1)),
    }
}

/// The working schema of one attempt and what the changes did to it.
pub(super) struct Columns<'a> {
    table: &'a str,
    base: &'a SchemaRef,
    /// `spark.sql.caseSensitive` of the statement.
    case_sensitive: bool,
    /// The columns, as a struct.
    root: Node,
    last_id: i32,
    /// The fields the statement added itself.
    new_ids: HashSet<i32>,
    touched: bool,
    edits: MappingEdits,
    renamed: Vec<(String, String)>,
    dropped: Vec<String>,
    /// The ids of the identifier fields.
    identifiers: HashSet<i32>,
}

impl<'a> Columns<'a> {
    pub(super) fn new(
        table: &'a str,
        base: &'a SchemaRef,
        last_column_id: i32,
        case_sensitive: bool,
    ) -> Self {
        Self {
            table,
            base,
            case_sensitive,
            root: root_of(base),
            last_id: last_column_id,
            new_ids: HashSet::new(),
            touched: false,
            edits: MappingEdits {
                updated: HashMap::new(),
                added: HashMap::new(),
            },
            renamed: Vec::new(),
            dropped: Vec::new(),
            identifiers: base.identifier_field_ids().collect(),
        }
    }

    /// Whether a column change was applied, also one that changed nothing.
    pub(super) fn touched(&self) -> bool {
        self.touched
    }

    pub(super) fn mapping_edits(&self) -> &MappingEdits {
        &self.edits
    }

    /// The renamed columns: full name before and after.
    pub(super) fn renamed(&self) -> &[(String, String)] {
        &self.renamed
    }

    /// The full names of the dropped columns.
    pub(super) fn dropped(&self) -> &[String] {
        &self.dropped
    }

    /// The new schema, `None` when it equals the current one.
    pub(super) fn changed_schema(&self) -> Result<Option<Schema>, KrishivError> {
        let Node::Struct(fields) = &self.root else {
            return Ok(None);
        };
        let fields: Vec<_> = fields.iter().map(|f| f.build().into()).collect();
        let identifiers: HashSet<i32> = self.base.identifier_field_ids().collect();
        if fields == self.base.as_struct().fields() && identifiers == self.identifiers {
            return Ok(None);
        }
        Schema::builder()
            .with_schema_id(self.base.schema_id())
            .with_identifier_field_ids(self.identifiers.iter().copied())
            .with_fields(fields)
            .build()
            .map(Some)
            .map_err(|e| self.refused(e.message()))
    }

    /// Applies one column change.
    pub(super) fn apply(&mut self, change: &TableChange) -> Result<(), KrishivError> {
        match change {
            TableChange::AddColumn {
                path,
                data_type,
                nullable,
                comment,
                position,
                default,
                ..
            } => {
                self.add(
                    path,
                    data_type,
                    comment.as_deref(),
                    position.as_ref(),
                    *nullable,
                    default.is_some(),
                )?;
            }
            TableChange::RenameColumn { path, new_name } => self.rename(path, new_name)?,
            TableChange::UpdateColumnType {
                path, data_type, ..
            } => self.retype(path, data_type)?,
            TableChange::UpdateColumnNullability { path, nullable } => {
                self.set_nullable(path, *nullable)?;
            }
            TableChange::UpdateColumnComment { path, comment } => {
                let steps = self.locate(path)?;
                if self.field(&steps, path)?.doc != *comment {
                    self.update(&steps, path, |f| f.doc.clone_from(comment))?;
                }
            }
            TableChange::UpdateColumnPosition { path, position } => {
                self.reposition(path, position)?;
            }
            TableChange::UpdateColumnDefault { path, .. } => {
                self.locate(path)?;
                return Err(unsupported(
                    self.table,
                    format!(
                        "Cannot apply unknown table change: the default value of column {}",
                        path.join(".")
                    ),
                ));
            }
            TableChange::DeleteColumn { path, if_exists } => return self.delete(path, *if_exists),
            TableChange::DeleteAllColumns => {
                // By id: two names may differ only in case.
                for field in self.base.as_struct().fields() {
                    let Node::Struct(fields) = &self.root else {
                        break;
                    };
                    if let Some(at) = fields.iter().position(|f| f.id == field.id) {
                        self.delete_at(&[Step::Field(at)], std::slice::from_ref(&field.name))?;
                    }
                }
            }
            TableChange::SetIdentifierFields { columns } => self.identify(columns)?,
            TableChange::DropIdentifierFields { columns } => self.unidentify(columns)?,
            _ => return Err(self.refused("not a change of an Iceberg table's columns")),
        }
        self.touched = true;
        Ok(())
    }

    fn refused(&self, message: &str) -> KrishivError {
        unsupported_change(self.table, message)
    }

    fn missing(&self, path: &[String]) -> KrishivError {
        let columns = self.base.as_struct().fields().iter();
        let proposal: Vec<_> = columns
            .map(|f| quote_parts(std::slice::from_ref(&f.name)))
            .collect();
        UnresolvedColumnWithSuggestion {
            object_name: quote_parts(path),
            proposal: proposal.join(", "),
        }
        .into()
    }

    /// The error for a `looked_up` path of a change to `path`.
    fn miss(&self, miss: &Miss, looked_up: &[String], path: &[String]) -> KrishivError {
        match miss {
            Miss::Missing => self.missing(looked_up),
            Miss::NotStruct(depth) => {
                not_a_struct(path, looked_up.get(..*depth).unwrap_or(looked_up))
            }
            Miss::Ambiguous(n) => AmbiguousColumnOrField {
                name: quote_parts(looked_up),
                n: n.to_string(),
            }
            .into(),
        }
    }

    fn locate(&self, path: &[String]) -> Result<Vec<Step>, KrishivError> {
        if path.is_empty() {
            return Err(self.missing(path));
        }
        self.root
            .locate(path, self.case_sensitive)
            .map_err(|m| self.miss(&m, path, path))
    }

    /// The field `name` beside the last field of `path`.
    fn sibling(
        &self,
        siblings: &[Field],
        path: &[String],
        name: &str,
    ) -> Result<Option<usize>, KrishivError> {
        position(siblings, name, self.case_sensitive).map_err(|m| {
            let named = beside(path, name);
            self.miss(&m, &named, &named)
        })
    }

    fn field(&self, steps: &[Step], path: &[String]) -> Result<&Field, KrishivError> {
        steps
            .split_last()
            .and_then(|(last, parent)| self.root.at(parent)?.child(*last))
            .ok_or_else(|| self.missing(path))
    }

    /// The fields of the struct `steps` lead to.
    fn fields_mut(&mut self, steps: &[Step]) -> Option<&mut Vec<Field>> {
        match self.root.at_mut(steps)? {
            Node::Struct(fields) => Some(fields),
            _ => None,
        }
    }

    /// The full name in the schema's own spelling.
    fn dotted(&self, steps: &[Step]) -> String {
        let mut node = &self.root;
        let mut names = Vec::with_capacity(steps.len());
        for step in steps {
            let Some(field) = node.child(*step) else {
                break;
            };
            names.push(field.name.as_str());
            node = &field.node;
        }
        names.join(".")
    }

    /// Refuses a change to a map key (`verb` and `object`, as `Cannot delete map keys`) or below one.
    fn check_keys(&self, steps: &[Step], verb: &str) -> Result<(), KrishivError> {
        let Some(at) = steps.iter().position(|s| *s == Step::Key) else {
            return Ok(());
        };
        let verb = if at + 1 == steps.len() { verb } else { "alter" };
        let map = self
            .root
            .at(steps.get(..at).unwrap_or_default())
            .map(node_text)
            .unwrap_or_default();
        Err(self.refused(&format!("Cannot {verb} map keys: {map}")))
    }

    /// Changes a field in place, recorded for the name mapping.
    fn update(
        &mut self,
        steps: &[Step],
        path: &[String],
        change: impl FnOnce(&mut Field),
    ) -> Result<(), KrishivError> {
        self.check_keys(steps, "update")?;
        let field = steps
            .split_last()
            .and_then(|(last, parent)| self.root.at_mut(parent)?.child_mut(*last));
        let Some(field) = field else {
            return Err(self.missing(path));
        };
        change(field);
        self.edits.updated.insert(field.id, field.name.clone());
        Ok(())
    }

    fn next_id(&mut self) -> Result<i32, KrishivError> {
        self.last_id = self
            .last_id
            .checked_add(1)
            .ok_or_else(|| self.refused("no column id is left"))?;
        Ok(self.last_id)
    }

    /// A new field's type: the ids of one level first, then the levels below, as Iceberg's `AssignFreshIds`.
    fn fresh(&mut self, ty: &DataType) -> Result<Node, KrishivError> {
        Ok(match ty {
            DataType::Struct(s) => {
                let ids = s
                    .fields()
                    .iter()
                    .map(|_| self.next_id())
                    .collect::<Result<Vec<_>, _>>()?;
                let mut fields = Vec::with_capacity(ids.len());
                for (field, id) in s.fields().iter().zip(ids) {
                    let node = self.fresh(field.data_type())?;
                    let doc = field.metadata().comment().map(str::to_owned);
                    fields.push(new_field(id, field.name(), !field.nullable(), doc, node));
                }
                Node::Struct(fields)
            }
            DataType::Array(a) => {
                let id = self.next_id()?;
                let node = self.fresh(a.element_type())?;
                Node::List(Box::new(new_field(
                    id,
                    "element",
                    !a.contains_null(),
                    None,
                    node,
                )))
            }
            DataType::Map(m) => {
                let (key_id, value_id) = (self.next_id()?, self.next_id()?);
                let key = self.fresh(m.key_type())?;
                let value = self.fresh(m.value_type())?;
                Node::Map(
                    Box::new(new_field(key_id, "key", true, None, key)),
                    Box::new(new_field(
                        value_id,
                        "value",
                        !m.value_contains_null(),
                        None,
                        value,
                    )),
                )
            }
            other => Node::Primitive(primitive(other)?.ok_or_else(|| {
                unsupported(
                    self.table,
                    format!("Not a supported type: {}", other.simple_string()),
                )
            })?),
        })
    }

    fn add(
        &mut self,
        path: &[String],
        data_type: &DataType,
        comment: Option<&str>,
        place: Option<&ColumnPosition>,
        nullable: bool,
        has_default: bool,
    ) -> Result<(), KrishivError> {
        let Some((name, parent)) = path.split_last() else {
            return Err(self.missing(path));
        };
        let steps = self
            .root
            .locate(parent, self.case_sensitive)
            .map_err(|m| self.miss(&m, parent, path))?;
        // Spark looks the parent up in the table as it was before the statement.
        let new = |n: usize| {
            let field = steps.get(..n).and_then(|s| self.field(s, parent).ok());
            field.is_some_and(|f| self.new_ids.contains(&f.id))
        };
        if (1..=steps.len()).any(new) {
            return Err(self.missing(parent));
        }
        let Some(Node::Struct(siblings)) = self.root.at(&steps) else {
            return Err(not_a_struct(path, parent));
        };
        let found = self.sibling(siblings, path, name)?;
        if let Some(found) = found.and_then(|i| siblings.get(i)) {
            if self.new_ids.contains(&found.id) {
                return Err(ColumnAlreadyExists {
                    column_name: quote_parts(std::slice::from_ref(name)),
                }
                .into());
            }
            return Err(self.exists("add", path)?);
        }
        let index = match place {
            None => siblings.len(),
            Some(ColumnPosition::First) => 0,
            Some(ColumnPosition::After(after)) => match self.sibling(siblings, path, after)? {
                Some(i) => i + 1,
                None => {
                    let names: Vec<_> = siblings.iter().map(|f| f.name.as_str()).collect();
                    return Err(FieldNotFound {
                        field_name: quote_parts(path),
                        fields: names.join(", "),
                    }
                    .into());
                }
            },
            Some(_) => return Err(unsupported(self.table, UNKNOWN_POSITION.to_owned())),
        };
        if has_default {
            let message = format!(
                "Cannot add column {name} since setting default values in Spark is currently unsupported"
            );
            return Err(unsupported(self.table, message));
        }
        if !nullable {
            return Err(self.refused(&format!(
                "Incompatible change: cannot add required column: {name}"
            )));
        }
        self.check_keys(&steps, "add fields to")?;
        let parent_id = if steps.is_empty() {
            None
        } else {
            Some(self.field(&steps, parent)?.id)
        };
        let id = self.next_id()?;
        let node = self.fresh(data_type)?;
        let field = new_field(id, name, false, comment.map(str::to_owned), node);
        self.new_ids.insert(id);
        self.edits
            .added
            .entry(parent_id)
            .or_default()
            .push(field.mapped());
        let Some(siblings) = self.fields_mut(&steps) else {
            return Err(not_a_struct(path, parent));
        };
        siblings.insert(index.min(siblings.len()), field);
        Ok(())
    }

    /// The error for a name that is taken, showing the table's columns as they are before the statement.
    fn exists(&self, op: &str, path: &[String]) -> Result<KrishivError, KrishivError> {
        let columns = DataType::Struct(spark_schema(self.base)?);
        Ok(FieldAlreadyExists {
            op: op.to_owned(),
            field_names: quote_parts(path),
            r#struct: format!("\"{}\"", columns.sql()),
        }
        .into())
    }

    fn rename(&mut self, path: &[String], new_name: &str) -> Result<(), KrishivError> {
        let steps = self.locate(path)?;
        let Some((_, parent)) = steps.split_last() else {
            return Err(self.missing(path));
        };
        let Some(Node::Struct(siblings)) = self.root.at(parent) else {
            let of = self.root.at(parent).map(node_text).unwrap_or_default();
            return Err(self.refused(&format!("Cannot rename {} of {of}", path.join("."))));
        };
        if self.sibling(siblings, path, new_name)?.is_some() {
            return Err(self.exists("rename", &beside(path, new_name))?);
        }
        let from = self.dotted(&steps);
        self.update(&steps, path, |f| new_name.clone_into(&mut f.name))?;
        self.renamed.push((from, self.dotted(&steps)));
        Ok(())
    }

    fn retype(&mut self, path: &[String], to: &DataType) -> Result<(), KrishivError> {
        let steps = self.locate(path)?;
        let (table, field_name) = (self.quoted_table(), quote_parts(path));
        match to {
            DataType::Struct(_) => {
                return Err(CannotUpdateFieldStructType { table, field_name }.into());
            }
            DataType::Array(_) => {
                return Err(CannotUpdateFieldArrayType { table, field_name }.into());
            }
            DataType::Map(_) => return Err(CannotUpdateFieldMapType { table, field_name }.into()),
            DataType::YearMonthInterval { .. }
            | DataType::DayTimeInterval { .. }
            | DataType::CalendarInterval => {
                return Err(CannotUpdateFieldIntervalType { table, field_name }.into());
            }
            _ => {}
        }
        let node = &self.field(&steps, path)?.node;
        let from = spark_type(&node.build())?;
        if from != *to && !can_up_cast(&from, to) {
            return Err(NotSupportedChangeColumn {
                table,
                origin_name: field_name.clone(),
                origin_type: format!("\"{}\"", from.sql()),
                new_name: field_name,
                new_type: format!("\"{}\"", to.sql()),
            }
            .into());
        }
        if from == *to {
            return Ok(());
        }
        let Some(new) = primitive(to)? else {
            return Err(unsupported(
                self.table,
                format!("Not a supported type: {}", to.simple_string()),
            ));
        };
        let allowed = match node {
            Node::Primitive(old) if *old == new => return Ok(()),
            Node::Primitive(old) => promotes(old, &new),
            _ => false,
        };
        if !allowed {
            let (name, old) = (self.dotted(&steps), node_text(node));
            let new = primitive_text(&new);
            return Err(self.refused(&format!(
                "Cannot change column type: {name}: {old} -> {new}"
            )));
        }
        self.update(&steps, path, |f| f.node = Node::Primitive(new))
    }

    fn quoted_table(&self) -> String {
        quote_parts(&self.table.split('.').map(str::to_owned).collect::<Vec<_>>())
    }

    fn set_nullable(&mut self, path: &[String], nullable: bool) -> Result<(), KrishivError> {
        let steps = self.locate(path)?;
        let field = self.field(&steps, path)?;
        if field.required != nullable {
            return Ok(());
        }
        let name = self.dotted(&steps);
        if !nullable {
            return Err(LegacyErrorTemp2330 { field_name: name }.into());
        }
        if self.identifiers.contains(&field.id) {
            let message =
                format!("Cannot add field {name} as an identifier field: not a required field");
            return Err(self.refused(&message));
        }
        self.update(&steps, path, |f| f.required = false)
    }

    fn reposition(&mut self, path: &[String], place: &ColumnPosition) -> Result<(), KrishivError> {
        let steps = self.locate(path)?;
        let Some((last, parent)) = steps.split_last() else {
            return Err(self.missing(path));
        };
        let (Some(Node::Struct(siblings)), Step::Field(from)) = (self.root.at(parent), *last)
        else {
            let of = self.root.at(parent).map(node_text).unwrap_or_default();
            return Err(self.refused(&format!("Cannot move fields in non-struct type: {of}")));
        };
        let to = match place {
            ColumnPosition::First => 0,
            ColumnPosition::After(after) => {
                let Some(at) = self.sibling(siblings, path, after)? else {
                    return Err(self.missing(&beside(path, after)));
                };
                if at == from {
                    return Err(
                        self.refused(&format!("Cannot move {} after itself", self.dotted(&steps)))
                    );
                }
                // The index after the field was taken out.
                if at < from { at + 1 } else { at }
            }
            _ => return Err(unsupported(self.table, UNKNOWN_POSITION.to_owned())),
        };
        self.check_keys(parent, "alter")?;
        let Some(siblings) = self.fields_mut(parent).filter(|s| from < s.len()) else {
            return Err(self.missing(path));
        };
        let field = siblings.remove(from);
        siblings.insert(to.min(siblings.len()), field);
        Ok(())
    }

    fn delete(&mut self, path: &[String], if_exists: bool) -> Result<(), KrishivError> {
        let steps = match self.root.locate(path, self.case_sensitive) {
            Err(Miss::Missing) if if_exists => return Ok(()),
            _ => self.locate(path)?,
        };
        self.delete_at(&steps, path)
    }

    /// Deletes the field `steps` lead to, `path` in the statement.
    fn delete_at(&mut self, steps: &[Step], path: &[String]) -> Result<(), KrishivError> {
        let Some((last, parent)) = steps.split_last() else {
            return Err(self.missing(path));
        };
        self.check_keys(steps, "delete")?;
        let of = || self.root.at(parent).map(node_text).unwrap_or_default();
        let index = match last {
            Step::Field(i) => *i,
            Step::Element => {
                return Err(
                    self.refused(&format!("Cannot delete element type from list: {}", of()))
                );
            }
            Step::Key | Step::Value => {
                return Err(self.refused(&format!("Cannot delete value type from map: {}", of())));
            }
        };
        let field = self.field(steps, path)?;
        let mut identifiers: Vec<_> = self.identifiers.iter().copied().collect();
        identifiers.sort_unstable();
        if identifiers.contains(&field.id) {
            return Err(self.refused(&format!(
                "Cannot delete identifier field {}. To force deletion, also call setIdentifierFields to update \
                 identifier fields.",
                field_text(field)
            )));
        }
        if let Some(inner) = identifiers
            .iter()
            .find_map(|id| find_below(&field.node, *id))
        {
            return Err(self.refused(&format!(
                "Cannot delete field {} as it will delete nested identifier field {}",
                field_text(field),
                field_text(inner)
            )));
        }
        let name = self.dotted(steps);
        let Some(siblings) = self.fields_mut(parent).filter(|s| index < s.len()) else {
            return Err(self.missing(path));
        };
        siblings.remove(index);
        self.dropped.push(name);
        self.touched = true;
        Ok(())
    }

    /// Makes `names` the identifier fields (Java's `SchemaUpdate.setIdentifierFields`): every name is looked up before
    /// any field is checked.
    fn identify(&mut self, names: &[String]) -> Result<(), KrishivError> {
        let refuse = |name: &str, reason: &str| {
            unsupported(
                self.table,
                format!("Cannot add field {name} as an identifier field: {reason}"),
            )
        };
        let chains = names
            .iter()
            .map(|name| {
                chain(&self.root, name)
                    .ok_or_else(|| refuse(name, "not found in current schema or added columns"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut identifiers = HashSet::with_capacity(chains.len());
        for fields in &chains {
            let Some((field, parents)) = fields.split_last() else {
                continue;
            };
            let refuse = |reason: &str| Err(refuse(&field.name, reason));
            let Node::Primitive(ty) = &field.node else {
                return refuse("not a primitive type field");
            };
            if !field.required {
                return refuse("not a required field");
            }
            if matches!(ty, PrimitiveType::Float | PrimitiveType::Double) {
                return refuse("must not be float or double field");
            }
            for parent in parents {
                let text = field_text(parent);
                if !matches!(parent.node, Node::Struct(_)) {
                    return refuse(&format!("must not be nested in {text}"));
                }
                if !parent.required {
                    return refuse(&format!("must not be nested in an optional field {text}"));
                }
            }
            identifiers.insert(field.id);
        }
        self.identifiers = identifiers;
        Ok(())
    }

    /// Takes `names` out of the identifier fields (Iceberg's `DropIdentifierFieldsExec`).
    fn unidentify(&mut self, names: &[String]) -> Result<(), KrishivError> {
        for name in names {
            let id = chain(&self.root, name).and_then(|fields| fields.last().map(|f| f.id));
            let reason = match id {
                Some(id) if self.identifiers.remove(&id) => continue,
                Some(_) => format!("{name} is not an identifier field"),
                None => format!("field {name} not found"),
            };
            return Err(unsupported(
                self.table,
                format!("Cannot complete drop identifier fields operation: {reason}"),
            ));
        }
        Ok(())
    }
}

/// `path` with its last name replaced by `name`.
fn beside(path: &[String], name: &str) -> Vec<String> {
    let parent = path.split_last().map_or(&[][..], |(_, parent)| parent);
    parent.iter().cloned().chain([name.to_owned()]).collect()
}

/// The field with the full name `name`, case-sensitive, after the fields it is in, outermost first. As in Java's name
/// index, `element` and `value` may be left out before a field of a struct.
fn chain<'a>(node: &'a Node, name: &str) -> Option<Vec<&'a Field>> {
    let (children, short): (Vec<&Field>, Option<&Field>) = match node {
        Node::Primitive(_) | Node::Variant => return None,
        Node::Struct(fields) => (fields.iter().collect(), None),
        Node::List(element) => (vec![element], Some(element)),
        Node::Map(key, value) => (vec![key, value], Some(value)),
    };
    for field in children {
        let Some(rest) = name.strip_prefix(field.name.as_str()) else {
            continue;
        };
        if rest.is_empty() {
            return Some(vec![field]);
        }
        let below = rest.strip_prefix('.');
        if let Some(mut fields) = below.and_then(|rest| chain(&field.node, rest)) {
            fields.insert(0, field);
            return Some(fields);
        }
    }
    let within = short.filter(|f| matches!(f.node, Node::Struct(_)))?;
    let mut fields = chain(&within.node, name)?;
    fields.insert(0, within);
    Some(fields)
}

/// The list or map around the field with id `id`, as Java prints it; `None` when only structs are.
pub(super) fn collection_around(schema: &Schema, id: i32) -> Option<String> {
    let fields = schema.as_struct().fields();
    let around = fields.iter().find_map(|f| around_of(f, id, None))?;
    around.map(type_text)
}

/// Looks for `id` in `field`: when found, the innermost list or map above it.
fn around_of<'a>(
    field: &'a NestedField,
    id: i32,
    around: Option<&'a Type>,
) -> Option<Option<&'a Type>> {
    if field.id == id {
        return Some(around);
    }
    let ty = field.field_type.as_ref();
    match ty {
        Type::Primitive(_) | Type::Variant(_) => None,
        Type::Struct(s) => s.fields().iter().find_map(|f| around_of(f, id, around)),
        Type::List(list) => around_of(&list.element_field, id, Some(ty)),
        Type::Map(map) => around_of(&map.key_field, id, Some(ty))
            .or_else(|| around_of(&map.value_field, id, Some(ty))),
    }
}

/// A type as Java prints it.
pub(super) fn type_text(ty: &Type) -> String {
    node_text(&Node::read(ty))
}

/// A schema's columns as Java prints them in a struct.
pub(super) fn struct_text(schema: &Schema) -> String {
    node_text(&root_of(schema))
}

fn root_of(schema: &Schema) -> Node {
    let fields = schema.as_struct().fields();
    Node::Struct(fields.iter().map(|f| Field::read(f)).collect())
}

/// Refuses a column metrics mode for a column the schema does not have.
pub(super) fn check_metrics_columns(
    table: &str,
    schema: &SchemaRef,
    properties: &HashMap<String, String>,
) -> Result<(), KrishivError> {
    let columns = properties
        .keys()
        .filter_map(|k| Some((k, k.strip_prefix(METRICS_COLUMN)?)));
    let unknown = columns
        .filter(|(_, column)| schema.field_id_by_name(column).is_none())
        .min();
    let Some((key, column)) = unknown else {
        return Ok(());
    };
    let message = format!(
        "Invalid metrics config, could not find column {column} from table prop {key} in schema {}",
        schema_text(schema)
    );
    Err(unsupported(table, message))
}

fn not_a_struct(path: &[String], parent: &[String]) -> KrishivError {
    InvalidFieldName {
        field_name: quote_parts(path),
        path: quote_parts(parent),
    }
    .into()
}

fn new_field(id: i32, name: &str, required: bool, doc: Option<String>, node: Node) -> Field {
    Field {
        id,
        name: name.to_owned(),
        required,
        doc,
        node,
        initial_default: None,
        write_default: None,
    }
}

fn find_below<'a>(node: &'a Node, id: i32) -> Option<&'a Field> {
    let within = |field: &'a Field| {
        if field.id == id {
            Some(field)
        } else {
            find_below(&field.node, id)
        }
    };
    match node {
        Node::Primitive(_) | Node::Variant => None,
        Node::Struct(fields) => fields.iter().find_map(within),
        Node::List(element) => within(element),
        Node::Map(key, value) => within(key).or_else(|| within(value)),
    }
}

/// Iceberg's type for a Spark type without fields (its `SparkTypeToType`).
///
/// # Errors
/// As [`later_primitive`].
fn primitive(ty: &DataType) -> Result<Option<PrimitiveType>, KrishivError> {
    Ok(Some(match ty {
        DataType::Boolean => PrimitiveType::Boolean,
        DataType::Byte | DataType::Short | DataType::Integer => PrimitiveType::Int,
        DataType::Long => PrimitiveType::Long,
        DataType::Float => PrimitiveType::Float,
        DataType::Double => PrimitiveType::Double,
        DataType::Decimal(d) => PrimitiveType::Decimal {
            precision: u32::from(d.precision()),
            scale: u32::from(d.scale()),
        },
        DataType::Date => PrimitiveType::Date,
        DataType::Timestamp => PrimitiveType::Timestamptz,
        DataType::TimestampNtz => PrimitiveType::Timestamp,
        DataType::String => PrimitiveType::String,
        DataType::Binary => PrimitiveType::Binary,
        other => return later_primitive(other),
    }))
}

/// Iceberg's `TypeUtil.isPromotionAllowed`, for two different types.
fn promotes(from: &PrimitiveType, to: &PrimitiveType) -> bool {
    use PrimitiveType::{Decimal, Double, Float, Int, Long};
    match (from, to) {
        (Int, Long) | (Float, Double) => true,
        (
            Decimal {
                precision: p,
                scale: s,
            },
            Decimal { precision, scale },
        ) => s == scale && p <= precision,
        _ => false,
    }
}

/// A type as Iceberg's Java library prints it.
fn primitive_text(ty: &PrimitiveType) -> String {
    match ty {
        PrimitiveType::Decimal { precision, scale } => {
            return format!("decimal({precision}, {scale})");
        }
        PrimitiveType::Fixed(length) => return format!("fixed[{length}]"),
        PrimitiveType::Boolean => "boolean",
        PrimitiveType::Int => "int",
        PrimitiveType::Long => "long",
        PrimitiveType::Float => "float",
        PrimitiveType::Double => "double",
        PrimitiveType::Date => "date",
        PrimitiveType::Time => "time",
        PrimitiveType::Timestamp => "timestamp",
        PrimitiveType::Timestamptz => "timestamptz",
        PrimitiveType::TimestampNs => "timestamp_ns",
        PrimitiveType::TimestamptzNs => "timestamptz_ns",
        PrimitiveType::String => "string",
        PrimitiveType::Uuid => "uuid",
        PrimitiveType::Binary => "binary",
        // `unknown`, `geometry(C)` and `geography(C, A)`.
        other => return other.to_string(),
    }
    .to_owned()
}

fn node_text(node: &Node) -> String {
    match node {
        Node::Primitive(p) => primitive_text(p),
        Node::Variant => "variant".to_owned(),
        Node::Struct(fields) => {
            format!(
                "struct<{}>",
                fields.iter().map(field_text).collect::<Vec<_>>().join(", ")
            )
        }
        Node::List(element) => format!("list<{}>", node_text(&element.node)),
        Node::Map(key, value) => {
            format!("map<{}, {}>", node_text(&key.node), node_text(&value.node))
        }
    }
}

fn field_text(field: &Field) -> String {
    let presence = if field.required {
        "required"
    } else {
        "optional"
    };
    let doc = field
        .doc
        .as_ref()
        .map(|d| format!(" ({d})"))
        .unwrap_or_default();
    format!(
        "{}: {}: {presence} {}{doc}",
        field.id,
        field.name,
        node_text(&field.node)
    )
}

fn schema_text(schema: &Schema) -> String {
    let identifiers: HashSet<_> = schema.identifier_field_ids().collect();
    let mut text = "table {".to_owned();
    for field in schema.as_struct().fields() {
        let mark = if identifiers.contains(&field.id) {
            " (id)"
        } else {
            ""
        };
        let _ = write!(text, "\n  {}{mark}", field_text(&Field::read(field)));
    }
    text.push_str("\n}");
    text
}
