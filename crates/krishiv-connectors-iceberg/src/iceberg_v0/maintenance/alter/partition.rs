// SPDX-License-Identifier: Apache-2.0
//! `ADD`, `DROP` and `REPLACE PARTITION FIELD`: the table's new default partition spec (Iceberg's
//! `BaseUpdatePartitionSpec`, with the checks of its `PartitionSpec.Builder`).
//!
//! A field that stays keeps its id. On v2 and later a removed field leaves the spec, and adding it again takes the id
//! it had; on v1, where ids follow the position, a removed field stays with the `void` transform.

use std::collections::HashSet;

use iceberg::spec::{
    FormatVersion, PartitionField, Schema, TableMetadata, Transform, UnboundPartitionField,
    UnboundPartitionSpec,
};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{FieldTransform, TableChange, TransformArg};

use super::columns::collection_around;
use super::terms::{Bound, Term};
use super::{Change, unsupported, unsupported_change};

/// The id of a table's first partition field (Java's `PARTITION_DATA_ID_START`).
const FIRST_FIELD_ID: i32 = 1000;

/// Applies one partition-field change; `None` when the spec stays the same. A spec the table had before is used again.
pub(super) fn change(
    table: &str,
    meta: &TableMetadata,
    change: &TableChange,
) -> Result<Option<Change>, KrishivError> {
    let mut spec = Spec::new(table, meta)?;
    match change {
        TableChange::AddPartitionField {
            transform, name, ..
        } => spec.add(transform, name.as_deref())?,
        TableChange::DropPartitionField { transform, .. } => spec.remove(transform)?,
        TableChange::ReplacePartitionField { from, to, name, .. } => {
            spec.remove(from)?;
            spec.add(to, name.as_deref())?;
        }
        _ => {
            return Err(unsupported_change(
                table,
                "not a change of a partition field",
            ));
        }
    }
    let fields = spec.build()?;
    if same(meta.default_partition_spec().fields(), &fields) {
        return Ok(None);
    }
    let mut requirements = vec![TableRequirement::DefaultSpecIdMatch {
        default_spec_id: meta.default_partition_spec_id(),
    }];
    let known = meta
        .partition_specs_iter()
        .filter(|s| same(s.fields(), &fields));
    if let Some(spec_id) = known.map(|s| s.spec_id()).min() {
        let updates = vec![TableUpdate::SetDefaultSpec { spec_id }];
        return Ok(Some((requirements, updates)));
    }
    requirements.push(TableRequirement::LastAssignedPartitionIdMatch {
        last_assigned_partition_id: meta.last_partition_id(),
    });
    let last = meta.partition_specs_iter().map(|s| s.spec_id()).max();
    let fields = fields.into_iter().map(|f| UnboundPartitionField {
        source_id: f.source_id,
        field_id: Some(f.field_id),
        name: f.name,
        transform: f.transform,
    });
    let spec = unbound(
        table,
        last.unwrap_or(-1).saturating_add(1),
        fields.collect(),
    )?;
    let updates = vec![
        TableUpdate::AddSpec { spec },
        TableUpdate::SetDefaultSpec { spec_id: -1 },
    ];
    Ok(Some((requirements, updates)))
}

/// The spec as the REST protocol writes it. iceberg-rust's builder refuses two time transforms of one column, which Java
/// takes (`hours(ts)` beside `days(ts)`), so the spec is read from its JSON form; `Spec::build` made Java's checks.
fn unbound(
    table: &str,
    spec_id: i32,
    fields: Vec<UnboundPartitionField>,
) -> Result<UnboundPartitionSpec, KrishivError> {
    serde_json::to_value(fields)
        .and_then(|fields| {
            serde_json::from_value(serde_json::json!({ "spec-id": spec_id, "fields": fields }))
        })
        .map_err(|e| unsupported(table, format!("the partition spec cannot be written: {e}")))
}

/// Java's `PartitionSpec.compatibleWith`: field ids do not count.
fn same(a: &[PartitionField], b: &[PartitionField]) -> bool {
    let key = |f: &PartitionField| (f.source_id, f.transform);
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(a, b)| key(a) == key(b) && a.name == b.name)
}

fn text(field: &PartitionField) -> String {
    let PartitionField {
        field_id,
        name,
        transform,
        source_id,
    } = field;
    format!("{field_id}: {name}: {transform}({source_id})")
}

/// The default spec while a change is applied.
struct Spec<'a> {
    table: &'a str,
    meta: &'a TableMetadata,
    fields: Vec<PartitionField>,
    /// The id of the field that goes.
    removed: Option<i32>,
    added: Option<PartitionField>,
}

impl<'a> Spec<'a> {
    fn new(table: &'a str, meta: &'a TableMetadata) -> Result<Self, KrishivError> {
        let spec = Self {
            table,
            meta,
            fields: meta.default_partition_spec().fields().to_vec(),
            removed: None,
            added: None,
        };
        match spec
            .fields
            .iter()
            .find(|f| f.transform == Transform::Unknown)
        {
            Some(field) => Err(spec.refused(format!(
                "Cannot update partition spec with unknown transform: {}",
                text(field)
            ))),
            None => Ok(spec),
        }
    }

    fn refused(&self, message: String) -> KrishivError {
        unsupported(self.table, message)
    }

    fn bind(&self, term: &Term) -> Result<Bound, KrishivError> {
        term.bind(self.table, self.meta.current_schema(), true, "partition")
    }

    fn find(&self, bound: &Bound) -> Option<usize> {
        self.fields
            .iter()
            .position(|f| f.source_id == bound.source_id && f.transform == bound.transform)
    }

    /// Removes the field with this transform, or with this name when the name is not a column's.
    fn remove(&mut self, written: &FieldTransform) -> Result<(), KrishivError> {
        let schema = self.meta.current_schema();
        let (index, what) = match written.args.as_slice() {
            [TransformArg::Column(path)]
                if written.name == "identity"
                    && matches!(path.as_slice(), [name] if schema.field_by_name(name).is_none()) =>
            {
                let name = path.join(".");
                (self.fields.iter().position(|f| f.name == name), name)
            }
            _ => {
                let term = Term::read(self.table, written)?;
                (self.find(&self.bind(&term)?), term.to_string())
            }
        };
        let Some(field) = index.and_then(|i| self.fields.get(i)) else {
            return Err(self.refused(format!("Cannot find partition field to remove: {what}")));
        };
        self.removed = Some(field.field_id);
        Ok(())
    }

    fn add(&mut self, written: &FieldTransform, name: Option<&str>) -> Result<(), KrishivError> {
        let term = Term::read(self.table, written)?;
        let bound = self.bind(&term)?;
        if let Some(collection) = collection_around(self.meta.current_schema(), bound.source_id) {
            return Err(self.refused(format!("Invalid partition field parent: {collection}")));
        }
        let found = self.find(&bound);
        if let Some((at, existing)) = found.and_then(|i| Some((i, self.fields.get(i)?))) {
            if self.removed == Some(existing.field_id) {
                // Removed and added again: it stays, under the new name.
                self.removed = None;
                if let Some(name) = name {
                    self.rename(at, name);
                }
                return Ok(());
            }
            let conflict = text(existing);
            return Err(self.refused(format!(
                "Cannot add duplicate partition field {}={term}, conflicts with {conflict}",
                name.unwrap_or("null")
            )));
        }
        let added = self.recycled(&bound, name).map_or_else(
            || {
                let default = || default_name(&term.column, bound.transform);
                // Java counts from 999 at least. The last id read from v1 metadata without one is a spec id.
                let fields = self.meta.partition_specs_iter().flat_map(|s| s.fields());
                let last = self.meta.last_partition_id().max(FIRST_FIELD_ID - 1);
                let field_id = fields
                    .map(|f| f.field_id)
                    .fold(last, i32::max)
                    .checked_add(1);
                Ok(PartitionField {
                    source_id: bound.source_id,
                    field_id: field_id.ok_or_else(|| {
                        self.refused("the table has no partition field ids left".to_owned())
                    })?,
                    name: name.map_or_else(default, str::to_owned),
                    transform: bound.transform,
                })
            },
            Ok::<_, KrishivError>,
        )?;
        let holder = self.fields.iter().position(|f| f.name == added.name);
        if let Some((at, holder)) = holder.and_then(|i| Some((i, self.fields.get_mut(i)?))) {
            if self.removed != Some(holder.field_id) && holder.transform != Transform::Void {
                return Err(self.refused(format!(
                    "Cannot add duplicate partition field name: {}",
                    name.unwrap_or("null")
                )));
            }
            let retired = format!("{}_{}", holder.name, holder.field_id);
            // On v1 a removed field stays as `void`, so its new name can push another one on.
            let stays = holder.transform == Transform::Void
                || self.meta.format_version() == FormatVersion::V1;
            if stays {
                self.rename(at, &retired);
            } else {
                holder.name = retired;
            }
        }
        self.added = Some(added);
        Ok(())
    }

    /// Renames the field at `at`. A void field that has the new name already gives it up for `<name>_<field id>`, and so
    /// on for that name (Java's `renameField`).
    fn rename(&mut self, mut at: usize, name: &str) {
        let mut name = name.to_owned();
        loop {
            let mut holders = self.fields.iter().enumerate();
            let holder = holders
                .find(|(i, f)| *i != at && f.transform == Transform::Void && f.name == name)
                .map(|(i, f)| (i, format!("{}_{}", f.name, f.field_id)));
            if let Some(field) = self.fields.get_mut(at) {
                field.name = name;
            }
            let Some((next, retired)) = holder else {
                return;
            };
            (at, name) = (next, retired);
        }
    }

    /// The field an earlier spec had for the same transform, with the same name if one is asked for. Java takes any of
    /// several; this takes the one with the lowest id. v1 never uses an id again.
    fn recycled(&self, bound: &Bound, name: Option<&str>) -> Option<PartitionField> {
        if self.meta.format_version() == FormatVersion::V1 {
            return None;
        }
        self.meta
            .partition_specs_iter()
            .flat_map(|spec| spec.fields())
            .filter(|f| f.source_id == bound.source_id && f.transform == bound.transform)
            .filter(|f| name.is_none_or(|name| f.name == name))
            .min_by(|a, b| (a.field_id, &a.name).cmp(&(b.field_id, &b.name)))
            .cloned()
    }

    /// The new spec's fields, their names checked as Java's builder does.
    fn build(self) -> Result<Vec<PartitionField>, KrishivError> {
        let schema = self.meta.current_schema();
        let v1 = self.meta.format_version() == FormatVersion::V1;
        let mut fields = Vec::with_capacity(self.fields.len() + 1);
        for field in &self.fields {
            let mut field = field.clone();
            if self.removed == Some(field.field_id) {
                if !v1 {
                    continue;
                }
                field.transform = Transform::Void;
            }
            fields.push(field);
        }
        fields.extend(self.added.clone());
        let mut names = HashSet::with_capacity(fields.len());
        for PartitionField {
            name, source_id, ..
        } in &fields
        {
            let column = schema.field_by_name(name);
            // Java checks the source column only, for every transform of an altered spec.
            let reason = if column.is_some_and(|c| c.id != *source_id) {
                "Cannot create identity partition sourced from different field in schema"
            } else if name.is_empty() {
                "Cannot use empty partition name"
            } else if !names.insert(name.as_str()) {
                "Cannot use partition name more than once"
            } else {
                continue;
            };
            return Err(self.refused(format!("{reason}: {name}")));
        }
        Ok(fields)
    }
}

/// Whether `written` is a partition field that some table can have.
pub(crate) fn is_partition_term(written: &FieldTransform) -> bool {
    Term::read("", written).is_ok()
}

/// The partition spec of a new table with the columns of `schema`.
///
/// # Errors
/// `KRISHIV_ICEBERG_ALTER_UNSUPPORTED` when a column is missing or a transform does not fit its type, and when two
/// fields, or a field and another column, would have one name.
pub(crate) fn new_spec(
    table: &str,
    schema: &Schema,
    written: &[FieldTransform],
    case_sensitive: bool,
) -> Result<UnboundPartitionSpec, KrishivError> {
    let mut spec = UnboundPartitionSpec::builder();
    for field in written {
        let term = Term::read(table, field)?;
        let bound = term.bind(table, schema, case_sensitive, "partition")?;
        // The column's own spelling, which may differ from the option's.
        let column = schema
            .name_by_field_id(bound.source_id)
            .unwrap_or(term.column.as_str());
        let name = created_name(column, bound.transform);
        let other = schema.field_by_name(&name);
        if other.is_some_and(|c| c.id != bound.source_id) {
            let reason = "Cannot create identity partition sourced from different field in schema";
            return Err(unsupported(table, format!("{reason}: {name}")));
        }
        spec = spec
            .add_partition_field(bound.source_id, name, bound.transform)
            .map_err(|e| unsupported(table, e.message().to_owned()))?;
    }
    Ok(spec.build())
}

/// The name Java's `PartitionSpec.Builder` gives a field of a new table, as Spark's `CREATE TABLE`
/// does: without the width that a field added later has in its name ([`default_name`]).
fn created_name(column: &str, transform: Transform) -> String {
    match transform {
        Transform::Bucket(_) => format!("{column}_bucket"),
        Transform::Truncate(_) => format!("{column}_trunc"),
        _ => default_name(column, transform),
    }
}

/// The name Java's `PartitionNameGenerator` gives a field added to a table.
fn default_name(column: &str, transform: Transform) -> String {
    match transform {
        Transform::Bucket(n) => format!("{column}_bucket_{n}"),
        Transform::Truncate(n) => format!("{column}_trunc_{n}"),
        Transform::Identity | Transform::Void | Transform::Unknown => column.to_owned(),
        Transform::Year | Transform::Month | Transform::Day | Transform::Hour => {
            format!("{column}_{transform}")
        }
    }
}
