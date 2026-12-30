// SPDX-License-Identifier: Apache-2.0
//! `REPLACE TABLE` of an existing Iceberg table: the metadata and the commit that Java's
//! `TableMetadata.buildReplacement` makes. The table keeps its UUID, its history, its other
//! branches and tags and its old properties; its columns, partitioning and default sort order
//! are the new definition's, and `main` points at no snapshot. The recorded requests of Spark
//! 4.1 with Iceberg 1.12 are `tests/fixtures/iceberg-1.12.0/rest-replace.json`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use iceberg::spec::{
    FormatVersion, ListType, MapType, NestedField, NestedFieldRef, PartitionSpec, Schema,
    SortOrder, StructType as IceStruct, TableMetadata, Transform, Type, UnboundPartitionField,
    UnboundPartitionSpec,
};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::KrishivError;
use serde_json::Value;

use super::new_table::{Parts, TableDefinition, unsupported};
use super::storage::from_iceberg;
use super::table::IcebergMetadata;

/// The branch a replace resets.
const MAIN: &str = "main";
/// Java's `PartitionSpec.PARTITION_DATA_ID_START - 1`: the last partition field id of a table
/// that never had a partition field.
const NO_PARTITION_ID: i32 = 999;
/// The id that means "the one this commit added" in `set-current-schema` and its siblings.
const LAST_ADDED: i32 = -1;

/// The replacement of an existing table, not yet committed.
///
/// The three parts belong together: [`updates`](Self::updates) applied to the base table give
/// [`metadata`](Self::metadata), and [`requirements`](Self::requirements) are what must still
/// hold when they are applied.
#[derive(Debug, Clone)]
pub struct Replacement {
    pub(super) metadata: TableMetadata,
    pub(super) updates: Vec<TableUpdate>,
    pub(super) requirements: Vec<TableRequirement>,
}

impl Replacement {
    /// The replacement of the table `name`, whose metadata is `base`, by the definition `table`.
    /// Pass the base's location when the statement has none.
    ///
    /// # Errors
    /// What [`create_table`](super::new_table::create_table) refuses in a definition; an
    /// unsupported operation for a format version below the table's, for a column named like a
    /// partition field it is not the source of, and for a format 1 table whose partition source
    /// column the new definition drops.
    pub fn new(
        name: &str,
        base: &IcebergMetadata,
        table: TableDefinition<'_>,
    ) -> Result<Self, KrishivError> {
        Self::of(name, base.document(), table)
    }

    pub(super) fn of(
        name: &str,
        base: &TableMetadata,
        table: TableDefinition<'_>,
    ) -> Result<Self, KrishivError> {
        let refused = |e: iceberg::Error| match e.kind() {
            iceberg::ErrorKind::DataInvalid => {
                unsupported(name, format!("REPLACE TABLE: {}", e.message()))
            }
            _ => from_iceberg(e),
        };
        let location = table.location.to_owned();
        let parts = Parts::new(name, table)?;
        let mut updates = Vec::new();
        let mut requirements = vec![TableRequirement::UuidMatch { uuid: base.uuid() }];
        let mut builder = base.clone().into_builder(None);

        let version = parts.version.unwrap_or(base.format_version());
        if version < base.format_version() {
            return Err(unsupported(
                name,
                format!(
                    "REPLACE TABLE with format version {version} of a table of format version {}",
                    base.format_version()
                ),
            ));
        }
        if version > base.format_version() {
            builder = builder.upgrade_format_version(version).map_err(refused)?;
            updates.push(TableUpdate::UpgradeFormatVersion {
                format_version: version,
            });
        }

        if base.snapshot_for_ref(MAIN).is_some() {
            builder = builder.remove_ref(MAIN);
            updates.push(TableUpdate::RemoveSnapshotRef {
                ref_name: MAIN.to_owned(),
            });
        }

        let mut fresh = FreshIds {
            visiting: &parts.schema,
            base: base.current_schema(),
            last: base.last_column_id(),
            assigned: HashMap::new(),
        };
        let fields = fresh.fields(parts.schema.as_struct().fields());
        let assigned = fresh.assigned;
        let schema = Schema::builder()
            .with_fields(fields)
            .build()
            .map_err(refused)?;
        let known = base.schemas_iter().find(|s| {
            s.as_struct() == schema.as_struct() && s.identifier_field_ids().next().is_none()
        });
        let schema_id = if let Some(known) = known {
            builder = builder
                .set_current_schema(known.schema_id())
                .map_err(refused)?;
            known.schema_id()
        } else {
            let id = base.schemas_iter().map(|s| s.schema_id()).max();
            let schema = schema
                .into_builder()
                .with_schema_id(id.map_or(0, |id| id.saturating_add(1)))
                .build()
                .map_err(refused)?;
            builder = builder
                .add_schema(schema.clone())
                .and_then(|b| b.set_current_schema(LAST_ADDED))
                .map_err(refused)?;
            requirements.push(TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id: base.last_column_id(),
            });
            updates.push(TableUpdate::AddSchema { schema });
            LAST_ADDED
        };
        updates.push(TableUpdate::SetCurrentSchema { schema_id });

        let wanted: Vec<Wanted> = parts
            .partition_by
            .iter()
            .filter_map(|placeholder| {
                Some(Wanted {
                    source_id: *assigned.get(placeholder)?,
                    name: parts.schema.field_by_id(*placeholder)?.name.clone(),
                })
            })
            .collect();
        let columns: HashSet<i32> = assigned.values().copied().collect();
        let spec = partition_fields(name, base, version, wanted, &columns)?;
        let spec_id = if let Some(known) = base.partition_specs_iter().find(|s| same(s, &spec)) {
            builder = builder
                .set_default_partition_spec(known.spec_id())
                .map_err(refused)?;
            known.spec_id()
        } else {
            let id = base.partition_specs_iter().map(|s| s.spec_id()).max();
            let id = id.map_or(0, |id| id.saturating_add(1));
            builder = builder
                .add_partition_spec(unbound(id, local_names(&spec)).map_err(refused)?)
                .and_then(|b| b.set_default_partition_spec(LAST_ADDED))
                .map_err(refused)?;
            requirements.push(TableRequirement::LastAssignedPartitionIdMatch {
                last_assigned_partition_id: base.last_partition_id(),
            });
            updates.push(TableUpdate::AddSpec {
                spec: unbound(id, spec).map_err(refused)?,
            });
            LAST_ADDED
        };
        updates.push(TableUpdate::SetDefaultSpec { spec_id });

        let unsorted = SortOrder::unsorted_order();
        let order_id = if base.sort_order_by_id(unsorted.order_id).is_some() {
            unsorted.order_id
        } else {
            builder = builder.add_sort_order(unsorted.clone()).map_err(refused)?;
            updates.push(TableUpdate::AddSortOrder {
                sort_order: unsorted,
            });
            i64::from(LAST_ADDED)
        };
        builder = builder.set_default_sort_order(order_id).map_err(refused)?;
        updates.push(TableUpdate::SetDefaultSortOrder {
            sort_order_id: order_id,
        });

        if location != base.location() {
            builder = builder.set_location(location.clone());
            updates.push(TableUpdate::SetLocation { location });
        }
        let properties: HashMap<String, String> = parts.properties.into_iter().collect();
        builder = builder
            .set_properties(properties.clone())
            .map_err(refused)?;
        updates.push(TableUpdate::SetProperties {
            updates: properties,
        });

        Ok(Self {
            metadata: builder.build().map_err(refused)?.metadata,
            updates,
            requirements,
        })
    }

    /// The table's metadata after the replace, as Iceberg's table metadata JSON.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when it cannot be written as JSON.
    pub fn metadata(&self) -> Result<Value, KrishivError> {
        json(&self.metadata)
    }

    /// The `updates` of the REST commit. An added schema carries its own highest field id as
    /// `last-column-id`, as Java's does.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when one cannot be written as JSON.
    pub fn updates(&self) -> Result<Vec<Value>, KrishivError> {
        self.updates
            .iter()
            .map(|update| {
                let mut value = json(update)?;
                if let (TableUpdate::AddSchema { schema }, Some(body)) =
                    (update, value.as_object_mut())
                {
                    body.insert(
                        "last-column-id".to_owned(),
                        schema.highest_field_id().into(),
                    );
                }
                Ok(value)
            })
            .collect()
    }

    /// The `requirements` of the REST commit.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when one cannot be written as JSON.
    pub fn requirements(&self) -> Result<Vec<Value>, KrishivError> {
        self.requirements.iter().map(json).collect()
    }
}

fn json<T: serde::Serialize>(value: &T) -> Result<Value, KrishivError> {
    serde_json::to_value(value).map_err(|e| from_iceberg(e.into()))
}

/// Java's `TypeUtil.assignFreshIds(schema, baseSchema, nextId)`: a field keeps the id of the
/// base's field of the same full name, and a new one gets the next id. The fields of a struct
/// get theirs before the types nested in them.
struct FreshIds<'a> {
    visiting: &'a Schema,
    base: &'a Schema,
    last: i32,
    /// The final id of each placeholder id.
    assigned: HashMap<i32, i32>,
}

impl FreshIds<'_> {
    fn id(&mut self, placeholder: i32) -> i32 {
        let known = self
            .visiting
            .name_by_field_id(placeholder)
            .and_then(|name| self.base.field_id_by_name(name));
        let id = known.unwrap_or_else(|| {
            self.last = self.last.saturating_add(1);
            self.last
        });
        self.assigned.insert(placeholder, id);
        id
    }

    fn fields(&mut self, fields: &[NestedFieldRef]) -> Vec<NestedFieldRef> {
        let ids: Vec<i32> = fields.iter().map(|f| self.id(f.id)).collect();
        fields
            .iter()
            .zip(ids)
            .map(|(field, id)| self.retyped(field, id))
            .collect()
    }

    fn retyped(&mut self, field: &NestedFieldRef, id: i32) -> NestedFieldRef {
        let field_type = Box::new(self.converted(&field.field_type));
        Arc::new(NestedField {
            id,
            field_type,
            ..NestedField::clone(field)
        })
    }

    fn converted(&mut self, ty: &Type) -> Type {
        match ty {
            Type::Primitive(_) | Type::Variant(_) => ty.clone(),
            Type::Struct(s) => Type::Struct(IceStruct::new(self.fields(s.fields()))),
            Type::List(l) => {
                let id = self.id(l.element_field.id);
                Type::List(ListType::new(self.retyped(&l.element_field, id)))
            }
            Type::Map(m) => {
                let (key, value) = (self.id(m.key_field.id), self.id(m.value_field.id));
                let key = self.retyped(&m.key_field, key);
                Type::Map(MapType::new(key, self.retyped(&m.value_field, value)))
            }
        }
    }
}

/// An identity partition field the new definition asks for.
struct Wanted {
    source_id: i32,
    name: String,
}

impl Wanted {
    fn with_id(self, field_id: i32) -> UnboundPartitionField {
        UnboundPartitionField {
            source_id: self.source_id,
            field_id: Some(field_id),
            name: self.name,
            transform: Transform::Identity,
        }
    }
}

/// Java's `TableMetadata.reassignPartitionIds`. From format 2 on a field that any spec of the
/// table has keeps its id. A format 1 table's fields are found by position, so its default
/// spec's fields all stay, a dropped one with the `void` transform.
fn partition_fields(
    name: &str,
    base: &TableMetadata,
    version: FormatVersion,
    mut wanted: Vec<Wanted>,
    columns: &HashSet<i32>,
) -> Result<Vec<UnboundPartitionField>, KrishivError> {
    let mut last = base.last_partition_id().max(NO_PARTITION_ID);
    let mut next = || {
        last = last.saturating_add(1);
        last
    };
    if version > FormatVersion::V1 {
        return Ok(wanted
            .into_iter()
            .map(|field| {
                let known = base
                    .partition_specs_iter()
                    .flat_map(|s| s.fields())
                    .filter(|f| {
                        f.source_id == field.source_id && f.transform == Transform::Identity
                    })
                    .map(|f| f.field_id)
                    .max();
                field.with_id(known.unwrap_or_else(&mut next))
            })
            .collect());
    }
    let names: HashSet<String> = wanted.iter().map(|w| w.name.clone()).collect();
    let mut fields = Vec::new();
    for old in base.default_partition_spec().fields() {
        let kept = wanted
            .iter()
            .position(|w| w.source_id == old.source_id && old.transform == Transform::Identity);
        if let Some(at) = kept {
            fields.push(wanted.remove(at).with_id(old.field_id));
            continue;
        }
        if !columns.contains(&old.source_id) {
            return Err(unsupported(
                name,
                format!(
                    "REPLACE TABLE without the source column of the partition field {} of a table \
                     of format version 1",
                    old.name
                ),
            ));
        }
        fields.push(UnboundPartitionField {
            source_id: old.source_id,
            field_id: Some(old.field_id),
            name: if names.contains(&old.name) {
                format!("{}_{}", old.name, old.field_id)
            } else {
                old.name.clone()
            },
            transform: Transform::Void,
        });
    }
    fields.extend(wanted.into_iter().map(|w| w.with_id(next())));
    Ok(fields)
}

/// `update` as iceberg-rust can apply it here: a metastore swap builds the next metadata in
/// this process, while a REST server gets the update as Java writes it.
pub(super) fn locally_named(update: TableUpdate) -> TableUpdate {
    match update {
        TableUpdate::AddSpec { mut spec } => {
            if let Ok(local) = unbound(
                spec.spec_id().unwrap_or_default(),
                local_names(spec.fields()),
            ) {
                spec = local;
            }
            TableUpdate::AddSpec { spec }
        }
        other => other,
    }
}

/// The names the metadata this process builds uses: iceberg-rust refuses a `void` field named
/// like a column, which Java writes for the dropped field of a format 1 table, so such a field
/// gets the name Java gives one that clashes with another field.
fn local_names(fields: &[UnboundPartitionField]) -> Vec<UnboundPartitionField> {
    let mut fields = fields.to_vec();
    for field in &mut fields {
        let id = field.field_id.unwrap_or_default();
        if field.transform == Transform::Void && !field.name.ends_with(&format!("_{id}")) {
            field.name = format!("{}_{id}", field.name);
        }
    }
    fields
}

/// Java's `PartitionSpec.compatibleWith`: the same sources, transforms and names in order,
/// whatever the field ids.
fn same(spec: &PartitionSpec, fields: &[UnboundPartitionField]) -> bool {
    spec.fields().len() == fields.len()
        && spec.fields().iter().zip(fields).all(|(a, b)| {
            a.source_id == b.source_id && a.transform == b.transform && a.name == b.name
        })
}

fn unbound(
    id: i32,
    fields: Vec<UnboundPartitionField>,
) -> Result<UnboundPartitionSpec, iceberg::Error> {
    Ok(UnboundPartitionSpec::builder()
        .with_spec_id(id)
        .add_partition_fields(fields)?
        .build())
}
