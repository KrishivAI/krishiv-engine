// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE` on columns, properties, partition fields, the write order and identifier fields: resolves the changes
//! against the loaded metadata and commits them.
//!
//! The statement arrives as the plan's [`TableChange`]s through the internal procedure `__alter_table`. They are
//! resolved again after every conflict, so a concurrent change gives Spark's error instead of being overwritten. A
//! statement that changes nothing makes no commit, as in Iceberg's Spark runtime. Data files are never touched.

mod columns;
mod mapping;
mod order;
mod partition;
mod terms;

use std::collections::HashMap;

use iceberg::spec::{FormatVersion, TableMetadata, TableProperties};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{
    KrishivCatalogTableUnsupported, KrishivError, KrishivIcebergAlterCommitFailed,
    KrishivIcebergAlterCommitStateUnknown, KrishivIcebergAlterUnsupported,
};
use krishiv_plan::analyzer::TableChange;

use super::super::commit::{Budget, CommitContext, CommitOutcome, CommitTable, refused_error};
use columns::Columns;
pub(crate) use partition::{is_partition_term, new_spec};

/// Table properties that name a column at the end of their key.
const COLUMN_PROPERTIES: [&str; 3] = [
    METRICS_COLUMN,
    "write.parquet.bloom-filter-enabled.column.",
    "write.parquet.stats-enabled.column.",
];
const METRICS_COLUMN: &str = "write.metadata.metrics.column.";
const FORMAT_VERSION: &str = "format-version";
const CURRENT_SNAPSHOT: &str = "current-snapshot-id";

/// Keys that Iceberg derives from the metadata; setting or removing one changes nothing.
const RESERVED: [&str; 8] = [
    "uuid",
    "snapshot-count",
    "current-snapshot-summary",
    CURRENT_SNAPSHOT,
    "current-snapshot-timestamp-ms",
    "current-schema",
    "default-partition-spec",
    "default-sort-order",
];

/// The requirements and updates of one commit.
type Change = (Vec<TableRequirement>, Vec<TableUpdate>);

/// Applies `changes` to `table` in one commit, or in none when they change nothing.
///
/// # Errors
/// Spark's error for a change that does not fit the table; `KRISHIV_ICEBERG_ALTER_UNSUPPORTED` for one that Iceberg
/// refuses; `KRISHIV_ICEBERG_ALTER_COMMIT_FAILED` when other commits won every attempt, and
/// `KRISHIV_ICEBERG_ALTER_COMMIT_STATE_UNKNOWN` when the catalog did not say whether the commit landed.
pub(crate) async fn alter_table(
    table: &dyn CommitTable,
    cx: CommitContext<'_>,
    changes: &[TableChange],
    case_sensitive: bool,
) -> Result<(), KrishivError> {
    let mut meta = table.load(true).await?;
    let started = cx.clock.now_ms();
    let name = table.name();
    let uuid = meta.uuid();
    // A retry property that is not a number fails every write; the ALTER that repairs it must still run.
    let budget = Budget::from_properties(meta.properties())
        .or_else(|_| Budget::from_properties(&HashMap::new()))?;
    let mut attempts = 0_u32;
    loop {
        let Some((requirements, updates)) = resolve(&name, &meta, changes, case_sensitive)? else {
            return Ok(());
        };
        attempts = attempts.saturating_add(1);
        match table.commit(requirements, updates).await {
            CommitOutcome::Committed(_) => return Ok(()),
            CommitOutcome::Conflict { .. } => {}
            CommitOutcome::Unknown(reason) => {
                return Err(KrishivIcebergAlterCommitStateUnknown {
                    table: name,
                    reason,
                }
                .into());
            }
            CommitOutcome::Refused { class, status } => {
                return Err(refused_error(name, class, status));
            }
            CommitOutcome::Failed(e) => return Err(e),
        }
        let elapsed = u64::try_from(cx.clock.now_ms().saturating_sub(started)).unwrap_or(0);
        if attempts > budget.num_retries || elapsed > budget.total_ms {
            return Err(KrishivIcebergAlterCommitFailed {
                table: name,
                attempts: attempts.to_string(),
            }
            .into());
        }
        cx.clock.sleep(budget.retry.wait(attempts, cx.clock)).await;
        meta = table.load(true).await?;
        if meta.uuid() != uuid {
            let (catalog, relation) = name.split_once('.').unwrap_or(("", name.as_str()));
            return Err(KrishivCatalogTableUnsupported {
                catalog: catalog.to_owned(),
                relation_name: relation.to_owned(),
                feature: "a table replaced by another while it was altered".to_owned(),
            }
            .into());
        }
    }
}

/// Resolves `changes` against `meta`; `None` when they change nothing. `case_sensitive` is how column names match.
pub(crate) fn resolve(
    table: &str,
    meta: &TableMetadata,
    changes: &[TableChange],
    case_sensitive: bool,
) -> Result<Option<Change>, KrishivError> {
    let mut columns = Columns::new(
        table,
        meta.current_schema(),
        meta.last_column_id(),
        case_sensitive,
    );
    let mut properties = Properties {
        table,
        meta,
        values: meta.properties().clone(),
        format: None,
        edited: false,
    };
    let mut spec = None;
    let mut order = None;
    for change in changes {
        match change {
            TableChange::AddPartitionField { .. }
            | TableChange::DropPartitionField { .. }
            | TableChange::ReplacePartitionField { .. } => {
                if spec.is_some() {
                    let message = "more than one change of the partition fields in one statement";
                    return Err(unsupported_change(table, message));
                }
                spec = Some(partition::change(table, meta, change)?);
            }
            TableChange::WriteOrder {
                fields,
                case_sensitive,
                ..
            } => {
                if order.is_some() {
                    let message = "more than one change of the write order in one statement";
                    return Err(unsupported_change(table, message));
                }
                order = Some(order::change(table, meta, fields, *case_sensitive)?);
            }
            TableChange::SetProperty { key, value } => properties.set(key, value)?,
            TableChange::RemoveProperty { key } => properties.remove(key),
            other => columns.apply(other)?,
        }
    }
    // Partition fields and the write order are read against the table as it is, not as the other changes leave it.
    if (spec.is_some() || order.is_some()) && (columns.touched() || properties.format.is_some()) {
        let message = "partition fields or write order together with a schema or format change";
        return Err(unsupported_change(table, message));
    }
    if properties.edited {
        columns::check_metrics_columns(table, meta.current_schema(), &properties.values)?;
    }

    let mut updates = Vec::new();
    // Iceberg has no requirement for properties: of two commits that set the same key, the later one wins, as in Java.
    let mut requirements = vec![TableRequirement::UuidMatch { uuid: meta.uuid() }];
    if let Some(format_version) = properties.format {
        updates.push(TableUpdate::UpgradeFormatVersion { format_version });
    }
    if columns.touched() {
        let schema = columns.changed_schema()?;
        // Also when the schema stays the same: Java's `SchemaUpdate.commit` always applies the changes to the mapping.
        let mapping = properties
            .values
            .get(mapping::NAME_MAPPING)
            .and_then(|text| mapping::update(text, columns.mapping_edits()));
        // The mapping is written from the schema read here, so another writer's schema change must conflict.
        if schema.is_some() || mapping.is_some() {
            requirements.push(TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id: meta.last_column_id(),
            });
            requirements.push(TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: meta.current_schema_id(),
            });
        }
        if let Some(schema) = schema {
            check_references(table, meta, &schema)?;
            // `check_references` read the default spec and sort order.
            requirements.push(TableRequirement::DefaultSpecIdMatch {
                default_spec_id: meta.default_partition_spec_id(),
            });
            requirements.push(TableRequirement::DefaultSortOrderIdMatch {
                default_sort_order_id: meta.default_sort_order_id(),
            });
            updates.push(TableUpdate::AddSchema { schema });
            updates.push(TableUpdate::SetCurrentSchema { schema_id: -1 });
        }
        if let Some(text) = mapping {
            properties
                .values
                .insert(mapping::NAME_MAPPING.to_owned(), text);
        }
        move_column_properties(&mut properties.values, &columns);
    }

    for (needed, wanted) in [spec, order].into_iter().flatten().flatten() {
        // Both name their columns by the ids of the schema read here.
        let schema = TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: meta.current_schema_id(),
        };
        for requirement in std::iter::once(schema).chain(needed) {
            if !requirements.contains(&requirement) {
                requirements.push(requirement);
            }
        }
        updates.extend(wanted);
    }

    let before = meta.properties();
    let after = properties.values;
    for key in [
        TableProperties::PROPERTY_ENCRYPTION_KEY_ID,
        TableProperties::PROPERTY_ENCRYPTION_DATA_KEY_LENGTH,
    ] {
        // The files already written would keep their old state.
        if before.get(key) != after.get(key) {
            return Err(unsupported(
                table,
                format!("{key} can be set only when the table is created"),
            ));
        }
    }
    let mut removals: Vec<String> = before
        .keys()
        .filter(|k| !after.contains_key(*k))
        .cloned()
        .collect();
    removals.sort_unstable();
    let set: HashMap<String, String> = after
        .into_iter()
        .filter(|(k, v)| before.get(k) != Some(v))
        .collect();
    if !set.is_empty() {
        updates.push(TableUpdate::SetProperties { updates: set });
    }
    if !removals.is_empty() {
        updates.push(TableUpdate::RemoveProperties { removals });
    }
    Ok((!updates.is_empty()).then_some((requirements, updates)))
}

/// The table properties while a statement's changes are applied.
struct Properties<'a> {
    table: &'a str,
    meta: &'a TableMetadata,
    values: HashMap<String, String>,
    format: Option<FormatVersion>,
    edited: bool,
}

impl Properties<'_> {
    fn set(&mut self, key: &str, value: &str) -> Result<(), KrishivError> {
        let refuse = |message: String| Err(unsupported(self.table, message));
        match key {
            "sort-order" => refuse(
                "Cannot specify the 'sort-order' because it's a reserved table property. Please use the command \
                 'ALTER TABLE ... WRITE ORDERED BY' to specify write sort-orders."
                    .to_owned(),
            ),
            "identifier-fields" => refuse(
                "Cannot specify the 'identifier-fields' because it's a reserved table property. Please use the \
                 command 'ALTER TABLE ... SET IDENTIFIER FIELDS' to specify identifier fields."
                    .to_owned(),
            ),
            "location" => refuse("Changing the location of a table is not supported".to_owned()),
            CURRENT_SNAPSHOT => {
                let Ok(id) = value.parse::<i64>() else {
                    return refuse(format!("For input string: \"{value}\""));
                };
                if self.meta.snapshot_by_id(id).is_none() {
                    return refuse(format!("Cannot roll back to unknown snapshot id: {id}"));
                }
                refuse(format!("Use CALL system.set_current_snapshot to make snapshot {id} current"))
            }
            "cherry-pick-snapshot-id" => {
                refuse("Use CALL system.cherrypick_snapshot to apply the changes of a snapshot".to_owned())
            }
            FORMAT_VERSION => {
                self.format = self.upgrade(value)?;
                Ok(())
            }
            key if RESERVED.contains(&key) => Ok(()),
            key => {
                self.edited = true;
                self.values.insert(key.to_owned(), value.to_owned());
                Ok(())
            }
        }
    }

    fn remove(&mut self, key: &str) {
        if key != FORMAT_VERSION && !RESERVED.contains(&key) {
            self.edited = true;
            self.values.remove(key);
        }
    }

    /// The version to upgrade to; `None` when the table has it.
    fn upgrade(&self, value: &str) -> Result<Option<FormatVersion>, KrishivError> {
        let present = match self.meta.format_version() {
            FormatVersion::V1 => 1,
            FormatVersion::V2 => 2,
            FormatVersion::V3 => 3,
        };
        let refuse = |message: String| Err(unsupported_change(self.table, &message));
        let Ok(wanted) = value.parse::<i32>() else {
            return refuse(format!("For input string: \"{value}\""));
        };
        match wanted {
            _ if wanted == present => Ok(None),
            _ if wanted < present => {
                refuse(format!("Cannot downgrade v{present} table to v{wanted}"))
            }
            2 => Ok(Some(FormatVersion::V2)),
            3 => Ok(Some(FormatVersion::V3)),
            _ => refuse(format!(
                "Cannot upgrade table to unsupported format version: v{wanted} (supported: v3)"
            )),
        }
    }
}

/// Moves the per-column properties of renamed columns and removes those of dropped ones.
fn move_column_properties(values: &mut HashMap<String, String>, columns: &Columns<'_>) {
    for prefix in COLUMN_PROPERTIES {
        for (from, to) in columns.renamed() {
            if let Some(value) = values.remove(&format!("{prefix}{from}")) {
                values.insert(format!("{prefix}{to}"), value);
            }
        }
        for path in columns.dropped() {
            values.remove(&format!("{prefix}{path}"));
        }
    }
}

/// Refuses a schema without a column that the table's partitioning or write order reads.
fn check_references(
    table: &str,
    meta: &TableMetadata,
    schema: &iceberg::spec::Schema,
) -> Result<(), KrishivError> {
    use iceberg::spec::{NullOrder, SortDirection, Transform};
    for field in meta.default_partition_spec().fields() {
        if field.transform != Transform::Void && schema.field_by_id(field.source_id).is_none() {
            return Err(unsupported(
                table,
                format!(
                    "Cannot find source column for partition field: {}: {}: {}({})",
                    field.field_id, field.name, field.transform, field.source_id
                ),
            ));
        }
    }
    for field in &meta.default_sort_order().fields {
        if schema.field_by_id(field.source_id).is_none() {
            let direction = match field.direction {
                SortDirection::Ascending => "ASC",
                SortDirection::Descending => "DESC",
            };
            let nulls = match field.null_order {
                NullOrder::First => "NULLS FIRST",
                NullOrder::Last => "NULLS LAST",
            };
            return Err(unsupported(
                table,
                format!(
                    "Cannot find source column for sort field: {}({}) {direction} {nulls}",
                    field.transform, field.source_id
                ),
            ));
        }
    }
    Ok(())
}

/// A change that Iceberg refuses without a Spark error class.
fn unsupported(table: &str, message: String) -> KrishivError {
    KrishivIcebergAlterUnsupported {
        table: table.to_owned(),
        message,
    }
    .into()
}

/// The same, with the words that Iceberg's Spark catalog puts before the reason.
fn unsupported_change(table: &str, message: &str) -> KrishivError {
    unsupported(table, format!("Unsupported table change: {message}"))
}
