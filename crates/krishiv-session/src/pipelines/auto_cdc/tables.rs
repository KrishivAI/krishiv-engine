// SPDX-License-Identifier: Apache-2.0
//! The auxiliary table of an AUTO CDC flow of type 1: its name, its making, and the checks of a resumed flow.
//!
//! The table stands beside the target, in the same namespace, and holds the keys and the metadata column. Its
//! properties record the type of the flow and the key columns, so a flow that was changed in a way its tables do not
//! fit is refused before its first batch. The remedy for each of these refusals is a full refresh.
//!
//! Limits:
//! - Making the table is a drop and a create, which no writer token guards: two servers that start one pipeline from
//!   nothing at the same moment can meet here. The emptying of the target before it is guarded.
//! - Nothing drops the table with its pipeline, and its tombstones are never cleaned. Another pipeline that takes the
//!   target over is refused until the table is dropped by hand.

use std::collections::BTreeMap;

use krishiv_common::error::{
    AutocdcInvalidStateAuxiliaryTableKeyColumnMissing,
    AutocdcInvalidStateAuxiliaryTablePropertyMalformed,
    AutocdcInvalidStateAuxiliaryTablePropertyMissing, AutocdcInvalidStateKeySchemaDrift,
    AutocdcInvalidStateScdTypeDrift, AutocdcInvalidStateSequencingTypeDrift, ErrorClass,
    KrishivError, KrishivPipelineTargetExists,
};
use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_types::{ArrayType, DataType, MapType, StructField, StructType};

use super::{DELETE_SEQUENCE, METADATA, Type1, UPSERT_SEQUENCE, sequence_type, shape, typed};
use crate::catalog::quote_parts;
use crate::dataframe::DataFrame;
use crate::partitions::{internal, quote_identifier};
use crate::pipelines::deploy::TAG;
use crate::pipelines::diff::quoted;
use crate::pipelines::json::dotted;
use crate::pipelines::plan_fields::helper_table;
use crate::session::Session;

const SCD_TYPE: &str = "pipelines.autocdc.scdType";
const KEY_COLUMNS: &str = "pipelines.autocdc.keyColumnNames";
/// The property that names the dataset a table belongs to, beside the one that names its pipeline.
const MEMBER: &str = "krishiv.pipeline.member";
/// The recorded form of type 1.
const SCD1: &str = "SCD1";

/// The auxiliary table of `target`, in the target's namespace.
pub(super) fn auxiliary_name(target: &[String]) -> Result<Vec<String>, KrishivError> {
    helper_table(target)
        .ok_or_else(|| internal("the target of an AUTO CDC flow has no name".to_owned()))
}

/// The columns a flow's tables are made of.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct StateColumns {
    /// The key columns in the order of `KEYS`, in the source's letter case.
    pub(super) keys: Vec<(String, DataType)>,
    pub(super) sequence: DataType,
}

impl StateColumns {
    fn metadata(&self) -> DataType {
        let field = |name| StructField::new(name, self.sequence.clone(), true);
        DataType::Struct(StructType::new([
            field(DELETE_SEQUENCE),
            field(UPSERT_SEQUENCE),
        ]))
    }

    fn properties(&self) -> BTreeMap<&'static str, String> {
        let names = self.keys.iter().map(|(name, _)| name.as_str());
        BTreeMap::from([
            (SCD_TYPE, SCD1.to_owned()),
            (KEY_COLUMNS, serde_json::Value::from_iter(names).to_string()),
        ])
    }

    /// The statement that makes the auxiliary table `table` in `format`, for the dataset `target` of the
    /// pipeline `pipeline_id`.
    pub(super) fn create(
        &self,
        table: &[String],
        format: &str,
        pipeline_id: &str,
        target: &[String],
    ) -> String {
        let metadata = (METADATA.to_owned(), self.metadata());
        let columns: Vec<String> = self
            .keys
            .iter()
            .chain([&metadata])
            .map(|(name, data_type)| format!("{} {}", quote_identifier(name), data_type.sql()))
            .collect();
        let mut properties = self.properties();
        properties.insert(TAG, pipeline_id.to_owned());
        properties.insert(MEMBER, dotted(target));
        let properties: Vec<String> = properties
            .iter()
            .map(|(key, value)| format!("{} = {}", literal(key), literal(value)))
            .collect();
        format!(
            "CREATE TABLE {} ({}) USING {format} TBLPROPERTIES ({})",
            quote_parts(table),
            columns.join(", "),
            properties.join(", ")
        )
    }
}

/// A SQL string literal.
fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

impl Type1 {
    /// The columns of the flow's tables, from the frame of its source, a stream or not.
    pub(super) async fn state_columns(
        &self,
        source: &DataFrame,
    ) -> Result<StateColumns, KrishivError> {
        let schema = source.schema().await?;
        let names = schema.fields().iter().map(|f| f.name().clone()).collect();
        let shape = shape(&self.spec, names)?;
        let sequence = sequence_type(&typed(&self.spec, source, &shape.source)?).await?;
        let keys = shape
            .keys
            .into_iter()
            .map(|key| {
                let field = schema
                    .field_with_name(&key)
                    .map_err(|e| internal(format!("a key column is missing: {e}")))?;
                Ok((key, DataType::from_arrow_field(field)?))
            })
            .collect::<Result<_, KrishivError>>()?;
        Ok(StateColumns { keys, sequence })
    }

    /// Checks that a table with the auxiliary table's name is the one this flow made, in the pipeline
    /// `pipeline_id`, `None` for one that was never deployed. No table of that name is fine.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_TARGET_EXISTS` for any other table, and the errors of the catalog.
    pub(crate) async fn check_owner(
        &self,
        session: &Session,
        pipeline_id: Option<&str>,
    ) -> Result<(), KrishivError> {
        let properties = match session.declared_properties(&self.auxiliary).await {
            Ok((_, properties)) => properties,
            Err(e) if e.error_class() == ErrorClass::TableOrViewNotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let is = |key: &str, value: Option<&str>| {
            value.is_some() && properties.get(key).map(String::as_str) == value
        };
        if is(TAG, pipeline_id) && is(MEMBER, Some(&dotted(&self.target))) {
            return Ok(());
        }
        Err(KrishivPipelineTargetExists {
            member: quoted(&self.auxiliary),
        }
        .into())
    }

    /// Makes the auxiliary table new, for a flow of the pipeline `pipeline_id` that starts from nothing. The
    /// target is emptied by the caller, after [`Self::check_owner`].
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_TARGET_EXISTS` when the name is another's by now, 42501 without the right to drop and create
    /// the table, and the errors of the catalog.
    pub(crate) async fn create_auxiliary(
        &self,
        session: &Session,
        source: &DataFrame,
        format: &str,
        pipeline_id: &str,
    ) -> Result<(), KrishivError> {
        let create = self.state_columns(source).await?.create(
            &self.auxiliary,
            format,
            pipeline_id,
            &self.target,
        );
        self.check_owner(session, Some(pipeline_id)).await?;
        let drop = format!("DROP TABLE IF EXISTS {}", quote_parts(&self.auxiliary));
        session.sql(&drop).await?.collect().await?;
        session.sql(&create).await?.collect().await?;
        Ok(())
    }

    /// Checks that the tables the flow goes on with were made for it, before it changes either.
    ///
    /// # Errors
    /// `AUTOCDC_INVALID_STATE`, and `TABLE_OR_VIEW_NOT_FOUND` when a table is gone.
    pub(crate) async fn check_state(
        &self,
        session: &Session,
        source: &DataFrame,
    ) -> Result<(), KrishivError> {
        let expected = self.state_columns(source).await?;
        let (auxiliary, properties) = session.declared_properties(&self.auxiliary).await?;
        let (target, _) = session.declared_properties(&self.target).await?;
        let columns = |table: krishiv_plan::analyzer::TableMeta| -> Columns {
            let columns = table.columns.into_iter();
            columns.map(|c| (c.name, c.data_type)).collect()
        };
        drift(
            &quote_parts(&self.target),
            &expected,
            &columns(target),
            &columns(auxiliary),
            &properties,
        )
    }
}

type Columns = Vec<(String, DataType)>;

/// Compares what a flow needs with what its tables are.
fn drift(
    target_name: &str,
    expected: &StateColumns,
    target: &Columns,
    auxiliary: &Columns,
    properties: &BTreeMap<String, String>,
) -> Result<(), KrishivError> {
    let table_name = || target_name.to_owned();
    let property = |name: &str| {
        properties.get(name).ok_or_else(|| {
            KrishivError::from(AutocdcInvalidStateAuxiliaryTablePropertyMissing {
                table_name: table_name(),
                property_name: name.to_owned(),
            })
        })
    };
    let recorded_type = property(SCD_TYPE)?;
    if recorded_type != SCD1 {
        return Err(AutocdcInvalidStateScdTypeDrift {
            table_name: table_name(),
            expected_scd_type: SCD1.to_owned(),
            recorded_scd_type: recorded_type.clone(),
        }
        .into());
    }
    let raw = property(KEY_COLUMNS)?;
    let names: Vec<String> = serde_json::from_str(raw).map_err(|_| {
        KrishivError::from(AutocdcInvalidStateAuxiliaryTablePropertyMalformed {
            table_name: table_name(),
            property_name: KEY_COLUMNS.to_owned(),
            raw_value: raw.clone(),
        })
    })?;
    let recorded = names
        .into_iter()
        .map(|name| {
            let found = find(auxiliary, &name).cloned();
            found.ok_or_else(|| {
                AutocdcInvalidStateAuxiliaryTableKeyColumnMissing {
                    table_name: table_name(),
                    key_column_name: name,
                    property_name: KEY_COLUMNS.to_owned(),
                }
                .into()
            })
        })
        .collect::<Result<Columns, KrishivError>>()?;
    let same_keys = recorded.len() == expected.keys.len()
        && expected.keys.iter().all(|(name, data_type)| {
            find(&recorded, name).is_some_and(|(_, stored)| same_type(stored, data_type))
        });
    if !same_keys {
        return Err(AutocdcInvalidStateKeySchemaDrift {
            table_name: table_name(),
            expected_key_schema: ddl(&expected.keys),
            recorded_key_schema: ddl(&recorded),
        }
        .into());
    }
    // The type is read from the target, as Spark does. A target without the column has no recorded type.
    let recorded = find(target, METADATA).and_then(|(_, metadata)| match metadata {
        DataType::Struct(fields) => {
            let mut fields = fields.fields().iter();
            fields
                .find(|f| f.name() == UPSERT_SEQUENCE)
                .map(|f| f.data_type().clone())
        }
        _ => None,
    });
    match recorded {
        Some(recorded) if same_type(&recorded, &expected.sequence) => Ok(()),
        recorded => Err(AutocdcInvalidStateSequencingTypeDrift {
            table_name: table_name(),
            expected_sequencing_type: expected.sequence.sql(),
            recorded_sequencing_type: recorded.map_or_else(|| "none".to_owned(), |t| t.sql()),
        }
        .into()),
    }
}

fn find<'a>(columns: &'a Columns, name: &str) -> Option<&'a (String, DataType)> {
    let same = |other: &str| super::same_name(other, name, false);
    columns.iter().find(|(other, _)| same(other))
}

/// Spark's `toDDL` of the columns, without the `NOT NULL` Spark adds to a column that is never null.
fn ddl(columns: &Columns) -> String {
    let columns: Vec<String> = columns
        .iter()
        .map(|(name, data_type)| {
            let name = quote_if_needed(name, NameRule::Spark4);
            format!("{name} {}", data_type.sql())
        })
        .collect();
    columns.join(",")
}

/// Whether a column of type `expected` is stored as `stored`, whatever may be null in it.
fn same_type(stored: &DataType, expected: &DataType) -> bool {
    as_stored(stored).catalog_string() == as_stored(expected).catalog_string()
}

/// Iceberg has no integer below 32 bits: such a column is stored as `INT`.
fn as_stored(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Byte | DataType::Short => DataType::Integer,
        DataType::Array(array) => ArrayType::new(as_stored(array.element_type()), true).into(),
        DataType::Map(map) => {
            MapType::new(as_stored(map.key_type()), as_stored(map.value_type()), true).into()
        }
        DataType::Struct(fields) => DataType::Struct(StructType::new(
            fields
                .fields()
                .iter()
                .map(|f| StructField::new(f.name(), as_stored(f.data_type()), true)),
        )),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns(names: &[(&str, DataType)]) -> Columns {
        names
            .iter()
            .map(|(name, t)| ((*name).to_owned(), t.clone()))
            .collect()
    }

    fn expected(keys: &[(&str, DataType)], sequence: DataType) -> StateColumns {
        StateColumns {
            keys: columns(keys),
            sequence,
        }
    }

    /// The outcome for a flow `new` over the tables of a flow `old`; `change` edits the recorded properties.
    fn resumed(
        old: &StateColumns,
        new: &StateColumns,
        change: impl FnOnce(&mut BTreeMap<String, String>),
    ) -> Result<(), String> {
        let mut auxiliary = old.keys.clone();
        auxiliary.push((METADATA.to_owned(), old.metadata()));
        let mut properties: BTreeMap<String, String> = old
            .properties()
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect();
        change(&mut properties);
        drift("`c`.`n`.`t`", new, &auxiliary, &auxiliary, &properties)
            .map_err(|e| format!("{}: {e}", e.error_class().name()))
    }

    #[test]
    fn the_auxiliary_table_stands_beside_the_target() {
        let target = ["c", "n", "T"].map(str::to_owned);
        let name = auxiliary_name(&target).unwrap();
        assert_eq!(name, ["c", "n", "__spark_autocdc_aux_state_T"]);
        assert!(auxiliary_name(&[]).is_err());
    }

    #[test]
    fn the_statement_quotes_names_and_escapes_the_recorded_keys() {
        let state = expected(
            &[("i`d", DataType::Integer), ("a'\"b", DataType::Long)],
            DataType::Long,
        );
        assert_eq!(
            state.create(
                &["c".to_owned(), "x.y".to_owned()],
                "iceberg",
                "p1",
                &["c".to_owned(), "it's.t".to_owned()]
            ),
            "CREATE TABLE `c`.`x.y` (`i``d` INT, `a'\"b` BIGINT, `__spark_autocdc_metadata` \
             STRUCT<deleteSequence: BIGINT, upsertSequence: BIGINT>) USING iceberg TBLPROPERTIES \
             ('krishiv.pipeline.id' = 'p1', 'krishiv.pipeline.member' = 'c.`it\\'s.t`', \
             'pipelines.autocdc.keyColumnNames' = '[\"i`d\",\"a\\'\\\\\"b\"]', \
             'pipelines.autocdc.scdType' = 'SCD1')"
        );
    }

    #[test]
    fn a_flow_goes_on_with_its_own_tables() {
        let flow = expected(
            &[("a", DataType::Short), ("b", DataType::Integer)],
            DataType::Byte,
        );
        assert_eq!(resumed(&flow, &flow, |_| ()), Ok(()));
        // Neither the order nor the letter case of the keys matters, nor the integers Iceberg widens.
        let other = expected(
            &[("B", DataType::Integer), ("A", DataType::Integer)],
            DataType::Integer,
        );
        assert_eq!(resumed(&flow, &other, |_| ()), Ok(()));
    }

    /// As Spark 4.3.0 prints these columns.
    #[test]
    fn a_schema_quotes_only_the_names_that_need_it() {
        let names = ["a", "B c", "select", "1a", "12"];
        let columns = names.map(|name| (name.to_owned(), DataType::Integer));
        let expected = "a INT,`B c` INT,select INT,`1a` INT,`12` INT";
        assert_eq!(ddl(&columns.to_vec()), expected);
    }

    #[test]
    fn changed_keys_sequences_and_properties_are_refused() {
        let flow = expected(&[("a", DataType::Integer)], DataType::Long);
        let refused = |new: &StateColumns, class: &str, texts: &[&str]| {
            let error = resumed(&flow, new, |_| ()).unwrap_err();
            assert!(error.contains(class), "{error}");
            for text in texts {
                assert!(error.contains(text), "{text}: {error}");
            }
        };
        let renamed = expected(&[("b", DataType::Integer)], DataType::Long);
        refused(
            &renamed,
            "AUTOCDC_INVALID_STATE.KEY_SCHEMA_DRIFT",
            &["b INT", "a INT"],
        );
        let retyped = expected(&[("a", DataType::Long)], DataType::Long);
        refused(
            &retyped,
            "AUTOCDC_INVALID_STATE.KEY_SCHEMA_DRIFT",
            &["a BIGINT", "a INT"],
        );
        let more = expected(
            &[("a", DataType::Integer), ("b", DataType::Integer)],
            DataType::Long,
        );
        refused(
            &more,
            "AUTOCDC_INVALID_STATE.KEY_SCHEMA_DRIFT",
            &["a INT,b INT"],
        );
        let sequence = expected(&[("a", DataType::Integer)], DataType::Integer);
        refused(
            &sequence,
            "AUTOCDC_INVALID_STATE.SEQUENCING_TYPE_DRIFT",
            &["INT", "BIGINT"],
        );

        let changed = |change: &dyn Fn(&mut BTreeMap<String, String>), class: &str| {
            let error = resumed(&flow, &flow, |p| change(p)).unwrap_err();
            assert!(error.contains(class), "{error}");
        };
        let set = |key: &'static str, value: &'static str| {
            move |p: &mut BTreeMap<String, String>| {
                p.insert(key.to_owned(), value.to_owned());
            }
        };
        changed(
            &set(SCD_TYPE, "SCD2"),
            "AUTOCDC_INVALID_STATE.SCD_TYPE_DRIFT",
        );
        changed(
            &set(KEY_COLUMNS, "a"),
            "AUTOCDC_INVALID_STATE.AUXILIARY_TABLE_PROPERTY_MALFORMED",
        );
        changed(
            &set(KEY_COLUMNS, "[\"z\"]"),
            "AUTOCDC_INVALID_STATE.AUXILIARY_TABLE_KEY_COLUMN_MISSING",
        );
        for key in [SCD_TYPE, KEY_COLUMNS] {
            let remove = |p: &mut BTreeMap<String, String>| {
                p.remove(key);
            };
            changed(
                &remove,
                "AUTOCDC_INVALID_STATE.AUXILIARY_TABLE_PROPERTY_MISSING",
            );
        }
    }
}
