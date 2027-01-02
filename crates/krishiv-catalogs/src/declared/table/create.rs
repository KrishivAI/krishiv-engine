// SPDX-License-Identifier: Apache-2.0
//! The `createTable` request of a `CREATE TABLE` on a declared REST catalog: the schema and
//! partition spec in the Iceberg table format, and the properties Iceberg's Spark catalog sets
//! (apache-iceberg 1.12.0, `Spark3Util.rebuildCreateProperties`).

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::NewTable;
use krishiv_plan::analyzer::{TableIdent, TableInfo};
use krishiv_types::{DataType, Srid, StructField};
use serde_json::{Value, json};

use super::unsupported;

/// The first partition field id of the Iceberg table format.
const FIRST_PARTITION_ID: i32 = 1000;

/// The next unused field id.
struct Ids(i32);

impl Ids {
    fn take(&mut self) -> Result<i32, KrishivError> {
        self.0 = self.0.checked_add(1).ok_or_else(too_many_fields)?;
        Ok(self.0)
    }
}

fn too_many_fields() -> KrishivError {
    unsupported("a table with more fields than Iceberg's field ids hold".to_owned())
}

/// The body of `POST /v1/{prefix}/namespaces/{ns}/tables` for `info`, whose partition columns
/// are spelled as the columns are (the session applies its case rule).
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a type Iceberg cannot hold, a `USING` of another format,
/// and a partition column the table does not have or that is a geometry or geography.
pub(super) fn request(info: &TableInfo) -> Result<Value, KrishivError> {
    let mut ids = Ids(0);
    // Iceberg numbers every column of a level before it goes into any of them.
    let top: Vec<i32> = info
        .columns
        .iter()
        .map(|_| ids.take())
        .collect::<Result<_, _>>()?;
    let mut fields = Vec::new();
    for (column, id) in info.columns.iter().zip(&top) {
        let ty = type_of(&column.data_type, &mut ids)?;
        fields
            .push(json!({"id": id, "name": column.name, "required": !column.nullable, "type": ty}));
    }
    let mut partitions = Vec::new();
    for (index, partition) in info.partition_columns.iter().enumerate() {
        let Some((column, id)) = info
            .columns
            .iter()
            .zip(&top)
            .find(|(c, _)| c.name == *partition)
        else {
            return Err(unsupported(format!(
                "PARTITIONED BY {partition}, which is not a column of the table"
            )));
        };
        if let Some(ty) = spatial_type(&column.data_type)? {
            return Err(unsupported(format!(
                "Invalid source type {ty} for transform: identity"
            )));
        }
        let field_id = i32::try_from(index)
            .ok()
            .and_then(|i| FIRST_PARTITION_ID.checked_add(i))
            .ok_or_else(too_many_fields)?;
        partitions.push(json!({
            "source-id": id,
            "field-id": field_id,
            "transform": "identity",
            "name": column.name,
        }));
    }
    let mut body = json!({
        "name": info.ident.name,
        "schema": {"type": "struct", "schema-id": 0, "fields": fields},
        "partition-spec": {"spec-id": 0, "fields": partitions},
        "properties": properties(info)?,
        "stage-create": false,
    });
    if let (Some(object), Some(location)) = (body.as_object_mut(), &info.location) {
        object.insert("location".to_owned(), json!(location));
    }
    Ok(body)
}

/// [`request`] for a staged create: the catalog answers the metadata the table would have and
/// holds nothing until the first commit.
///
/// # Errors
/// [`request`]'s.
pub(super) fn staged_request(info: &TableInfo) -> Result<Value, KrishivError> {
    let mut body = request(info)?;
    if let Some(object) = body.as_object_mut() {
        object.insert("stage-create".to_owned(), json!(true));
    }
    Ok(body)
}

/// [`staged_request`] for the table the `snapshot` procedure makes, whose columns keep their comments.
///
/// # Errors
/// [`request`]'s.
pub(super) fn staged_new_table(id: &TableIdent, new: NewTable) -> Result<Value, KrishivError> {
    // A source may spell its partition columns in another case than its columns.
    let spelled = |partition: String| {
        let names = || new.columns.iter().map(|c| &c.name);
        names()
            .find(|n| **n == partition)
            .or_else(|| names().find(|n| n.eq_ignore_ascii_case(&partition)))
            .cloned()
            .unwrap_or(partition)
    };
    let partition_columns = new.partition_columns.into_iter().map(spelled).collect();
    let mut info = TableInfo::new(id.clone(), new.columns);
    info.location = new.location;
    info.properties = new.properties;
    info.partition_columns = partition_columns;
    let mut body = staged_request(&info)?;
    let fields = body
        .pointer_mut("/schema/fields")
        .and_then(Value::as_array_mut);
    for field in fields.into_iter().flatten() {
        let comment = field
            .get("name")
            .and_then(Value::as_str)
            .and_then(|name| new.column_comments.get(name));
        if let (Some(comment), Some(object)) = (comment, field.as_object_mut()) {
            object.insert("doc".to_owned(), json!(comment));
        }
    }
    Ok(body)
}

/// The table properties: `provider` is Spark's `USING`, which Iceberg reads as the file format.
pub(super) fn properties(info: &TableInfo) -> Result<BTreeMap<String, String>, KrishivError> {
    let mut properties = info.properties.clone();
    if let Some(provider) = properties.remove("provider") {
        if provider.eq_ignore_ascii_case("parquet") {
            properties.insert("write.format.default".to_owned(), "parquet".to_owned());
        } else if !provider.eq_ignore_ascii_case("iceberg") {
            return Err(unsupported(format!(
                "CREATE TABLE USING {provider} in an Iceberg catalog"
            )));
        }
    }
    if let Some(comment) = &info.comment {
        properties.insert("comment".to_owned(), comment.clone());
    }
    Ok(properties)
}

/// Iceberg's name of a geometry or geography type, `None` for another type.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` with Java's text (`SparkTypeToType`) for a type of mixed SRIDs.
fn spatial_type(data_type: &DataType) -> Result<Option<String>, KrishivError> {
    let (srid, geography) = match data_type {
        DataType::Geometry { srid } => (*srid, false),
        DataType::Geography { srid } => (*srid, true),
        _ => return Ok(None),
    };
    let name = if geography { "geography" } else { "geometry" };
    let Srid::Fixed(srid) = srid else {
        return Err(unsupported(format!(
            "Cannot convert Spark {name} with mixed SRID to Iceberg"
        )));
    };
    let crs = Srid::crs(srid, geography)
        .ok_or_else(|| unsupported(format!("a {name} of SRID {srid} in an Iceberg table")))?;
    Ok(Some(if geography {
        format!("geography({crs}, spherical)")
    } else {
        format!("geometry({crs})")
    }))
}

fn type_of(data_type: &DataType, ids: &mut Ids) -> Result<Value, KrishivError> {
    if let Some(name) = spatial_type(data_type)? {
        return Ok(json!(name));
    }
    let name = match data_type {
        DataType::Boolean => "boolean",
        DataType::Byte | DataType::Short | DataType::Integer => "int",
        DataType::Long => "long",
        DataType::Float => "float",
        DataType::Double => "double",
        DataType::String => "string",
        DataType::Binary => "binary",
        DataType::Date => "date",
        DataType::Timestamp => "timestamptz",
        DataType::TimestampNtz => "timestamp",
        DataType::Null => "unknown",
        DataType::Decimal(d) => {
            return Ok(json!(format!("decimal({}, {})", d.precision(), d.scale())));
        }
        DataType::Array(array) => {
            let element_id = ids.take()?;
            return Ok(json!({
                "type": "list",
                "element-id": element_id,
                "element": type_of(array.element_type(), ids)?,
                "element-required": !array.contains_null(),
            }));
        }
        DataType::Map(map) => {
            let (key_id, value_id) = (ids.take()?, ids.take()?);
            return Ok(json!({
                "type": "map",
                "key-id": key_id,
                "key": type_of(map.key_type(), ids)?,
                "value-id": value_id,
                "value": type_of(map.value_type(), ids)?,
                "value-required": !map.value_contains_null(),
            }));
        }
        DataType::Struct(s) => return struct_of(s.fields(), ids),
        other => {
            return Err(unsupported(format!(
                "a column of type {other:?} in an Iceberg table"
            )));
        }
    };
    Ok(json!(name))
}

fn struct_of(fields: &[StructField], ids: &mut Ids) -> Result<Value, KrishivError> {
    let own: Vec<i32> = fields
        .iter()
        .map(|_| ids.take())
        .collect::<Result<_, _>>()?;
    let mut out = Vec::new();
    for (field, id) in fields.iter().zip(own) {
        let ty = type_of(field.data_type(), ids)?;
        let mut json =
            json!({"id": id, "name": field.name(), "required": !field.nullable(), "type": ty});
        if let (Some(object), Some(comment)) = (json.as_object_mut(), field.metadata().comment()) {
            object.insert("doc".to_owned(), json!(comment));
        }
        out.push(json);
    }
    Ok(json!({"type": "struct", "fields": out}))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use krishiv_plan::analyzer::{TableColumn, TableIdent, TableInfo};
    use krishiv_types::{ArrayType, DataType, MapType, Srid};
    use serde_json::json;

    use super::request;

    fn info(columns: Vec<(&str, DataType, bool)>) -> TableInfo {
        let ident = TableIdent {
            catalog: "lake".to_owned(),
            namespace: vec!["db".to_owned()],
            name: "t".to_owned(),
        };
        let columns = columns
            .into_iter()
            .map(|(name, data_type, nullable)| TableColumn {
                name: name.to_owned(),
                data_type,
                nullable,
                char_varchar: None,
            })
            .collect();
        TableInfo::new(ident, columns)
    }

    #[test]
    fn ids_go_level_by_level_and_partitions_name_their_source() {
        let mut t = info(vec![
            (
                "a",
                DataType::Array(Arc::new(ArrayType::new(DataType::Long, true))),
                true,
            ),
            (
                "m",
                DataType::Map(Arc::new(MapType::new(
                    DataType::String,
                    DataType::Date,
                    false,
                ))),
                true,
            ),
            ("p", DataType::Short, false),
        ]);
        t.partition_columns = vec!["p".to_owned()];
        t.comment = Some("c".to_owned());
        t.properties
            .insert("provider".to_owned(), "parquet".to_owned());
        let body = request(&t).unwrap();
        assert_eq!(
            body,
            json!({
                "name": "t",
                "schema": {"type": "struct", "schema-id": 0, "fields": [
                    {"id": 1, "name": "a", "required": false, "type":
                        {"type": "list", "element-id": 4, "element": "long", "element-required": false}},
                    {"id": 2, "name": "m", "required": false, "type":
                        {"type": "map", "key-id": 5, "key": "string", "value-id": 6, "value": "date",
                         "value-required": true}},
                    {"id": 3, "name": "p", "required": true, "type": "int"},
                ]},
                "partition-spec": {"spec-id": 0, "fields": [
                    {"source-id": 3, "field-id": 1000, "transform": "identity", "name": "p"},
                ]},
                "properties": {"comment": "c", "write.format.default": "parquet"},
                "stage-create": false,
            })
        );
    }

    /// The types and errors of `tests/fixtures/iceberg-1.12.0/geo` (Spark 4.1 + Iceberg 1.12.0).
    #[test]
    fn unknown_geometry_and_geography_have_their_iceberg_names() {
        let geometry = |srid| DataType::Geometry { srid };
        let geography = |srid| DataType::Geography { srid };
        for (ty, name) in [
            (DataType::Null, "unknown"),
            (geometry(Srid::Fixed(4326)), "geometry(OGC:CRS84)"),
            (geometry(Srid::Fixed(0)), "geometry(SRID:0)"),
            (geometry(Srid::Fixed(3857)), "geometry(EPSG:3857)"),
            (
                geography(Srid::Fixed(4326)),
                "geography(OGC:CRS84, spherical)",
            ),
        ] {
            let body = request(&info(vec![("v", ty, true)])).unwrap();
            assert_eq!(body["schema"]["fields"][0]["type"], json!(name));
        }
        for (ty, name) in [
            (geometry(Srid::Any), "geometry"),
            (geography(Srid::Any), "geography"),
        ] {
            let error = request(&info(vec![("v", ty, true)])).unwrap_err();
            let text = format!("Cannot convert Spark {name} with mixed SRID to Iceberg");
            assert!(error.to_string().contains(&text), "{error}");
        }
        let mut t = info(vec![("v", geometry(Srid::Fixed(4326)), true)]);
        t.partition_columns = vec!["v".to_owned()];
        let error = request(&t).unwrap_err();
        let text = "Invalid source type geometry(OGC:CRS84) for transform: identity";
        assert!(error.to_string().contains(text), "{error}");
    }

    #[test]
    fn what_iceberg_cannot_hold_is_refused() {
        assert!(
            request(&info(vec![(
                "v",
                DataType::DEFAULT_YEAR_MONTH_INTERVAL,
                true
            )]))
            .is_err()
        );
        let mut t = info(vec![("a", DataType::Long, true)]);
        t.partition_columns = vec!["nope".to_owned()];
        assert!(request(&t).is_err());
        // Another case is another name here; the session has already applied its case rule.
        t.partition_columns = vec!["A".to_owned()];
        assert!(request(&t).is_err());
        t.partition_columns.clear();
        t.properties.insert("provider".to_owned(), "csv".to_owned());
        assert!(request(&t).is_err());
    }
}
