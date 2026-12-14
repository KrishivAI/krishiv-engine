// SPDX-License-Identifier: Apache-2.0
//! The two tables of Iceberg's JDBC catalog, made when a file has none and checked when it has them.
//!
//! The column names and types are the JDBC catalog's, from both sources a file may come from:
//!
//! * Apache Iceberg Java, `core/src/main/java/org/apache/iceberg/jdbc/JdbcUtil.java` (release 1.12.0):
//!   `V0_CREATE_CATALOG_SQL`, `V1_UPDATE_CATALOG_SQL` and `CREATE_NAMESPACE_PROPERTIES_TABLE_SQL`.
//! * PyIceberg, `pyiceberg/catalog/sql.py` (release 0.12.0): the `IcebergTables` and `IcebergNamespaceProperties`
//!   mapped classes, which `SqlCatalog` creates through SQLAlchemy.
//!
//! A new file gets the version 0 layout, the statements below as Java writes them. Java and PyIceberg both read it:
//! Java's default schema version is V0, and PyIceberg works in its v0 mode on a file without `iceberg_type`. A file
//! that has the version 1 column `iceberg_type` (what PyIceberg 0.12 makes for a new file, and Java with
//! `jdbc.schema-version=V1`) keeps it: this catalog then skips view rows and writes `TABLE` for the tables it adds.
//! An existing file's tables are never altered.

use rusqlite::Connection;

use super::Failure;

/// `JdbcUtil.V0_CREATE_CATALOG_SQL` (Iceberg Java 1.12.0), with `IF NOT EXISTS` so two processes opening a new file
/// at once both succeed.
const CREATE_TABLES: &str = "CREATE TABLE IF NOT EXISTS iceberg_tables(\
catalog_name VARCHAR(255) NOT NULL,\
table_namespace VARCHAR(255) NOT NULL,\
table_name VARCHAR(255) NOT NULL,\
metadata_location VARCHAR(1000),\
previous_metadata_location VARCHAR(1000),\
PRIMARY KEY (catalog_name, table_namespace, table_name))";

/// `JdbcUtil.CREATE_NAMESPACE_PROPERTIES_TABLE_SQL` (Iceberg Java 1.12.0), with `IF NOT EXISTS`.
const CREATE_NAMESPACE_PROPERTIES: &str = "CREATE TABLE IF NOT EXISTS iceberg_namespace_properties(\
catalog_name VARCHAR(255) NOT NULL,\
namespace VARCHAR(255) NOT NULL,\
property_key VARCHAR(255),\
property_value VARCHAR(1000),\
PRIMARY KEY (catalog_name, namespace, property_key))";

/// The columns every file has, by table.
const TABLE_COLUMNS: [&str; 5] = [
    "catalog_name",
    "table_namespace",
    "table_name",
    "metadata_location",
    "previous_metadata_location",
];
const NAMESPACE_COLUMNS: [&str; 4] = [
    "catalog_name",
    "namespace",
    "property_key",
    "property_value",
];

/// The version 1 column that tells tables from views.
const RECORD_TYPE: &str = "iceberg_type";

/// Which layout of `iceberg_tables` a file has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SchemaVersion {
    /// The five columns only: every row is a table.
    V0,
    /// With `iceberg_type`: `TABLE`, `VIEW`, or null for a table written before the column was added.
    V1,
}

/// Makes the tables a file is missing, then answers its layout. A file that has both tables is only read.
pub(super) fn prepare(conn: &mut Connection) -> Result<SchemaVersion, Failure> {
    let mut tables = columns(conn, "iceberg_tables")?;
    let mut namespaces = columns(conn, "iceberg_namespace_properties")?;
    if tables.is_empty() || namespaces.is_empty() {
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute_batch(&format!("{CREATE_TABLES};{CREATE_NAMESPACE_PROPERTIES};"))?;
        tx.commit()?;
        tables = columns(conn, "iceberg_tables")?;
        namespaces = columns(conn, "iceberg_namespace_properties")?;
    }
    for (table, have, want) in [
        ("iceberg_tables", &tables, &TABLE_COLUMNS[..]),
        (
            "iceberg_namespace_properties",
            &namespaces,
            &NAMESPACE_COLUMNS[..],
        ),
    ] {
        if let Some(missing) = want.iter().find(|c| !have.iter().any(|h| h == *c)) {
            return Err(Failure::Shape(format!(
                "its table {table} has no column {missing}, so it is not an Iceberg JDBC catalog file"
            )));
        }
    }
    Ok(if tables.iter().any(|c| c == RECORD_TYPE) {
        SchemaVersion::V1
    } else {
        SchemaVersion::V0
    })
}

/// The layout `iceberg_tables` has now.
pub(super) fn current(conn: &Connection) -> Result<SchemaVersion, Failure> {
    Ok(
        if columns(conn, "iceberg_tables")?
            .iter()
            .any(|c| c == RECORD_TYPE)
        {
            SchemaVersion::V1
        } else {
            SchemaVersion::V0
        },
    )
}

/// The column names of `table`, lower case, or none when there is no such table.
fn columns(conn: &Connection, table: &str) -> Result<Vec<String>, Failure> {
    let mut stmt = conn.prepare("SELECT name FROM pragma_table_info(?1)")?;
    let names = stmt
        .query_map([table], |row| row.get::<_, String>(0))?
        .map(|name| name.map(|n| n.to_ascii_lowercase()))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(names)
}
