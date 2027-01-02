// SPDX-License-Identifier: Apache-2.0
//! The write calls of the Glue Data Catalog API that an Iceberg commit and its DDL make (design `0.4-hms-glue.md` §5,
//! IF-2 PR 4), as Iceberg 1.12.0's `GlueCatalog` and `GlueTableOperations` (tag `apache-iceberg-1.12.0`) make them:
//! `GetDatabase` for a new table's default location,
//! `GetTable` with every field kept (the swap reads the `VersionId`, the column comments and the description),
//! `UpdateTable` with `VersionId` and `SkipArchive`, `CreateTable`, `DeleteTable`, `CreateDatabase` and
//! `DeleteDatabase`.
//!
//! The calls answer [`GlueError`]s, not Krishiv errors: the swap tells a refusal (nothing changed) from an answer that
//! says nothing (the update may have landed) by them, and [`GlueError::was_sent`] tells a failure before anything was
//! sent. An absent entity and an existing one are answers ([`Created`], [`Dropped`]), as the Hive client's are.

use serde_json::{Map, Value, json};

use super::client::{GlueClient, deadline_in, within};
use super::config::is_name;
use super::error::GlueError;

/// The error type of an entity that does not exist.
const NOT_FOUND: &str = "EntityNotFoundException";
/// The error type of an entity that exists already.
const ALREADY_EXISTS: &str = "AlreadyExistsException";

/// What a create call found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Created {
    /// The entity was made.
    Created,
    /// The name was taken: nothing changed.
    AlreadyExists,
}

/// What a delete call found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dropped {
    /// The entity was deleted.
    Dropped,
    /// There was nothing of that name.
    Missing,
}

/// What DDL reads of a database as `GetDatabase` answers it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GlueDatabase {
    /// `LocationUri`: the folder new tables go under, when the database has one.
    pub location: Option<String>,
}

/// A table as `GetTable` answers it, every field kept.
#[derive(Debug, Clone)]
pub struct GlueTableValue {
    /// The answer's `Table` object.
    pub table: Map<String, Value>,
}

impl GlueTableValue {
    /// `Parameters`, the string-valued entries.
    #[must_use]
    pub fn parameters(&self) -> Map<String, Value> {
        self.table
            .get("Parameters")
            .and_then(Value::as_object)
            .map(|o| {
                o.iter()
                    .filter(|(_, v)| v.is_string())
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The parameter `key`, when it is a string.
    #[must_use]
    pub fn parameter(&self, key: &str) -> Option<&str> {
        self.table.get("Parameters")?.get(key)?.as_str()
    }

    /// `VersionId`, the token of Glue's optimistic update.
    #[must_use]
    pub fn version_id(&self) -> Option<&str> {
        self.table.get("VersionId")?.as_str()
    }

    /// `Description`.
    #[must_use]
    pub fn description(&self) -> Option<&str> {
        self.table.get("Description")?.as_str()
    }

    /// `StorageDescriptor.Columns`, each as Glue sent it.
    #[must_use]
    pub fn columns(&self) -> &[Value] {
        self.table
            .get("StorageDescriptor")
            .and_then(|s| s.get("Columns"))
            .and_then(Value::as_array)
            .map_or(&[], Vec::as_slice)
    }
}

impl GlueError {
    /// Whether the request may have reached the server: everything but a refusal of the egress policy, a client
    /// that could not be built or missing AWS credentials (all stop before a byte is sent).
    #[must_use]
    pub fn was_sent(&self) -> bool {
        !matches!(
            self,
            Self::Egress(_) | Self::Client { .. } | Self::Credentials(_)
        )
    }

    /// The error type of an answer with an error status (`ConcurrentModificationException`, ...).
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Status { code, .. } => code.as_deref(),
            _ => None,
        }
    }

    /// An answer with a 4xx status: the server refused the request, so it changed nothing.
    #[must_use]
    pub fn is_refusal(&self) -> bool {
        matches!(self, Self::Status { status, .. } if (400..500).contains(status))
    }
}

fn names_ok(names: &[&str]) -> Result<(), GlueError> {
    if names.iter().all(|n| is_name(n)) {
        Ok(())
    } else {
        Err(GlueError::Protocol("an unusable name".to_owned()))
    }
}

impl GlueClient {
    /// `body` with the declared `CatalogId`.
    fn with_catalog(&self, mut body: Value) -> Value {
        if let Some(id) = self.catalog_id() {
            body["CatalogId"] = json!(id);
        }
        body
    }

    /// One call within the request timeout.
    fn write_call(&self, action: &str, body: Value) -> Result<Value, GlueError> {
        let deadline = deadline_in(self.limits().request_timeout)?;
        let answer = self.call(action, &self.with_catalog(body), deadline)?;
        within(deadline)?;
        Ok(answer)
    }

    /// `GetTable`, every field of the table kept; `None` when Glue says it does not exist.
    ///
    /// # Errors
    /// [`GlueError`].
    pub fn get_table_value(
        &self,
        database: &str,
        table: &str,
    ) -> Result<Option<GlueTableValue>, GlueError> {
        names_ok(&[database, table])?;
        match self.write_call(
            "GetTable",
            json!({ "DatabaseName": database, "Name": table }),
        ) {
            Ok(Value::Object(mut answer)) => match answer.remove("Table") {
                Some(Value::Object(table)) => Ok(Some(GlueTableValue { table })),
                _ => Err(GlueError::Protocol("an answer without a table".to_owned())),
            },
            Ok(_) => Err(GlueError::Protocol(
                "an answer that is not a JSON object".to_owned(),
            )),
            Err(e) if e.code() == Some(NOT_FOUND) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// `GetDatabase`; `None` when Glue says it does not exist.
    ///
    /// # Errors
    /// [`GlueError`].
    pub fn get_database(&self, name: &str) -> Result<Option<GlueDatabase>, GlueError> {
        names_ok(&[name])?;
        match self.write_call("GetDatabase", json!({ "Name": name })) {
            Ok(Value::Object(mut answer)) => match answer.remove("Database") {
                Some(Value::Object(database)) => Ok(Some(GlueDatabase {
                    location: database
                        .get("LocationUri")
                        .and_then(Value::as_str)
                        .filter(|l| !l.is_empty())
                        .map(str::to_owned),
                })),
                _ => Err(GlueError::Protocol(
                    "an answer without a database".to_owned(),
                )),
            },
            Ok(_) => Err(GlueError::Protocol(
                "an answer that is not a JSON object".to_owned(),
            )),
            Err(e) if e.code() == Some(NOT_FOUND) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// `UpdateTable` of `database` with `table_input`, conditional on `version_id` when given, `SkipArchive` as
    /// `skip_archive` (`GlueTableOperations.persistGlueTable`).
    ///
    /// # Errors
    /// [`GlueError`]: `ConcurrentModificationException` when the version moved.
    pub fn update_table(
        &self,
        database: &str,
        table_input: &Value,
        version_id: Option<&str>,
        skip_archive: bool,
    ) -> Result<(), GlueError> {
        names_ok(&[database])?;
        let mut body = json!({
            "DatabaseName": database,
            "SkipArchive": skip_archive,
            "TableInput": table_input,
        });
        if let Some(v) = version_id {
            body["VersionId"] = json!(v);
        }
        self.write_call("UpdateTable", body).map(|_| ())
    }

    /// `CreateTable` in `database` with `table_input`.
    ///
    /// # Errors
    /// [`GlueError`].
    pub fn create_table(&self, database: &str, table_input: &Value) -> Result<Created, GlueError> {
        names_ok(&[database])?;
        created(self.write_call(
            "CreateTable",
            json!({ "DatabaseName": database, "TableInput": table_input }),
        ))
    }

    /// `DeleteTable` of `database.table` (`GlueCatalog.dropTable`; the data stays).
    ///
    /// # Errors
    /// [`GlueError`].
    pub fn delete_table(&self, database: &str, table: &str) -> Result<Dropped, GlueError> {
        names_ok(&[database, table])?;
        dropped(self.write_call(
            "DeleteTable",
            json!({ "DatabaseName": database, "Name": table }),
        ))
    }

    /// `CreateDatabase` named `name` (`IcebergToGlueConverter.toDatabaseInput`: the `comment` property is the
    /// description, `location` the `LocationUri`, the rest parameters).
    ///
    /// # Errors
    /// [`GlueError`].
    pub fn create_database(
        &self,
        name: &str,
        properties: &std::collections::BTreeMap<String, String>,
    ) -> Result<Created, GlueError> {
        names_ok(&[name])?;
        let mut input = json!({ "Name": name });
        let mut parameters = Map::new();
        for (k, v) in properties {
            match k.as_str() {
                "comment" => input["Description"] = json!(v),
                "location" => input["LocationUri"] = json!(v),
                _ => {
                    parameters.insert(k.clone(), json!(v));
                }
            }
        }
        input["Parameters"] = Value::Object(parameters);
        created(self.write_call("CreateDatabase", json!({ "DatabaseInput": input })))
    }

    /// `DeleteDatabase` named `name`. Glue deletes the tables in it too, so the caller checks it is empty first,
    /// as `GlueCatalog.dropNamespace` does.
    ///
    /// # Errors
    /// [`GlueError`].
    pub fn delete_database(&self, name: &str) -> Result<Dropped, GlueError> {
        names_ok(&[name])?;
        dropped(self.write_call("DeleteDatabase", json!({ "Name": name })))
    }
}

fn created(answer: Result<Value, GlueError>) -> Result<Created, GlueError> {
    match answer {
        Ok(_) => Ok(Created::Created),
        Err(e) if e.code() == Some(ALREADY_EXISTS) => Ok(Created::AlreadyExists),
        Err(e) => Err(e),
    }
}

fn dropped(answer: Result<Value, GlueError>) -> Result<Dropped, GlueError> {
    match answer {
        Ok(_) => Ok(Dropped::Dropped),
        Err(e) if e.code() == Some(NOT_FOUND) => Ok(Dropped::Missing),
        Err(e) => Err(e),
    }
}
