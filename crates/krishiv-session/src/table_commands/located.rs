// SPDX-License-Identifier: Apache-2.0
//! `CREATE TABLE .. LOCATION` over a table that keeps its own schema (Delta, Lance): the policy
//! check of its root, and the declared columns against the table's.

use super::*;

/// `NOT NULL` on the declared columns of `t` (its column list, then its typed `PARTITIONED BY`
/// columns, as [`Session::declared_columns`] lists them): a Delta or Lance table keeps it, where a file
/// source's columns are all nullable.
pub(super) fn keep_not_null(
    declared: &mut [StoreColumn],
    t: &CreateTable,
    typed_partitions: &[&krishiv_sql::ast::PartitionColumn],
) {
    let not_null = t
        .elements
        .iter()
        .filter_map(|e| match e {
            krishiv_sql::ast::TableElement::Column(def) => Some(def.not_null),
            _ => None,
        })
        .chain(typed_partitions.iter().map(|c| c.not_null));
    for (c, not_null) in declared.iter_mut().zip(not_null) {
        c.nullable = !not_null;
    }
}

/// `SchemaUtils.reportDifferences(existing, specified)` for top-level columns: missing and
/// additional fields by exact name, then for each common field its nullability and type
/// differences. delta-spark lists the missing and additional fields in its set's order; here they
/// are in the schema's order (a known difference).
pub(super) fn schema_differences(
    existing: &[TableColumn],
    specified: &[StoreColumn],
) -> Vec<String> {
    let find_specified = |n: &str| specified.iter().find(|c| c.name == n);
    let find_existing = |n: &str| existing.iter().find(|c| c.name == n);
    let missing: Vec<&str> = existing
        .iter()
        .filter(|c| find_specified(&c.name).is_none())
        .map(|c| c.name.as_str())
        .collect();
    let additional: Vec<&str> = specified
        .iter()
        .filter(|c| find_existing(&c.name).is_none())
        .map(|c| c.name.as_str())
        .collect();
    let mut out = Vec::new();
    if !missing.is_empty() {
        out.push(format!(
            "- Specified schema is missing field(s): {}",
            missing.join(", ")
        ));
    }
    if !additional.is_empty() {
        out.push(format!(
            "- Specified schema has additional field(s): {}",
            additional.join(", ")
        ));
    }
    let non = |nullable: bool| if nullable { "" } else { "non-" };
    for s in specified {
        let Some(e) = find_existing(&s.name) else {
            continue;
        };
        if e.nullable != s.nullable {
            out.push(format!(
                "- Field {} is {}nullable in specified schema but {}nullable in existing schema.",
                s.name,
                non(s.nullable),
                non(e.nullable)
            ));
        }
        if e.data_type != s.data_type {
            out.push(format!(
                "- Specified type for {} is different from existing schema:\n  Specified: {}\n  \
                 Existing:  {}",
                s.name,
                s.data_type.type_name(),
                e.data_type.type_name()
            ));
        }
    }
    out
}

impl Session {
    /// Asks `SELECT` on the root `path` of a Delta or Lance table before its log or manifest is read: qualified against the
    /// working directory, then a local root through [`Self::authorize_path`] (the canonical path,
    /// links resolved: stricter than a plain read by path, whose text is asked as written) and an
    /// object-store root as its qualified path, as [`Self::authorize_location`] asks `CREATE`.
    /// Returns the qualified text the table is opened with.
    pub(super) async fn authorize_read_root(&self, path: &str) -> Result<String, KrishivError> {
        let qualified = self.qualify_path(path)?;
        self.authorize_qualified_root(&qualified, &[Privilege::Select], StatementClass::Ddl)
            .await?;
        Ok(qualified)
    }

    /// Asks `privileges` on the already qualified table root `qualified`: a `file:` root
    /// through [`Self::authorize_path`] (links resolved), an object-store root as its qualified
    /// path.
    pub(super) async fn authorize_qualified_root(
        &self,
        qualified: &str,
        privileges: &[Privilege],
        class: StatementClass,
    ) -> Result<(), KrishivError> {
        match qualified.strip_prefix("file:") {
            Some(local) => {
                self.authorize_path(&krishiv_exec::files::native_path(local), privileges, class)
                    .await?;
            }
            None => {
                let securable =
                    Securable::Path(OptionValue::from_user("path", qualified.to_owned()));
                self.authorize_securable(&securable, privileges, class)
                    .await?;
            }
        }
        Ok(())
    }
}
