// SPDX-License-Identifier: Apache-2.0
//! `CALL run_compaction(op => 'run', table => 't')` (feature `hudi`): Hudi's procedure of that name, which
//! merges the log files of a merge-on-read table into new base files.
//!
//! Compaction here is planned and run at once, so `op` is `run` or its other name `scheduleandexecute`; a
//! plan that waits (`schedule`, `execute`, `timestamp`, `instants`, `limit`) is refused.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_common::secret::OptionValue;
use krishiv_plan::ReadSource;
use krishiv_plan::analyzer::{Privilege, Securable, TableIdent};
use krishiv_plan::procedure::{ProcedureParameter, ProcedureType, ProcedureValue};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::Call;

use crate::dataframe::DataFrame;
use crate::session::Session;
use crate::store::CatalogStore as _;

/// The procedure's name.
pub(super) const RUN_COMPACTION: &str = "run_compaction";

const fn parameter(name: &'static str, data_type: ProcedureType) -> ProcedureParameter {
    ProcedureParameter {
        name,
        data_type,
        required: false,
    }
}

/// Hudi 1.2.1's signature.
const PARAMETERS: [ProcedureParameter; 7] = [
    ProcedureParameter {
        name: "op",
        data_type: ProcedureType::String,
        required: true,
    },
    parameter("table", ProcedureType::String),
    parameter("path", ProcedureType::String),
    parameter("timestamp", ProcedureType::Long),
    parameter("options", ProcedureType::String),
    parameter("instants", ProcedureType::String),
    parameter("limit", ProcedureType::Int),
];

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

/// The `key=value` pairs of the `options` argument, which commas separate.
fn pairs(text: &str) -> Result<BTreeMap<String, String>, KrishivError> {
    let parts = text.split(',').map(str::trim).filter(|p| !p.is_empty());
    parts
        .map(|part| {
            let (key, value) = part.split_once('=').ok_or_else(|| {
                unsupported(format!(
                    "the {RUN_COMPACTION} option {part} without a value"
                ))
            })?;
            Ok((key.trim().to_owned(), value.trim().to_owned()))
        })
        .collect()
}

impl Session {
    /// Runs the call: one row with the instant, the number of file groups and the state, or none when the
    /// table has no log files.
    pub(super) async fn run_hudi_compaction(
        &self,
        call: &Call,
        query: &str,
    ) -> Result<DataFrame, KrishivError> {
        let names: Vec<&str> = PARAMETERS.iter().map(|p| p.name).collect();
        let slots = super::rearrange(
            &super::quote(RUN_COMPACTION),
            &PARAMETERS,
            &names,
            call,
            self.query_env().analysis.conf.case_sensitive,
        )?;
        self.refuse_unbindable(call, query).await?;
        let mut given: BTreeMap<&str, String> = BTreeMap::new();
        for (parameter, slot) in PARAMETERS.iter().zip(slots) {
            let Some(i) = slot else { continue };
            let span = call.args[i].expr.span;
            let text = query.get(span.start..span.end).unwrap_or_default();
            match self.cast_argument(text, parameter.data_type).await? {
                ProcedureValue::Null => {}
                ProcedureValue::String(value) => {
                    given.insert(parameter.name, value);
                }
                _ => {
                    return Err(unsupported(format!(
                        "the argument {} of {RUN_COMPACTION}",
                        parameter.name
                    )));
                }
            }
        }
        if given.contains_key("instants") {
            return Err(unsupported(format!(
                "the argument instants of {RUN_COMPACTION}"
            )));
        }
        let op = given.get("op").map(|op| op.to_ascii_lowercase());
        if !matches!(op.as_deref(), Some("run" | "scheduleandexecute")) {
            return Err(unsupported(format!(
                "the {RUN_COMPACTION} operation {}",
                op.as_deref().unwrap_or("NULL")
            )));
        }
        let options = pairs(given.get("options").map_or("", String::as_str))?;
        let source = match (given.get("table"), given.get("path")) {
            // As Hudi, the table's name wins over a path.
            (Some(table), _) => self.compacted_table(table).await?,
            (None, Some(path)) => {
                let path = self.qualify_path(path)?;
                self.authorize_qualified_root(&path, &[Privilege::Modify], StatementClass::Admin)
                    .await?;
                ReadSource::files(
                    crate::hudi::HUDI,
                    vec![OptionValue::from_user("path", &path)],
                    BTreeMap::new(),
                )
            }
            (None, None) => {
                return Err(unsupported(format!(
                    "{RUN_COMPACTION} without a table or a path"
                )));
            }
        };
        let env = self.query_env();
        let table = env.catalog.hudi().writable(&source).await?;
        let cache = Arc::clone(&self.state.cache);
        // A task of its own: the commit outlives a cancelled call, and frames must read the new files
        // whenever it ends, also when it fails after its commit.
        let done = tokio::spawn(async move {
            let done = table.compact(&options).await;
            cache.invalidate_files();
            done
        })
        .await
        .map_err(|e| {
            crate::session::internal(format!("the Hudi compaction call stopped: {e}"))
        })??;
        let count = |n: usize| i32::try_from(n).unwrap_or(i32::MAX);
        let columns: [(&str, ArrayRef); 3] = [
            (
                "timestamp",
                Arc::new(StringArray::from_iter_values(done.iter().map(|d| &d.0))),
            ),
            (
                "operation_size",
                Arc::new(Int32Array::from_iter_values(
                    done.iter().map(|d| count(d.1)),
                )),
            ),
            (
                "state",
                Arc::new(StringArray::from_iter_values(
                    done.iter().map(|_| "COMPLETED"),
                )),
            ),
        ];
        let rows = RecordBatch::try_from_iter_with_nullable(columns.map(|(n, c)| (n, c, true)))
            .map_err(|e| crate::session::internal(format!("the rows of {RUN_COMPACTION}: {e}")))?;
        self.script_result(rows.schema(), vec![rows]).await
    }

    /// The read of the catalog's Hudi table `name`, which the caller may change.
    async fn compacted_table(&self, name: &str) -> Result<ReadSource, KrishivError> {
        let env = self.query_env();
        let ident = super::table_ident(crate::catalog::CATALOG, name)?;
        let ident = TableIdent {
            namespace: if ident.namespace.is_empty() {
                vec![self.state.catalog.current_namespace()]
            } else {
                ident.namespace
            },
            ..ident
        };
        self.authorize_privilege(
            &Securable::Table(ident.clone()),
            Privilege::Modify,
            StatementClass::Admin,
        )
        .await?;
        let name = crate::table_commands::TableName::resolve(
            &[ident.namespace.join("."), ident.name.clone()],
            &ident.namespace.join("."),
            &env,
        )?;
        let table = self.state.catalog.store.table(&name.namespace, &name.name);
        let table = table.filter(|t| t.view.is_none() && crate::hudi::handles(&t.provider));
        let Some(table) = table else {
            return Err(unsupported(format!(
                "{RUN_COMPACTION} on {}, which is not a Hudi table of the session catalog",
                name.quoted()
            )));
        };
        Ok(crate::catalog::table_source(&table))
    }
}

#[cfg(test)]
mod tests {
    use super::pairs;

    #[test]
    fn options_are_pairs() {
        let got = pairs("a.b=1, c = x=y ,").unwrap();
        let got: Vec<_> = got.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        assert_eq!(got, [("a.b", "1"), ("c", "x=y")]);
        assert!(pairs("a").is_err());
        assert!(pairs("").unwrap().is_empty());
    }
}
