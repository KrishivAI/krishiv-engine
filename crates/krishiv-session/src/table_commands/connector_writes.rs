// SPDX-License-Identifier: Apache-2.0
//! `df.write().format(name).save()` into a connector written against `krishiv-connector-sdk`
//! (IE-11d, experimental): the rows run through `PhysNode::TableWrite` into the connector table's
//! sink, which begins, writes per task and commits once (`krishiv-exec` `connector/sink.rs`).
//!
//! The opened table is a hidden provider, so the worker's resolver finds it the way it finds a
//! row-level target. A connector has no notion of an existing path: `errorifexists` and `append`
//! append, `overwrite` truncates, `ignore` is refused.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use krishiv_common::error::{
    KrishivError, KrishivExperimentalFeatureDisabled, KrishivUnsupportedFeature,
};
use krishiv_common::secret::OptionValue;
use krishiv_connector_sdk::{OpenRequest, OptionValue as SdkValue, Secret};
use krishiv_exec::connector::{
    ConnectorTable, SDK_KEY, krishiv_error, mark_sensitive, open_arguments, open_options,
    sdk_options,
};
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{WriteMode, WriteRequest};
use krishiv_io::SaveMode;
use krishiv_plan::{AttrId, BoundColumn, ReadSource, Scan};

use crate::dataframe::DataFrame;
use crate::session::Session;

/// The option that tells a write's target from every read of the same format and options.
const WRITE_TARGET_KEY: &str = "krishiv.internal.write-target";

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

impl Session {
    /// Whether `format` names a connector registered with this session.
    pub(crate) fn is_connector_format(&self, format: &str) -> bool {
        self.state.connectors.get(format).is_ok()
    }

    /// Writes the rows of `df` into the connector `format` opened with `options` and `paths` (the
    /// `save(path)` argument, when one was given).
    ///
    /// # Errors
    /// The refusal of a read-only or no-paths session, before the query or the connector runs;
    /// `KRISHIV_EXPERIMENTAL_FEATURE_DISABLED` without the SDK key; `UNSUPPORTED_FEATURE.TABLE_OPERATION`
    /// when the table does not declare the mode; the connector's open, write and commit errors.
    pub(crate) async fn write_connector(
        &self,
        df: &DataFrame,
        format: &str,
        mode: SaveMode,
        options: &BTreeMap<String, OptionValue>,
        paths: Vec<String>,
    ) -> Result<(), KrishivError> {
        // No grant covers a connector's target, so a restricted session writes to none.
        if self.state.mode.restricted() {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Write));
        }
        let analysis = df.action_analysis().await?;
        if !krishiv_common::experimental::is_enabled(&analysis.env.config, "connectorSdk") {
            return Err(KrishivExperimentalFeatureDisabled {
                feature: "the connector SDK".to_owned(),
                key: SDK_KEY.to_owned(),
            }
            .into());
        }
        let mode = match mode {
            SaveMode::Append | SaveMode::ErrorIfExists => WriteMode::Append,
            SaveMode::Overwrite => WriteMode::Truncate,
            _ => return Err(unsupported("the ignore save mode of a connector's table")),
        };
        let connector = self.state.connectors.get(format)?;
        // Marked as an analyzed read's options are: the target is part of the plan.
        let options = mark_sensitive(connector.as_ref(), options);
        let resolved = open_options(connector.as_ref(), &options, &analysis.env.io).await?;
        let mut opts = sdk_options(format, &resolved.all)?;
        // The paths of `save` are not options: an error that quotes one is scrubbed all the same.
        for (i, path) in paths.iter().enumerate() {
            if !matches!(OptionValue::from_user("path", path), OptionValue::Plain(_)) {
                opts.insert(
                    &format!("krishiv.internal.save-path.{i}"),
                    SdkValue::Secret(Secret::new(path.as_str())),
                );
            }
        }
        let paths_given = paths.clone();
        let (request_options, paths) = open_arguments(format, &resolved.handed, paths)?;
        let table = connector
            .open(&OpenRequest::analyze(request_options, paths, None))
            .await
            .map_err(|e| krishiv_error(format, &opts, &e))?;
        let provider = Arc::new(
            ConnectorTable::new(format, opts, table).with_secrets(&options, &analysis.env.io),
        );
        let quoted = format!("`{format}`");
        provider.check(&mode, &quoted)?;

        // The target is keyed by a write id no read can carry, so a read of the same format and
        // options (a different path) never finds this table.
        let mut target_options = options;
        // A worker opens the target from these options alone.
        let path = path_option(&paths_given);
        target_options.extend(mark_sensitive(connector.as_ref(), &path));
        target_options.insert(
            WRITE_TARGET_KEY.to_owned(),
            OptionValue::Plain(crate::session::job_uuid()),
        );
        let source = ReadSource::connector(format.to_owned(), target_options)
            .with_connector_version(self.state.connectors.version(format)?);
        analysis
            .env
            .catalog
            .add_connector_table(source.clone(), Arc::clone(&provider));
        let target = Scan {
            source,
            output: analysis
                .analyzed
                .output
                .iter()
                .zip(0_u64..)
                .map(|(c, i)| BoundColumn {
                    id: AttrId(i),
                    name: c.name.clone(),
                    data_type: c.data_type.clone(),
                    nullable: c.nullable,
                })
                .collect(),
            version: None,
            variant_requests: Vec::new(),
            identity: None,
        };
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        let mut request = WriteRequest::new(mode, &quoted, Arc::clone(physical.schema()));
        request.options = super::row_level::with_conf_distribution_mode(
            std::mem::take(&mut request.options),
            &analysis.env.config,
        );
        request.write_id = Some(crate::session::job_uuid());
        let plan = physical.map(|p| p.into_table_write(target, TableWriteRequest::Write(request)));
        async {
            let mut stream = Box::pin(self.run(&plan, &analysis.env)).await?;
            while let Some(batch) = stream.next().await {
                batch?;
            }
            Ok::<(), KrishivError>(())
        }
        .await
    }
}

/// The paths of `save` as an option of the write's target, under the names a read's paths have.
fn path_option(paths: &[String]) -> BTreeMap<String, OptionValue> {
    let (key, value) = match paths {
        [] => return BTreeMap::new(),
        [path] => ("path", path.clone()),
        many => ("paths", serde_json::Value::from(many).to_string()),
    };
    BTreeMap::from([(key.to_owned(), OptionValue::from_user(key, &value))])
}

#[cfg(test)]
mod tests {
    use super::{open_arguments, path_option};

    #[test]
    fn the_targets_options_give_a_worker_the_paths_of_save() {
        for paths in [
            vec![],
            vec!["a".to_owned()],
            vec!["a".to_owned(), "b".to_owned()],
        ] {
            let (_, opened) = open_arguments("sink", &path_option(&paths), Vec::new()).unwrap();
            assert_eq!(opened, paths);
        }
    }
}
