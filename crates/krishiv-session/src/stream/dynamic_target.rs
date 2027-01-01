// SPDX-License-Identifier: Apache-2.0
//! The tables a streaming query writes when a column of its rows names them
//! (`format("iceberg")` with `dynamicTableColumn`): the catalog, the rights and what its sink needs.
//!
//! The rights on the namespace are asked for before the catalog is, and again for as long as the
//! query runs. Each table's own right is asked when the sink first meets it ([`TableRights`]).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::config::{ConfigValue, SESSION_TIME_ZONE};
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_exec::mv_table::SinkCommitObserver;
use krishiv_io::IoContext;
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::datetime::resolve_zone;
use krishiv_memory::SpillScope;
use krishiv_plan::analyzer::{Privilege, Securable, SecurableUse};
use krishiv_sql::StatementClass;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_types::TypeGrammar;
use krishiv_types::stream::SinkId;

use super::run::SinkFactory;
use crate::Session;
use crate::dataframe::Analysis;
use crate::partitions::quote_identifier;
use crate::stream_target::{DynamicTarget, DynamicWrite, TableRights};
use crate::streaming::unsupported;
use crate::table_commands::auto_compact::stream::CompactionPlan;

const NAMESPACE: &str = "dynamicNamespace";

/// The tables of one start.
pub(super) struct DynamicTables {
    target: Arc<dyn DynamicTarget>,
    rights: TableRights,
    io: IoContext,
    case_sensitive: bool,
    grammar: TypeGrammar,
    zone: Arc<dyn TimeZoneRules>,
    spill: SpillScope,
    /// What the write needs for as long as the query runs.
    pub(super) uses: Vec<SecurableUse>,
}

/// Opens the target of `options` for the rows of `analysis`.
///
/// # Errors
/// An option that is missing or wrong; `42501` without `MODIFY` on the namespace (and `CREATE`, when
/// the write creates tables), or for rows read through a row filter or a column mask;
/// `KRISHIV_UNSUPPORTED_FEATURE` for a catalog that is not declared or has no such write.
pub(super) async fn open(
    session: &Session,
    analysis: &Analysis,
    options: &BTreeMap<String, OptionValue>,
) -> Result<DynamicTables, KrishivError> {
    let env = &analysis.env;
    let case_sensitive = env.analysis.conf.case_sensitive;
    let parts = session.writer_parts(namespace(options)?)?;
    let view = session.declared_catalogs();
    let undeclared = || {
        unsupported(format!(
            "a streaming write with `{NAMESPACE}`, whose first part is not a declared catalog"
        ))
    };
    let catalog = parts
        .first()
        .and_then(|name| view.canonical(name))
        .ok_or_else(undeclared)?;
    let (built, caller) = view.built(&catalog).ok_or_else(undeclared)??;
    let mut inputs = session.procedure_inputs();
    if view.confines() {
        let mut place = parts.clone();
        place[0].clone_from(&catalog);
        inputs = crate::catalog::confined_inputs(inputs, &place)?;
    }
    let io = inputs.io.clone();
    let target = built
        .open_dynamic_target(&caller, inputs, options)?
        .ok_or_else(|| {
            unsupported(format!(
                "a streaming write to tables named by a column in the catalog `{catalog}`"
            ))
        })?;
    for option in target.ignored() {
        tracing::warn!("the streaming write ignores the unknown option `{option}`");
    }
    let rights = TableRights::new(
        Arc::clone(&session.state.policy),
        Arc::clone(&session.state.principal),
        catalog,
        case_sensitive,
    );
    let uses = uses(&*target, &rights);
    for needed in &uses {
        session
            .authorize_securable(
                &needed.securable,
                &[needed.privilege],
                StatementClass::Write,
            )
            .await?;
    }
    crate::access::refuse_guarded_write(session, &analysis.analyzed)?;
    let zone = env
        .config
        .get(&SESSION_TIME_ZONE)
        .and_then(ConfigValue::as_str)
        .unwrap_or("UTC")
        .trim();
    Ok(DynamicTables {
        target,
        rights,
        io,
        case_sensitive,
        grammar: TypeGrammar::new(env.parser.spark_4_3)
            .with_nanos(env.parser.timestamp_nanos_types),
        zone: Arc::new(resolve_zone(zone)?),
        spill: session.command_spill(env)?,
        uses,
    })
}

impl DynamicTables {
    /// The sink, for the run that has its id and its writer token. Its folder is in the checkpoint
    /// `root` at `location`. `compaction` is how it compacts the tables it writes.
    pub(super) fn sink(
        self,
        session: &Session,
        root: &CheckpointRoot,
        location: &str,
        schema: SchemaRef,
        compaction: Option<CompactionPlan>,
    ) -> SinkFactory {
        let sink_id = SinkId::default_single();
        let (folder, held) = session.sink_folder(root, location, &sink_id);
        let catalog = quote_identifier(self.rights.catalog());
        Box::new(move |launch, run| {
            let observer = compaction.map(|plan| {
                let compaction = plan.of_query(catalog, run.query_id.to_string());
                launch.on_stop(compaction.stopper());
                Arc::new(compaction) as Arc<dyn SinkCommitObserver>
            });
            self.target.sink(DynamicWrite {
                query_id: run.query_id,
                sink_id,
                token: run.token,
                scope: run.scope,
                schema,
                io: self.io,
                folder,
                case_sensitive: self.case_sensitive,
                grammar: self.grammar,
                zone: self.zone,
                spill: Some(self.spill),
                observer,
                rights: self.rights,
                held,
            })
        })
    }
}

/// The text of `dynamicNamespace`.
fn namespace(options: &BTreeMap<String, OptionValue>) -> Result<&str, KrishivError> {
    let found = options
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(NAMESPACE));
    let Some((_, value)) = found else {
        return Err(unsupported(format!(
            "`dynamicTableColumn` without `{NAMESPACE}`, the catalog and namespace of the tables"
        )));
    };
    value
        .as_plain()
        .ok_or_else(|| unsupported(format!("a secret in the streaming option `{NAMESPACE}`")))
}

/// What the whole write needs, whatever tables its rows name.
fn uses(target: &dyn DynamicTarget, rights: &TableRights) -> Vec<SecurableUse> {
    let mut needed: Vec<(Vec<Securable>, Privilege)> = Vec::new();
    let place = rights.namespace(target.namespace());
    if target.creates_tables() {
        needed.push((place.clone(), Privilege::Create));
    }
    needed.push((place, Privilege::Modify));
    if let Some((namespace, name)) = target.dead_letter() {
        needed.push((rights.table(namespace, name), Privilege::Modify));
        if target.creates_tables() {
            needed.push((rights.namespace(namespace), Privilege::Create));
        }
    }
    needed
        .into_iter()
        .flat_map(|(securables, privilege)| {
            securables.into_iter().map(move |securable| SecurableUse {
                securable,
                privilege,
                columns: BTreeSet::new(),
            })
        })
        .collect()
}
