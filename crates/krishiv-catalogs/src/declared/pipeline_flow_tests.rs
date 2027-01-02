// SPDX-License-Identifier: Apache-2.0
//! Full refreshes of streaming tables in a declared Iceberg REST catalog that are refused: what the flows write keeps
//! its rows, and the catalog is sent no change.

use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::pipeline_graph::{AutoCdcSpec, CdcExpr, ScdType};
use krishiv_session::pipelines::{
    Definition, DeployPlan, DeployRequest, FlowSpec, MemberKind, MemberSpec, PipelineGraph,
    PipelineKey, RunRequest, RunTrigger, Surface,
};

use super::read_tests::{rows, session_with};
use super::write_tests::{Beside, catalog_and};
use crate::iceberg_rest::test_server::Server;

const TARGET: &str = "SELECT id, name FROM lake.db.t ORDER BY id";
const AUXILIARY: &str = "/v1/namespaces/db/tables/__spark_autocdc_aux_state_t";
const EXISTS: &str = "KRISHIV_PIPELINE_TARGET_EXISTS";

/// The catalog `lake` with the table `db.t`, and a session over it.
struct Lake {
    server: Server,
    session: Session,
    /// A table with the auxiliary table's name, once a test puts one there.
    beside: Beside,
    key: PipelineKey,
    _dirs: [tempfile::TempDir; 2],
}

impl Lake {
    fn new() -> Self {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let beside = Beside::default();
        let (server, _) = catalog_and(&write_table(dirs[0].path()).unwrap(), Arc::clone(&beside));
        let warehouse = dirs[1].path().join("warehouse").display().to_string();
        let storage = format!("file://{}", dirs[1].path().join("storage").display());
        let session = session_with(
            DeclMode::Embedded,
            &[
                ("krishiv.catalog.lake.type", "iceberg-rest"),
                ("krishiv.catalog.lake.uri", server.base.as_str()),
                ("krishiv.catalog.lake.storage", "allowed-prefixes"),
                ("krishiv.catalog.lake.option.write", "true"),
            ],
            &[
                ("spark.sql.warehouse.dir", warehouse.as_str()),
                ("krishiv.pipeline.managedStorageRoot", storage.as_str()),
            ],
        );
        let source = "CREATE TABLE src (id BIGINT, name STRING) USING parquet";
        block_on(async { session.sql(source).await?.collect().await }).unwrap();
        Self {
            server,
            session,
            beside,
            key: PipelineKey::Storage(format!("{storage}/p")),
            _dirs: dirs,
        }
    }

    /// Deploys the pipeline: the streaming table `lake.db.t` with one flow.
    fn deploy(&self, flow: Definition) -> Result<DeployPlan, KrishivError> {
        let name = ["lake", "db", "t"].map(str::to_owned).to_vec();
        let mut member = MemberSpec::new(name.clone(), MemberKind::StreamingTable);
        member.flows = vec![FlowSpec::new(name, flow)];
        let mut graph = PipelineGraph::default();
        graph.members.push(member);
        let request = DeployRequest::new(self.key.clone(), Surface::Api, graph);
        block_on(self.session.pipelines().deploy(request))
    }

    /// The error of a full refresh.
    fn refresh(&self) -> KrishivError {
        let mut request = RunRequest::new(self.key.clone(), RunTrigger::Manual);
        request.full_refresh_all = true;
        block_on(self.session.pipelines().run(request, &mut |_| {})).unwrap_err()
    }

    /// Puts a table with `properties` at the auxiliary table's name.
    fn put_beside(&self, dir: &std::path::Path, properties: serde_json::Value) {
        let mut table: WrittenTable = write_table(dir).unwrap();
        table.metadata["properties"] = properties;
        *self.beside.lock().unwrap() = Some((AUXILIARY.to_owned(), table));
    }

    /// The requests that change something in the catalog.
    fn changes(&self) -> Vec<String> {
        let seen = self.server.seen();
        let changes = seen.iter().filter(|s| s.method != "GET");
        changes
            .map(|s| format!("{} {}", s.method, super::tests::path(s)))
            .collect()
    }
}

/// The changes in `src`, applied by `id`.
fn applied() -> Definition {
    Definition::AutoCdc(Box::new(AutoCdcSpec {
        source: "STREAM src".to_owned(),
        keys: vec!["id".to_owned()],
        sequence_by: CdcExpr::Sql("id".to_owned()),
        delete_when: None,
        columns: None,
        scd_type: ScdType::Type1,
        track_history: None,
        case_sensitive: false,
    }))
}

/// A table is not read as a stream by a pipeline yet, which a flow only finds out when it starts.
#[test]
fn a_full_refresh_over_a_source_that_does_not_start_leaves_the_target_as_it_was() {
    let flows = [
        Definition::Sql("SELECT id, name FROM STREAM src".to_owned()),
        applied(),
    ];
    for flow in flows {
        let lake = Lake::new();
        let before = rows(&lake.session, TARGET);
        assert!(!before.is_empty());
        lake.deploy(flow).unwrap();
        let refused = lake.refresh();
        let class = refused.error_class().name();
        assert_eq!(class, "KRISHIV_UNSUPPORTED_FEATURE", "{refused}");
        // The pipeline itself could run.
        assert!(
            !refused.to_string().contains("storage location"),
            "{refused}"
        );
        assert_eq!(rows(&lake.session, TARGET), before);
        assert_eq!(lake.changes(), Vec::<String>::new());
    }
}

#[test]
fn a_table_with_the_auxiliary_tables_name_is_dropped_only_when_it_is_the_flows_own() {
    let member = "lake.db.t";
    for (pipeline, of) in [
        (None, None),
        (Some("another"), Some(member)),
        // This pipeline's, of another target.
        (Some("this"), Some("lake.db.u")),
    ] {
        let (lake, dir) = (Lake::new(), tempfile::tempdir().unwrap());
        let before = rows(&lake.session, TARGET);
        let id = lake.deploy(applied()).unwrap().pipeline_id.unwrap();
        let mut properties = serde_json::json!({});
        if let Some(pipeline) = pipeline {
            let pipeline = if pipeline == "this" { &id } else { pipeline };
            properties["krishiv.pipeline.id"] = pipeline.into();
        }
        if let Some(of) = of {
            properties["krishiv.pipeline.member"] = of.into();
        }
        lake.put_beside(dir.path(), properties);
        for refused in [lake.refresh(), lake.deploy(applied()).unwrap_err()] {
            assert_eq!(refused.error_class().name(), EXISTS, "{refused}");
            let text = refused.to_string();
            assert!(text.contains("__spark_autocdc_aux_state_t"), "{text}");
        }
        assert_eq!(rows(&lake.session, TARGET), before);
        assert_eq!(lake.changes(), Vec::<String>::new());
    }

    // The flow's own table is no reason to refuse.
    let (lake, dir) = (Lake::new(), tempfile::tempdir().unwrap());
    let id = lake.deploy(applied()).unwrap().pipeline_id.unwrap();
    let own = serde_json::json!({"krishiv.pipeline.id": id, "krishiv.pipeline.member": member});
    lake.put_beside(dir.path(), own);
    lake.deploy(applied()).unwrap();
    assert_ne!(lake.refresh().error_class().name(), EXISTS);
}
