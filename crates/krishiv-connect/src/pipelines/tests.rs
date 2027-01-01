// SPDX-License-Identifier: Apache-2.0
//! Pipeline commands as stock clients send them (`tests/spark-golden/pipelines/`), and the
//! messages no stock client sends.

use krishiv_common::error::ErrorClass;
use krishiv_types::StructField;

use super::*;
use crate::proto::v4_3::expression::{ExprType, UnresolvedAttribute};
use crate::proto::v4_3::pipeline_command::define_flow::AutoCdcFlowDetails;
use crate::proto::v4_3::pipeline_command::define_output as output;

fn read(command: CommandType) -> Result<PipelineCommand> {
    pipeline_command(
        &pb::PipelineCommand {
            command_type: Some(command),
        },
        &ParserOptions::default(),
    )
}

fn conf(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
    entries
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn output_of(kind: pb::OutputType, details: Option<OutputDetails>) -> CommandType {
    CommandType::DefineOutput(Box::new(pc::DefineOutput {
        dataflow_graph_id: Some("g".to_owned()),
        output_name: Some("db.O1".to_owned()),
        output_type: Some(kind as i32),
        details,
        ..Default::default()
    }))
}

fn flow(details: Option<FlowDetails>) -> pc::DefineFlow {
    pc::DefineFlow {
        dataflow_graph_id: Some("g".to_owned()),
        flow_name: Some("f".to_owned()),
        target_dataset_name: Some("t".to_owned()),
        details,
        ..Default::default()
    }
}

fn relation_details() -> Option<FlowDetails> {
    Some(FlowDetails::RelationFlowDetails(Box::default()))
}

/// The class of the error `command` is refused with.
fn refusal(command: CommandType) -> ErrorClass {
    read(command).unwrap_err().error_class()
}

#[test]
fn a_created_graph_keeps_unset_defaults_apart_from_empty_ones() {
    let created = read(CommandType::CreateDataflowGraph(Box::new(
        pc::CreateDataflowGraph {
            default_catalog: None,
            default_database: Some("db".to_owned()),
            sql_conf: conf(&[("b", "2"), ("a", "1")]),
        },
    )))
    .unwrap();
    assert_eq!(created.graph_id(), None);
    let PipelineCommand::CreateGraph(graph) = created else {
        panic!("{created:?}");
    };
    assert_eq!(graph.default_catalog, None);
    assert_eq!(graph.default_database.as_deref(), Some("db"));
    assert_eq!(
        graph.sql_conf,
        [("a", "1"), ("b", "2")].map(|(k, v)| (k.to_owned(), v.to_owned()))
    );
}

#[test]
fn a_missing_graph_id_is_the_empty_id() {
    for command in [
        CommandType::DropDataflowGraph(Box::default()),
        CommandType::StartRun(Box::default()),
        CommandType::DefineSqlGraphElements(Box::default()),
    ] {
        assert_eq!(read(command).unwrap().graph_id(), Some(""));
    }
}

#[test]
fn a_table_reads_its_schema_from_a_type_or_from_text() {
    let expected = StructType::new(vec![StructField::new("id", DataType::Long, true)]);
    let proto = pb::DataType {
        kind: Some(pb::data_type::Kind::Struct(pb::data_type::Struct {
            fields: vec![pb::data_type::StructField {
                name: "id".to_owned(),
                data_type: Some(pb::DataType {
                    kind: Some(pb::data_type::Kind::Long(pb::data_type::Long::default())),
                }),
                nullable: true,
                metadata: None,
            }],
            ..Default::default()
        })),
    };
    for schema in [
        Schema::SchemaDataType(proto),
        Schema::SchemaString("id BIGINT".to_owned()),
    ] {
        let read = read(output_of(
            pb::OutputType::Table,
            Some(OutputDetails::TableDetails(output::TableDetails {
                table_properties: conf(&[("k", "v")]),
                partition_cols: vec!["id".to_owned()],
                format: Some("parquet".to_owned()),
                schema: Some(schema),
                ..Default::default()
            })),
        ))
        .unwrap();
        let PipelineCommand::DefineOutput(DefineOutput {
            name,
            comment,
            kind: OutputKind::StreamingTable(table),
            ..
        }) = read
        else {
            panic!("{read:?}");
        };
        assert_eq!((name.as_str(), comment.as_str()), ("db.O1", ""));
        assert_eq!(table.schema.as_ref(), Some(&expected));
        assert_eq!(table.format.as_deref(), Some("parquet"));
        assert_eq!(table.partition_cols, ["id"]);
        assert_eq!(table.properties, [("k".to_owned(), "v".to_owned())]);
    }
}

#[test]
fn a_schema_that_is_not_a_struct_is_refused() {
    let details = OutputDetails::TableDetails(output::TableDetails {
        schema: Some(Schema::SchemaDataType(pb::DataType {
            kind: Some(pb::data_type::Kind::Long(pb::data_type::Long::default())),
        })),
        ..Default::default()
    });
    assert_eq!(
        refusal(output_of(pb::OutputType::MaterializedView, Some(details))),
        ErrorClass::ConnectInvalidPlanAssertionFailure
    );
}

#[test]
fn an_output_without_details_has_empty_ones() {
    for (kind, expected) in [
        (
            pb::OutputType::MaterializedView,
            OutputKind::MaterializedView(TableDetails::default()),
        ),
        (pb::OutputType::TemporaryView, OutputKind::TemporaryView),
        (
            pb::OutputType::Sink,
            OutputKind::Sink(SinkDetails::default()),
        ),
    ] {
        let read = read(output_of(kind, None)).unwrap();
        let PipelineCommand::DefineOutput(output) = read else {
            panic!("{read:?}");
        };
        assert_eq!(output.kind, expected);
    }
}

#[test]
fn an_output_type_that_is_unspecified_or_unknown_is_refused() {
    for number in [None, Some(0), Some(99)] {
        assert_eq!(
            refusal(CommandType::DefineOutput(Box::new(pc::DefineOutput {
                output_type: number,
                ..Default::default()
            }))),
            ErrorClass::ConnectInvalidPlanInvalidEnum
        );
    }
}

#[test]
fn a_flow_named_as_its_target_is_the_implicit_one() {
    for (name, implicit) in [("t", true), ("f", false), ("T", false)] {
        let read = read(CommandType::DefineFlow(Box::new(pc::DefineFlow {
            flow_name: Some(name.to_owned()),
            ..flow(relation_details())
        })))
        .unwrap();
        let PipelineCommand::DefineFlow(flow) = read else {
            panic!("{read:?}");
        };
        assert_eq!(flow.is_implicit(), implicit, "{name}");
    }
}

#[test]
fn once_is_refused_before_the_details_even_when_false() {
    for once in [true, false] {
        assert_eq!(
            refusal(CommandType::DefineFlow(Box::new(pc::DefineFlow {
                once: Some(once),
                ..flow(None)
            }))),
            ErrorClass::DefineFlowOnceOptionNotSupported
        );
    }
}

#[test]
fn what_is_not_supported_is_named() {
    const NOT_SUPPORTED: ErrorClass = ErrorClass::ConnectInvalidPlanInvalidOneOfFieldNotSupported;
    for command in [
        CommandType::GetQueryFunctionExecutionSignalStream(Box::default()),
        CommandType::DefineFlowQueryFunctionResult(Box::default()),
        CommandType::ExecuteOutputFlows(Box::default()),
        CommandType::Extension(Box::default()),
        CommandType::DefineFlow(Box::new(flow(Some(FlowDetails::Extension(Box::default()))))),
    ] {
        assert_eq!(refusal(command), NOT_SUPPORTED);
    }
}

#[test]
fn an_unset_command_or_flow_is_not_set() {
    const NOT_SET: ErrorClass = ErrorClass::ConnectInvalidPlanInvalidOneOfFieldNotSet;
    let empty = pipeline_command(&pb::PipelineCommand::default(), &ParserOptions::default());
    assert_eq!(empty.unwrap_err().error_class(), NOT_SET);
    assert_eq!(
        refusal(CommandType::DefineFlow(Box::new(flow(None)))),
        NOT_SET
    );
}

#[test]
fn a_run_keeps_conflicting_selections_for_the_server_to_refuse() {
    let read = read(CommandType::StartRun(Box::new(pc::StartRun {
        dataflow_graph_id: Some("g".to_owned()),
        full_refresh_selection: vec!["a".to_owned()],
        full_refresh_all: Some(true),
        refresh_selection: vec!["a".to_owned()],
        dry: Some(true),
        storage: None,
    })))
    .unwrap();
    let PipelineCommand::StartRun(run) = read else {
        panic!("{read:?}");
    };
    assert!(run.full_refresh_all && run.dry);
    assert_eq!(run.full_refresh_selection, run.refresh_selection);
    assert_eq!(run.storage, None);
}

#[test]
fn debug_shows_no_value() {
    const SECRET: &str = "hunter2";
    let secret = || Some(SECRET.to_owned());
    let secrets = || conf(&[(SECRET, SECRET)]);
    let commands = [
        CommandType::CreateDataflowGraph(Box::new(pc::CreateDataflowGraph {
            default_catalog: secret(),
            default_database: secret(),
            sql_conf: secrets(),
        })),
        output_of(
            pb::OutputType::Sink,
            Some(OutputDetails::SinkDetails(output::SinkDetails {
                options: secrets(),
                format: secret(),
            })),
        ),
        output_of(
            pb::OutputType::Table,
            Some(OutputDetails::TableDetails(output::TableDetails {
                table_properties: secrets(),
                format: secret(),
                partition_cols: vec![SECRET.to_owned()],
                ..Default::default()
            })),
        ),
        CommandType::DefineFlow(Box::new(pc::DefineFlow {
            flow_name: secret(),
            sql_conf: secrets(),
            ..flow(relation_details())
        })),
        CommandType::DefineSqlGraphElements(Box::new(pc::DefineSqlGraphElements {
            sql_file_path: secret(),
            sql_text: secret(),
            ..Default::default()
        })),
        CommandType::StartRun(Box::new(pc::StartRun {
            storage: secret(),
            refresh_selection: vec![SECRET.to_owned()],
            ..Default::default()
        })),
    ];
    for command in commands {
        let shown = format!("{:?}", read(command).unwrap());
        assert!(!shown.contains(SECRET), "{shown}");
    }
}

fn column(name: &str) -> pb::Expression {
    pb::Expression {
        expr_type: Some(ExprType::UnresolvedAttribute(UnresolvedAttribute {
            unparsed_identifier: name.to_owned(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// The least a type 1 flow needs.
fn cdc() -> AutoCdcFlowDetails {
    AutoCdcFlowDetails {
        source: Some("db.`a.b`".to_owned()),
        keys: vec![column("id"), column("`k.2`")],
        sequence_by: Some(column("ts")),
        ..Default::default()
    }
}

fn cdc_flow(details: AutoCdcFlowDetails) -> CommandType {
    CommandType::DefineFlow(Box::new(flow(Some(FlowDetails::AutoCdcFlowDetails(
        Box::new(details),
    )))))
}

fn cdc_details(details: AutoCdcFlowDetails) -> AutoCdcDetails {
    match read(cdc_flow(details)).unwrap() {
        PipelineCommand::DefineFlow(flow) => flow.auto_cdc.unwrap(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn an_auto_cdc_flow_keeps_its_names_and_defaults_to_type_1() {
    let details = cdc_details(cdc());
    assert_eq!(details.source, ["db", "a.b"]);
    assert_eq!(details.keys, ["id", "k.2"]);
    assert!(details.columns.is_none() && !details.scd_type_2 && details.track_history.is_none());

    let details = cdc_details(AutoCdcFlowDetails {
        except_column_list: vec![column("op")],
        stored_as_scd_type: 2,
        track_history_column_list: vec![column("name")],
        ..cdc()
    });
    assert!(details.scd_type_2);
    assert!(details.columns == Some(AutoCdcColumns::Except(vec!["op".to_owned()])));
    assert!(details.track_history == Some(AutoCdcColumns::Only(vec!["name".to_owned()])));
}

/// Each case also breaks every later rule it can, so the order of Spark's checks is tested too.
#[test]
fn auto_cdc_details_are_refused_in_the_order_of_spark() {
    let both = |d: AutoCdcFlowDetails| AutoCdcFlowDetails {
        column_list: vec![column("a")],
        except_column_list: vec![column("b")],
        ..d
    };
    let history = |d: AutoCdcFlowDetails| AutoCdcFlowDetails {
        track_history_column_list: vec![column("a")],
        keys: vec![],
        ..d
    };
    for (details, expected) in [
        (
            AutoCdcFlowDetails::default(),
            ErrorClass::AutocdcMissingSource,
        ),
        (
            AutoCdcFlowDetails {
                sequence_by: None,
                keys: vec![column("a.b")],
                ..cdc()
            },
            ErrorClass::AutocdcMissingSequenceBy,
        ),
        (
            both(AutoCdcFlowDetails {
                keys: vec![pb::Expression::default()],
                ..cdc()
            }),
            ErrorClass::AutocdcNonColumnIdentifier,
        ),
        (
            both(AutoCdcFlowDetails {
                keys: vec![column("a.b")],
                ..cdc()
            }),
            ErrorClass::AutocdcMultipartColumnIdentifier,
        ),
        (
            history(both(cdc())),
            ErrorClass::AutocdcBothColumnListAndExceptColumnList,
        ),
        (
            history(AutoCdcFlowDetails {
                track_history_except_column_list: vec![column("b")],
                ..cdc()
            }),
            ErrorClass::AutocdcBothTrackHistoryColumnListAndExceptColumnList,
        ),
        (history(cdc()), ErrorClass::AutocdcTrackHistoryRequiresScd2),
        (
            AutoCdcFlowDetails {
                keys: vec![],
                apply_as_truncates: Some(column("t")),
                ..cdc()
            },
            ErrorClass::AutocdcEmptyKeys,
        ),
    ] {
        assert_eq!(refusal(cdc_flow(details)), expected);
    }
}

/// Spark ignores both without a word; Krishiv says so.
#[test]
fn truncates_and_ignored_null_updates_are_refused() {
    for (details, named) in [
        (
            AutoCdcFlowDetails {
                apply_as_truncates: Some(column("t")),
                ..cdc()
            },
            "apply_as_truncates",
        ),
        (
            AutoCdcFlowDetails {
                ignore_null_updates_column_list: vec![column("a")],
                ..cdc()
            },
            "ignore_null_updates",
        ),
        (
            AutoCdcFlowDetails {
                ignore_null_updates_except_column_list: vec![column("a")],
                ..cdc()
            },
            "ignore_null_updates",
        ),
    ] {
        let error = read(cdc_flow(details)).unwrap_err();
        assert!(error.to_string().contains(named), "{error}");
    }
}
