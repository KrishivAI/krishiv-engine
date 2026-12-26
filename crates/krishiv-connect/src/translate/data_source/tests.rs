// SPDX-License-Identifier: Apache-2.0
//! Registered Python data sources: the register command and the reads of one, against the cases of
//! `tests/fixtures/spark-4.2.0/python-datasource-registration`.

use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use krishiv_plan::{PlanNode, ReadSource};

use super::*;
use crate::proto::v4_3::command::CommandType;
use crate::proto::v4_3::read::ReadType;
use crate::proto::v4_3::relation::RelType;
use crate::translate::testing::{conf, fails, read_files, relation, with_id};
use crate::translate::{
    Built, Command, LocalRelations, LocalRequest, TranslateConf, translate_command,
    translate_relation,
};

const NAME: &str = "MySource";

fn register(data_source: Option<DataSource>) -> pb::Command {
    pb::Command {
        command_type: Some(CommandType::RegisterDataSource(Box::new(
            pb::CommonInlineUserDefinedDataSource {
                name: NAME.to_owned(),
                data_source,
            },
        ))),
    }
}

fn python() -> DataSource {
    DataSource::PythonDataSource(pb::PythonDataSource {
        command: b"pickled-secret".to_vec(),
        python_ver: "3.13".to_owned(),
    })
}

/// A session with `mysource` registered.
fn registered(local_relations: LocalRelations) -> TranslateConf {
    TranslateConf {
        python_sources: Arc::new([NAME.to_lowercase()].into()),
        local_relations,
        ..conf()
    }
}

fn read(
    format: Option<&str>,
    options: &[(&str, &str)],
    paths: &[&str],
    schema: Option<&str>,
) -> pb::Relation {
    let mut r = read_files(format, paths);
    if let Some(RelType::Read(read)) = &mut r.rel_type
        && let Some(ReadType::DataSource(d)) = &mut read.read_type
    {
        d.options = options
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        d.schema = schema.map(str::to_owned);
    }
    r
}

/// The one request the first pass records for `r`.
fn request(r: &pb::Relation) -> DataSourceRead {
    let locals = LocalRelations::collecting();
    translate_relation(r, &registered(locals.clone())).expect("translates");
    let mut requests = locals.take_requests();
    assert_eq!(requests.len(), 1, "{requests:?}");
    match requests.remove(0) {
        LocalRequest::DataSource(read) => read,
        other => panic!("{other:?}"),
    }
}

fn exposed(read: &DataSourceRead) -> Vec<(&str, &str)> {
    read.options
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_plain().unwrap_or("<reference>")))
        .collect()
}

#[test]
fn the_register_command_is_read_into_the_class_and_its_name() {
    let command = translate_command(&register(Some(python())), &conf().parser).expect("translates");
    let Command::RegisterPythonDataSource(source) = command else {
        panic!("{command:?}")
    };
    assert_eq!(source.name, NAME);
    assert_eq!(source.command, b"pickled-secret");
    assert_eq!(source.python_ver, "3.13");
}

#[test]
fn a_register_command_without_a_class_is_an_invalid_plan() {
    let error = fails(translate_command(&register(None), &conf().parser));
    assert!(error.to_string().contains("DATASOURCE_NOT_SET"), "{error}");
}

#[test]
fn debug_shows_neither_the_class_nor_an_option_value() {
    let command = translate_command(&register(Some(python())), &conf().parser).expect("translates");
    let shown = format!("{command:?}");
    assert!(shown.contains(NAME) && !shown.contains("secret"), "{shown}");
    assert!(!shown.contains("112, 105"), "{shown}");

    let shown = format!(
        "{:?}",
        request(&read(Some(NAME), &[("k", "hidden")], &["/p/hidden"], None))
    );
    assert!(
        shown.contains("path") && !shown.contains("hidden"),
        "{shown}"
    );
}

#[test]
fn a_read_names_the_source_in_any_case_and_carries_its_plan_id_and_schema() {
    for format in ["MySource", "mysource", "MYSOURCE"] {
        let read = request(&with_id(read(Some(format), &[], &[], Some("a INT")), 7));
        assert_eq!(read.name, "mysource");
        assert_eq!(read.plan_id, Some(7));
        assert_eq!(read.schema.map(|s| s.fields().len()), Some(1));
        assert!(read.options.is_empty());
    }
    assert_eq!(request(&read(Some(NAME), &[], &[], None)).plan_id, None);
}

#[test]
fn a_read_without_a_format_uses_the_sessions_default_source() {
    let locals = LocalRelations::collecting();
    let conf = TranslateConf {
        default_data_source: NAME.to_owned(),
        ..registered(locals.clone())
    };
    translate_relation(&read(None, &[], &[], None), &conf).expect("translates");
    assert_eq!(locals.take_requests().len(), 1);
}

#[test]
fn option_names_are_lower_cased_and_the_paths_become_options() {
    let one = request(&read(Some(NAME), &[("Kk", "V1")], &["/a b"], None));
    assert_eq!(exposed(&one), [("kk", "V1"), ("path", "/a b")]);

    let two = request(&read(Some(NAME), &[], &["/a", "/b\"\\\n\u{1}é"], None));
    assert_eq!(exposed(&two), [("paths", r#"["/a","/b\"\\\n\u0001é"]"#)]);
}

#[test]
fn every_short_escape_is_written_as_jackson_writes_it() {
    assert_eq!(
        json_array(&["\r\t\u{8}\u{c}\u{1f}/".to_owned()]),
        r#"["\r\t\b\f\u001F/"]"#
    );
}

#[test]
fn a_path_option_next_to_a_path_argument_is_refused() {
    for option in ["path", "PATH", "paths"] {
        let locals = LocalRelations::collecting();
        let r = read(Some(NAME), &[(option, "/a")], &["/b"], None);
        let error = fails(translate_relation(&r, &registered(locals)));
        assert_eq!(error.error_class(), ErrorClass::LegacyErrorTemp1306);
    }
    // The option alone is an ordinary option.
    let read = request(&read(Some(NAME), &[("path", "/a")], &[], None));
    assert_eq!(exposed(&read), [("path", "/a")]);
}

#[test]
fn the_second_pass_reads_the_table_the_host_answers() {
    let table = vec!["system".to_owned(), "t1".to_owned()];
    let conf = registered(LocalRelations::resolved_with(vec![Built::Table(
        table.clone(),
    )]));
    let plan =
        translate_relation(&read(Some(NAME), &[("k", "v")], &[], None), &conf).expect("translates");
    let PlanNode::Read(ReadSource::Table { name, options, .. }) = &plan.root().node else {
        panic!("{:?}", plan.root().node)
    };
    assert_eq!(*name, table);
    assert!(options.is_empty());
}

#[test]
fn a_registered_source_needs_a_host() {
    let error = fails(translate_relation(
        &read(Some(NAME), &[], &[], None),
        &registered(LocalRelations::default()),
    ));
    assert_eq!(error.error_class(), ErrorClass::KrishivUnsupportedFeature);
}

#[test]
fn an_unregistered_name_stays_a_file_read() {
    let plan =
        translate_relation(&read(Some("other"), &[], &["/a"], None), &conf()).expect("translates");
    assert!(matches!(
        &plan.root().node,
        PlanNode::Read(ReadSource::Files { .. })
    ));
    // The inline relation is no read: Spark's planner refuses it too.
    let inline = relation(RelType::CommonInlineUserDefinedDataSource(
        pb::CommonInlineUserDefinedDataSource {
            name: NAME.to_owned(),
            data_source: Some(python()),
        },
    ));
    let error = fails(translate_relation(&inline, &conf()));
    assert!(error.to_string().contains("40"), "{error}");
}
