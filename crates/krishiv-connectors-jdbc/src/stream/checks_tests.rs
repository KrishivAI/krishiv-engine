// SPDX-License-Identifier: Apache-2.0
use futures::future::BoxFuture;
use tokio_postgres::types::Type;

use super::super::group::Texts;
use super::*;
use crate::write::encode::Parameter;

fn row(values: &[&str]) -> Vec<Option<String>> {
    values
        .iter()
        .map(|value| (*value != "-").then(|| (*value).to_owned()))
        .collect()
}

/// A catalog, answering by the text of the query.
#[derive(Default)]
pub(in crate::stream) struct Catalog {
    target: Texts,
    columns: Texts,
    indexes: Texts,
    /// The mark table, once it exists.
    marks: Texts,
    mark_columns: Texts,
    /// What the creation of the mark table fails with.
    create_fails: Option<&'static str>,
    no_delete: bool,
    pub(in crate::stream) log: Vec<String>,
}

const TARGET_OID: &str = "100";
const MARK_OID: &str = "200";
/// The object id of a mark table of another name.
const OTHER_MARK_OID: &str = "201";

fn column(name: &str, kind: &str, not_null: bool) -> Vec<Option<String>> {
    let not_null = if not_null { "true" } else { "false" };
    let (name_of_type, text) = match kind {
        "int8" => ("int8", "bigint"),
        "text" => ("text", "text"),
        "citext" => ("-", "citext"),
        "float8" => ("float8", "double precision"),
        other => (other, other),
    };
    row(&[
        name,
        name_of_type,
        "-1",
        text,
        not_null,
        "true",
        "false",
        "false",
        "true",
        "true",
        "true",
    ])
}

fn mark_columns() -> Texts {
    mark::COLUMNS
        .iter()
        .map(|(name, sql_type)| {
            let not_null = !matches!(*name, "epoch" | "writer" | "token" | "committed_at");
            column(name, sql_type, not_null)
        })
        .collect()
}

impl Catalog {
    /// `events (id bigint not null, name text, gone text)`, unique by `id`.
    pub(in crate::stream) fn new() -> Self {
        Self {
            target: vec![row(&[TARGET_OID, "public", "events", "r", "p"])],
            columns: vec![column("id", "int8", true), column("name", "text", false)],
            indexes: vec![row(&["7", "id", "false", "true", "true"])],
            mark_columns: mark_columns(),
            ..Self::default()
        }
    }

    /// Drops the mark table and creates it again: the same name, another object.
    pub(in crate::stream) fn recreate_marks(&mut self) {
        for row in &mut self.marks {
            row[0] = Some("300".to_owned());
        }
    }

    fn marks_named(&self, name: &str) -> Texts {
        let name = name.rsplit('.').next().unwrap_or(name).trim_matches('"');
        let mut marks = self.marks.clone();
        for row in &mut marks {
            if name != "krishiv_sink_marks" {
                row[0] = Some(OTHER_MARK_OID.to_owned());
            }
            row[2] = Some(name.to_owned());
        }
        marks
    }

    /// The object id of the mark table `name`.
    pub(in crate::stream) fn mark_oid(&self, name: &str) -> Option<String> {
        self.marks_named(name).first()?.first()?.clone()
    }

    fn set(&mut self, name: &str, place: usize, value: &str) {
        for column in &mut self.columns {
            if column[0].as_deref() == Some(name) {
                column[place] = Some(value.to_owned());
            }
        }
    }
}

fn mark_row() -> Vec<Option<String>> {
    row(&[MARK_OID, "public", "krishiv_sink_marks", "r", "p"])
}

impl Transactions for Catalog {
    fn begin<'a>(&'a mut self, _: &'a Limits) -> BoxFuture<'a, Result<(), ServerError>> {
        self.log.push("BEGIN".into());
        Box::pin(async { Ok(()) })
    }

    fn ask<'a>(
        &'a mut self,
        text: &'a str,
        values: &'a [Option<&'a str>],
    ) -> BoxFuture<'a, Result<Texts, ServerError>> {
        let value = values.first().copied().flatten().unwrap_or_default();
        let answer = match text {
            // Whichever mark table is asked for exists once one was created.
            RELATION if value.contains("mark") => self.marks_named(value),
            RELATION => self.target.clone(),
            COLUMNS if [MARK_OID, OTHER_MARK_OID, "300"].contains(&value) => {
                self.mark_columns.clone()
            }
            COLUMNS => self.columns.clone(),
            INDEXES if [MARK_OID, OTHER_MARK_OID, "300"].contains(&value) => {
                vec![
                    row(&["9", "scope", "false", "true", "true"]),
                    row(&["9", "sink_id", "false", "true", "true"]),
                ]
            }
            INDEXES => self.indexes.clone(),
            TABLE_RIGHT => vec![row(&[if self.no_delete { "false" } else { "true" }])],
            NAME_PARTS => value.split('.').map(|part| row(&[part])).collect(),
            _ => vec![row(&["app"])],
        };
        Box::pin(async { Ok(answer) })
    }

    fn apply<'a>(
        &'a mut self,
        text: &'a str,
        _: &'a [Type],
        _: &'a [Parameter<'a>],
    ) -> BoxFuture<'a, Result<u64, ServerError>> {
        self.log.push(text.to_owned());
        let result = match self.create_fails {
            // The other stream's table is there once the race is lost.
            Some(state) => {
                if state != "42501" {
                    self.marks = vec![mark_row()];
                }
                Err(ServerError::new(
                    "refused".into(),
                    Some(state.into()),
                    None,
                    "refused",
                ))
            }
            None => {
                self.marks = vec![mark_row()];
                Ok(0)
            }
        };
        Box::pin(async { result })
    }

    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>> {
        self.log.push("COMMIT".into());
        Box::pin(async { Ok(()) })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>> {
        self.log.push("ROLLBACK".into());
        Box::pin(async { Ok(()) })
    }
}

fn field(name: &str, column_type: ColumnType, nullable: bool) -> Field {
    Field {
        name: name.into(),
        column_type: Some(column_type),
        nullable,
    }
}

pub(in crate::stream) fn fields() -> Vec<Field> {
    vec![
        field("ID", ColumnType::Long, true),
        field("name", ColumnType::String, true),
        field("gone", ColumnType::Boolean, true),
    ]
}

async fn check(
    catalog: &mut Catalog,
    fields: &[Field],
    key: &[&str],
) -> Result<Target, CheckError> {
    let key: Vec<String> = key.iter().map(|name| (*name).to_owned()).collect();
    let wanted = Wanted {
        table: "events",
        fields,
        key: &key,
        delete_column: (!key.is_empty()).then_some("gone"),
        names: Names {
            case_sensitive: false,
        },
        batch_size: 1000,
    };
    target(catalog, &wanted).await
}

fn assert_target(target: &Target, key: &[usize], delete: Option<usize>) {
    let written: Vec<_> = target.written.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(written, ["id", "name"]);
    assert_eq!(target.key_fields(), key);
    assert_eq!(target.delete, delete);
}

#[tokio::test]
async fn a_good_target_gives_its_columns_and_key() {
    let target = check(&mut Catalog::new(), &fields(), &["id"])
        .await
        .unwrap();
    assert_eq!(target.relation.quoted(), "\"public\".\"events\"");
    assert_eq!(target.key_fields(), [0]);
    assert_eq!(target.delete, Some(2));
    let names: Vec<_> = target
        .written
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    assert_eq!(names, ["id", "name"]);
}

#[tokio::test]
async fn the_table_must_be_there_and_be_a_table() {
    let mut catalog = Catalog::new();
    catalog.target[0][3] = Some("v".into());
    let refused = check(&mut catalog, &fields(), &["id"]).await;
    assert!(matches!(refused, Err(CheckError::NotATable(_))));
    catalog.target.clear();
    let refused = check(&mut catalog, &fields(), &["id"]).await;
    assert!(matches!(refused, Err(CheckError::NoTable(_))));
}

#[tokio::test]
async fn columns_that_cannot_be_written_are_refused() {
    let mut twice = fields();
    twice.push(field("NAME", ColumnType::String, true));
    let refused = check(&mut Catalog::new(), &twice, &["id"]).await;
    assert!(matches!(refused, Err(CheckError::Twice(name)) if name == "name"));

    let mut catalog = Catalog::new();
    catalog.set("name", 6, "true");
    let refused = check(&mut catalog, &fields(), &["id"]).await;
    assert!(matches!(refused, Err(CheckError::Computed(name)) if name == "name"));

    let mut catalog = Catalog::new();
    catalog.columns.push(column("must", "text", true));
    let refused = check(&mut catalog, &fields(), &["id"]).await;
    assert!(matches!(refused, Err(CheckError::Required(name)) if name == "must"));
    catalog.set("must", 7, "true");
    let target = check(&mut catalog, &fields(), &["id"]).await.unwrap();
    assert_target(&target, &[0], Some(2));

    let mut other = fields();
    other[1] = field("name", ColumnType::Binary, true);
    let refused = check(&mut Catalog::new(), &other, &["id"]).await;
    assert!(matches!(refused, Err(CheckError::Type { .. })));
}

#[tokio::test]
async fn the_key_needs_its_own_unique_index() {
    let refused = check(&mut Catalog::new(), &fields(), &["nothing"]).await;
    assert!(matches!(refused, Err(CheckError::KeyMissing(_))));

    let mut catalog = Catalog::new();
    // Unique by (id, name) says nothing about id alone.
    catalog
        .indexes
        .push(row(&["8", "id", "false", "true", "true"]));
    catalog
        .indexes
        .push(row(&["8", "name", "false", "true", "true"]));
    catalog.indexes.remove(0);
    let refused = check(&mut catalog, &fields(), &["id"]).await;
    let Err(CheckError::KeyNotUnique { sql, .. }) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(sql, "CREATE UNIQUE INDEX ON \"public\".\"events\" (\"id\")");
}

#[tokio::test]
async fn a_deferrable_constraint_on_the_key_is_refused() {
    let mut catalog = Catalog::new();
    catalog
        .indexes
        .push(row(&["8", "id", "false", "true", "false"]));
    let refused = check(&mut catalog, &fields(), &["id"]).await;
    assert!(
        matches!(refused, Err(CheckError::KeyDeferrable { .. })),
        "{refused:?}"
    );
    // Alone, it is no index the sink can use.
    catalog.indexes.remove(0);
    let refused = check(&mut catalog, &fields(), &["id"]).await;
    assert!(
        matches!(refused, Err(CheckError::KeyNotUnique { .. })),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_key_that_may_be_null_needs_an_index_that_compares_nulls() {
    let mut catalog = Catalog::new();
    catalog.set("id", 4, "false");
    let refused = check(&mut catalog, &fields(), &["id"]).await;
    let Err(CheckError::KeyNullable { sql, .. }) = refused else {
        panic!("{refused:?}");
    };
    assert!(sql.ends_with("NULLS NOT DISTINCT"));
    catalog.indexes = vec![row(&["7", "id", "true", "true", "true"])];
    let target = check(&mut catalog, &fields(), &["id"]).await.unwrap();
    assert_target(&target, &[0], Some(2));
}

#[tokio::test]
async fn a_collation_that_takes_two_texts_for_one_is_no_key() {
    let mut catalog = Catalog::new();
    catalog.set("name", 5, "false");
    let refused = check(&mut catalog, &fields(), &["name"]).await;
    assert!(matches!(refused, Err(CheckError::KeyType { .. })));
}

#[tokio::test]
async fn each_right_the_sink_uses_is_asked_for() {
    for (name, place, right) in [
        ("name", 8, "INSERT"),
        ("name", 9, "UPDATE"),
        ("id", 10, "SELECT"),
        ("name", 10, "SELECT"),
    ] {
        let mut catalog = Catalog::new();
        catalog.set(name, place, "false");
        let refused = check(&mut catalog, &fields(), &["id"]).await;
        assert!(matches!(refused, Err(CheckError::Right { right: found, .. }) if found == right));
    }
    let mut catalog = Catalog::new();
    catalog.no_delete = true;
    let refused = check(&mut catalog, &fields(), &["id"]).await;
    assert!(matches!(
        refused,
        Err(CheckError::Right {
            right: "DELETE",
            ..
        })
    ));

    // Rows that are only inserted need neither UPDATE nor DELETE nor an index.
    catalog.set("name", 9, "false");
    catalog.indexes.clear();
    let target = check(&mut catalog, &fields()[..2], &[]).await.unwrap();
    assert_target(&target, &[], None);
}

#[test]
fn the_plan_shows_the_key() {
    let fields = fields();
    let prove = |unique: &[Vec<usize>], key: &[usize], update| {
        prove_key(unique, key, &fields, update, false)
    };
    assert!(prove(&[vec![0]], &[0], true).unwrap());
    // Wider than what is unique: fine for rows that never change, not for changed ones.
    assert!(prove(&[vec![0]], &[0, 1], false).unwrap());
    let refused = prove(&[vec![0]], &[0, 1], true).unwrap_err().to_string();
    assert!(refused.contains("(it is unique by (ID))"), "{refused}");
    assert!(prove(&[vec![0, 1]], &[0], false).is_err());
    assert!(prove(&[], &[0], false).is_err());
    assert!(!prove_key(&[], &[0], &fields, true, true).unwrap());
}

fn limits() -> Limits {
    Limits {
        lock: std::time::Duration::from_secs(90),
        statement: None,
        idle: std::time::Duration::from_secs(60),
        zone: "UTC".into(),
    }
}

async fn marks(catalog: &mut Catalog, given: Option<&str>) -> Result<String, CheckError> {
    let target = relation(catalog, "events").await?.unwrap();
    let found = mark_table(catalog, &limits(), &target, given).await?;
    Ok(found.quoted())
}

#[tokio::test]
async fn the_mark_table_is_created_once() {
    let mut catalog = Catalog::new();
    let name = marks(&mut catalog, None).await.unwrap();
    assert_eq!(name, "\"public\".\"krishiv_sink_marks\"");
    assert_eq!(catalog.log, ["BEGIN", &mark::create_text(&name), "COMMIT"]);
    catalog.log.clear();
    let again = marks(&mut catalog, None).await.unwrap();
    assert_eq!(again, name);
    assert_eq!(catalog.log, ["BEGIN", "COMMIT"]);
}

#[tokio::test]
async fn two_streams_may_create_the_mark_table_at_once() {
    let mut catalog = Catalog::new();
    catalog.create_fails = Some("23505");
    marks(&mut catalog, None).await.unwrap();
    assert_eq!(catalog.log[2..], ["ROLLBACK", "BEGIN", "COMMIT"]);
}

#[tokio::test]
async fn a_user_who_may_not_create_it_gets_the_statements() {
    let mut catalog = Catalog::new();
    catalog.create_fails = Some("42501");
    let refused = marks(&mut catalog, None).await;
    let Err(CheckError::MarkTable { sql, .. }) = refused else {
        panic!("{refused:?}");
    };
    assert!(sql.starts_with("CREATE TABLE"), "{sql}");
    assert!(
        sql.contains("GRANT SELECT, INSERT, UPDATE") && sql.contains("\"app\""),
        "{sql}"
    );
}

#[tokio::test]
async fn a_table_of_another_form_is_not_a_mark_table() {
    let mut catalog = Catalog::new();
    catalog.marks = vec![mark_row()];
    catalog.mark_columns.pop();
    let refused = marks(&mut catalog, None).await.unwrap_err();
    assert!(
        refused.to_string().contains("has no column committed_at"),
        "{refused}"
    );

    catalog.mark_columns = mark_columns();
    catalog.marks[0][4] = Some("u".into());
    let refused = marks(&mut catalog, None).await.unwrap_err();
    assert!(refused.to_string().contains("unlogged"), "{refused}");

    catalog.marks = catalog.target.clone();
    let refused = marks(&mut catalog, None).await.unwrap_err();
    assert!(matches!(refused, CheckError::MarkIsTarget));
}

#[tokio::test]
async fn no_index_on_the_key_may_take_two_keys_for_one() {
    let mut catalog = Catalog::new();
    // A deterministic index beside it does not help: the server takes both.
    catalog
        .indexes
        .push(row(&["8", "id", "false", "false", "true"]));
    let refused = check(&mut catalog, &fields(), &["id"]).await;
    assert!(
        matches!(refused, Err(CheckError::KeyCollation { .. })),
        "{refused:?}"
    );
}
