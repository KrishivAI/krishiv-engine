// SPDX-License-Identifier: Apache-2.0
//! `SHOW INDEXES` and `ALTER TABLE` with `CREATE INDEX`, `DROP INDEX` and `OPTIMIZE INDEX`: they
//! work on Lance tables (feature `lance`) and are refused by name on every other table.
//!
//! The result columns are the ones lance-spark 0.9.0 returns
//! (`tests/fixtures/lance-spark-0.9.0/MAINTAIN.json`, case `indexes`). The checks of the methods
//! and options, and what this build cannot do, are in the connector (`krishiv_connectors_lance::index`).

use krishiv_sql::ast::ShowIndexes;

use super::*;

/// The statement of an index `action` in errors; `None` for every other `ALTER TABLE`.
pub(super) fn index_operation(action: &AlterTableAction) -> Option<&'static str> {
    match action {
        AlterTableAction::CreateIndex(_) => Some("CREATE INDEX"),
        AlterTableAction::DropIndex { .. } => Some("DROP INDEX"),
        AlterTableAction::OptimizeIndex { .. } => Some("OPTIMIZE INDEX"),
        _ => None,
    }
}

/// The refusal of `operation` on a table that has no indexes.
fn refused(name: &TableName, operation: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: name.quoted(),
        operation: operation.to_owned(),
    }
    .into()
}

impl Session {
    /// Runs `a` when it changes a branch, a tag or an index of its table; `None` for every other
    /// action.
    ///
    /// # Errors
    /// The refusals and commit errors of the statement.
    pub(super) async fn alter_ref_or_index(
        &self,
        a: &AlterTable,
        original: &str,
        env: &QueryEnv,
    ) -> Result<Option<DataFrame>, KrishivError> {
        if matches!(
            a.action,
            AlterTableAction::CreateRef(_) | AlterTableAction::DropRef { .. }
        ) {
            return self.exec_alter_refs(a).await.map(Some);
        }
        let Some(operation) = index_operation(&a.action) else {
            return Ok(None);
        };
        let (name, table) = self.altered_table(a, env)?;
        self.alter_index(a, operation, (&name, &table), original, env)
            .await
            .map(Some)
    }
}

#[cfg(not(feature = "lance"))]
impl Session {
    /// The index statement `operation` on `name`: no table of this build has indexes.
    #[expect(
        clippy::unused_async,
        reason = "the same signature as with the feature `lance`"
    )]
    pub(super) async fn alter_index(
        &self,
        _a: &AlterTable,
        operation: &str,
        (name, _table): (&TableName, &Arc<CatalogTable>),
        _original: &str,
        _env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        Err(refused(name, operation))
    }

    /// `SHOW INDEXES`: no table of this build has indexes.
    #[expect(
        clippy::unused_async,
        reason = "the same signature as with the feature `lance`"
    )]
    pub(crate) async fn exec_show_indexes(
        &self,
        s: &ShowIndexes,
        env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        let name = self.table_name(&s.table, env)?;
        self.table_for_read_command(&name, "SHOW INDEXES", env)?;
        Err(refused(&name, "SHOW INDEXES"))
    }
}

#[cfg(feature = "lance")]
mod lance {
    use krishiv_connectors_lance::index::{IndexListing, IndexRequest};
    use krishiv_types::DataType;

    use super::super::lance_alter::is_lance_table;
    use super::*;
    use crate::analyze::command_schema::CommandColumn;
    use crate::functions::{coalesce, col, from_json, lit};

    /// A result column and the type its text is cast to; `None` stands for `array<string>`.
    type Typed = (CommandColumn, Option<DataType>);

    const CREATED: &[Typed] = &[
        (
            CommandColumn::nullable("fragments_indexed"),
            Some(DataType::Long),
        ),
        (
            CommandColumn::nullable("index_name"),
            Some(DataType::String),
        ),
    ];

    const DROPPED: &[Typed] = &[
        (
            CommandColumn::nullable("index_name"),
            Some(DataType::String),
        ),
        (CommandColumn::nullable("status"), Some(DataType::String)),
    ];

    const OPTIMIZED: &[Typed] = &[
        (CommandColumn::new("index_name"), Some(DataType::String)),
        (
            CommandColumn::new("fragments_indexed"),
            Some(DataType::Long),
        ),
        (CommandColumn::new("segments_before"), Some(DataType::Long)),
        (CommandColumn::new("segments_after"), Some(DataType::Long)),
    ];

    const LISTED: &[Typed] = &[
        (CommandColumn::nullable("name"), Some(DataType::String)),
        (CommandColumn::nullable("fields"), None),
        (
            CommandColumn::nullable("index_type"),
            Some(DataType::String),
        ),
        (
            CommandColumn::nullable("num_indexed_fragments"),
            Some(DataType::Long),
        ),
        (
            CommandColumn::nullable("num_indexed_rows"),
            Some(DataType::Long),
        ),
        (
            CommandColumn::nullable("num_unindexed_fragments"),
            Some(DataType::Long),
        ),
        (
            CommandColumn::nullable("num_unindexed_rows"),
            Some(DataType::Long),
        ),
        (
            CommandColumn::nullable("indexed_percent"),
            Some(DataType::Double),
        ),
        (
            CommandColumn::nullable("num_segments"),
            Some(DataType::Long),
        ),
        (CommandColumn::nullable("size_bytes"), Some(DataType::Long)),
    ];

    /// `index` as the text of a [`LISTED`] row.
    fn listed(index: IndexListing) -> Vec<Option<String>> {
        let of = index.coverage;
        vec![
            Some(index.name),
            Some(serde_json::Value::from(index.fields).to_string()),
            Some(index.index_type),
            of.map(|c| c.indexed_fragments.to_string()),
            of.map(|c| c.indexed_rows.to_string()),
            of.map(|c| c.unindexed_fragments.to_string()),
            of.map(|c| c.unindexed_rows.to_string()),
            of.and_then(|c| c.percent()).map(|p| p.to_string()),
            Some(index.num_segments.to_string()),
            index.size_bytes.map(|n| n.to_string()),
        ]
    }

    impl Session {
        /// The index action of `a` on the table `name`, called `operation` in errors.
        ///
        /// # Errors
        /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` on a table that is not a Lance table; the
        /// connector's refusals; a commit that lost to another writer.
        pub(in crate::table_commands) async fn alter_index(
            &self,
            a: &AlterTable,
            operation: &str,
            (name, table): (&TableName, &Arc<CatalogTable>),
            original: &str,
            env: &QueryEnv,
        ) -> Result<DataFrame, KrishivError> {
            if !is_lance_table(table) {
                return Err(refused(name, operation));
            }
            let source = crate::catalog::table_source(table);
            let lance = env.catalog.lance();
            match &a.action {
                AlterTableAction::CreateIndex(index) => {
                    let request = IndexRequest {
                        table: name.quoted(),
                        name: index.name.value.clone(),
                        method: index.method.value.clone(),
                        columns: index
                            .columns
                            .iter()
                            .map(|c| c.parts.iter().map(|p| p.value.clone()).collect())
                            .collect(),
                        options: options_of(&index.options, original),
                        case_sensitive: env.analysis.conf.case_sensitive,
                    };
                    let made = lance.create_index(&source, request).await?;
                    self.refresh_files();
                    let row = vec![
                        Some(made.fragments_indexed.to_string()),
                        Some(made.index_name),
                    ];
                    self.typed_rows(CREATED, vec![row]).await
                }
                AlterTableAction::DropIndex { name: index, .. } => {
                    lance
                        .drop_index(&source, name.quoted(), index.value.clone())
                        .await?;
                    self.refresh_files();
                    let row = vec![Some(index.value.clone()), Some("dropped".to_owned())];
                    self.typed_rows(DROPPED, vec![row]).await
                }
                AlterTableAction::OptimizeIndex { name: index, .. } => {
                    let done = lance
                        .optimize_index(&source, name.quoted(), index.value.clone())
                        .await?;
                    self.refresh_files();
                    let row = vec![
                        Some(done.index_name),
                        Some(done.fragments_indexed.to_string()),
                        Some(done.segments_before.to_string()),
                        Some(done.segments_after.to_string()),
                    ];
                    self.typed_rows(OPTIMIZED, vec![row]).await
                }
                _ => Err(refused(name, operation)),
            }
        }

        /// `SHOW INDEXES`: one row for each index, in the order of their names.
        ///
        /// # Errors
        /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` on a table that is not a Lance table; Spark's
        /// errors for a view and for a name that is not there; a failed read.
        pub(crate) async fn exec_show_indexes(
            &self,
            s: &ShowIndexes,
            env: &QueryEnv,
        ) -> Result<DataFrame, KrishivError> {
            let name = self.table_name(&s.table, env)?;
            let table = self.table_for_read_command(&name, "SHOW INDEXES", env)?;
            if !is_lance_table(&table) {
                return Err(refused(&name, "SHOW INDEXES"));
            }
            let source = crate::catalog::table_source(&table);
            let found = env.catalog.lance().indexes(&source, name.quoted()).await?;
            self.typed_rows(LISTED, found.into_iter().map(listed).collect())
                .await
        }

        /// `rows` of text as a frame with the types of `columns`.
        async fn typed_rows(
            &self,
            columns: &'static [Typed],
            rows: Vec<Vec<Option<String>>>,
        ) -> Result<DataFrame, KrishivError> {
            let names: Vec<CommandColumn> = columns.iter().map(|(c, _)| *c).collect();
            let frame = self.ordered_frame(&names, &[], rows).await?;
            let typed = frame.select(columns.iter().map(|(c, to)| {
                match to {
                    // A cast from text is nullable; a column declared non-nullable has no nulls to fill.
                    Some(to) if !c.nullable && *to != DataType::String => {
                        coalesce([col(c.name).cast(to.clone()), lit(0i64)])
                    }
                    Some(to) => col(c.name).cast(to.clone()),
                    None => from_json(col(c.name), lit("array<string>"), None),
                }
                .alias(c.name)
            }));
            typed.analyzed_in(self.query_env()).await?;
            Ok(typed)
        }
    }

    #[cfg(test)]
    mod tests {
        use arrow_array::Array;
        use arrow_array::cast::AsArray;
        use arrow_array::types::{Float64Type, Int64Type};
        use futures::executor::block_on;

        use super::*;

        /// The names, types and nullability of the recorded results (`MAINTAIN.json`, `indexes`).
        fn shape(columns: &'static [Typed]) -> Vec<(String, String, bool)> {
            let s = Session::new().unwrap();
            let schema =
                block_on(async { s.typed_rows(columns, Vec::new()).await?.schema().await })
                    .unwrap();
            schema
                .fields()
                .iter()
                .map(|f| {
                    let data_type = DataType::from_arrow_field(f).unwrap();
                    (f.name().clone(), data_type.simple_string(), f.is_nullable())
                })
                .collect()
        }

        fn expect(columns: &'static [Typed], expected: &[(&str, &str, bool)]) {
            let expected: Vec<_> = expected
                .iter()
                .map(|(n, t, null)| ((*n).to_owned(), (*t).to_owned(), *null))
                .collect();
            assert_eq!(shape(columns), expected);
        }

        #[test]
        fn results_have_the_recorded_columns() {
            expect(
                CREATED,
                &[
                    ("fragments_indexed", "bigint", true),
                    ("index_name", "string", true),
                ],
            );
            expect(
                DROPPED,
                &[("index_name", "string", true), ("status", "string", true)],
            );
            expect(
                OPTIMIZED,
                &[
                    ("index_name", "string", false),
                    ("fragments_indexed", "bigint", false),
                    ("segments_before", "bigint", false),
                    ("segments_after", "bigint", false),
                ],
            );
            expect(
                LISTED,
                &[
                    ("name", "string", true),
                    ("fields", "array<string>", true),
                    ("index_type", "string", true),
                    ("num_indexed_fragments", "bigint", true),
                    ("num_indexed_rows", "bigint", true),
                    ("num_unindexed_fragments", "bigint", true),
                    ("num_unindexed_rows", "bigint", true),
                    ("indexed_percent", "double", true),
                    ("num_segments", "bigint", true),
                    ("size_bytes", "bigint", true),
                ],
            );
        }

        #[test]
        fn a_listed_row_keeps_its_field_names_numbers_and_nulls() {
            let s = Session::new().unwrap();
            let text = |t: &str| Some(t.to_owned());
            let row = vec![
                text("i1"),
                text(r#"["id","a \"b\""]"#),
                text("btree"),
                text("2"),
                text("3"),
                text("0"),
                text("1"),
                text("75"),
                text("2"),
                None,
            ];
            let rows =
                block_on(async { s.typed_rows(LISTED, vec![row]).await?.collect().await }).unwrap();
            let batch = rows.iter().find(|b| b.num_rows() == 1).unwrap();
            let fields = batch.column(1).as_list::<i32>().value(0);
            // The engine's text arrays can be any of Arrow's string layouts.
            let fields = arrow_cast::cast(&fields, &arrow_schema::DataType::Utf8).unwrap();
            let fields: Vec<_> = fields.as_string::<i32>().iter().flatten().collect();
            assert_eq!(fields, ["id", "a \"b\""]);
            assert_eq!(batch.column(4).as_primitive::<Int64Type>().value(0), 3);
            let percent = batch.column(7).as_primitive::<Float64Type>().value(0);
            assert!((percent - 75.0).abs() < f64::EPSILON);
            assert!(batch.column(9).is_null(0));
        }
    }
}
