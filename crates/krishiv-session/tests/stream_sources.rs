// SPDX-License-Identifier: Apache-2.0
//! Stream sources registered on the engine runtime (feature `streaming`, design 0.4-S9), with a fake
//! connector over the memory source.
#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use futures::executor::block_on;
use krishiv_common::error::{KrishivConnectorInvalidOption, KrishivError};
use krishiv_common::secret::OptionValue;
use krishiv_session::stream_sources::{
    BuiltStreamSource, StreamSourceDeps, StreamSourceFactory, exposed_options,
};
use krishiv_session::{DataFrame, EngineRuntime, JoinType, Session};
use krishiv_stream::sources::memory::MemorySource;
use krishiv_types::stream::SourceId;
use krishiv_types::{DataType, StructField, StructType};

/// `readStream.format(name)`: rows (1, 10), (2, 20), (3, 30) in the columns `a` and `b`.
#[derive(Debug)]
struct Fake(&'static str);

fn columns() -> StructType {
    StructType::new(["a", "b"].map(|name| StructField::new(name, DataType::Long, true)))
}

impl StreamSourceFactory for Fake {
    fn name(&self) -> &str {
        self.0
    }

    /// The user's schema when there is one, so a test sees that it arrived.
    fn schema(
        &self,
        options: &BTreeMap<String, OptionValue>,
        user_schema: Option<&StructType>,
    ) -> Result<StructType, KrishivError> {
        if options.contains_key("bad") {
            return Err(KrishivConnectorInvalidOption {
                connector: self.0.to_owned(),
                message: "bad".to_owned(),
            }
            .into());
        }
        Ok(user_schema.cloned().unwrap_or_else(columns))
    }

    fn build(
        &self,
        id: SourceId,
        options: &BTreeMap<String, OptionValue>,
        _deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource, KrishivError> {
        exposed_options(self.0, options)?;
        let schema = Arc::new(Schema::new(
            ["a", "b"]
                .map(|name| Field::new(name, ArrowType::Int64, true))
                .to_vec(),
        ));
        let source = MemorySource::new(id, Arc::clone(&schema));
        source.add(three_rows(schema))?;
        Ok(BuiltStreamSource::new(Arc::new(source), "Fake[rows]").with_read_limit("MaxRows: 3"))
    }
}

/// The rows every fake source holds.
fn three_rows(schema: Arc<Schema>) -> RecordBatch {
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        ],
    )
    .unwrap()
}

/// The names and types of the columns `frame` has.
fn shape(frame: &DataFrame) -> Vec<(String, ArrowType)> {
    let schema = block_on(frame.schema()).unwrap();
    let fields = schema.fields().iter();
    fields
        .map(|f| (f.name().clone(), f.data_type().clone()))
        .collect()
}

fn runtime(names: &[&'static str]) -> Result<Arc<EngineRuntime>, KrishivError> {
    names
        .iter()
        .fold(EngineRuntime::builder(), |builder, name| {
            builder.stream_source(Arc::new(Fake(name)))
        })
        .build()
}

fn session() -> Session {
    let runtime = runtime(&["fake"]).unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

/// The table `name` once it has at least `rows` rows.
async fn filled(s: &Session, name: &str, rows: u64) -> Result<(), KrishivError> {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let query = format!("SELECT * FROM {name}");
    while s.sql(&query).await?.count().await? < rows {
        assert!(std::time::Instant::now() < deadline, "no {rows} rows");
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

#[test]
fn load_asks_the_factory_for_the_schema_and_ignores_the_names_case() {
    let s = session();
    for name in ["fake", "Fake", "FAKE"] {
        let frame = s.read_stream().format(name).load().unwrap();
        assert!(block_on(frame.is_streaming()).unwrap());
        let long = |column: &str| (column.to_owned(), ArrowType::Int64);
        assert_eq!(shape(&frame), [long("a"), long("b")], "{name}");
    }
    let user = StructType::new([StructField::new("mine", DataType::String, true)]);
    let frame = s.read_stream().format("fake").schema(user);
    assert_eq!(
        shape(&frame.load().unwrap()),
        [("mine".to_owned(), ArrowType::Utf8View)]
    );
}

#[test]
fn an_option_the_factory_refuses_fails_load() {
    let e = session()
        .read_stream()
        .format("fake")
        .option("bad", "1")
        .load()
        .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_CONNECTOR_INVALID_OPTION");
}

#[test]
fn a_connector_is_known_only_to_the_runtime_that_registered_it() {
    let s = Session::new().unwrap();
    let e = s.read_stream().format("fake").load().unwrap_err();
    assert_eq!(e.error_class().name(), "DATA_SOURCE_NOT_FOUND");
}

#[test]
fn a_name_taken_twice_or_by_the_engine_stops_the_runtime() {
    for names in [&["fake", "Fake"][..], &["rate-micro-batch"], &["Parquet"]] {
        let e = runtime(names).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_CONNECTOR_DUPLICATE",
            "{names:?}"
        );
    }
    runtime(&["fake", "other"]).unwrap();
}

#[test]
fn a_query_reads_the_columns_of_the_source_by_name() {
    let s = session();
    block_on(async {
        // `b` alone and first: columns are found by name, not by place.
        let query = s
            .read_stream()
            .format("fake")
            .load()?
            .select_expr(["b AS second", "a AS first"])?
            .filter_expr("first > 1")?
            .write_stream()
            .format("memory")
            .query_name("rows")
            .start()
            .await?;
        filled(&s, "rows", 2).await?;
        query.process_all_available().await?;
        query.stop().await?;
        assert!(query.exception().is_none());
        let rows = s
            .sql("SELECT * FROM rows WHERE second = first * 10")
            .await?;
        assert_eq!(rows.count().await?, 2);
        assert_eq!(s.sql("SELECT * FROM rows").await?.count().await?, 2);
        Ok::<_, KrishivError>(())
    })
    .unwrap();
}

/// The refusal comes before the sink, which starts a new table.
#[test]
fn a_refused_join_leaves_the_memory_table_of_an_earlier_query() {
    let s = session();
    block_on(async {
        let frame = || s.read_stream().format("fake").load();
        let writer = |frame: DataFrame| frame.write_stream().format("memory").query_name("kept");
        let query = writer(frame()?).start().await?;
        filled(&s, "kept", 3).await?;
        query.stop().await?;

        let (left, right) = (
            frame()?.select_expr(["a AS x", "b AS y"])?,
            frame()?.select_expr(["a AS z", "b AS w"])?,
        );
        let joined = left.join(&right, s.expr("x = z")?, JoinType::Inner);
        let e = writer(joined.drop_duplicates(["x"]))
            .start()
            .await
            .unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
        assert_eq!(s.sql("SELECT * FROM kept").await?.count().await?, 3);
        Ok::<_, KrishivError>(())
    })
    .unwrap();
}

#[test]
fn a_declared_column_the_source_lacks_fails_the_start() {
    let s = session();
    let user = StructType::new([StructField::new("mine", DataType::Long, true)]);
    let frame = s.read_stream().format("fake").schema(user).load().unwrap();
    let writer = frame.write_stream().format("memory").query_name("none");
    let e = block_on(writer.start()).unwrap_err();
    assert!(e.to_string().contains("no column `mine`"), "{e}");
    assert!(s.streams().active().is_empty());
}
