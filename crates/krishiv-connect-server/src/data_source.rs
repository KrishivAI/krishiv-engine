// SPDX-License-Identifier: Apache-2.0
//! Python data sources of a session (`spark.dataSource.register`): what a registration keeps, and
//! how a read of one becomes a scan. The class runs only on the session's UDF workers. A load
//! constructs it and asks its schema; its partitions are planned and read when the query runs.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_schema::SchemaRef;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_common::secret::{OptionValue, SecretString, SecretValue};
use krishiv_connect::translate::{DataSourceRead, PythonDataSource};
use krishiv_session::{PythonSourceIdentity, SourceGuard, SourceLoad, SourcePlanner, SourceRead};
use krishiv_sql::ParserOptions;
use krishiv_types::StructType;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::manager::SessionEntry;

/// The names Spark resolves to its own sources, lower-case and sorted: none can be registered.
const BUILTIN: &[&str] = &[
    "avro",
    "binaryfile",
    "com.databricks.spark.avro",
    "com.databricks.spark.csv",
    "com.databricks.spark.xml",
    "console",
    "csv",
    "hive",
    "image",
    "jdbc",
    "json",
    "kafka",
    "libsvm",
    "noop",
    "orc",
    "org.apache.spark.ml.source.libsvm",
    "org.apache.spark.ml.source.libsvm.defaultsource",
    "org.apache.spark.sql.execution.datasources.jdbc",
    "org.apache.spark.sql.execution.datasources.jdbc.defaultsource",
    "org.apache.spark.sql.execution.datasources.json",
    "org.apache.spark.sql.execution.datasources.json.defaultsource",
    "org.apache.spark.sql.execution.datasources.orc",
    "org.apache.spark.sql.execution.datasources.orc.defaultsource",
    "org.apache.spark.sql.execution.datasources.parquet",
    "org.apache.spark.sql.execution.datasources.parquet.defaultsource",
    "org.apache.spark.sql.execution.streaming.ratesourceprovider",
    "org.apache.spark.sql.execution.streaming.textsocketsourceprovider",
    "org.apache.spark.sql.hive.orc",
    "org.apache.spark.sql.hive.orc.defaultsource",
    "org.apache.spark.sql.jdbc",
    "org.apache.spark.sql.jdbc.defaultsource",
    "org.apache.spark.sql.parquet",
    "parquet",
    "rate",
    "rate-micro-batch",
    "socket",
    "state-metadata",
    "statestore",
    "text",
    "xml",
];

/// Whether `lowered` (a lower-case name) is one of Spark's own sources.
pub(crate) fn is_builtin(lowered: &str) -> bool {
    BUILTIN.binary_search(&lowered).is_ok()
}

/// One registration of a Python data source: its definition, and what the workers know it by.
pub struct RegisteredSource {
    pub(crate) name: String,
    pub(crate) digest: [u8; 32],
    #[cfg(target_os = "linux")]
    pub(crate) payload: krishiv_udf_pool::SourcePayload,
}

impl std::fmt::Debug for RegisteredSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegisteredSource")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl RegisteredSource {
    pub(crate) fn new(source: &PythonDataSource) -> Self {
        Self {
            name: source.name.to_lowercase(),
            digest: Sha256::digest(&source.command).into(),
            #[cfg(target_os = "linux")]
            payload: krishiv_udf_pool::SourcePayload::new(
                source.name.clone(),
                Arc::from(source.command.as_slice()),
                source.python_ver.clone(),
            ),
        }
    }

    /// The name it was registered under, lower-case.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// One load of a registered source, as the client asked for it.
pub struct SourceSpec {
    /// The options, with lower-case names.
    pub options: Vec<(String, String)>,
    /// The schema the client gave; without one the source is asked.
    pub schema: Option<StructType>,
    /// How a schema the source returns as text is parsed.
    pub parser: ParserOptions,
    /// Whether filters are offered to the source (`spark.sql.python.filterPushdown.enabled`).
    pub pushdown: bool,
    /// The most rows of a batch a reader's rows are put in.
    pub max_records_per_batch: i64,
    /// Where batches wait that the query has not taken yet.
    pub spill_dir: PathBuf,
    /// The most bytes one partition may keep there.
    pub max_spill_bytes: u64,
    /// The secrets among the options; the errors of the source's code must not show them.
    pub secrets: SourceSecrets,
}

/// The secrets a source was given in its options, hidden in every error its code raises: a Python exception
/// may quote one without the label a redactor would know it by. The forms known here are masked for the
/// client; code can write a secret in others, so the error is also marked as its client's only
/// ([`KrishivError::for_its_client_only`]) and the query history, which other principals may read, does not
/// keep its text.
#[derive(Clone, Default)]
pub struct SourceSecrets {
    /// The source's name as the client asked for it.
    source: Arc<str>,
    texts: Arc<[SecretString]>,
}

impl std::fmt::Debug for SourceSecrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SourceSecrets")
            .field(&self.texts.len())
            .finish()
    }
}

impl SourceSecrets {
    /// The secret texts of `options`, given to the source `source`, each also as Python's `repr` and `ascii`
    /// and as JSON write it.
    fn of<'a>(source: &str, options: impl Iterator<Item = (&'a String, &'a OptionValue)>) -> Self {
        let mut texts = Vec::new();
        for (name, value) in options {
            let mut secrets = value.secret_texts();
            if let Ok(text) = option_text(value)
                && let Ok(json @ (Value::Array(_) | Value::Object(_))) = serde_json::from_str(&text)
            {
                nested_secrets(name, &json, &mut secrets);
            }
            for secret in secrets {
                let text = secret.expose_secret();
                for form in shown_forms(text) {
                    if form != text {
                        texts.push(SecretString::new(form));
                    }
                }
                texts.push(secret);
            }
        }
        Self {
            source: source.into(),
            texts: texts.into(),
        }
    }

    /// `error` without the secrets, for the client only.
    #[must_use]
    pub fn hide(&self, error: KrishivError) -> KrishivError {
        if self.texts.is_empty() {
            return error;
        }
        let values: Vec<&str> = self.texts.iter().map(SecretString::expose_secret).collect();
        error
            .with_values_redacted(&values)
            .for_its_client_only(&self.source)
    }
}

/// Adds the secrets among the strings of `json`, the value of the option `name`: the paths of a load with
/// several are one JSON array (`paths`), and client code reads the strings, not the array's text.
fn nested_secrets(name: &str, json: &Value, secrets: &mut Vec<SecretString>) {
    match json {
        Value::String(text) => {
            secrets.extend(OptionValue::from_user(name, text.as_str()).secret_texts());
        }
        Value::Array(items) => {
            for item in items {
                nested_secrets(name, item, secrets);
            }
        }
        Value::Object(fields) => {
            for (key, field) in fields {
                nested_secrets(key, field, secrets);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// `text` as Python's `repr` and `ascii` and as JSON write it, without the quotes around it.
fn shown_forms(text: &str) -> [String; 6] {
    let repr = python_repr(text, false);
    let ascii = python_repr(text, true);
    // Python escapes a single quote only in a text that has both kinds.
    let [repr_quoted, ascii_quoted] = [&repr, &ascii].map(|form| form.replace('\'', "\\'"));
    // `json.dumps` writes ASCII only unless it is told otherwise, in UTF-16 units.
    let json = Value::from(text).to_string();
    let json = json
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or(&json)
        .to_owned();
    let mut json_ascii = String::with_capacity(json.len());
    for c in json.chars() {
        if c.is_ascii() {
            json_ascii.push(c);
        } else {
            for unit in c.encode_utf16(&mut [0; 2]) {
                json_ascii.push_str(&format!("\\u{unit:04x}"));
            }
        }
    }
    [repr, repr_quoted, ascii, ascii_quoted, json, json_ascii]
}

/// `text` as Python's `repr` escapes it, except for its quotes; with `ascii`, every character that is not
/// ASCII too.
fn python_repr(text: &str, ascii: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        let code = u32::from(c);
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            _ if !(c.is_control() || is_unprintable(c) || (ascii && !c.is_ascii())) => out.push(c),
            _ if code <= 0xff => out.push_str(&format!("\\x{code:02x}")),
            _ if code <= 0xffff => out.push_str(&format!("\\u{code:04x}")),
            _ => out.push_str(&format!("\\U{code:08x}")),
        }
    }
    out
}

/// Whether `c` is of the categories `str.isprintable` refuses (other and separator, but the space). Rust's
/// debug form escapes the same ones, and a combining mark only at the start of a text.
fn is_unprintable(c: char) -> bool {
    let shown: String = ['a', c].iter().collect();
    shown.escape_debug().skip(1).take(3).eq("\\u{".chars())
}

impl std::fmt::Debug for SourceSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&str> = self.options.iter().map(|(name, _)| name.as_str()).collect();
        f.debug_struct("SourceSpec")
            .field("options", &names)
            .field("schema", &self.schema)
            .field("pushdown", &self.pushdown)
            .field("max_records_per_batch", &self.max_records_per_batch)
            .field("max_spill_bytes", &self.max_spill_bytes)
            .finish_non_exhaustive()
    }
}

/// A source whose class was constructed and whose schema is known.
pub struct LoadedSource {
    /// The columns its readers return.
    pub schema: SchemaRef,
    /// How its rows are read.
    pub source: SourceRead,
    /// Offers it a query's filters; `None` when filter pushdown is off.
    pub planner: Option<Arc<dyn SourcePlanner>>,
}

impl std::fmt::Debug for LoadedSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoadedSource")
            .field("schema", &self.schema)
            .field("pushdown", &self.planner.is_some())
            .finish_non_exhaustive()
    }
}

/// Loads the source `read` names and puts its table in the session. The table lives as long as the
/// returned guard, and with a plan id as long as the session keeps the load
/// ([`SessionEntry::keep_source`]). The caller has checked that the principal may run client code.
///
/// # Errors
/// `DATA_SOURCE_NOT_FOUND` when nothing is registered under the name, the class's own failure
/// (`PYTHON_DATA_SOURCE_ERROR`), or `KRISHIV_UNSUPPORTED_FEATURE` for a secret reference: an option
/// goes to client code, which must not see a secret it only named.
pub(crate) async fn load(
    entry: &SessionEntry,
    read: &DataSourceRead,
) -> Result<(String, Arc<SourceGuard>), KrishivError> {
    static LOADS: AtomicU64 = AtomicU64::new(0);
    let session = entry.session();
    let mut options = Vec::with_capacity(read.options.len());
    for (name, value) in &read.options {
        options.push((name.clone(), option_text(value)?));
    }
    let ddl = read
        .schema
        .as_ref()
        .map(|schema| crate::analyze::types::to_ddl(schema, session.spark_profile().name_rule()));
    let mut spec = spec(entry, options.clone(), read.schema.clone());
    spec.secrets = SourceSecrets::of(&read.name, read.options.iter());
    let (registered, loaded) = entry
        .python()
        .load_source(session, &read.name, spec)
        .await?;
    let load = read.plan_id.map_or_else(
        || SourceLoad::Counter(LOADS.fetch_add(1, Ordering::Relaxed)),
        SourceLoad::Plan,
    );
    let name = PythonSourceIdentity {
        registration: &registered.name,
        class_digest: &registered.digest,
        options: &options,
        user_schema: ddl.as_deref(),
    }
    .table_name(load);
    let guard = session.put_source_provider(
        &name,
        &read.name,
        loaded.schema,
        loaded.source,
        loaded.planner,
    )?;
    let guard = Arc::new(guard);
    if read.plan_id.is_some() {
        entry.keep_source(&name, &guard);
    }
    Ok((name, guard))
}

/// The text of an option as the client wrote it, a password or a URL with one included: the class is
/// the client's own code. Only a reference to a secret the client does not hold is refused.
fn option_text(value: &OptionValue) -> Result<String, KrishivError> {
    match value {
        OptionValue::Plain(text) => Ok(text.clone()),
        OptionValue::Secret(SecretValue::Inline(secret)) => Ok(secret.expose_secret().to_owned()),
        OptionValue::Url(url) => Ok(url.expose_secret().expose_secret().to_owned()),
        OptionValue::Secret(SecretValue::Reference { .. }) => Err(KrishivUnsupportedFeature {
            feature: "a secret reference in the options of a Python data source".to_owned(),
        }
        .into()),
    }
}

/// The load `options` and `schema` ask for, under the session's settings.
fn spec(
    entry: &SessionEntry,
    options: Vec<(String, String)>,
    schema: Option<StructType>,
) -> SourceSpec {
    let session = entry.session();
    let set = |key: &str| {
        session
            .conf()
            .get(key)
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
    };
    let spill = krishiv_memory::SpillConfig::default();
    SourceSpec {
        options,
        schema,
        parser: session.parser_options(),
        pushdown: set("spark.sql.python.filterPushdown.enabled")
            .is_some_and(|value| value.eq_ignore_ascii_case("true")),
        max_records_per_batch: set("spark.sql.execution.arrow.maxRecordsPerBatch")
            .and_then(|value| value.parse().ok())
            .unwrap_or(10_000),
        spill_dir: set("krishiv.spill.dir").map_or(spill.dir, PathBuf::from),
        max_spill_bytes: set("krishiv.spill.maxBytes")
            .and_then(|value| value.parse().ok())
            .unwrap_or(spill.max_bytes),
        secrets: SourceSecrets::default(),
    }
}

/// Sources on the workers of a [`krishiv_udf_pool::Pool`]. The scan calls in from threads of its
/// own, so waiting for a worker there blocks no async task.
#[cfg(target_os = "linux")]
pub(crate) mod pool {
    use std::any::Any;
    use std::sync::Arc;

    use futures::executor::{block_on, block_on_stream};
    use futures::future::BoxFuture;
    use krishiv_common::error::KrishivError;
    use krishiv_connect::translate::parse_datatype_string;
    use krishiv_exec::SourceFilter;
    use krishiv_session::{
        PartitionBatches, PartitionedSource, PlannedPartitions, PlannedRead, ReadStop,
        SourcePlanner, SourceRead, wait_for_source_call,
    };
    use krishiv_udf_pool::{SessionUdfs, SourceClass, SourceInstance, SourceReadLimits};

    use super::{LoadedSource, SourceSecrets, SourceSpec};

    /// Constructs `class` on a worker as `spec` asks.
    pub(crate) async fn load(
        class: SourceClass,
        spec: SourceSpec,
    ) -> Result<LoadedSource, KrishivError> {
        let parser = spec.parser;
        let instance = class
            .create(&spec.options, spec.schema.as_ref(), move |text| {
                parse_datatype_string(text, &parser)
            })
            .await
            .map_err(|e| spec.secrets.hide(e))?;
        let schema = instance.arrow_schema();
        let source = Arc::new(PoolSource {
            instance,
            limits: SourceReadLimits {
                max_records_per_batch: spec.max_records_per_batch,
                spill_dir: spec.spill_dir,
                max_spill_bytes: spec.max_spill_bytes,
            },
            pushdown: spec.pushdown,
            secrets: spec.secrets,
        });
        let planner = spec
            .pushdown
            .then(|| Arc::clone(&source) as Arc<dyn SourcePlanner>);
        Ok(LoadedSource {
            schema,
            source: SourceRead::Partitions(source),
            planner,
        })
    }

    #[derive(Clone)]
    struct PoolSource {
        instance: SourceInstance,
        limits: SourceReadLimits,
        pushdown: bool,
        secrets: SourceSecrets,
    }

    impl PoolSource {
        /// The planned read; dropping the future stops the worker that plans it.
        async fn planned(self, filters: Vec<SourceFilter>) -> Result<PoolPlanned, KrishivError> {
            let read = self
                .instance
                .plan(&filters, self.pushdown)
                .await
                .map_err(|e| self.secrets.hide(e))?;
            Ok(PoolPlanned {
                read,
                limits: self.limits,
                secrets: self.secrets,
            })
        }

        fn on(&self, host: &dyn Any) -> Option<Arc<Self>> {
            Some(Arc::new(Self {
                instance: self
                    .instance
                    .for_session(host.downcast_ref::<SessionUdfs>()?),
                ..self.clone()
            }))
        }
    }

    impl PartitionedSource for PoolSource {
        fn plan(&self) -> Result<Arc<dyn PlannedPartitions>, KrishivError> {
            Ok(Arc::new(block_on(self.clone().planned(Vec::new()))?))
        }

        fn plan_async(
            &self,
        ) -> Option<BoxFuture<'static, Result<Arc<dyn PlannedPartitions>, KrishivError>>> {
            let planned = self.clone().planned(Vec::new());
            Some(Box::pin(async move {
                Ok(Arc::new(planned.await?) as Arc<dyn PlannedPartitions>)
            }))
        }

        fn for_host(&self, host: &dyn Any) -> Option<Arc<dyn PartitionedSource>> {
            Some(self.on(host)?)
        }
    }

    impl SourcePlanner for PoolSource {
        fn plan(&self, filters: &[SourceFilter]) -> Result<PlannedRead, KrishivError> {
            let planned = wait_for_source_call(Box::pin(self.clone().planned(filters.to_vec())))?;
            Ok(PlannedRead {
                pushed: planned.read.pushed.clone(),
                read: SourceRead::Partitions(Arc::new(AlreadyPlanned(Arc::new(planned)))),
            })
        }

        fn for_host(&self, host: &dyn Any) -> Option<Arc<dyn SourcePlanner>> {
            Some(self.on(host)?)
        }
    }

    /// The partitions a reader planned once it had seen the query's filters.
    struct AlreadyPlanned(Arc<dyn PlannedPartitions>);

    impl PartitionedSource for AlreadyPlanned {
        fn plan(&self) -> Result<Arc<dyn PlannedPartitions>, KrishivError> {
            Ok(Arc::clone(&self.0))
        }

        fn for_host(&self, host: &dyn Any) -> Option<Arc<dyn PartitionedSource>> {
            Some(Arc::new(Self(self.0.for_host(host)?)))
        }
    }

    struct PoolPlanned {
        read: krishiv_udf_pool::SourceRead,
        limits: SourceReadLimits,
        secrets: SourceSecrets,
    }

    /// A read nobody else can stop: its guard is dropped after the batches, since dropping it ends them.
    struct WholeRead {
        batches: PartitionBatches,
        _stop: Option<ReadStop>,
    }

    impl Iterator for WholeRead {
        type Item = <PartitionBatches as Iterator>::Item;

        fn next(&mut self) -> Option<Self::Item> {
            self.batches.next()
        }
    }

    impl PlannedPartitions for PoolPlanned {
        fn count(&self) -> usize {
            self.read.count()
        }

        fn open(&self, partition: usize) -> Result<PartitionBatches, KrishivError> {
            let (batches, stop) = self.open_stoppable(partition)?;
            Ok(Box::new(WholeRead {
                batches,
                _stop: stop,
            }))
        }

        fn open_stoppable(
            &self,
            partition: usize,
        ) -> Result<(PartitionBatches, Option<ReadStop>), KrishivError> {
            let batches = self
                .read
                .open(partition, self.limits.clone())
                .map_err(|e| self.secrets.hide(e))?;
            let stop = batches.canceller().map(|c| Box::new(c) as ReadStop);
            let secrets = self.secrets.clone();
            let batches = block_on_stream(batches).map(move |b| b.map_err(|e| secrets.hide(e)));
            Ok((Box::new(batches), stop))
        }

        fn for_host(&self, host: &dyn Any) -> Option<Arc<dyn PlannedPartitions>> {
            Some(Arc::new(Self {
                read: self.read.for_session(host.downcast_ref::<SessionUdfs>()?),
                limits: self.limits.clone(),
                secrets: self.secrets.clone(),
            }))
        }
    }

    #[cfg(test)]
    mod tests;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_builtin_names_are_sorted_lower_case() {
        assert!(BUILTIN.is_sorted());
        assert!(BUILTIN.iter().all(|name| *name == name.to_lowercase()));
        assert!(is_builtin("parquet"));
        assert!(is_builtin("org.apache.spark.sql.jdbc"));
        assert!(!is_builtin("mine"));
    }

    #[test]
    fn inline_secrets_reach_the_class_and_references_do_not() {
        for (key, text) in [
            ("host", "db"),
            ("password", "pw"),
            ("token", "abc"),
            ("url", "https://user:pw@db/x?token=abc"),
        ] {
            let value = OptionValue::from_user(key, text);
            assert_eq!(value.as_plain().is_some(), key == "host", "{key}");
            assert_eq!(option_text(&value).unwrap(), text, "{key}");
        }
        let error = option_text(&OptionValue::reference("scope", "key")).unwrap_err();
        assert_eq!(
            error.error_class(),
            krishiv_common::error::ErrorClass::KrishivUnsupportedFeature
        );
    }

    #[test]
    fn debug_hides_the_class_and_the_option_values() {
        let source = RegisteredSource::new(&PythonDataSource {
            name: "Mine".to_owned(),
            command: b"class-bytes".to_vec(),
            python_ver: "3.13".to_owned(),
        });
        assert_eq!(source.name(), "mine");
        assert_eq!(
            format!("{source:?}"),
            "RegisteredSource { name: \"mine\", .. }"
        );
        let spec = SourceSpec {
            options: vec![("key".to_owned(), "hidden-value".to_owned())],
            schema: None,
            parser: ParserOptions::default(),
            pushdown: false,
            max_records_per_batch: 10,
            spill_dir: PathBuf::from("/hidden-dir"),
            max_spill_bytes: 1,
            secrets: SourceSecrets::default(),
        };
        let shown = format!("{spec:?}");
        assert!(
            shown.contains("key") && !shown.contains("hidden"),
            "{shown}"
        );
    }

    fn hidden(options: &[(&str, &str)], shown: &str) -> KrishivError {
        let options: Vec<(String, OptionValue)> = options
            .iter()
            .map(|(key, text)| ((*key).to_owned(), OptionValue::from_user(key, *text)))
            .collect();
        let secrets = SourceSecrets::of("mine", options.iter().map(|(name, value)| (name, value)));
        assert!(!format!("{secrets:?}").contains("p@w"));
        secrets.hide(
            KrishivUnsupportedFeature {
                feature: format!("<{shown}> fast"),
            }
            .into(),
        )
    }

    /// The shown forms are what Python 3.13 prints for `repr`, `ascii` and `json.dumps` of the secret.
    #[test]
    fn a_secret_is_hidden_in_each_form_python_shows_it_in() {
        let odd = "p\u{b}\u{a0}\u{2028}é\u{e000}\u{1f600}\u{e0001}\u{7f}w";
        let options = [
            ("password", "a\\b'\"\nc"),
            ("url", "https://user:p%40w@db/x"),
            ("token", odd),
            ("mode", "fast"),
        ];
        for shown in [
            "a\\b'\"\nc",
            r#"a\\b\'"\nc"#,
            r#"a\\b'\"\nc"#,
            "p%40w",
            "p@w",
            odd,
            "p\\x0b\\xa0\\u2028é\\ue000\u{1f600}\\U000e0001\\x7fw",
            r"p\x0b\xa0\u2028\xe9\ue000\U0001f600\U000e0001\x7fw",
            "p\\u000b\\u00a0\\u2028\\u00e9\\ue000\\ud83d\\ude00\\udb40\\udc01\u{7f}w",
        ] {
            let text = hidden(&options, shown).to_string();
            assert!(
                text.contains("<*********(redacted)> fast"),
                "{shown}: {text}"
            );
        }
    }

    #[test]
    fn a_secret_inside_json_or_in_a_secret_url_is_hidden() {
        let paths = r#"["https://u:one%40x@h/a","/plain","https://u:t\"wo@h/b"]"#;
        let keyed = r#"{"host":"db","inner":{"password":"three"}}"#;
        let options = [
            ("paths", paths),
            ("conf", keyed),
            ("credentials", "https://u:fo%40ur@h/c"),
        ];
        for shown in ["one%40x", "one@x", "three", "fo%40ur", "fo@ur"] {
            let text = hidden(&options, shown).to_string();
            assert!(text.contains("<*********(redacted)>"), "{shown}: {text}");
        }
        let kept = hidden(&options, "/plain db").to_string();
        assert!(kept.contains("</plain db>"), "{kept}");
    }

    #[test]
    fn an_error_of_a_source_with_secrets_is_its_clients_only() {
        let others = hidden(&[("password", "pw")], "boom").text_for_others();
        let others = others.expect("marked");
        assert!(
            others.contains("`mine`") && !others.contains("boom"),
            "{others}"
        );
        assert_eq!(hidden(&[("mode", "pw")], "boom").text_for_others(), None);
    }
}
