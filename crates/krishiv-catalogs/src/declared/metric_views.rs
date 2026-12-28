// SPDX-License-Identifier: Apache-2.0
//! The metric views of a declared `iceberg-rest` catalog with `option.metricViewsUrl`: the session's
//! [`CallerViews`] over the routes of `iceberg_rest/metric_views.rs`.
//!
//! The catalog keeps the YAML as written and never reads it. What it is told beside it (the source, the
//! fields, the columns as Spark's schema JSON) is this engine's reading of the YAML. A loaded view is read
//! from its YAML again, and only the names, types and comments of its columns come from the stored schema.

use std::collections::HashSet;
use std::sync::atomic::Ordering;

use krishiv_common::error::{
    KrishivError, KrishivMetricViewTooLarge, KrishivUnsupportedFeature, TableOrViewNotFound,
};
use krishiv_common::names::quote_parts;
use krishiv_plan::analyzer::{
    BoxFuture, CreateMetricViewOutcome, CreateMetricViewRequest, ExistingKind, LoadedMetricView,
    MetricField, MetricFieldKind, MetricViewContent, ResolvedIn, TableIdent,
};
use krishiv_session::catalog_registry::{CallerViews, CatalogCaller};
use krishiv_session::{MetricViewOutlineColumn, MetricViewOutlineSource, metric_view_outline};
use krishiv_types::{DataType, Metadata, StructField, StructType};
use serde_json::{Map, Value, json};

use super::rest_caller;
use super::table::RestCatalog;
use crate::iceberg_rest::metric_views::{CreateAnswer, LoadAnswer, StoredView};

/// The version of the YAML's `spec_version` field the catalog is told.
const SPEC_VERSION: &str = "0.1";
/// Where Spark's schema JSON keeps the declared type of a `CHAR(n)` / `VARCHAR(n)` column.
const CHAR_VARCHAR: &str = "__CHAR_VARCHAR_TYPE_STRING";

impl CallerViews for RestCatalog {
    fn create_metric_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        request: &'a CreateMetricViewRequest,
    ) -> BoxFuture<'a, Result<CreateMetricViewOutcome, KrishivError>> {
        Box::pin(async move {
            if !in_one_level(&request.ident) {
                return Err(KrishivUnsupportedFeature {
                    feature: format!(
                        "the metric view {}, which is not in a schema of one level, in a declared catalog",
                        quote_parts(&request.ident.parts())
                    ),
                }
                .into());
            }
            let body = create_body(request)?;
            let id = request.ident.clone();
            let who = rest_caller(caller);
            let answer = self
                .blocking(move |client| {
                    client.put_metric_view(&who, (&id.catalog, &id.namespace, &id.name), &body)
                })
                .await;
            // A failed call may have changed the view too.
            self.epoch.fetch_add(1, Ordering::SeqCst);
            match answer? {
                CreateAnswer::Done => Ok(CreateMetricViewOutcome::Done),
                CreateAnswer::Exists(kind) => Ok(CreateMetricViewOutcome::Exists(
                    kind.as_deref().and_then(existing_kind),
                )),
                CreateAnswer::SourceMissing => Err(source_missing(request)),
                CreateAnswer::TooLarge { limit } => Err(KrishivMetricViewTooLarge {
                    view_name: quote_parts(&request.ident.parts()),
                    column_count: request.content.fields.len().to_string(),
                    limit: limit.to_string(),
                }
                .into()),
            }
        })
    }

    fn load_metric_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        ident: &'a TableIdent,
    ) -> BoxFuture<'a, Result<Option<LoadedMetricView>, KrishivError>> {
        Box::pin(async move {
            if !in_one_level(ident) {
                return Ok(None);
            }
            let id = ident.clone();
            let who = rest_caller(caller);
            let answer = self
                .blocking(move |client| {
                    client.load_metric_view(&who, (&id.catalog, &id.namespace, &id.name))
                })
                .await?;
            let (version, content) = match answer {
                LoadAnswer::Missing => return Ok(None),
                LoadAnswer::Unreadable => (String::new(), None),
                LoadAnswer::Found { version, view } => {
                    let content = content(view).map_err(|detail| {
                        self.fault(&self.relation(&ident.namespace, &ident.name), detail)
                    })?;
                    (version, Some(content))
                }
            };
            Ok(Some(LoadedMetricView {
                ident: ident.clone(),
                version,
                content,
            }))
        })
    }

    fn drop_metric_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        ident: &'a TableIdent,
        _statement_id: &'a str,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            if !in_one_level(ident) {
                return Ok(false);
            }
            let id = ident.clone();
            let who = rest_caller(caller);
            let answer = self
                .blocking(move |client| {
                    client.delete_metric_view(&who, (&id.catalog, &id.namespace, &id.name))
                })
                .await;
            self.epoch.fetch_add(1, Ordering::SeqCst);
            answer
        })
    }
}

/// Whether the catalog can keep a metric view here: only in a schema of one level, so there is none elsewhere.
fn in_one_level(ident: &TableIdent) -> bool {
    ident.namespace.len() == 1
}

fn existing_kind(kind: &str) -> Option<ExistingKind> {
    match kind.to_ascii_lowercase().as_str() {
        "table" => Some(ExistingKind::Table),
        "view" => Some(ExistingKind::View),
        "metric_view" => Some(ExistingKind::MetricView),
        _ => None,
    }
}

/// The catalog does not say which source is missing, so all of them are named.
fn source_missing(request: &CreateMetricViewRequest) -> KrishivError {
    let sources = &request.content.sources;
    let relation_name = if sources.is_empty() {
        quote_parts(&request.ident.parts())
    } else {
        let quoted: Vec<String> = sources.iter().map(|s| quote_parts(&s.parts())).collect();
        quoted.join(", ")
    };
    TableOrViewNotFound {
        relation_name,
        search_path: String::new(),
    }
    .into()
}

/// The body of a create.
fn create_body(request: &CreateMetricViewRequest) -> Result<Value, KrishivError> {
    let content = &request.content;
    let outline = metric_view_outline(&content.yaml, &content.options)?;
    let (source_type, source_text) = match &outline.source {
        MetricViewOutlineSource::Asset(name) => ("asset", name),
        MetricViewOutlineSource::Sql(query) => ("sql", query),
        _ => {
            return Err(KrishivUnsupportedFeature {
                feature: "a metric view of this kind of source in a declared catalog".to_owned(),
            }
            .into());
        }
    };
    let mut sources = Vec::with_capacity(content.sources.len());
    for source in &content.sources {
        let [schema] = source.namespace.as_slice() else {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "a metric view over {}, which is not in a schema of one level",
                    quote_parts(&source.parts())
                ),
            }
            .into());
        };
        sources.push(json!({"catalog": source.catalog, "schema": schema, "name": source.name}));
    }
    let columns = |columns: &[MetricViewOutlineColumn]| -> Vec<Value> {
        columns
            .iter()
            .map(|c| json!({"name": c.name, "expr": c.expr}))
            .collect()
    };
    Ok(json!({
        "yaml": content.yaml,
        "spec_version": SPEC_VERSION,
        "source_type": source_type,
        "source_text": source_text,
        "sources": sources,
        "resolved_in": {
            "catalog": content.resolved_in.catalog,
            "namespace": content.resolved_in.namespace,
            "path": content.resolved_in.path,
        },
        "parse_options": object(&content.options),
        "fields": {
            "filter": outline.filter,
            "dimensions": columns(&outline.dimensions),
            "measures": columns(&outline.measures),
        },
        "schema_json": schema_json(&content.fields)?,
        "properties": object(&content.properties),
        "comment": content.comment,
        "or_replace": request.or_replace,
        "if_not_exists": request.if_not_exists,
        "if_version": request.if_version,
        "statement_id": request.statement_id,
    }))
}

fn object(pairs: &[(String, String)]) -> Value {
    Value::Object(
        pairs
            .iter()
            .map(|(k, v)| (k.clone(), Value::String(v.clone())))
            .collect(),
    )
}

/// Spark's JSON of the view's columns, dimensions first.
fn schema_json(fields: &[MetricField]) -> Result<Value, KrishivError> {
    let (dimensions, measures): (Vec<_>, Vec<_>) = fields
        .iter()
        .partition(|f| f.kind == MetricFieldKind::Dimension);
    let columns = dimensions.into_iter().chain(measures).map(|f| {
        let mut metadata = Map::new();
        if let Some(comment) = &f.comment {
            metadata.insert("comment".to_owned(), Value::String(comment.clone()));
        }
        if let Some(declared) = &f.char_varchar {
            metadata.insert(CHAR_VARCHAR.to_owned(), Value::String(declared.clone()));
        }
        StructField::new(f.name.clone(), f.data_type.clone(), f.nullable)
            .with_metadata(Metadata::from_map(metadata))
    });
    let json = DataType::Struct(StructType::new(columns)).json();
    serde_json::from_str(&json).map_err(|_| {
        KrishivUnsupportedFeature {
            feature: "the column types of this metric view in a declared catalog".to_owned(),
        }
        .into()
    })
}

/// A loaded view as the analyzer takes it, or why it cannot be read.
fn content(view: StoredView) -> Result<MetricViewContent, &'static str> {
    let outline = metric_view_outline(&view.yaml, &view.options)
        .map_err(|_| "the YAML of the metric view cannot be read")?;
    let Ok(DataType::Struct(schema)) = DataType::from_json(&view.schema.to_string()) else {
        return Err("the schema of the metric view is not a Spark struct");
    };
    let declared = outline
        .dimensions
        .into_iter()
        .map(|c| (MetricFieldKind::Dimension, c))
        .chain(
            outline
                .measures
                .into_iter()
                .map(|c| (MetricFieldKind::Measure, c)),
        );
    // By position: `CREATE VIEW v (a, b)` renames the columns, and the YAML keeps its own names.
    if declared.clone().count() != schema.fields().len() {
        return Err("the schema of the metric view does not have as many columns as its YAML");
    }
    // `CREATE VIEW` refuses these. Names that differ only in case are a valid view of a creator with
    // `spark.sql.caseSensitive=true`, so only an exact repeat is the catalog's fault.
    let mut names = HashSet::new();
    if !schema
        .fields()
        .iter()
        .all(|field| names.insert(field.name()))
    {
        return Err("the schema of the metric view has two columns with the same name");
    }
    let fields = declared
        .zip(schema.fields())
        .map(|((kind, column), field)| MetricField {
            name: field.name().to_owned(),
            kind,
            expr: column.expr,
            data_type: field.data_type().clone(),
            nullable: field.nullable(),
            char_varchar: field
                .metadata()
                .as_map()
                .get(CHAR_VARCHAR)
                .and_then(Value::as_str)
                .map(str::to_owned),
            comment: field.metadata().comment().map(str::to_owned),
        })
        .collect();
    Ok(MetricViewContent {
        yaml: view.yaml,
        options: view.options,
        fields,
        resolved_in: ResolvedIn {
            catalog: view.catalog,
            namespace: view.namespace,
            path: view.path,
        },
        ..MetricViewContent::default()
    })
}
