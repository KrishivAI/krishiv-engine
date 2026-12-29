// SPDX-License-Identifier: Apache-2.0
//! OpenLineage run events (B2): one more [`EventSink`], which turns the end of a query into a START and an
//! end event of one run and writes them to a file or posts them to a receiver.
//!
//! The tables of a query are known only at its end, so both events are sent then, START with its real time.
//! What leaves is the names of tables, buckets and paths, the job's name and an error's class: never the
//! statement, an error's message, a literal or who ran it.

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use krishiv_common::config::{self as c, Config, ConfigEntry, ConfigValue};
use krishiv_common::error::KrishivError;
use krishiv_common::redact::{REDACTED, redact};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};

use super::{
    EngineEvent, EventKindTag, EventSink, JsonLinesSink, PENDING, QueryEvent, QueryEventKind,
    QueryRef, SKIPPED, SecurableRef, UsageRecord,
};
use crate::catalog_registry::CatalogRegistry;
use crate::egress::invalid;

mod dataset;
#[cfg(feature = "openlineage")]
mod http;

use dataset::{CatalogName, Dataset};

const PRODUCER: &str = concat!(
    env!("CARGO_PKG_REPOSITORY"),
    "/tree/v",
    env!("CARGO_PKG_VERSION")
);
const RUN_EVENT: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent";
/// The namespace of the run ids: fixed for good, since another tool may compute the same id.
const RUN_ID_NAMESPACE: [u8; 16] = [
    0x0e, 0x5b, 0xae, 0x87, 0x1e, 0x95, 0x55, 0x2d, 0x8e, 0x61, 0x0e, 0xb3, 0x0f, 0x69, 0x31, 0x33,
];
const DEFAULT_NAMESPACE: &str = "krishiv";
/// The session or request tag that names the job.
const JOB_TAG: &str = "krishiv.lineage.job";

/// The facet whose schema is `schema` (`<version>/<name>`), with `body`.
fn facet(schema: &str, mut body: Value) -> Value {
    let name = schema.rsplit('/').next().unwrap_or(schema);
    if let Some(body) = body.as_object_mut() {
        body.insert("_producer".to_owned(), json!(PRODUCER));
        body.insert(
            "_schemaURL".to_owned(),
            json!(format!(
                "https://openlineage.io/spec/facets/{schema}.json#/$defs/{name}"
            )),
        );
    }
    body
}

/// Turns query events into OpenLineage run events.
#[derive(Debug)]
struct Mapper {
    namespace: String,
    /// By lowercase name.
    catalogs: BTreeMap<String, CatalogName>,
}

impl Mapper {
    /// The START and end events of the run that `event` ends; `None` when it says nothing of lineage: the
    /// query was denied, never ran, touched no table, view or path, or waits for the commit of its files,
    /// whose end comes as a second event.
    fn run(&self, event: &QueryEvent) -> Option<[Value; 2]> {
        let (end, usage, reads, writes, error_class): (_, &UsageRecord, &[_], &[_], _) =
            match &event.kind {
                // A refused query never ran, so it has no run.
                QueryEventKind::Finished(f) if !f.refused => {
                    let end = match f.state.as_str() {
                        "finished" => "COMPLETE",
                        "failed" => "FAIL",
                        _ => return None,
                    };
                    (end, &f.usage, &f.reads, &f.writes, f.error_class.as_deref())
                }
                QueryEventKind::Cancelled {
                    usage,
                    reads,
                    writes,
                    started: true,
                    ..
                } => ("ABORT", usage, reads, writes, None),
                _ => return None,
            };
        let is = |r: &SecurableRef, outcome| r.outcome.as_deref() == Some(outcome);
        if !reads
            .iter()
            .chain(writes)
            .any(|r| matches!(r.kind.as_str(), "table" | "view" | "path"))
            || (end == "COMPLETE" && writes.iter().any(|r| is(r, PENDING)))
        {
            return None;
        }
        let mut inputs = Vec::new();
        for r in reads {
            if let Some(d) = Dataset::of(r, &self.catalogs, false) {
                dataset::add(&mut inputs, d);
            }
        }
        let mut outputs = Vec::new();
        if end == "COMPLETE" {
            for r in writes {
                // A dropped table was not written.
                if !is(r, SKIPPED)
                    && r.privilege != "DROP"
                    && let Some(d) = Dataset::of(r, &self.catalogs, true)
                {
                    dataset::add(&mut outputs, d);
                }
            }
        }
        let json = |all: &[Dataset]| all.iter().map(Dataset::to_json).collect::<Vec<_>>();
        let inputs = json(&inputs);
        let engine = facet(
            "1-1-1/ProcessingEngineRunFacet",
            json!({"name": "krishiv", "version": env!("CARGO_PKG_VERSION")}),
        );
        let mut end_facets = json!({"processing_engine": &engine});
        if let Some(class) = error_class {
            // The class alone: a message can quote data.
            end_facets["errorMessage"] = facet(
                "1-0-1/ErrorMessageRunFacet",
                json!({"message": class, "programmingLanguage": "RUST"}),
            );
        }
        let run_id = run_id(&event.query.session_id, &event.query.query_id);
        let job = json!({
            "namespace": self.namespace,
            "name": job_name(&event.query),
            "facets": {"jobType": facet(
                "2-0-4/JobTypeJobFacet",
                json!({"processingType": "BATCH", "integration": "KRISHIV", "jobType": "QUERY"}),
            )},
        });
        let run_event = |kind: &str, at_ms: i64, facets: Value, outputs: Vec<Value>| {
            json!({
                "eventType": kind,
                "eventTime": rfc3339(at_ms),
                "producer": PRODUCER,
                "schemaURL": RUN_EVENT,
                "run": {"runId": run_id, "facets": facets},
                "job": job,
                "inputs": inputs,
                "outputs": outputs,
            })
        };
        Some([
            run_event(
                "START",
                usage.window_start_ms,
                json!({"processing_engine": engine}),
                Vec::new(),
            ),
            run_event(end, usage.window_end_ms, end_facets, json(&outputs)),
        ])
    }
}

/// The job a query belongs to: what its tags say, else `adhoc`.
fn job_name(query: &QueryRef) -> String {
    let tag = |key: &str| {
        query
            .tags
            .iter()
            // A request's tag is one text, `key=value`; a session's has both parts.
            .find_map(|(k, v)| {
                k.strip_prefix(key)?
                    .strip_prefix('=')
                    .filter(|_| v.is_empty())
            })
            .or_else(|| {
                query
                    .tags
                    .iter()
                    .find_map(|(k, v)| (k == key).then_some(v.as_str()))
            })
            .map(str::trim)
            .filter(|v| !v.is_empty())
    };
    let name = match (tag(JOB_TAG), tag("pipeline_id"), tag("flow")) {
        (Some(job), _, _) => job.to_owned(),
        (None, Some(pipeline), Some(flow)) => format!("{pipeline}.{flow}"),
        _ => "adhoc".to_owned(),
    };
    redact(&name).into_owned()
}

/// The UUID (version 5) of `<session_id>/<query_id>`.
fn run_id(session_id: &str, query_id: &str) -> String {
    let mut hash = Sha1::new();
    hash.update(RUN_ID_NAMESPACE);
    hash.update(session_id);
    hash.update("/");
    hash.update(query_id);
    let mut id = [0u8; 16];
    for (to, from) in id.iter_mut().zip(hash.finalize()) {
        *to = from;
    }
    // The version is the high half of byte 6, the variant the two high bits of byte 8.
    let id = u128::from_be_bytes(id) & !(0xf << 76) & !(0b11 << 62) | (5 << 76) | (0b10 << 62);
    let hex = format!("{id:032x}");
    let part = |range| hex.get(range).unwrap_or_default();
    [
        part(0..8),
        part(8..12),
        part(12..16),
        part(16..20),
        part(20..32),
    ]
    .join("-")
}

/// Milliseconds since 1970 as `YYYY-MM-DDTHH:MM:SS.mmmZ`.
fn rfc3339(ms: i64) -> String {
    let (days, ms) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000));
    // The civil date of a day count, in years that start on 1 March (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (s, ms) = (ms / 1_000, ms % 1_000);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{ms:03}Z",
        s / 3_600,
        s / 60 % 60,
        s % 60
    )
}

#[derive(Debug)]
enum Transport {
    File(JsonLinesSink),
    #[cfg(feature = "openlineage")]
    Http(http::Http),
}

/// Sends the runs of finished queries to one place.
#[derive(Debug)]
struct OpenLineageSink {
    mapper: Arc<Mapper>,
    transport: Transport,
    /// Queries whose run did not arrive whole.
    lost: AtomicU64,
}

impl EventSink for OpenLineageSink {
    fn name(&self) -> &str {
        match self.transport {
            Transport::File(_) => "openlineage-file",
            #[cfg(feature = "openlineage")]
            Transport::Http(_) => "openlineage-http",
        }
    }

    fn accept(&self, kind: EventKindTag) -> bool {
        matches!(kind, EventKindTag::Finished | EventKindTag::Cancelled)
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        let runs = batch.iter().filter_map(|e| match &**e {
            EngineEvent::Query(q) => self.mapper.run(q),
            EngineEvent::Audit(_) => None,
        });
        let lost = match &self.transport {
            Transport::File(file) => {
                let lines: Vec<String> = runs.flatten().map(|e| format!("{e}\n")).collect();
                match file.write(&lines) {
                    Ok(()) => 0,
                    Err((e, durable)) => {
                        tracing::warn!(error = %e, "OpenLineage file write failed");
                        // Two lines a run; a run with one line written is lost.
                        lines.len().saturating_sub(durable).div_ceil(2)
                    }
                }
            }
            #[cfg(feature = "openlineage")]
            Transport::Http(http) => runs.filter(|run| !http.send(run)).count(),
        };
        self.lost.fetch_add(lost as u64, Ordering::Relaxed);
    }

    fn flush(&self) {
        match &self.transport {
            Transport::File(file) => file.flush(),
            #[cfg(feature = "openlineage")]
            Transport::Http(_) => {}
        }
    }

    fn lost(&self) -> u64 {
        let file = match &self.transport {
            Transport::File(file) => file.failures(),
            #[cfg(feature = "openlineage")]
            Transport::Http(_) => 0,
        };
        self.lost.load(Ordering::Relaxed) + file
    }
}

/// The place a file sink's prefix writes to, so that two spellings of one place compare equal: absolute, without
/// `.` and `..`, the symlinks of the directories that exist followed. The last name is the segments' stem and not a
/// file, so a link of that name is not followed.
fn resolved(prefix: &str) -> PathBuf {
    let prefix = Path::new(prefix);
    let prefix = std::path::absolute(prefix).unwrap_or_else(|_| prefix.to_path_buf());
    let (directory, stem) = match (prefix.parent(), prefix.file_name()) {
        (Some(directory), Some(stem)) => (directory, Some(stem)),
        _ => (prefix.as_path(), None),
    };
    let mut out = PathBuf::new();
    for component in directory.components() {
        match component {
            Component::CurDir => {}
            // `out` has no links left in it, so its parent is the directory `..` names.
            Component::ParentDir => {
                out.pop();
            }
            other => {
                out.push(other);
                if let Ok(real) = out.canonicalize() {
                    out = real;
                }
            }
        }
    }
    if let Some(stem) = stem {
        out.push(stem);
    }
    out
}

/// The OpenLineage sinks `config` asks for: none, a file, a receiver, or both.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` for a receiver this process must not or cannot send to, an authorization
/// file that cannot be used, and a file that is the event file's too.
pub(crate) fn sinks(
    config: &Config,
    catalogs: &CatalogRegistry,
) -> Result<Vec<Arc<dyn EventSink>>, KrishivError> {
    let text = |entry: &'static ConfigEntry| {
        config
            .get(entry)
            .and_then(|v| v.as_str().map(|s| s.trim().to_owned()))
            .filter(|s| !s.is_empty())
    };
    let url = text(&c::OPENLINEAGE_URL);
    let file = text(&c::OPENLINEAGE_FILE_PATH);
    let auth = text(&c::OPENLINEAGE_AUTH_HEADER_FILE).map(PathBuf::from);
    if auth.is_some() && url.is_none() {
        return Err(invalid(
            c::OPENLINEAGE_AUTH_HEADER_FILE.key,
            REDACTED,
            "It needs `krishiv.openlineage.url`.",
        ));
    }
    let mapper = Arc::new(Mapper {
        namespace: text(&c::OPENLINEAGE_NAMESPACE).unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned()),
        catalogs: catalogs
            .declarations()
            .filter_map(|d| {
                let name = CatalogName::new(d.uri.as_deref()?, d.warehouse.as_deref())?;
                Some((d.name.to_lowercase(), name))
            })
            .collect(),
    });
    let mut transports = Vec::new();
    if let Some(path) = file {
        if text(&c::EVENTS_FILE_PATH).is_some_and(|events| resolved(&events) == resolved(&path)) {
            return Err(invalid(
                c::OPENLINEAGE_FILE_PATH.key,
                &path,
                "`krishiv.events.file.path` writes there already.",
            ));
        }
        transports.push(Transport::File(JsonLinesSink::new(
            PathBuf::from(path),
            config
                .get(&c::EVENTS_FILE_MAX_BYTES)
                .and_then(ConfigValue::as_size)
                .unwrap_or(256 << 20),
            config
                .get(&c::EVENTS_FILE_MAX_FILES)
                .and_then(ConfigValue::as_int)
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(8),
        )));
    }
    if let Some(url) = url {
        transports.push(receiver(url, auth)?);
    }
    Ok(transports
        .into_iter()
        .map(|transport| {
            Arc::new(OpenLineageSink {
                mapper: Arc::clone(&mapper),
                transport,
                lost: AtomicU64::new(0),
            }) as Arc<dyn EventSink>
        })
        .collect())
}

/// The transport to `url`. An error never shows the URL, which may hold a credential.
fn receiver(url: String, auth: Option<PathBuf>) -> Result<Transport, KrishivError> {
    let refuse = |reason: &str| Err(invalid(c::OPENLINEAGE_URL.key, REDACTED, reason));
    let Some((scheme, rest)) = url.split_once("://") else {
        return refuse("It is not an `https://` URL.");
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.contains('@') {
        return refuse(
            "It holds credentials; put the `Authorization` header in the file `krishiv.openlineage.authHeaderFile` names.",
        );
    }
    if authority.is_empty() || url.contains(char::is_whitespace) {
        return refuse("It is not a valid URL.");
    }
    if !scheme.eq_ignore_ascii_case("https") && !crate::catalog_decl::is_loopback_uri(&url) {
        return refuse("Lineage is sent over `https` only, except to this machine.");
    }
    transport(url, auth)
}

#[cfg(feature = "openlineage")]
fn transport(url: String, auth: Option<PathBuf>) -> Result<Transport, KrishivError> {
    if reqwest::Url::parse(&url).is_err() {
        return Err(invalid(
            c::OPENLINEAGE_URL.key,
            REDACTED,
            "It is not a valid URL.",
        ));
    }
    if let Some(path) = &auth {
        http::auth_header(path).map_err(|reason| {
            invalid(
                c::OPENLINEAGE_AUTH_HEADER_FILE.key,
                &path.to_string_lossy(),
                reason,
            )
        })?;
    }
    Ok(Transport::Http(http::Http::new(url, auth)))
}

#[cfg(not(feature = "openlineage"))]
fn transport(_: String, _: Option<PathBuf>) -> Result<Transport, KrishivError> {
    Err(invalid(
        c::OPENLINEAGE_URL.key,
        REDACTED,
        "This build has no OpenLineage HTTP transport (feature `openlineage`); `krishiv.openlineage.file.path` works.",
    ))
}

#[cfg(test)]
mod tests;
