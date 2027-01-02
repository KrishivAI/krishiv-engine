// SPDX-License-Identifier: Apache-2.0
//! The telemetry of `krishiv server`: OTLP export from the `krishiv.telemetry.otlp.*` keys and
//! the `KRISHIV_LOG=json` records, installed as one `tracing` subscriber.

use std::sync::Arc;

use krishiv_common::config::{Config, ConfigValue, TELEMETRY_OTLP_ENDPOINT};
use krishiv_session::EngineRuntime;

/// How often the engine metrics are pushed to the collector (OpenTelemetry's default).
#[cfg(feature = "telemetry-otlp")]
const METRICS_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// The exporters of one server process. Dropping it sends the spans still buffered.
pub(crate) struct Telemetry {
    #[cfg(feature = "telemetry-otlp")]
    otlp: Option<(
        krishiv_session::otlp::OtlpConfig,
        krishiv_session::otlp::OtlpTracing,
    )>,
}

/// The running metrics push. It holds the engine runtime: drop it before the runtime must go.
pub(crate) struct MetricsPush {
    #[cfg(feature = "telemetry-otlp")]
    _pusher: Option<krishiv_session::otlp::OtlpMetrics>,
}

impl Telemetry {
    /// Starts pushing `runtime`'s metrics, when a collector is configured.
    ///
    /// # Errors
    /// The pusher cannot start.
    #[cfg_attr(
        not(feature = "telemetry-otlp"),
        expect(
            clippy::unused_self,
            clippy::unnecessary_wraps,
            reason = "the build with the exporter needs both"
        )
    )]
    pub(crate) fn push_metrics(&self, runtime: &Arc<EngineRuntime>) -> Result<MetricsPush, String> {
        #[cfg(not(feature = "telemetry-otlp"))]
        let _ = runtime;
        Ok(MetricsPush {
            #[cfg(feature = "telemetry-otlp")]
            _pusher: match &self.otlp {
                Some((config, _)) => {
                    let runtime = Arc::clone(runtime);
                    Some(
                        krishiv_session::otlp::OtlpMetrics::start(
                            config,
                            METRICS_INTERVAL,
                            move || runtime.metrics(),
                        )
                        .map_err(|e| e.to_string())?,
                    )
                }
                None => None,
            },
        })
    }
}

fn endpoint(config: &Config) -> Option<&str> {
    config
        .get(&TELEMETRY_OTLP_ENDPOINT)
        .and_then(ConfigValue::as_str)
        .filter(|e| !e.is_empty())
}

/// One `Name: value` per line; blank lines and `#` comments are skipped. The errors name the
/// line and never its content, which may be a credential.
#[cfg(feature = "telemetry-otlp")]
fn parse_headers(text: &str) -> Result<Vec<(String, String)>, String> {
    text.lines()
        .enumerate()
        .map(|(n, line)| (n + 1, line.trim()))
        .filter(|(_, line)| !line.is_empty() && !line.starts_with('#'))
        .map(|(n, line)| {
            line.split_once(':')
                .map(|(k, v)| (k.trim().to_owned(), v.trim().to_owned()))
                .filter(|(k, _)| !k.is_empty())
                .ok_or_else(|| {
                    format!("line {n} of krishiv.telemetry.otlp.headersFile is not `Name: value`")
                })
        })
        .collect()
}

#[cfg(feature = "telemetry-otlp")]
fn otlp_config(config: &Config) -> Result<Option<krishiv_session::otlp::OtlpConfig>, String> {
    use krishiv_common::config::{TELEMETRY_OTLP_HEADERS_FILE, TELEMETRY_OTLP_QUERY_TEXT};

    let Some(endpoint) = endpoint(config) else {
        return Ok(None);
    };
    let mut otlp = krishiv_session::otlp::OtlpConfig::new(endpoint);
    if let Some(path) = config
        .get(&TELEMETRY_OTLP_HEADERS_FILE)
        .and_then(ConfigValue::as_str)
    {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read krishiv.telemetry.otlp.headersFile ({path}): {e}"))?;
        otlp.headers = parse_headers(&text)?;
    }
    otlp.query_text = config
        .get(&TELEMETRY_OTLP_QUERY_TEXT)
        .and_then(ConfigValue::as_bool)
        .unwrap_or(false);
    Ok(Some(otlp))
}

/// Installs the server's subscriber: the JSON records and the OTLP span layer, whichever are
/// configured; neither means no subscriber.
///
/// # Errors
/// A bad `krishiv.telemetry.otlp.*` setting, or an endpoint set in a build without the exporter.
pub(crate) fn install(config: &Config) -> Result<Telemetry, String> {
    #[cfg(not(feature = "telemetry-otlp"))]
    if endpoint(config).is_some() {
        return Err(
            "krishiv.telemetry.otlp.endpoint is set, but this build has no OTLP exporter \
             (cargo feature `telemetry-otlp`)"
                .to_owned(),
        );
    }
    #[cfg(feature = "telemetry-otlp")]
    let otlp = match otlp_config(config)? {
        Some(c) => {
            let tracing = krishiv_session::otlp::OtlpTracing::new(&c).map_err(|e| e.to_string())?;
            Some((c, tracing))
        }
        None => None,
    };
    let telemetry = Telemetry {
        #[cfg(feature = "telemetry-otlp")]
        otlp,
    };
    #[cfg(any(feature = "telemetry-logs", feature = "telemetry-otlp"))]
    subscribe(&telemetry);
    Ok(telemetry)
}

#[cfg(any(feature = "telemetry-logs", feature = "telemetry-otlp"))]
#[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
fn subscribe(telemetry: &Telemetry) {
    use tracing_subscriber::layer::{Layer, SubscriberExt as _};
    use tracing_subscriber::util::SubscriberInitExt as _;

    let mut layers: Vec<Box<dyn Layer<tracing_subscriber::Registry> + Send + Sync>> = Vec::new();
    #[cfg(feature = "telemetry-logs")]
    let log_rate = crate::log_rate_from_env();
    #[cfg(feature = "telemetry-logs")]
    if let Some(rate) = log_rate {
        layers.push(Box::new(krishiv_session::logging::json_layer(
            rate,
            std::io::stderr,
        )));
        layers.push(Box::new(krishiv_session::logging::raised_json_layer(
            rate,
            std::io::stderr,
        )));
    }
    #[cfg(feature = "telemetry-otlp")]
    if let Some((_, tracing)) = &telemetry.otlp {
        layers.push(Box::new(
            tracing
                .layer()
                .with_filter(tracing_subscriber::filter::LevelFilter::INFO),
        ));
    }
    #[cfg(not(feature = "telemetry-otlp"))]
    let _ = telemetry;
    if layers.is_empty() {
        return;
    }
    let enabled = tracing_subscriber::registry().with(layers).try_init();
    if let Err(e) = &enabled {
        eprintln!("krishiv: telemetry not enabled: {e}");
    }
    #[cfg(feature = "telemetry-logs")]
    if enabled.is_ok() && log_rate.is_some() {
        krishiv_session::logging::mark_log_levels_read();
    }
}

#[cfg(test)]
#[cfg(feature = "telemetry-otlp")]
mod tests {
    use super::*;

    #[test]
    fn a_headers_file_is_one_header_per_line() {
        let headers = parse_headers("# key\n\nAuthorization: Bearer a:b\n x-team :core\n");
        assert_eq!(
            headers,
            Ok(vec![
                ("Authorization".to_owned(), "Bearer a:b".to_owned()),
                ("x-team".to_owned(), "core".to_owned()),
            ])
        );
    }

    #[test]
    fn a_malformed_line_is_named_and_not_echoed() {
        for text in ["ok: 1\nsecret-token", "ok: 1\n: secret-token"] {
            let e = parse_headers(text).unwrap_err();
            assert!(e.contains("line 2"), "{e}");
            assert!(!e.contains("secret"), "{e}");
        }
    }

    #[test]
    fn the_otlp_keys_reach_the_exporter_config() {
        let dir = tempfile::tempdir().unwrap();
        let headers = dir.path().join("headers");
        std::fs::write(&headers, "x-team: core\n").unwrap();
        let mut config = Config::new();
        assert!(otlp_config(&config).unwrap().is_none());
        for (key, value) in [
            ("krishiv.telemetry.otlp.endpoint", "http://localhost:4318"),
            (
                "krishiv.telemetry.otlp.headersFile",
                headers.to_str().unwrap(),
            ),
            ("krishiv.telemetry.otlp.queryText", "true"),
        ] {
            config.set(key, value).unwrap();
        }
        let otlp = otlp_config(&config).unwrap().unwrap();
        assert_eq!(otlp.endpoint, "http://localhost:4318");
        assert_eq!(otlp.headers, vec![("x-team".to_owned(), "core".to_owned())]);
        assert!(otlp.query_text);
    }
}
