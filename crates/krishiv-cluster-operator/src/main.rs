// SPDX-License-Identifier: Apache-2.0
//! `krishiv-cluster-operator`: runs in the Kubernetes cluster with its service account until `SIGTERM`. Exit status 2
//! for a command line, client or definition error, and when the Lease is lost.
#![forbid(unsafe_code)]

use std::io::Write;
use std::process::ExitCode;

use krishiv_cluster_operator::kube_cluster::{self, KubeCluster};
use krishiv_cluster_operator::lease::{Election, LEASE_NAME};
use krishiv_cluster_operator::run::run;
use krishiv_cluster_operator::settings::{
    Allowed, ClusterLabel, Settings, Version, copied_label, image_prefix,
};
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::{Duration, timeout};

const USAGE: &str = "\
usage: krishiv-cluster-operator [OPTION]...

  --namespace NAME         the namespace whose KrishivClusters to run (default: the operator's own)
  --image-repository NAME  where the server images are (default: ghcr.io/krishivai/krishiv)
  --allow-setting SETTING  let spec.settings give an authentication setting: NAME, PREFIX.* or NAME=VALUE, under
                           krishiv.auth. but not krishiv.auth.tokens. (can be repeated; default: none)
  --copy-label KEY         copy this label of a cluster to its Services, StatefulSet and pod (can be repeated)
  --allow-image PREFIX     let spec.image start with this; it ends at a part of the name (can be repeated; default:
                           every image). The image repository is always allowed
  --lowest-version X.Y.Z   refuse a cluster with an older spec.version (default: none)
  --bind-names             refuse a cluster that names a Secret or ConfigMap not called <cluster>-<word>
  --cluster-label KEY=VALUE  run only the clusters with this label (default: every cluster of the namespace)
  --lease NAME             the Lease to work under (default: krishiv-cluster-operator); operators with different
                           Leases must run different clusters, so another name needs --cluster-label
  --version                print the version
";

/// The bound on giving the Lease up, well inside a pod's 30 s to stop.
const RELEASE: Duration = Duration::from_secs(5);

/// A name no other process has: the pod's, and when this process started, as a container restarts under one pod name.
fn identity() -> String {
    let host = std::env::var("HOSTNAME").unwrap_or_default();
    let start = std::time::UNIX_EPOCH.elapsed().unwrap_or_default();
    format!("{host}_{:x}_{}", start.as_nanos(), std::process::id())
}

#[derive(Debug, PartialEq, Eq)]
struct Options {
    namespace: Option<String>,
    lease: String,
    settings: Settings,
}

fn options(mut args: impl Iterator<Item = String>) -> Result<Options, String> {
    let mut options = Options {
        namespace: None,
        lease: LEASE_NAME.to_owned(),
        settings: Settings {
            image_repository: "ghcr.io/krishivai/krishiv".to_owned(),
            ..Settings::default()
        },
    };
    let settings = &mut options.settings;
    while let Some(flag) = args.next() {
        let mut value = || {
            let value = args.next().filter(|v| !v.is_empty());
            value.ok_or_else(|| format!("{flag} needs a value"))
        };
        match flag.as_str() {
            "--namespace" => options.namespace = Some(value()?),
            "--image-repository" => settings.image_repository = value()?,
            "--allow-setting" => settings.allowed_settings.push(Allowed::parse(&value()?)?),
            "--copy-label" => settings.copied_labels.push(copied_label(&value()?)?),
            "--allow-image" => settings.image_prefixes.push(image_prefix(&value()?)?),
            "--lowest-version" => settings.lowest_version = Some(Version::parse(&value()?)?),
            "--bind-names" => settings.bind_names = true,
            "--cluster-label" => settings.cluster_label = Some(ClusterLabel::parse(&value()?)?),
            "--lease" => options.lease = value()?,
            _ => return Err(format!("unknown argument {flag}")),
        }
    }
    if options.lease != LEASE_NAME && options.settings.cluster_label.is_none() {
        return Err("--lease needs --cluster-label: two operators must not run one cluster".into());
    }
    Ok(options)
}

async fn operate(options: Options) -> Result<(), String> {
    let config = kube::Config::infer().await;
    let config = config.map_err(|e| format!("client config: {e}"))?;
    let namespace = options.namespace;
    let namespace = namespace.unwrap_or_else(|| config.default_namespace.clone());
    let client = kube_cluster::client(config).map_err(|e| format!("client: {e}"))?;
    let mut term = signal(SignalKind::terminate()).map_err(|e| format!("signal: {e}"))?;
    kube_cluster::check_definition(client.clone()).await?;
    let cluster = KubeCluster::new(client, &namespace, &options.lease);
    let identity = identity();
    tracing::info!(namespace, identity, "started");
    let mut election = Election::new(cluster.clone(), identity);
    let elected = tokio::select! {
        () = election.acquire() => true,
        _ = term.recv() => false,
    };
    if elected {
        tracing::info!("holds the lease");
        let stop = async {
            term.recv().await;
        };
        // Losing the lease drops the pass under way, and the process ends: the pod's next one waits for its turn.
        tokio::select! {
            biased;
            lost = election.hold() => return Err(lost.to_string()),
            () = Box::pin(run(cluster, &options.settings, stop)) => {}
        }
    }
    match timeout(RELEASE, election.release()).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::warn!("the lease was not released: {e}"),
        Err(_) => tracing::warn!("the lease was not released in {RELEASE:?}"),
    }
    tracing::info!("stopped");
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    let print = match args.first().map(String::as_str) {
        Some("--help" | "-h") => Some(USAGE),
        Some("--version") => Some(concat!(env!("CARGO_PKG_VERSION"), "\n")),
        _ => None,
    };
    if let Some(text) = print {
        let _ = std::io::stdout().write_all(text.as_bytes());
        return ExitCode::SUCCESS;
    }
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();
    let result = options(args.into_iter()).and_then(|options| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        let runtime = runtime.map_err(|e| format!("runtime: {e}"))?;
        runtime.block_on(operate(options))
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Options, String> {
        options(args.iter().map(|&a| a.to_owned()))
    }

    #[test]
    fn the_command_line_is_read() {
        let all = parse(&["--namespace", "a", "--image-repository", "r/k"]).unwrap();
        assert_eq!(all.namespace.as_deref(), Some("a"));
        assert_eq!(all.settings.image_repository, "r/k");
        assert_eq!(all.lease, LEASE_NAME);
        assert_eq!(parse(&[]).unwrap().namespace, None);
        assert!(parse(&["--namespace"]).is_err());
        assert!(parse(&["--config", "x"]).is_err());
    }

    #[test]
    fn the_settings_of_an_install_are_read() {
        let all = parse(&[
            "--allow-setting",
            "krishiv.auth.mtls.*",
            "--allow-setting",
            "krishiv.auth.clientCertificates=optional",
            "--copy-label",
            "krishiv.ai/org",
            "--copy-label",
            "krishiv.ai/member",
            "--allow-image",
            "example.com/krishiv",
            "--lowest-version",
            "0.4.0",
            "--bind-names",
            "--cluster-label",
            "krishiv.ai/install=a",
            "--lease",
            "a",
        ])
        .unwrap();
        assert_eq!(all.lease, "a");
        let settings = all.settings;
        assert!(settings.allows("krishiv.auth.mtls.x", "y"));
        assert!(settings.allows("krishiv.auth.clientCertificates", "optional"));
        assert!(settings.allows_image("example.com/krishiv:1"));
        assert!(!settings.allows_image("example.com/other:1"));
        assert!(!settings.allows_version("0.3.9"));
        assert!(settings.bind_names);
        assert_eq!(
            settings.copied_labels,
            ["krishiv.ai/org", "krishiv.ai/member"]
        );
        assert_eq!(
            settings.cluster_label.unwrap().to_string(),
            "krishiv.ai/install=a"
        );
        // Both operators would run every cluster.
        assert!(parse(&["--lease", "a"]).is_err());
        assert!(parse(&["--allow-setting", "krishiv.auth.*"]).is_err());
        assert!(parse(&["--cluster-label", "a"]).is_err());
        assert!(parse(&["--lowest-version", "0.4"]).is_err());
    }
}
