// SPDX-License-Identifier: Apache-2.0
//! `krishiv-cluster-operator`: runs in the Kubernetes cluster with its service account until `SIGTERM`. Exit status 2
//! for a command line, client or definition error.
#![forbid(unsafe_code)]

use std::io::Write;
use std::process::ExitCode;

use krishiv_cluster_operator::kube_cluster::{self, KubeCluster};
use krishiv_cluster_operator::run::run;
use tokio::signal::unix::{SignalKind, signal};

const USAGE: &str = "\
usage: krishiv-cluster-operator [--namespace NAME] [--image-repository NAME]

  --namespace NAME         the namespace whose KrishivClusters to run (default: the operator's own)
  --image-repository NAME  where the server images are (default: ghcr.io/krishivai/krishiv)
  --version                print the version
";

#[derive(Debug, PartialEq, Eq)]
struct Options {
    namespace: Option<String>,
    image_repository: String,
}

fn options(mut args: impl Iterator<Item = String>) -> Result<Options, String> {
    let mut options = Options {
        namespace: None,
        image_repository: "ghcr.io/krishivai/krishiv".to_owned(),
    };
    while let Some(flag) = args.next() {
        let mut value = || {
            let value = args.next().filter(|v| !v.is_empty());
            value.ok_or_else(|| format!("{flag} needs a value"))
        };
        match flag.as_str() {
            "--namespace" => options.namespace = Some(value()?),
            "--image-repository" => options.image_repository = value()?,
            _ => return Err(format!("unknown argument {flag}")),
        }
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
    tracing::info!(namespace, "started");
    let cluster = KubeCluster::new(client, &namespace);
    let stop = async move {
        term.recv().await;
    };
    Box::pin(run(cluster, &options.image_repository, stop)).await;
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
        assert_eq!(all.image_repository, "r/k");
        assert_eq!(parse(&[]).unwrap().namespace, None);
        assert!(parse(&["--namespace"]).is_err());
        assert!(parse(&["--config", "x"]).is_err());
    }
}
