// SPDX-License-Identifier: Apache-2.0
//! The prototype cluster's one binary: a leader, a worker, a client or a store.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use krishiv_proto::events::emit;
use krishiv_proto::{leader, store_net, submit, version, worker};

#[derive(Debug, Parser)]
#[command(about = "Prototype of a Krishiv cluster (PRE-5); loopback only, never released")]
struct Cli {
    #[command(flatten)]
    version: version::VersionArgs,
    #[command(subcommand)]
    mode: Mode,
}

#[derive(Debug, Subcommand)]
enum Mode {
    /// Runs the leader.
    Coordinator(leader::LeaderArgs),
    /// Runs a worker.
    Worker(worker::WorkerArgs),
    /// Runs one query and writes its rows.
    Submit(submit::SubmitArgs),
    /// Runs the stand-in of the metadata store.
    Store(store_net::StoreArgs),
}

async fn interrupted() {
    if tokio::signal::ctrl_c().await.is_err() {
        // Without the handler the default action of the signal ends the process.
        std::future::pending::<()>().await;
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let Cli { version, mode } = Cli::parse();
    match run(version, mode).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            emit("error", serde_json::json!({ "error": e.to_string() }));
            ExitCode::FAILURE
        }
    }
}

async fn run(version: version::VersionArgs, mode: Mode) -> krishiv_proto::Result<()> {
    version::start(version, matches!(mode, Mode::Worker(_)))?;
    match mode {
        Mode::Coordinator(args) => leader::run(args, interrupted()).await,
        Mode::Worker(args) => worker::run(args, interrupted()).await,
        Mode::Submit(args) => submit::run(args).await,
        Mode::Store(args) => store_net::run(args, interrupted()).await,
    }
}
