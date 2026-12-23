// SPDX-License-Identifier: Apache-2.0
//! The prototype cluster's one binary: a leader, a worker or a client.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use krishiv_proto::events::emit;
use krishiv_proto::{leader, submit, worker};

#[derive(Debug, Parser)]
#[command(about = "Prototype of a Krishiv cluster (PRE-5); loopback only, never released")]
struct Cli {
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
}

async fn interrupted() {
    if tokio::signal::ctrl_c().await.is_err() {
        // Without the handler the default action of the signal ends the process.
        std::future::pending::<()>().await;
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let result = match Cli::parse().mode {
        Mode::Coordinator(args) => leader::run(args, interrupted()).await,
        Mode::Worker(args) => worker::run(args, interrupted()).await,
        Mode::Submit(args) => submit::run(args).await,
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            emit("error", serde_json::json!({ "error": e.to_string() }));
            ExitCode::FAILURE
        }
    }
}
