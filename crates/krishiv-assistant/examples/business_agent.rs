// SPDX-License-Identifier: Apache-2.0
//! Asks the Business agent one question about a small shop, with a model of your own account.
//!
//! ```text
//! ANTHROPIC_API_KEY=... cargo run -p krishiv-assistant --example business_agent -- <model> "What was revenue on 2 January?"
//! ```
//!
//! The question, the names and types of the tables, and the rows of each result go to the provider,
//! which charges your account.

#![expect(
    clippy::print_stdout,
    reason = "a command-line example prints its answer"
)]

use std::error::Error;

use krishiv_assistant::{BusinessAgent, BusinessOutcome};
use krishiv_session::{EngineRuntime, Session};
use sarathi::agent::anthropic::AnthropicCaller;
use sarathi::provider::{Chain, Client, Slot, Target};

const SHOP: &str = include_str!("../tests/evaluation/shop.sql");

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let (Some(model), Some(question)) = (args.next(), args.next()) else {
        return Err("usage: business_agent <model> <question>".into());
    };
    let key = std::env::var("ANTHROPIC_API_KEY").map_err(|_| "ANTHROPIC_API_KEY is not set")?;

    let warehouse = tempfile::tempdir()?;
    let runtime = EngineRuntime::builder()
        .config(
            "spark.sql.warehouse.dir",
            warehouse.path().to_string_lossy(),
        )
        .build()?;
    let session = Session::builder().runtime(runtime).build()?;
    for sql in SHOP.split(";\n").filter(|sql| !sql.trim().is_empty()) {
        session.sql(sql).await?.collect().await?;
    }

    let slot = Slot::new("anthropic", Client::new(Target::anthropic(key))?, model);
    let caller =
        AnthropicCaller::new(Chain::new(vec![slot])?, 4096).map_err(|e| format!("{e:?}"))?;
    // The agent finds the metric view `sales` by itself. It may read these tables too, and no other:
    // `salaries` stays closed.
    let mut agent = BusinessAgent::builder(&session, caller)
        .table("customers")
        .table("orders")
        .start()
        .await?;

    let answer = agent.ask(&question).await?;
    println!("{}", answer.text);
    if answer.outcome != BusinessOutcome::Answered {
        println!("({:?})", answer.outcome);
    }
    for sql in &answer.queries {
        println!("\n{sql}");
    }
    Ok(())
}
