// SPDX-License-Identifier: Apache-2.0
//! The client process: plans a SQL query, gives it to the leader and prints its rows.

use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use krishiv_exec::ExecConfig;
use krishiv_exec::physical::{PhysicalPlan, TaskSpec};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tokio::runtime::Handle;

use crate::events::emit;
use crate::flight::{MapPart, PeerStream, Peers, RowTicket, status_text};
use crate::messages::{Envelope, Kind, Submit, Submitted, call};
use crate::session::{Host, HostArgs, text};
use crate::task::encode_task;
use crate::{Result, internal};

/// What a client process is started with.
#[derive(Debug, Clone, clap::Args)]
pub struct SubmitArgs {
    /// Its tables, directory, threads and memory.
    #[command(flatten)]
    pub host: HostArgs,
    /// The file with the SQL text.
    #[arg(long)]
    pub sql: PathBuf,
    /// The leader's address, `host:port`.
    #[arg(long, env = "KRISHIV_PROTO_LEADER", required_unless_present = "local")]
    pub leader: Option<String>,
    /// The directory where the leader reads plans.
    #[arg(long, env = "KRISHIV_PROTO_SHARED", required_unless_present = "local")]
    pub shared: Option<PathBuf>,
    /// Run the query in this process instead.
    #[arg(long)]
    pub local: bool,
    /// The query's name; submitting a name again starts nothing new.
    #[arg(long)]
    pub key: Option<String>,
    /// The execution seed.
    #[arg(long, env = "KRISHIV_PROTO_SEED", default_value_t = 42)]
    pub seed: u64,
    /// Where to write the rows, one line each with tabs between the columns.
    #[arg(long)]
    pub out: PathBuf,
}

/// Runs one query and writes its rows.
///
/// # Errors
/// The query fails, or its files cannot be read or written.
pub async fn run(args: SubmitArgs) -> Result<()> {
    let sql = tokio::fs::read_to_string(&args.sql)
        .await
        .map_err(|e| internal(format!("reading {}: {e}", args.sql.display())))?;
    let host = Host::open(&args.host).await?;
    let plan = host.session.plan(&sql).await?;
    let config = ExecConfig {
        seed: Some(args.seed),
        ..ExecConfig::default()
    };
    let started = Instant::now();
    let rows = match (&args.leader, &args.shared) {
        (Some(leader), Some(shared)) if !args.local => {
            remote(&args, leader, shared, &plan, &config).await?
        }
        _ => host.run(plan, config).await?,
    };
    let seconds = started.elapsed().as_secs_f64();
    let mut lines = text(&rows)?;
    let count = lines.len();
    lines.push(String::new());
    tokio::fs::write(&args.out, lines.join("\n"))
        .await
        .map_err(|e| internal(format!("writing {}: {e}", args.out.display())))?;
    emit("result", json!({ "rows": count, "seconds": seconds }));
    Ok(())
}

async fn remote(
    args: &SubmitArgs,
    leader: &str,
    shared: &std::path::Path,
    plan: &PhysicalPlan,
    config: &ExecConfig,
) -> Result<Vec<arrow_array::RecordBatch>> {
    let bytes = krishiv_plan_codec::encode(plan)
        .map_err(|e| internal(format!("encoding the plan: {e}")))?;
    let digest = Sha256::digest(&bytes);
    let short: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let unique = format!("{short}-{}-{nanos}", std::process::id());
    let location = format!("{unique}.plan");
    let path = shared.join(&location);
    tokio::fs::write(&path, &bytes)
        .await
        .map_err(|e| internal(format!("writing {}: {e}", path.display())))?;
    let key = args.key.clone().unwrap_or(unique);
    let submit = Submit {
        key: key.clone(),
        location,
        digest: digest.to_vec(),
        settings: encode_task(&TaskSpec::whole(), config)?,
    };
    let peers = Peers::new(Handle::current());
    let reply = call(
        peers.channel(leader)?,
        Envelope::new(Kind::Submit, 0, &submit),
    )
    .await;
    // The leader has read the plan by the time it answers.
    let _ = tokio::fs::remove_file(&path).await;
    let reply = reply.map_err(|s| internal(status_text(&s)))?;
    let submitted: Submitted = reply.open().map_err(|s| internal(status_text(&s)))?;
    emit(
        "submitted",
        json!({ "query": submitted.query, "key": key, "term": reply.term }),
    );
    let ticket = RowTicket {
        query: submitted.query,
        maps: vec![MapPart { map: 0, attempt: 0 }],
        result_key: key,
        ..RowTicket::default()
    };
    let stream = PeerStream::new(peers.channel(leader)?, ticket, leader);
    let mut rows = Vec::new();
    while let Some(batch) = stream.next(0).await? {
        rows.push(batch);
    }
    Ok(rows)
}
