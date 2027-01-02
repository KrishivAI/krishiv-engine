// SPDX-License-Identifier: Apache-2.0
//! The client process: plans a SQL query, gives it to the leader and prints its rows.

use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use krishiv_common::error::KrishivError;
use krishiv_exec::ExecConfig;
use krishiv_exec::physical::{PhysicalPlan, TaskSpec};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tokio::runtime::Handle;
use tonic::Code;

use crate::events::emit;
use crate::flight::{MapPart, PeerStream, Peers, RowTicket, status_text};
use crate::messages::{Envelope, Kind, Submit, Submitted, WRITES, call};
use crate::session::{Host, HostArgs, text};
use crate::task::encode_task;
use crate::{Result, internal, version};

/// How long the client looks for a leader after it last heard one.
const NO_LEADER: Duration = Duration::from_secs(30);

/// The pause before the next coordinator is asked.
const PAUSE: Duration = Duration::from_millis(250);

/// What a client process is started with.
#[derive(Debug, Clone, clap::Args)]
pub struct SubmitArgs {
    /// Its tables, directory, threads and memory.
    #[command(flatten)]
    pub host: HostArgs,
    /// The file with the SQL text.
    #[arg(long)]
    pub sql: PathBuf,
    /// The coordinators' addresses, `host:port`, with commas between them.
    #[arg(
        long = "leader",
        env = "KRISHIV_PROTO_LEADER",
        value_delimiter = ',',
        required_unless_present = "local"
    )]
    pub leaders: Vec<String>,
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
    /// Commit the rows to this directory, exactly once per `--key`; `--out` then gets the version and the rows in it.
    #[arg(long, conflicts_with = "local")]
    pub into: Option<PathBuf>,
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
    let rows = match &args.shared {
        Some(shared) if !args.local => remote(&args, shared, &plan, &config).await?,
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
    let into = match &args.into {
        Some(into) => std::path::absolute(into)
            .map_err(|e| internal(format!("the target {}: {e}", into.display())))?
            .to_str()
            .ok_or_else(|| internal("the target's path is not UTF-8"))?
            .to_owned(),
        None => String::new(),
    };
    let submit = Submit {
        into,
        key,
        location,
        digest: digest.to_vec(),
        settings: encode_task(&TaskSpec::whole(), config)?,
    };
    let rows = follow(&args.leaders, &submit).await;
    // Kept until now: a leader that takes over before the query is recorded reads it again.
    let _ = tokio::fs::remove_file(&path).await;
    rows
}

/// Why a try at one coordinator gave no rows.
enum Missed {
    /// It does not lead, or went away; `heard` when it had taken the query.
    Gone { why: String, heard: bool },
    /// The query itself failed.
    Failed(KrishivError),
}

/// Gives the query to whichever coordinator leads, and again under the same key when that one goes away before the
/// first row.
async fn follow(leaders: &[String], submit: &Submit) -> Result<Vec<arrow_array::RecordBatch>> {
    let peers = Peers::new(Handle::current());
    let mut contact = Instant::now();
    let mut last = "no leader address".to_owned();
    for leader in leaders.iter().cycle() {
        match attempt(&peers, leader, submit).await {
            Ok(rows) => return Ok(rows),
            Err(Missed::Failed(error)) => return Err(error),
            Err(Missed::Gone { why, heard }) => {
                if heard {
                    contact = Instant::now();
                }
                if why != last {
                    emit("leader_gone", json!({ "leader": leader, "error": why }));
                    last = why;
                }
            }
        }
        if contact.elapsed() > NO_LEADER {
            break;
        }
        tokio::time::sleep(PAUSE).await;
    }
    Err(internal(format!("no coordinator took the query: {last}")))
}

async fn attempt(
    peers: &Peers,
    leader: &str,
    submit: &Submit,
) -> std::result::Result<Vec<arrow_array::RecordBatch>, Missed> {
    let channel = peers.channel(leader).map_err(Missed::Failed)?;
    let envelope = || {
        let mut envelope = Envelope::new(Kind::Submit, 0, submit);
        if !submit.into.is_empty() {
            envelope.required_features.push(WRITES.to_owned());
        }
        envelope
    };
    let mut reply = call(channel.clone(), envelope()).await;
    // A client that was upgraded before its cluster speaks the older version from here on.
    if reply.as_ref().is_err_and(version::is_mismatch) && version::active() > 1 {
        let from = version::active();
        version::follow(from - 1);
        if version::active() < from {
            emit(
                "downgraded",
                json!({ "from": from, "to": version::active(), "leader": leader }),
            );
            reply = call(channel.clone(), envelope()).await;
        }
    }
    let reply = reply.map_err(|status| {
        let why = status_text(&status);
        match status.code() {
            Code::InvalidArgument
            | Code::Aborted
            | Code::FailedPrecondition
            | Code::Unimplemented => Missed::Failed(internal(why)),
            _ => Missed::Gone { why, heard: false },
        }
    })?;
    let submitted: Submitted = reply
        .open()
        .map_err(|s| Missed::Failed(internal(status_text(&s))))?;
    emit(
        "submitted",
        json!({ "query": submitted.query, "key": submit.key, "term": reply.term }),
    );
    let ticket = RowTicket {
        query: submitted.query,
        maps: vec![MapPart { map: 0, attempt: 0 }],
        result_key: submit.key.clone(),
        version: version::active(),
        ..RowTicket::default()
    };
    let stream = PeerStream::new(channel, ticket, leader);
    let mut rows = Vec::new();
    loop {
        match stream.next(0).await {
            Ok(Some(batch)) => rows.push(batch),
            Ok(None) => return Ok(rows),
            Err(error) if stream.answered().await => return Err(Missed::Failed(error)),
            // The answer to a write is the same each time.
            Err(error) if rows.is_empty() || !submit.into.is_empty() => {
                return Err(Missed::Gone {
                    why: error.to_string(),
                    heard: true,
                });
            }
            // Some rows are out, and a second run may give them in another order.
            Err(error) => {
                return Err(Missed::Failed(internal(format!(
                    "KRISHIV_RESULT_STREAM_LOST: the leader went away after the first rows: {error}"
                ))));
            }
        }
    }
}
