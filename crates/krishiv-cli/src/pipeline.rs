// SPDX-License-Identifier: Apache-2.0
//! `krishiv pipeline`: declarative pipelines from a `spark-pipeline.yml` project, on the embedded engine.
//!
//! Every subcommand calls `Session::pipelines`; nothing here computes a status, checks a right or reads
//! the store. `--json` prints the field names of the Python API.

use std::io::{BufRead, IsTerminal, Write};
use std::path::PathBuf;

use clap::{Args, Subcommand};
use futures::executor::block_on;
use krishiv::Session;
use krishiv::pipeline_graph::{NameScope, PipelineSpec, PipelineStart, RunSelection};
use krishiv::pipelines::{
    DeployPlan, PipelineKey, PipelineRun, PipelineStatus, RunEvent, RunRecord, RunStatus,
};
use krishiv_common::names::{NameRule, quote_if_needed};
use serde_json::{Value, json};

use crate::common::{build_session, key_value};

const IN_MEMORY: &str =
    "the local catalog is in memory: pipelines and their history last as long as this command";

/// Arguments of `krishiv pipeline`.
#[derive(Args, Clone, Debug)]
pub(crate) struct PipelineArgs {
    #[command(subcommand)]
    command: PipelineCommand,
}

#[derive(Subcommand, Clone, Debug)]
enum PipelineCommand {
    /// Update the pipeline of a project: deploy its definitions, then refresh its datasets.
    Run(RunArgs),
    /// List the pipelines you may see.
    List(CommonArgs),
    /// Show one pipeline's state and its last run.
    Show(OneArgs),
    /// List a pipeline's runs, newest first.
    Runs(RunsArgs),
    /// Cancel a pipeline's run and refuse new ones until `resume`.
    Stop(OneArgs),
    /// Refuse new runs until `resume`; a run in progress ends normally.
    Pause(OneArgs),
    /// Allow runs again after `stop` or `pause`.
    Resume(OneArgs),
}

#[derive(Args, Clone, Debug)]
struct CommonArgs {
    /// Print JSON.
    #[arg(long)]
    json: bool,
    /// Session configuration entry; repeatable.
    #[arg(long = "conf", value_name = "KEY=VALUE", value_parser = key_value)]
    conf: Vec<(String, String)>,
}

#[derive(Args, Clone, Debug)]
struct OneArgs {
    /// The pipeline's id, storage location or, when only one pipeline has it, name.
    #[arg(value_name = "PIPELINE")]
    pipeline: String,
    #[command(flatten)]
    common: CommonArgs,
}

#[derive(Args, Clone, Debug)]
struct RunsArgs {
    #[command(flatten)]
    one: OneArgs,
    /// The most runs to show.
    #[arg(long, value_name = "N", default_value_t = 20)]
    limit: usize,
}

#[derive(Args, Clone, Debug)]
struct RunArgs {
    /// The pipeline specification; without it, `spark-pipeline.yml` in this folder or the nearest parent.
    #[arg(long, value_name = "FILE")]
    spec: Option<PathBuf>,
    /// Update only these datasets and the ones that read them.
    #[arg(long, value_name = "A,B", value_delimiter = ',')]
    refresh: Vec<String>,
    /// Empty and recompute these datasets.
    #[arg(long, value_name = "A,B", value_delimiter = ',')]
    full_refresh: Vec<String>,
    /// Empty and recompute every dataset.
    #[arg(long, conflicts_with_all = ["refresh", "full_refresh"])]
    full_refresh_all: bool,
    /// Check everything and print the plan, without writing anything.
    #[arg(short = 'n', long)]
    dry_run: bool,
    /// Allow a full refresh that loses rows a streaming source no longer has.
    #[arg(long)]
    force: bool,
    /// Do not ask before a full refresh.
    #[arg(long)]
    yes: bool,
    #[command(flatten)]
    common: CommonArgs,
}

/// Runs `krishiv pipeline` and returns the exit code.
#[expect(clippy::print_stderr, reason = "CLI binary")]
pub(crate) fn run(args: &PipelineArgs) -> i32 {
    let done = match &args.command {
        PipelineCommand::Run(args) => start(args),
        PipelineCommand::List(args) => list(args),
        PipelineCommand::Show(args) => one(args, Verb::Show),
        PipelineCommand::Runs(args) => runs(args),
        PipelineCommand::Stop(args) => one(args, Verb::Stop),
        PipelineCommand::Pause(args) => one(args, Verb::Pause),
        PipelineCommand::Resume(args) => one(args, Verb::Resume),
    };
    match done {
        Ok(code) => code,
        Err(e) => {
            eprintln!("krishiv pipeline: {e}");
            1
        }
    }
}

fn start(args: &RunArgs) -> Result<i32, String> {
    let file = match &args.spec {
        Some(file) => file.clone(),
        None => PipelineSpec::find(&PathBuf::from(".")).map_err(|e| e.to_string())?,
    };
    let spec = PipelineSpec::load(&file).map_err(|e| e.to_string())?;
    let full = args.full_refresh_all || !args.full_refresh.is_empty();
    if full && !args.dry_run && !args.yes && !confirmed(&spec.name, args)? {
        return Err("cancelled; nothing was changed".to_owned());
    }

    let session = build_session(&args.common.conf, &[])?;
    let (plan, run) = update(&session, spec, args)?;
    if args.common.json {
        let run = run
            .as_ref()
            .map(|r| json!({"run_id": r.run_id, "status": r.status.as_str()}));
        print_json(&json!({"plan": plan.to_json(), "run": run}))?;
    } else {
        print_text(&plan_text(&plan, run.as_ref()))?;
    }
    let failed = run.is_some_and(|r| r.status != RunStatus::Succeeded);
    Ok(i32::from(failed))
}

/// Deploys the definitions of `spec` in `session`, then refreshes what `args` selects.
#[expect(clippy::print_stderr, reason = "CLI binary")]
fn update(
    session: &Session,
    spec: PipelineSpec,
    args: &RunArgs,
) -> Result<(DeployPlan, Option<PipelineRun>), String> {
    let parser = session.parser_options();
    let mut graph = spec.graph(NameScope {
        catalog: session.catalog().current_catalog(),
        database: session.catalog().current_database(),
    });
    for file in spec.files().map_err(|e| e.to_string())? {
        file.register(&mut graph, &parser)
            .map_err(|e| e.to_string())?;
    }
    let selection = RunSelection::new(
        args.full_refresh_all,
        &args.refresh,
        &args.full_refresh,
        graph.scope(),
        &parser,
    )
    .map_err(|e| e.to_string())?;
    let graph = graph.finish().map_err(|e| e.to_string())?;
    let start = PipelineStart::new(&graph, spec.storage.clone(), selection, args.dry_run)
        .map_err(|e| e.to_string())?
        .by_hand()
        .named(Some(spec.name))
        .forced(args.force);

    if !args.dry_run {
        eprintln!("krishiv pipeline: {IN_MEMORY}");
    }
    let mut progress = |event: RunEvent| eprintln!("{}", event.message);
    block_on(start.run(session, &mut progress)).map_err(|e| e.to_string())
}

/// Asks before a full refresh. Without a terminal there is nobody to ask, so `--yes` is required.
#[expect(clippy::print_stderr, reason = "CLI binary")]
fn confirmed(name: &str, args: &RunArgs) -> Result<bool, String> {
    let what = if args.full_refresh_all {
        "every dataset".to_owned()
    } else {
        args.full_refresh.join(", ")
    };
    let stdin = std::io::stdin();
    if !stdin.is_terminal() {
        return Err(format!(
            "a full refresh empties and recomputes {what} of pipeline `{name}`; pass --yes to allow it"
        ));
    }
    eprint!("Empty and recompute {what} of pipeline `{name}`? [y/N] ");
    std::io::stderr().flush().map_err(|e| e.to_string())?;
    let mut answer = String::new();
    stdin
        .lock()
        .read_line(&mut answer)
        .map_err(|e| e.to_string())?;
    Ok(is_yes(&answer))
}

fn is_yes(answer: &str) -> bool {
    matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

#[expect(clippy::print_stderr, reason = "CLI binary")]
fn list(args: &CommonArgs) -> Result<i32, String> {
    let session = build_session(&args.conf, &[])?;
    let text = list_text(&session, args.json)?;
    if text.is_empty() {
        eprintln!("No pipelines ({IN_MEMORY}).");
    }
    print_text(&text)?;
    Ok(0)
}

/// What `list` prints: nothing when there is no pipeline and `json` is off.
fn list_text(session: &Session, json: bool) -> Result<String, String> {
    let found = block_on(session.pipelines().list()).map_err(|e| e.to_string())?;
    if json {
        json_text(&found.iter().map(PipelineStatus::to_json).collect())
    } else if found.is_empty() {
        Ok(String::new())
    } else {
        let mut rows = vec![row(["ID", "NAME", "STATE", "VERSION", "LAST RUN"])];
        rows.extend(found.iter().map(|p| {
            let last = p.last_run.as_ref().map_or("-", |r| r.status.as_str());
            row([
                &p.pipeline_id,
                &p.name,
                p.state.as_str(),
                &p.version.to_string(),
                last,
            ])
        }));
        Ok(aligned(&rows))
    }
}

fn runs(args: &RunsArgs) -> Result<i32, String> {
    let session = build_session(&args.one.common.conf, &[])?;
    print_text(&runs_text(&session, args)?)?;
    Ok(0)
}

fn runs_text(session: &Session, args: &RunsArgs) -> Result<String, String> {
    let key = key_of(session, &args.one.pipeline)?;
    let found = block_on(session.pipelines().runs(&key, args.limit)).map_err(|e| e.to_string())?;
    if args.one.common.json {
        json_text(&found.iter().map(RunRecord::to_json).collect())
    } else {
        let mut rows = vec![row(["RUN", "STATUS", "TRIGGER", "STARTED", "ERROR"])];
        rows.extend(found.iter().map(|r| {
            row([
                &r.run_id,
                r.status.as_str(),
                r.trigger.as_str(),
                &utc(r.started_at),
                r.error_class.as_deref().unwrap_or("-"),
            ])
        }));
        Ok(aligned(&rows))
    }
}

#[derive(Clone, Copy)]
enum Verb {
    Show,
    Stop,
    Pause,
    Resume,
}

fn one(args: &OneArgs, verb: Verb) -> Result<i32, String> {
    let session = build_session(&args.common.conf, &[])?;
    print_text(&one_text(&session, args, verb)?)?;
    Ok(0)
}

fn one_text(session: &Session, args: &OneArgs, verb: Verb) -> Result<String, String> {
    let key = key_of(session, &args.pipeline)?;
    let pipelines = session.pipelines();
    let status = block_on(async {
        match verb {
            Verb::Show => pipelines.status(&key).await,
            Verb::Stop => pipelines.stop(&key).await,
            Verb::Pause => pipelines.pause(&key).await,
            Verb::Resume => pipelines.resume(&key).await,
        }
    })
    .map_err(|e| e.to_string())?;
    if args.common.json {
        json_text(&status.to_json())
    } else {
        Ok(status_text(&status))
    }
}

/// The key of the pipeline a user named. Two pipelines may share a name, so a name counts only when
/// one visible pipeline has it.
fn key_of(session: &Session, given: &str) -> Result<PipelineKey, String> {
    let visible = block_on(session.pipelines().list()).map_err(|e| e.to_string())?;
    let known = visible.iter().map(|p| {
        (
            p.pipeline_id.as_str(),
            p.name.as_str(),
            p.storage.as_deref(),
        )
    });
    pick(known, given)
}

fn pick<'a>(
    known: impl Iterator<Item = (&'a str, &'a str, Option<&'a str>)> + Clone,
    given: &str,
) -> Result<PipelineKey, String> {
    if let Some((id, ..)) = known
        .clone()
        .find(|(id, _, storage)| *id == given || *storage == Some(given))
    {
        return Ok(PipelineKey::Id(id.to_owned()));
    }
    let ids: Vec<&str> = known
        .filter(|(_, name, _)| *name == given)
        .map(|(id, ..)| id)
        .collect();
    match ids.as_slice() {
        [id] => Ok(PipelineKey::Id((*id).to_owned())),
        // The engine's own answer for a pipeline that does not exist or that the caller may not see.
        [] if given.contains('/') => Ok(PipelineKey::Storage(given.to_owned())),
        [] => Ok(PipelineKey::Name(given.to_owned())),
        ids => Err(format!(
            "{} pipelines are named `{given}`; use an id: {}",
            ids.len(),
            ids.join(", ")
        )),
    }
}

fn shown(parts: &[String]) -> String {
    let quoted = parts.iter().map(|p| quote_if_needed(p, NameRule::Spark4));
    quoted.collect::<Vec<_>>().join(".")
}

fn plan_text(plan: &DeployPlan, run: Option<&PipelineRun>) -> String {
    let mut rows = vec![row(["DATASET", "CHANGE", "REFRESH", "NOTE"])];
    for m in &plan.members {
        let mut notes: Vec<&str> = Vec::new();
        if m.downstream {
            notes.push("downstream of the selection");
        }
        notes.extend(m.refresh_reasons.iter().map(String::as_str));
        notes.extend(m.lints.iter().map(String::as_str));
        let note = if notes.is_empty() {
            "-".to_owned()
        } else {
            notes.join("; ")
        };
        rows.push(row([
            &shown(&m.name),
            m.class.as_str(),
            m.effect.as_str(),
            &note,
        ]));
    }
    let mut text = aligned(&rows);
    match run {
        Some(run) => text.push_str(&format!("Run {} {}.\n", run.run_id, run.status.as_str())),
        None => text.push_str("Nothing was written.\n"),
    }
    text
}

fn status_text(status: &PipelineStatus) -> String {
    let mut rows = vec![
        row(["Id", &status.pipeline_id]),
        row(["Name", &status.name]),
        row(["Storage", status.storage.as_deref().unwrap_or("-")]),
        row(["Owner", &status.owner]),
        row(["State", status.state.as_str()]),
        row(["Version", &status.version.to_string()]),
        row(["Datasets", &status.members.to_string()]),
    ];
    if !status.stale_members.is_empty() {
        let stale: Vec<String> = status.stale_members.iter().map(|m| shown(m)).collect();
        rows.push(row(["Stale", &stale.join(", ")]));
    }
    match &status.last_run {
        Some(run) => {
            rows.push(row(["Last run", &run.run_id]));
            rows.push(row(["  Status", run.status.as_str()]));
            rows.push(row(["  Started", &utc(run.started_at)]));
            if let Some(ended) = run.ended_at {
                rows.push(row(["  Ended", &utc(ended)]));
            }
            if let Some(class) = &run.error_class {
                rows.push(row(["  Error", class]));
            }
        }
        None => rows.push(row(["Last run", "-"])),
    }
    aligned(&rows)
}

fn row<const N: usize>(cells: [&str; N]) -> Vec<String> {
    cells.iter().map(|c| (*c).to_owned()).collect()
}

/// Rows as columns two spaces apart, without trailing spaces.
fn aligned(rows: &[Vec<String>]) -> String {
    let columns = rows.iter().map(Vec::len).max().unwrap_or(0);
    let widths: Vec<usize> = (0..columns)
        .map(|i| {
            let cells = rows.iter().filter_map(|r| r.get(i));
            cells.map(|c| c.chars().count()).max().unwrap_or(0)
        })
        .collect();
    let mut text = String::new();
    for row in rows {
        let mut line = String::new();
        for (cell, width) in row.iter().zip(&widths) {
            line.push_str(&format!("{cell:<width$}  "));
        }
        text.push_str(line.trim_end());
        text.push('\n');
    }
    text
}

/// Milliseconds since the Unix epoch as `YYYY-MM-DDTHH:MM:SSZ`.
fn utc(millis: i64) -> String {
    let seconds = millis.div_euclid(1000);
    let (days, rest) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    // Days to a civil date, with years that start on 1 March.
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = (month_from_march + 2) % 12 + 1;
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    let (hour, minute, second) = (rest / 3600, rest / 60 % 60, rest % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn json_text(value: &Value) -> Result<String, String> {
    let text = serde_json::to_string_pretty(value).map_err(|e| e.to_string())?;
    Ok(format!("{text}\n"))
}

fn print_json(value: &Value) -> Result<(), String> {
    print_text(&json_text(value)?)
}

/// Writes to stdout; a reader that closed the pipe (`| head`) is not an error.
fn print_text(text: &str) -> Result<(), String> {
    match std::io::stdout().write_all(text.as_bytes()) {
        Err(e) if e.kind() != std::io::ErrorKind::BrokenPipe => Err(e.to_string()),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KNOWN: [(&str, &str, Option<&str>); 3] = [
        ("p1", "sales", Some("file:///a")),
        ("p2", "sales", Some("file:///b")),
        ("p3", "stock", None),
    ];

    #[test]
    fn a_pipeline_is_found_by_id_storage_or_a_name_only_one_has() {
        let id = |given| pick(KNOWN.into_iter(), given);
        assert!(matches!(id("p2"), Ok(PipelineKey::Id(i)) if i == "p2"));
        assert!(matches!(id("file:///a"), Ok(PipelineKey::Id(i)) if i == "p1"));
        assert!(matches!(id("stock"), Ok(PipelineKey::Id(i)) if i == "p3"));
        assert!(matches!(id("none"), Ok(PipelineKey::Name(n)) if n == "none"));
        assert!(matches!(id("file:///c"), Ok(PipelineKey::Storage(s)) if s == "file:///c"));
        assert_eq!(
            id("sales").unwrap_err(),
            "2 pipelines are named `sales`; use an id: p1, p2"
        );
    }

    #[test]
    fn times_are_utc() {
        assert_eq!(utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(utc(951_782_400_000), "2000-02-29T00:00:00Z");
        assert_eq!(utc(1_798_761_599_999), "2026-12-31T23:59:59Z");
        assert_eq!(utc(-1), "1969-12-31T23:59:59Z");
    }

    #[test]
    fn only_yes_confirms() {
        assert!(is_yes("y\n") && is_yes(" YES "));
        assert!(!is_yes("") && !is_yes("\n") && !is_yes("no") && !is_yes("yeah"));
    }

    #[derive(clap::Parser)]
    struct Cli {
        #[command(flatten)]
        pipeline: PipelineArgs,
    }

    fn command(args: &[&str]) -> PipelineCommand {
        let args = std::iter::once(&"krishiv").chain(args);
        <Cli as clap::Parser>::parse_from(args).pipeline.command
    }

    /// The local catalog lives as long as the process, so only here does one session see a
    /// pipeline that was deployed before.
    #[test]
    fn every_verb_answers_for_a_deployed_pipeline() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("spark-pipeline.yml");
        std::fs::create_dir(dir.path().join("transformations")).unwrap();
        std::fs::write(
            &file,
            format!(
                "name: lines\nstorage: file://{}\nlibraries:\n  - glob:\n      include: transformations/**\n",
                dir.path().join("storage").display()
            ),
        )
        .unwrap();
        std::fs::write(
            dir.path().join("transformations/lines.sql"),
            "CREATE MATERIALIZED VIEW numbers AS SELECT id FROM range(3);\n\
             CREATE MATERIALIZED VIEW total AS SELECT sum(id) AS n FROM numbers;\n",
        )
        .unwrap();
        let session = build_session(&[], &[]).unwrap();
        assert_eq!(list_text(&session, false).unwrap(), "");

        let PipelineCommand::Run(args) = command(&["run", "--refresh", "numbers"]) else {
            panic!("not `run`");
        };
        let spec = PipelineSpec::load(&file).unwrap();
        let (plan, run) = update(&session, spec, &args).unwrap();
        let run = run.unwrap();
        // Whether a refresh works in the local catalog is not this test's question.
        let ended = run.status.as_str();
        let text = plan_text(&plan, Some(&run));
        assert!(text.contains("downstream of the selection"), "{text}");
        assert!(
            text.ends_with(&format!("Run {} {ended}.\n", run.run_id)),
            "{text}"
        );

        let listed = list_text(&session, false).unwrap();
        assert!(listed.starts_with("ID"), "{listed}");
        assert!(
            listed.contains("lines") && listed.contains(ended),
            "{listed}"
        );
        assert!(list_text(&session, true).unwrap().contains("\"lines\""));

        let PipelineCommand::Runs(args) = command(&["runs", "lines"]) else {
            panic!("not `runs`");
        };
        let history = runs_text(&session, &args).unwrap();
        assert!(history.contains(&run.run_id), "{history}");
        let PipelineCommand::Runs(args) = command(&["runs", "lines", "--json"]) else {
            panic!("not `runs`");
        };
        assert!(runs_text(&session, &args).unwrap().contains(&run.run_id));

        let PipelineCommand::Show(args) = command(&["show", "lines"]) else {
            panic!("not `show`");
        };
        for (verb, state) in [
            (Verb::Show, "active"),
            (Verb::Pause, "paused"),
            (Verb::Resume, "active"),
            (Verb::Stop, "stopped"),
        ] {
            let status = one_text(&session, &args, verb).unwrap();
            let line = status.lines().find(|l| l.starts_with("State")).unwrap();
            assert!(line.ends_with(state), "{status}");
            assert!(status.contains(&run.run_id), "{status}");
            assert!(status.contains("Ended"), "{status}");
        }
        let PipelineCommand::Show(args) = command(&["show", "lines", "--json"]) else {
            panic!("not `show`");
        };
        let status = one_text(&session, &args, Verb::Show).unwrap();
        assert!(status.contains("\"lines\""), "{status}");
    }

    #[test]
    fn columns_line_up() {
        let text = aligned(&[row(["A", "B"]), row(["long", "x"])]);
        assert_eq!(text, "A     B\nlong  x\n");
    }
}
