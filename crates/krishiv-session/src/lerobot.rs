// SPDX-License-Identifier: Apache-2.0
//! `format("lerobot")`: a `LeRobot` dataset (v2.0, v2.1, v3.0) as tables, a Krishiv extension.
//!
//! No scan of its own: after views are expanded, each such read is replaced by a plan over ordinary
//! Parquet and JSON reads of the dataset's files, laid out as `meta/info.json` says. Video is never
//! decoded; a frame carries a reference (file and time range) per camera.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::{ObjectPaths, PathLocator};
use krishiv_io::StoreId;
use krishiv_plan::ReadSource;
use krishiv_plan::analyzer::Privilege;
use krishiv_plan::{Expr, ExprNode, JoinCondition, JoinKind, LogicalPlan, PlanNode};
use serde_json::Value;

use crate::catalog::Expansion;
use crate::functions::{col, format_string, lit, lit_null, struct_};
use crate::session::{LOCAL_STORE, QueryEnv, Session};

/// The `format` name.
const FORMAT: &str = "lerobot";

/// The alias of the frames read inside the rewritten plan.
const FRAMES: &str = "__lerobot_f";
/// The alias of the tasks read.
const TASKS: &str = "__lerobot_t";
/// The alias of the episodes read.
const EPISODES: &str = "__lerobot_e";

/// A dataset read, as the user asked for it.
struct Request {
    /// The dataset root, without a trailing `/`.
    root: String,
    /// `frames` (default), `episodes`, `tasks` or `info`.
    table: Table,
    /// The options that are not ours: store settings, passed on to every read.
    options: BTreeMap<String, OptionValue>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Table {
    Frames,
    Episodes,
    Tasks,
    Info,
}

/// The layout of a dataset, from `meta/info.json`.
struct Info {
    /// Whether the dataset is v3.0 (many episodes per file) rather than v2.x.
    v3: bool,
    chunks_size: i64,
    fps: f64,
    /// The video path template.
    video_path: Option<String>,
    /// The names of the camera features (`dtype` `video`).
    cameras: Vec<String>,
}

fn invalid(message: impl Into<String>) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!("LeRobot dataset: {}", message.into()),
    }
    .into()
}

/// Refuses a LeRobot read in the text of a view whose binding and trust checks analyze that text:
/// they would not describe the plan that runs, which holds the dataset's files instead.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` when one of `queries` holds such a read.
pub(crate) fn refuse_in_views<'a>(
    mut queries: impl Iterator<Item = &'a Arc<LogicalPlan>>,
) -> Result<(), KrishivError> {
    if queries.any(holds_lerobot) {
        return Err(invalid(
            "a read inside a permanent view or a view with a default collation is not supported",
        ));
    }
    Ok(())
}

/// A plan node [`Session::expand_lerobot`] replaced: (old, new).
pub(crate) type Rebuilt = (Arc<LogicalPlan>, Arc<LogicalPlan>);

/// Views are trusted by node identity, so the queries of the views that were rewritten are trusted under their new
/// nodes too: a temporary view keeps hiding what lies below it.
pub(crate) fn follow_rebuilt(expansion: &mut Expansion, rebuilt: &[Rebuilt]) {
    for (old, new) in rebuilt {
        for texts in [&mut expansion.temp_texts, &mut expansion.source_texts] {
            if texts.iter().any(|t| Arc::ptr_eq(t, old)) {
                texts.push(Arc::clone(new));
            }
        }
        let collation = (expansion.temp_collations.iter())
            .find(|(_, t)| Arc::ptr_eq(t, old))
            .map(|(c, _)| *c);
        if let Some(c) = collation {
            expansion.temp_collations.push((c, Arc::clone(new)));
        }
    }
}

/// Whether a plan holds a `format("lerobot")` read, in its relations or in its subqueries.
pub(crate) fn holds_lerobot(plan: &Arc<LogicalPlan>) -> bool {
    let mut found = matches!(&plan.node, PlanNode::Read(ReadSource::Files { format, .. }) if format.eq_ignore_ascii_case(FORMAT));
    plan.for_each_child(&mut |child| found = found || holds_lerobot(child));
    found || !subquery_plans(plan).is_empty()
}

/// The plans of the node's subqueries that hold a `format("lerobot")` read.
fn subquery_plans(plan: &LogicalPlan) -> Vec<Arc<LogicalPlan>> {
    fn walk(e: &Expr, seen: &mut HashSet<*const Expr>, out: &mut Vec<Arc<LogicalPlan>>) {
        if !seen.insert(std::ptr::from_ref(e)) {
            return;
        }
        if let ExprNode::Subquery { plan, .. } = &e.node
            && holds_lerobot(plan)
        {
            out.push(Arc::clone(plan));
        }
        e.for_each_child(&mut |c| walk(c, seen, out));
    }
    let (mut seen, mut out) = (HashSet::new(), Vec::new());
    plan.for_each_expr(&mut |e| walk(e, &mut seen, &mut out));
    out
}

/// `plan` with the subquery plans in its expressions replaced as `new` (old, new) says.
fn replace_subqueries(
    plan: Arc<LogicalPlan>,
    new: &[(Arc<LogicalPlan>, Arc<LogicalPlan>)],
) -> Result<Arc<LogicalPlan>, KrishivError> {
    plan.map_expressions(|e| {
        e.transform_up(&mut |x| match &x.node {
            ExprNode::Subquery { kind, plan } => {
                let found = new.iter().find(|(old, _)| Arc::ptr_eq(old, plan));
                Ok(found.map_or_else(
                    || Arc::clone(&x),
                    |(_, expanded)| {
                        let node = ExprNode::Subquery {
                            kind: kind.clone(),
                            plan: Arc::clone(expanded),
                        };
                        Arc::new(Expr::new(node).with_origin(x.origin))
                    },
                ))
            }
            _ => Ok(x),
        })
    })
}

impl Session {
    /// `plan` with every `format("lerobot")` read replaced by reads of the dataset's files.
    ///
    /// `rebuilt` gets every node replaced, as (old, new).
    ///
    /// # Errors
    /// The dataset is missing, unreadable for this principal, or of a layout not supported.
    pub(crate) async fn expand_lerobot(
        &self,
        plan: &Arc<LogicalPlan>,
        env: &QueryEnv,
        rebuilt: &mut Vec<Rebuilt>,
    ) -> Result<Arc<LogicalPlan>, KrishivError> {
        if !holds_lerobot(plan) {
            return Ok(Arc::clone(plan));
        }
        if let PlanNode::Read(ReadSource::Files {
            format,
            paths,
            options,
            schema,
            time_travel,
            ..
        }) = &plan.node
            && format.eq_ignore_ascii_case(FORMAT)
        {
            if schema.is_some() || time_travel.is_some() {
                return Err(invalid(
                    "a declared schema and time travel are not supported",
                ));
            }
            let request = Request::new(paths, options)?;
            let info = self.lerobot_info(&request, env).await?;
            // `df.col` resolves through the read's plan id, which the replacement keeps.
            let new = Arc::new(request.plan(&info)?.with_origin(plan.origin));
            rebuilt.push((Arc::clone(plan), Arc::clone(&new)));
            return Ok(new);
        }
        let mut children = Vec::new();
        plan.for_each_child(&mut |child| children.push(Arc::clone(child)));
        let mut expanded = Vec::with_capacity(children.len());
        for child in &children {
            expanded.push(Box::pin(self.expand_lerobot(child, env, rebuilt)).await?);
        }
        let mut expanded = expanded.into_iter();
        let out = Arc::clone(plan)
            .map_children(|child| Ok::<_, KrishivError>(expanded.next().unwrap_or(child)))?;
        let mut subqueries = Vec::new();
        for old in subquery_plans(&out) {
            let new = Box::pin(self.expand_lerobot(&old, env, rebuilt)).await?;
            subqueries.push((old, new));
        }
        let out = if subqueries.is_empty() {
            out
        } else {
            replace_subqueries(out, &subqueries)?
        };
        rebuilt.push((Arc::clone(plan), Arc::clone(&out)));
        Ok(out)
    }

    /// Reads and parses `meta/info.json`, after asking the analysis' policy what an ordinary read
    /// asks: the secrets and server-scoped store options before a store is built from them, then
    /// `Select` on the path.
    async fn lerobot_info(&self, request: &Request, env: &QueryEnv) -> Result<Info, KrishivError> {
        let policy = &*env.analysis.policy;
        let secrets = krishiv_plan::analyzer::authorize_secret_refs(
            policy,
            &self.state.principal,
            request.options.values(),
        )
        .await;
        crate::access::audit_read(self, env, secrets)?;
        let keys = request.options.keys().map(String::as_str);
        let scoped = self.check_store_options(policy, &env.config, keys).await;
        crate::access::audit_read(self, env, scoped)?;
        let stores = self.scoped_stores(&env.config);
        let paths = ObjectPaths::new(
            StoreId::new(LOCAL_STORE),
            self.cwd().to_owned(),
            Arc::clone(&self.state.io),
            stores,
        );
        let name = format!("{}/meta/info.json", request.root);
        let located = paths.locate_with_options(&name, &request.options)?;
        let class = krishiv_sql::StatementClass::Read;
        let checked = crate::access::physical(self, located, Privilege::Select, class)?;
        crate::access::authorize_read(self, env, &checked).await?;
        let bytes = env
            .io
            .get_object(&checked.at.store, &checked.at.path)
            .await?
            .ok_or_else(|| invalid(format!("{} does not exist", checked.shown)))?;
        Info::parse(&bytes)
    }
}

impl Request {
    fn new(
        paths: &[OptionValue],
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<Self, KrishivError> {
        let [path] = paths else {
            return Err(invalid("give exactly one dataset path"));
        };
        // The path is written into the video references, so it must hold no credential.
        let root = path
            .as_plain()
            .ok_or_else(|| invalid("a dataset path with credentials in it is not supported"))?
            .trim_end_matches('/')
            .to_owned();
        let mut options = options.clone();
        let table_key = options
            .keys()
            .find(|k| k.eq_ignore_ascii_case("table"))
            .cloned();
        let table = match table_key.and_then(|k| options.remove(&k)) {
            None => Table::Frames,
            Some(value) => match value.as_plain().map(str::to_ascii_lowercase).as_deref() {
                Some("frames") => Table::Frames,
                Some("episodes") => Table::Episodes,
                Some("tasks") => Table::Tasks,
                Some("info") => Table::Info,
                _ => return Err(invalid("`table` must be frames, episodes, tasks or info")),
            },
        };
        options.retain(|k, _| !k.eq_ignore_ascii_case("path"));
        Ok(Self {
            root,
            table,
            options,
        })
    }

    /// A read of `relative` under the root as `format`, with `extra` options.
    fn read(&self, format: &str, relative: &str, extra: &[(&str, &str)]) -> LogicalPlan {
        let mut options = self.options.clone();
        for (k, v) in extra {
            options.insert((*k).to_owned(), OptionValue::from_user(k, *v));
        }
        let path = OptionValue::from_user("path", format!("{}/{relative}", self.root));
        LogicalPlan::new(PlanNode::Read(ReadSource::files(
            format,
            vec![path],
            options,
        )))
    }

    fn info_table(&self) -> LogicalPlan {
        self.read("json", "meta/info.json", &[("multiLine", "true")])
    }

    fn episodes(&self, info: &Info) -> LogicalPlan {
        if info.v3 {
            self.read(
                "parquet",
                "meta/episodes",
                &[("recursiveFileLookup", "true")],
            )
        } else {
            self.read("json", "meta/episodes.jsonl", &[])
        }
    }

    /// The tasks, as `(task_index, task)`.
    fn tasks(&self, info: &Info) -> LogicalPlan {
        if info.v3 {
            // pandas writes `task_index`, then the task text as the frame's index column, whatever
            // that index is named: rename by position.
            LogicalPlan::new(PlanNode::SubqueryAlias {
                input: Arc::new(self.read("parquet", "meta/tasks.parquet", &[])),
                alias: TASKS.to_owned(),
                columns: vec!["task_index".to_owned(), "task".to_owned()],
            })
        } else {
            alias(self.read("json", "meta/tasks.jsonl", &[]), TASKS)
        }
    }

    fn plan(&self, info: &Info) -> Result<LogicalPlan, KrishivError> {
        match self.table {
            Table::Info => Ok(self.info_table()),
            Table::Episodes => Ok(self.episodes(info)),
            Table::Tasks => Ok(self.tasks(info)),
            Table::Frames => self.frames(info),
        }
    }

    /// The frames, with the task text and one reference per camera.
    fn frames(&self, info: &Info) -> Result<LogicalPlan, KrishivError> {
        let data = self.read("parquet", "data", &[("recursiveFileLookup", "true")]);
        let mut plan = join(
            alias(data, FRAMES),
            self.tasks(info),
            &format!("`{FRAMES}`.task_index = `{TASKS}`.task_index"),
        )?;
        let mut exprs = vec![
            expression(&format!("`{FRAMES}`.*"))?,
            expression(&format!("`{TASKS}`.task AS task"))?,
        ];
        if !info.cameras.is_empty() {
            plan = join(
                plan,
                alias(self.episodes(info), EPISODES),
                &format!("`{FRAMES}`.episode_index = `{EPISODES}`.episode_index"),
            )?;
            for camera in &info.cameras {
                exprs.push(self.camera(info, camera)?);
            }
        }
        Ok(LogicalPlan::new(PlanNode::Project {
            input: Arc::new(plan),
            exprs: exprs.into_iter().map(Arc::new).collect(),
        }))
    }

    /// `struct(path, from_timestamp, to_timestamp, timestamp)` of one camera, named after it.
    fn camera(&self, info: &Info, camera: &str) -> Result<Expr, KrishivError> {
        let template = info
            .video_path
            .as_deref()
            .ok_or_else(|| invalid("meta/info.json has camera features but no video_path"))?;
        let episode = |name: &str| col(&format!("`{EPISODES}`.`{name}`"));
        let frame = |name: &str| col(&format!("`{FRAMES}`.`{name}`"));
        let mut format = format!("{}/", self.root.replace('%', "%%"));
        let mut args = Vec::new();
        for piece in template_pieces(template)? {
            match piece {
                Piece::Text(text) => format.push_str(&text.replace('%', "%%")),
                Piece::Field { name, width } => match name {
                    "video_key" => format.push_str(&camera.replace('%', "%%")),
                    _ => {
                        match width {
                            Some(width) => format.push_str(&format!("%0{width}d")),
                            None => format.push_str("%d"),
                        }
                        args.push(match (name, info.v3) {
                            ("chunk_index" | "file_index", true) => {
                                episode(&format!("videos/{camera}/{name}"))
                            }
                            ("episode_index", false) => frame("episode_index"),
                            ("episode_chunk", false) => crate::functions::expr(&format!(
                                "`{FRAMES}`.episode_index DIV {}",
                                info.chunks_size
                            ))?,
                            _ => {
                                return Err(invalid(format!("video_path field {{{name}}}")));
                            }
                        });
                    }
                },
            }
        }
        let (from, to) = if info.v3 {
            (
                episode(&format!("videos/{camera}/from_timestamp")),
                episode(&format!("videos/{camera}/to_timestamp")),
            )
        } else {
            // v2: one file per episode, so it starts at 0 and lasts `length / fps`.
            let to = if info.fps > 0.0 {
                episode("length") / lit(info.fps)
            } else {
                lit_null()
            };
            (lit(0.0_f64), to)
        };
        let reference = struct_([
            format_string(&format, args).alias("path"),
            from.clone().alias("from_timestamp"),
            to.alias("to_timestamp"),
            (frame("timestamp") + from).alias("timestamp"),
        ]);
        Ok(reference.alias(camera).expr)
    }
}

impl Info {
    fn parse(bytes: &[u8]) -> Result<Self, KrishivError> {
        let json: Value = serde_json::from_slice(bytes)
            .map_err(|e| invalid(format!("meta/info.json is not JSON: {e}")))?;
        let version = json["codebase_version"]
            .as_str()
            .ok_or_else(|| invalid("meta/info.json has no codebase_version"))?;
        let v3 = match version.trim_start_matches('v').split('.').next() {
            Some("2") => false,
            Some("3") => true,
            _ => {
                return Err(invalid(format!(
                    "codebase_version {version} is not supported (v2.0, v2.1 and v3.0 are)"
                )));
            }
        };
        if json["storage_format"]
            .as_str()
            .is_some_and(|f| f.eq_ignore_ascii_case("lance"))
        {
            return Err(invalid("storage_format lance is not supported"));
        }
        let mut cameras: Vec<String> = json["features"]
            .as_object()
            .map(|features| {
                features
                    .iter()
                    .filter(|(_, f)| f["dtype"].as_str() == Some("video"))
                    .map(|(name, _)| name.clone())
                    .collect()
            })
            .unwrap_or_default();
        cameras.sort();
        if cameras.iter().any(|c| c.contains('`')) {
            return Err(invalid("a camera name with a backquote is not supported"));
        }
        let chunks_size = json["chunks_size"].as_i64().unwrap_or(1000);
        if chunks_size <= 0 {
            return Err(invalid("chunks_size must be positive"));
        }
        Ok(Self {
            v3,
            chunks_size,
            fps: json["fps"].as_f64().unwrap_or(0.0),
            video_path: json["video_path"].as_str().map(str::to_owned),
            cameras,
        })
    }
}

/// A piece of a Python format string such as `chunk-{chunk_index:03d}`.
#[derive(Debug, PartialEq, Eq)]
enum Piece<'a> {
    Text(&'a str),
    Field {
        name: &'a str,
        /// The width of a `0Nd` format.
        width: Option<u8>,
    },
}

fn template_pieces(template: &str) -> Result<Vec<Piece<'_>>, KrishivError> {
    let bad = || invalid(format!("video_path template {template:?} is not supported"));
    let mut pieces = Vec::new();
    let mut rest = template;
    while let Some((text, after)) = rest.split_once('{') {
        if !text.is_empty() {
            pieces.push(Piece::Text(text));
        }
        let (field, after) = after.split_once('}').ok_or_else(bad)?;
        let (name, width) = match field.split_once(':') {
            None => (field, None),
            Some((name, spec)) => {
                let width = spec
                    .strip_prefix('0')
                    .and_then(|s| s.strip_suffix('d'))
                    .and_then(|s| s.parse::<u8>().ok())
                    .ok_or_else(bad)?;
                (name, Some(width))
            }
        };
        pieces.push(Piece::Field { name, width });
        rest = after;
    }
    if !rest.is_empty() {
        pieces.push(Piece::Text(rest));
    }
    Ok(pieces)
}

fn alias(input: LogicalPlan, alias: &str) -> LogicalPlan {
    LogicalPlan::new(PlanNode::SubqueryAlias {
        input: Arc::new(input),
        alias: alias.to_owned(),
        columns: Vec::new(),
    })
}

fn expression(text: &str) -> Result<Expr, KrishivError> {
    Ok(crate::functions::expr(text)?.expr)
}

fn join(left: LogicalPlan, right: LogicalPlan, on: &str) -> Result<LogicalPlan, KrishivError> {
    Ok(LogicalPlan::new(PlanNode::Join {
        left: Arc::new(left),
        right: Arc::new(right),
        kind: JoinKind::LeftOuter,
        condition: JoinCondition::On(Arc::new(expression(on)?)),
    }))
}

#[cfg(test)]
mod tests {
    use super::{Info, Piece, template_pieces};

    #[test]
    fn templates_split_into_text_and_fields() {
        let pieces = template_pieces("videos/{video_key}/chunk-{chunk_index:03d}.mp4").unwrap();
        assert_eq!(
            pieces,
            vec![
                Piece::Text("videos/"),
                Piece::Field {
                    name: "video_key",
                    width: None
                },
                Piece::Text("/chunk-"),
                Piece::Field {
                    name: "chunk_index",
                    width: Some(3)
                },
                Piece::Text(".mp4"),
            ]
        );
        assert!(template_pieces("{a:>3}").is_err());
        assert!(template_pieces("{a").is_err());
    }

    #[test]
    fn info_reads_the_version_and_cameras() {
        let info = Info::parse(
            br#"{"codebase_version":"v3.0","fps":10,"features":{
                "observation.images.b":{"dtype":"video"},
                "observation.images.a":{"dtype":"video"},
                "action":{"dtype":"float32"}}}"#,
        )
        .unwrap();
        assert!(info.v3);
        assert_eq!(info.chunks_size, 1000);
        assert_eq!(
            info.cameras,
            ["observation.images.a", "observation.images.b"]
        );
        assert!(Info::parse(br#"{"codebase_version":"v4.0"}"#).is_err());
        assert!(Info::parse(br#"{"codebase_version":"v3.0","storage_format":"lance"}"#).is_err());
    }
}
