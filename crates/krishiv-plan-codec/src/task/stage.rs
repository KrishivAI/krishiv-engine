// SPDX-License-Identifier: Apache-2.0
//! What all tasks of a stage share, and where the inputs of a stage are.

use std::collections::BTreeMap;

use krishiv_common::redact::is_redacted_setting;
use krishiv_exec::ExecConfig;
use krishiv_exec::physical::ExchangeId;
use krishiv_io::FilterId;
use krishiv_types::stream::QueryId;

use super::parts::{
    Digest, OutputMember, WorkerPlace, check_members, read_digest, read_members, read_query,
    require, some, unique, write_members, write_query,
};
use super::secret::Token;
use super::{TaskError, proto, settings};

/// Kind 3: what all tasks of a stage share. It is sent once per worker.
#[derive(Debug, Clone)]
pub struct RunStage {
    /// The query.
    pub query: QueryId,
    /// The tenant that pays for it, or empty.
    pub tenant: String,
    /// The stage.
    pub stage: u32,
    /// 0 for the plan as it was made; raised when it changes before the start.
    pub plan_revision: u32,
    /// The stage's plan, as this crate's `encode` writes it. Never empty.
    pub plan: PlanBytes,
    /// The executor's settings.
    pub settings: ExecConfig,
    /// The user code that the plan names.
    pub udfs: Option<UdfManifest>,
    /// What a worker shows to fetch that code.
    pub fetch_token: Token,
    /// The filters that another stage builds.
    pub filters: Vec<RemoteFilter>,
    /// Up to how many bytes a map output travels in the report.
    pub inline_budget: Option<u64>,
}

/// The bytes of a plan. `Debug` prints their length.
#[derive(Clone, PartialEq, Eq)]
pub struct PlanBytes(pub Vec<u8>);

impl std::fmt::Debug for PlanBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PlanBytes({} bytes)", self.0.len())
    }
}

/// A runtime filter that another stage builds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteFilter {
    /// The filter.
    pub id: FilterId,
    /// The stage that builds it.
    pub build_stage: u32,
    /// The content number of that stage.
    pub content: u64,
}

/// The user code of a query, by digest. The bytes are fetched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdfManifest {
    /// The functions; sorted by name and version, each once.
    pub udfs: Vec<UdfEntry>,
    /// The Python files and archives of the session, if any.
    pub environment: Option<EnvironmentRef>,
    /// Settings of the Python runner. Secrets are refused.
    pub runner_conf: BTreeMap<String, String>,
    /// The time zone of the planning process, never empty.
    pub process_tz: String,
}

/// One function.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdfEntry {
    /// The name in the plan.
    pub name: String,
    /// The version in the plan.
    pub version: u32,
    /// SHA-256 of the code.
    pub digest: Digest,
    /// The size of the code.
    pub size: u64,
}

/// The files that belong to a session's functions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvironmentRef {
    /// SHA-256 over all of them.
    pub digest: Digest,
    /// In the order of the session.
    pub artifacts: Vec<Artifact>,
}

/// What an artifact is used for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ArtifactKind {
    /// A Python file: on the import path.
    PythonFile,
    /// An archive: unpacked.
    Archive,
    /// A plain file.
    File,
}

/// One file of a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Artifact {
    /// What it is used for.
    pub kind: ArtifactKind,
    /// Its name.
    pub name: String,
    /// SHA-256 of its bytes.
    pub digest: Digest,
    /// Its size.
    pub size: u64,
}

/// Kind 200: where the inputs of one exchange of a stage are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageInputs {
    /// The query.
    pub query: QueryId,
    /// The stage that reads.
    pub stage: u32,
    /// The exchange that it reads.
    pub exchange: ExchangeId,
    /// From 1 in each term.
    pub revision: u64,
    /// 0: `locations` is the full list. Otherwise it is the change since this
    /// revision.
    pub base: u64,
    /// The outputs.
    pub locations: Vec<Location>,
    /// The locations that are gone since `base`.
    pub removed: Vec<u32>,
    /// For a broadcast exchange: which rows the build stage made.
    pub content: Option<u64>,
}

/// Where an output lies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocationAt {
    /// On a worker.
    Worker(WorkerPlace),
    /// An object of the exchange's store.
    Object(String),
}

/// One output of one or more map tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Location {
    /// Its name within the stage and exchange.
    pub id: u32,
    /// Where it lies.
    pub at: LocationAt,
    /// Whose rows it has; never empty.
    pub members: Vec<OutputMember>,
    /// For a broadcast exchange: which copy of the content this is.
    pub copy: Option<u32>,
}

pub(super) fn write_stage(run: &RunStage) -> Result<proto::RunStage, TaskError> {
    Ok(proto::RunStage {
        query_id: write_query(run.query),
        tenant: run.tenant.clone(),
        stage: run.stage,
        plan_revision: run.plan_revision,
        plan: run.plan.0.clone(),
        settings: Some(settings::write(&run.settings)?),
        udfs: run.udfs.as_ref().map(write_manifest),
        fetch_token: run.fetch_token.write(),
        filters: run
            .filters
            .iter()
            .map(|f| proto::RemoteFilter {
                id: f.id.0,
                build_stage: f.build_stage,
                content: f.content,
            })
            .collect(),
        inline_budget_bytes: run.inline_budget,
    })
}

fn write_manifest(manifest: &UdfManifest) -> proto::UdfManifest {
    proto::UdfManifest {
        udfs: manifest
            .udfs
            .iter()
            .map(|udf| proto::UdfEntry {
                name: udf.name.clone(),
                version: udf.version,
                digest: udf.digest.to_vec(),
                size: udf.size,
            })
            .collect(),
        environment: manifest
            .environment
            .as_ref()
            .map(|environment| proto::EnvironmentRef {
                digest: environment.digest.to_vec(),
                artifacts: environment
                    .artifacts
                    .iter()
                    .map(|artifact| proto::Artifact {
                        kind: match artifact.kind {
                            ArtifactKind::PythonFile => 1,
                            ArtifactKind::Archive => 2,
                            ArtifactKind::File => 3,
                        },
                        name: artifact.name.clone(),
                        digest: artifact.digest.to_vec(),
                        size: artifact.size,
                    })
                    .collect(),
            }),
        runner_conf: manifest.runner_conf.clone(),
        process_tz: manifest.process_tz.clone(),
    }
}

pub(super) fn check_stage(run: &proto::RunStage) -> Result<(), TaskError> {
    read_query(&run.query_id)?;
    require(!run.plan.is_empty(), "the stage has no plan")?;
    settings::read(some(run.settings.as_ref(), "the settings of the stage")?)?;
    Token::read(&run.fetch_token, "the fetch token")?;
    unique(run.filters.iter().map(|f| f.id), "the filter")?;
    run.udfs.as_ref().map_or(Ok(()), check_manifest)
}

fn check_manifest(manifest: &proto::UdfManifest) -> Result<(), TaskError> {
    for udf in &manifest.udfs {
        require(!udf.name.is_empty(), "a function has no name")?;
        read_digest(&udf.digest, &format!("the function {}", udf.name))?;
    }
    for pair in manifest.udfs.windows(2) {
        let [a, b] = pair else { continue };
        let (first, second) = ((&a.name, a.version), (&b.name, b.version));
        if first == second {
            return Err(TaskError::corrupt(format!(
                "version {} of the function {} is there twice",
                a.version, a.name
            )));
        }
        require(first < second, "the functions are not sorted")?;
    }
    if let Some(environment) = &manifest.environment {
        read_digest(&environment.digest, "the environment")?;
        for artifact in &environment.artifacts {
            artifact_kind(artifact.kind)?;
            require(!artifact.name.is_empty(), "an artifact has no name")?;
            read_digest(&artifact.digest, &format!("the artifact {}", artifact.name))?;
        }
    }
    // The key alone is named: the value may be the secret.
    if let Some((key, _)) = manifest
        .runner_conf
        .iter()
        .find(|(key, value)| is_redacted_setting(key, Some(value)))
    {
        return Err(TaskError::corrupt(format!(
            "the setting {key} of the Python runner holds a secret"
        )));
    }
    require(
        !manifest.process_tz.is_empty(),
        "the time zone of the planning process is absent",
    )
}

fn artifact_kind(kind: u32) -> Result<ArtifactKind, TaskError> {
    match kind {
        1 => Ok(ArtifactKind::PythonFile),
        2 => Ok(ArtifactKind::Archive),
        3 => Ok(ArtifactKind::File),
        _ => Err(TaskError::corrupt(format!(
            "the kind {kind} of an artifact is not known"
        ))),
    }
}

pub(super) fn read_stage(run: proto::RunStage) -> Result<RunStage, TaskError> {
    Ok(RunStage {
        query: read_query(&run.query_id)?,
        tenant: run.tenant,
        stage: run.stage,
        plan_revision: run.plan_revision,
        plan: PlanBytes(run.plan),
        settings: settings::read(&some(run.settings, "the settings of the stage")?)?,
        udfs: run.udfs.map(read_manifest).transpose()?,
        fetch_token: Token::read(&run.fetch_token, "the fetch token")?,
        filters: run
            .filters
            .into_iter()
            .map(|f| RemoteFilter {
                id: FilterId(f.id),
                build_stage: f.build_stage,
                content: f.content,
            })
            .collect(),
        inline_budget: run.inline_budget_bytes,
    })
}

fn read_manifest(manifest: proto::UdfManifest) -> Result<UdfManifest, TaskError> {
    Ok(UdfManifest {
        udfs: manifest
            .udfs
            .into_iter()
            .map(|udf| {
                Ok(UdfEntry {
                    digest: read_digest(&udf.digest, "a function")?,
                    name: udf.name,
                    version: udf.version,
                    size: udf.size,
                })
            })
            .collect::<Result<_, TaskError>>()?,
        environment: manifest
            .environment
            .map(|environment| {
                Ok::<_, TaskError>(EnvironmentRef {
                    digest: read_digest(&environment.digest, "the environment")?,
                    artifacts: environment
                        .artifacts
                        .into_iter()
                        .map(|artifact| {
                            Ok(Artifact {
                                kind: artifact_kind(artifact.kind)?,
                                digest: read_digest(&artifact.digest, "an artifact")?,
                                name: artifact.name,
                                size: artifact.size,
                            })
                        })
                        .collect::<Result<_, TaskError>>()?,
                })
            })
            .transpose()?,
        runner_conf: manifest.runner_conf,
        process_tz: manifest.process_tz,
    })
}

pub(super) fn write_inputs(inputs: &StageInputs) -> proto::StageInputs {
    use proto::location::At;
    proto::StageInputs {
        query_id: write_query(inputs.query),
        stage: inputs.stage,
        exchange: inputs.exchange.0,
        revision: inputs.revision,
        base: inputs.base,
        locations: inputs
            .locations
            .iter()
            .map(|location| proto::Location {
                id: location.id,
                members: write_members(&location.members),
                copy: location.copy,
                at: Some(match &location.at {
                    LocationAt::Worker(place) => At::Worker(place.write()),
                    LocationAt::Object(name) => At::Object(name.clone()),
                }),
            })
            .collect(),
        removed: inputs.removed.clone(),
        content: inputs.content,
    }
}

pub(super) fn check_inputs(inputs: &proto::StageInputs) -> Result<(), TaskError> {
    use proto::location::At;
    read_query(&inputs.query_id)?;
    require(inputs.revision != 0, "the revision of the inputs is 0")?;
    require(
        inputs.base < inputs.revision,
        "the inputs are a change since a later revision",
    )?;
    require(
        inputs.base != 0 || inputs.removed.is_empty(),
        "a full list of inputs removes locations",
    )?;
    let ids = inputs.locations.iter().map(|location| location.id);
    unique(ids.chain(inputs.removed.iter().copied()), "the location")?;
    for location in &inputs.locations {
        check_members(&location.members)?;
        match some(location.at.as_ref(), "the place of an output")? {
            At::Worker(place) => WorkerPlace::check(place)?,
            At::Object(name) => require(!name.is_empty(), "an object has no name")?,
        }
    }
    Ok(())
}

pub(super) fn read_inputs(inputs: proto::StageInputs) -> Result<StageInputs, TaskError> {
    use proto::location::At;
    Ok(StageInputs {
        query: read_query(&inputs.query_id)?,
        stage: inputs.stage,
        exchange: ExchangeId(inputs.exchange),
        revision: inputs.revision,
        base: inputs.base,
        locations: inputs
            .locations
            .into_iter()
            .map(|location| {
                Ok(Location {
                    id: location.id,
                    at: match some(location.at, "the place of an output")? {
                        At::Worker(place) => LocationAt::Worker(WorkerPlace::read(place)),
                        At::Object(name) => LocationAt::Object(name),
                    },
                    members: read_members(location.members),
                    copy: location.copy,
                })
            })
            .collect::<Result<_, TaskError>>()?,
        removed: inputs.removed,
        content: inputs.content,
    })
}
