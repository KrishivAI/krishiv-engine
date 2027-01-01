// SPDX-License-Identifier: Apache-2.0
//! The record of one successful deploy (design `0.4-M4-pipeline-deploy.md` §3.1) and its codec.
//!
//! A record is immutable. It holds the definitions of the members as they were sent (SQL text or
//! the bytes of a Connect relation), never a plan: every run analyses them again under the owner.
//!
//! The types here are the stored form. They are separate from the request types of
//! [`crate::pipelines`], so that a change of the public surface cannot change the format, and a
//! `Debug` of them writes no definition, option value or configuration value.

use std::collections::BTreeMap;
use std::fmt;

use krishiv_common::error::{KrishivError, KrishivPipelineRecordUnreadable};
use krishiv_plan::PlanFingerprint;
use serde::{Deserialize, Serialize};

use super::{AnalysisInputs, DatasetName, Decision, Definition, Keys, MemberKind, Surface};
use crate::{Principal, PrincipalKind};

/// The version [`PipelineDeployment::encode`] writes. A build reads this one and the one before.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "written once a catalog keeps the record (M4 commit 5)"
    )
)]
pub(crate) const ENTRY_FORMAT_VERSION: u32 = 1;

/// Who owns or deployed a pipeline: the parts of a principal that identify it.
///
/// Groups are left out on purpose. They are resolved when a run starts, so that a record never
/// gives back a membership that was taken away.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OwnerIdentity {
    pub(crate) kind: OwnerKind,
    pub(crate) tenant: Option<String>,
    pub(crate) name: String,
}

/// The kind of an [`OwnerIdentity`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum OwnerKind {
    User,
    Service,
}

impl OwnerIdentity {
    /// The identity of `principal`, or `None` for one that acts for a reader (`definer_for`):
    /// such a principal is never an owner.
    pub(crate) fn of(principal: &Principal) -> Option<Self> {
        if principal.definer_for.is_some() {
            return None;
        }
        Some(Self {
            kind: match principal.kind {
                PrincipalKind::Service => OwnerKind::Service,
                // The kind is an open enum; what is not a service is a person.
                _ => OwnerKind::User,
            },
            tenant: principal.tenant.clone(),
            name: principal.name.clone(),
        })
    }
}

/// Bytes a JSON document writes as lower-case hexadecimal text.
mod hex {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(super) fn text(bytes: &[u8]) -> String {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let digit = |n: u8| char::from(DIGITS[usize::from(n & 15)]);
        bytes
            .iter()
            .flat_map(|b| [digit(b >> 4), digit(*b)])
            .collect()
    }

    /// The bytes of `text`; `None` unless it is what [`text`] writes.
    pub(super) fn bytes(text: &str) -> Option<Vec<u8>> {
        let value = |c: u8| match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            _ => None,
        };
        let (pairs, []) = text.as_bytes().as_chunks::<2>() else {
            return None;
        };
        pairs
            .iter()
            .map(|[high, low]| Some((value(*high)? << 4) | value(*low)?))
            .collect()
    }

    pub(super) fn serialize<S: Serializer>(
        bytes: impl AsRef<[u8]>,
        out: S,
    ) -> Result<S::Ok, S::Error> {
        out.serialize_str(&text(bytes.as_ref()))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>, T: TryFrom<Vec<u8>>>(
        input: D,
    ) -> Result<T, D::Error> {
        // The message never quotes the text: it can be a definition.
        bytes(&String::deserialize(input)?)
            .and_then(|b| T::try_from(b).ok())
            .ok_or_else(|| D::Error::custom("not hexadecimal text of the right length"))
    }
}

/// A 128-bit fingerprint, stored as its 16 big-endian bytes in hexadecimal.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct Fp128(#[serde(with = "hex")] pub(crate) [u8; 16]);

impl From<PlanFingerprint> for Fp128 {
    fn from(fingerprint: PlanFingerprint) -> Self {
        Self(fingerprint.to_bytes())
    }
}

impl fmt::Debug for Fp128 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&hex::text(&self.0))
    }
}

/// A SHA-256 digest of content (an artifact, client code).
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct Sha256(#[serde(with = "hex")] pub(crate) [u8; 32]);

impl fmt::Debug for Sha256 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&hex::text(&self.0))
    }
}

/// What decides whether a member's definition changed (§3.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DefFp {
    /// The version of the walk that made `plan_fp`.
    pub(crate) version: u8,
    pub(crate) plan_fp: Fp128,
    pub(crate) key_fp: Fp128,
}

/// A stored [`Definition`].
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum StoredDefinition {
    Sql(String),
    Connect {
        #[serde(with = "hex")]
        relation: Vec<u8>,
        spark_version: String,
    },
}

impl fmt::Debug for StoredDefinition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Definition::from(self.clone()), f)
    }
}

impl From<Definition> for StoredDefinition {
    fn from(definition: Definition) -> Self {
        match definition {
            Definition::Sql(text) => Self::Sql(text),
            Definition::Connect {
                relation,
                spark_version,
            } => Self::Connect {
                relation,
                spark_version,
            },
        }
    }
}

impl From<StoredDefinition> for Definition {
    fn from(definition: StoredDefinition) -> Self {
        match definition {
            StoredDefinition::Sql(text) => Self::Sql(text),
            StoredDefinition::Connect {
                relation,
                spark_version,
            } => Self::Connect {
                relation,
                spark_version,
            },
        }
    }
}

/// Stored [`AnalysisInputs`].
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredAnalysis {
    pub(crate) default_catalog: Option<String>,
    pub(crate) default_database: Option<String>,
    pub(crate) conf: BTreeMap<String, String>,
}

impl fmt::Debug for StoredAnalysis {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&AnalysisInputs::from(self.clone()), f)
    }
}

impl From<AnalysisInputs> for StoredAnalysis {
    fn from(inputs: AnalysisInputs) -> Self {
        let AnalysisInputs {
            default_catalog,
            default_database,
            conf,
        } = inputs;
        Self {
            default_catalog,
            default_database,
            conf,
        }
    }
}

impl From<StoredAnalysis> for AnalysisInputs {
    fn from(inputs: StoredAnalysis) -> Self {
        let StoredAnalysis {
            default_catalog,
            default_database,
            conf,
        } = inputs;
        Self {
            default_catalog,
            default_database,
            conf,
        }
    }
}

/// A stored [`MemberKind`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StoredKind {
    MaterializedView,
    StreamingTable,
    TemporaryView,
    Sink,
}

impl From<MemberKind> for StoredKind {
    fn from(kind: MemberKind) -> Self {
        match kind {
            MemberKind::MaterializedView => Self::MaterializedView,
            MemberKind::StreamingTable => Self::StreamingTable,
            MemberKind::TemporaryView => Self::TemporaryView,
            MemberKind::Sink => Self::Sink,
        }
    }
}

impl From<StoredKind> for MemberKind {
    fn from(kind: StoredKind) -> Self {
        match kind {
            StoredKind::MaterializedView => Self::MaterializedView,
            StoredKind::StreamingTable => Self::StreamingTable,
            StoredKind::TemporaryView => Self::TemporaryView,
            StoredKind::Sink => Self::Sink,
        }
    }
}

/// A stored [`Surface`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StoredSurface {
    Sdp,
    Api,
    Sql,
}

impl From<Surface> for StoredSurface {
    fn from(surface: Surface) -> Self {
        match surface {
            Surface::Sdp => Self::Sdp,
            Surface::Api => Self::Api,
            Surface::Sql => Self::Sql,
        }
    }
}

/// A stored [`Decision`]. The order is the strength: a full refresh covers a `keep`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StoredDecision {
    Keep,
    FullRefresh,
}

impl From<Decision> for StoredDecision {
    fn from(decision: Decision) -> Self {
        match decision {
            Decision::Keep => Self::Keep,
            Decision::FullRefresh => Self::FullRefresh,
        }
    }
}

impl From<StoredDecision> for Decision {
    fn from(decision: StoredDecision) -> Self {
        match decision {
            StoredDecision::Keep => Self::Keep,
            StoredDecision::FullRefresh => Self::FullRefresh,
        }
    }
}

/// The table format of a member. A deploy never changes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StoredFormat {
    Delta,
    Iceberg,
}

/// One flow of a streaming table or sink.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredFlow {
    pub(crate) name: DatasetName,
    pub(crate) once: bool,
    pub(crate) source: StoredDefinition,
    /// Set when the flow has inputs of its own, in place of the deployment's.
    pub(crate) analysis: Option<StoredAnalysis>,
    pub(crate) def_fp: DefFp,
}

/// One stateful operator of a streaming member, as `keep` compares it with the newest manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OperatorState {
    pub(crate) operator_id: u32,
    pub(crate) schema_fp: Fp128,
}

/// What a deploy may change without a decision.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemberOptions {
    /// The refresh schedule.
    pub(crate) refresh: Option<String>,
    pub(crate) table_properties: BTreeMap<String, String>,
    pub(crate) sink_options: BTreeMap<String, String>,
    pub(crate) comment: Option<String>,
}

impl fmt::Debug for MemberOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            refresh,
            table_properties,
            sink_options,
            comment,
        } = self;
        f.debug_struct("MemberOptions")
            .field("refresh", refresh)
            .field("table_properties", &Keys(table_properties))
            .field("sink_options", &Keys(sink_options))
            .field("comment", comment)
            .finish()
    }
}

/// A session artifact stored with the deployment, by content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ArtifactRef {
    pub(crate) name: String,
    pub(crate) sha256: Sha256,
}

/// Where the client code of a member came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ClientCodeKind {
    /// Sent with the definition.
    Inline,
    /// A function registered in the catalog.
    Persisted,
}

/// One piece of client code (a Python function, say) a member runs.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClientCode {
    pub(crate) kind: ClientCodeKind,
    pub(crate) ident: String,
    pub(crate) sha256: Sha256,
}

/// One dataset of a deployment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Member {
    pub(crate) ident: DatasetName,
    pub(crate) kind: StoredKind,
    /// The query of a member that one query defines; a member with flows has theirs.
    pub(crate) source: Option<StoredDefinition>,
    /// Set when the member has inputs of its own, in place of the deployment's.
    pub(crate) analysis: Option<StoredAnalysis>,
    pub(crate) flows: Vec<StoredFlow>,
    pub(crate) primary_key: Vec<String>,
    /// The declared schema, as the canonical JSON of its type.
    pub(crate) schema: Option<String>,
    pub(crate) partition_columns: Vec<String>,
    pub(crate) clustering_columns: Vec<String>,
    pub(crate) def_fp: DefFp,
    pub(crate) state: Vec<OperatorState>,
    pub(crate) options: MemberOptions,
    /// `None` for a member that is no table.
    pub(crate) format: Option<StoredFormat>,
    /// What a sink writes, in lower case. `None` for every other member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sink_format: Option<String>,
    pub(crate) artifacts: Vec<ArtifactRef>,
    /// Set only in the version that changed the member.
    pub(crate) decision: Option<StoredDecision>,
    /// Whose deploy last set the client code of this member.
    pub(crate) code_set_by: Option<OwnerIdentity>,
    pub(crate) client_code: Vec<ClientCode>,
}

/// Where a member, or one of its flows, is written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredLocation {
    pub(crate) member: DatasetName,
    pub(crate) flow: Option<DatasetName>,
    pub(crate) file: Option<String>,
    pub(crate) line: Option<u32>,
}

/// One version of a pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PipelineDeployment {
    pub(crate) pipeline_id: String,
    /// 1, 2, ... in each pipeline.
    pub(crate) version: u64,
    pub(crate) parent_version: Option<u64>,
    pub(crate) graph_fingerprint: Fp128,
    /// The inputs every member without its own is analysed with.
    pub(crate) analysis: StoredAnalysis,
    pub(crate) members: Vec<Member>,
    pub(crate) owner: OwnerIdentity,
    pub(crate) deployed_by: OwnerIdentity,
    /// Microseconds since the Unix epoch.
    pub(crate) deployed_at: i64,
    pub(crate) surface: StoredSurface,
    pub(crate) engine_version: String,
    pub(crate) source_locations: Vec<StoredLocation>,
    /// The id the client gave the deploy that made this version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) deploy_id: Option<String>,
    /// The request id of the writer whose start made this version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) request_id: Option<String>,
    /// The version the client expected to replace, 0 for none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expected_parent_version: Option<u64>,
}

/// The version of a document, read before the rest of it.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "written once a catalog keeps the record (M4 commit 5)"
    )
)]
#[derive(Deserialize)]
struct Header {
    entry_format_version: u32,
}

/// A document as it is written.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "written once a catalog keeps the record (M4 commit 5)"
    )
)]
#[derive(Serialize)]
struct DocumentOut<'a> {
    entry_format_version: u32,
    deployment: &'a PipelineDeployment,
}

/// A document of version 1.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "written once a catalog keeps the record (M4 commit 5)"
    )
)]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DocumentV1 {
    #[serde(rename = "entry_format_version")]
    _version: u32,
    deployment: PipelineDeployment,
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "written once a catalog keeps the record (M4 commit 5)"
    )
)]
impl PipelineDeployment {
    /// The stored form.
    pub(crate) fn encode(&self) -> Result<Vec<u8>, KrishivError> {
        serde_json::to_vec(&DocumentOut {
            entry_format_version: ENTRY_FORMAT_VERSION,
            deployment: self,
        })
        .map_err(|_| unreadable("it could not be written as JSON".to_owned()))
    }

    /// Reads what [`Self::encode`] of this build or the one before wrote.
    ///
    /// The error names a place in the document, never its content: a definition can hold a
    /// secret.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, KrishivError> {
        let at = |e: &serde_json::Error| {
            unreadable(format!(
                "its document is malformed at line {}, column {}",
                e.line(),
                e.column()
            ))
        };
        let header: Header = serde_json::from_slice(bytes).map_err(|e| at(&e))?;
        match header.entry_format_version {
            1 => {
                let document: DocumentV1 = serde_json::from_slice(bytes).map_err(|e| at(&e))?;
                Ok(document.deployment)
            }
            version => Err(unreadable(format!(
                "its format version is {version}, and this build reads version \
                 {ENTRY_FORMAT_VERSION}"
            ))),
        }
    }
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "written once a catalog keeps the record (M4 commit 5)"
    )
)]
fn unreadable(reason: String) -> KrishivError {
    KrishivPipelineRecordUnreadable { reason }.into()
}

#[cfg(test)]
#[path = "record_tests.rs"]
pub(crate) mod tests;
