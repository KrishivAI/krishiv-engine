// SPDX-License-Identifier: Apache-2.0
//! Tests of the member classes and decisions of a deploy.

use krishiv_common::error::ErrorClass;

use super::super::record::tests::{ann, name, sample};
use super::super::record::{Fp128, OwnerKind, Sha256, StoredDefinition};
use super::*;

const VIEW: &str = "spark_catalog.sales.daily";
const TABLE: &str = "spark_catalog.sales.raw";

/// Saved state that fits, or does not for the given reason.
struct State(Option<&'static str>);

impl SavedState for State {
    fn check(&self, _member: &Member) -> Result<(), String> {
        self.0.map_or(Ok(()), |reason| Err(reason.to_owned()))
    }
}

/// One deploy: what differs from a plain one by the owner through the API.
struct Case {
    current: PipelineDeployment,
    new: PipelineDeployment,
    surface: StoredSurface,
    on_change: OnChange,
    decisions: BTreeMap<DatasetName, StoredDecision>,
    progress: Progress,
    state: State,
}

impl Case {
    fn new() -> Self {
        let mut current = sample();
        current.deployed_by = ann();
        for member in &mut current.members {
            member.decision = None;
        }
        Self {
            new: current.clone(),
            current,
            surface: StoredSurface::Api,
            on_change: OnChange::Error,
            decisions: BTreeMap::new(),
            progress: Progress {
                refreshed: BTreeSet::from([name(VIEW), name(TABLE)]),
                pending_full: BTreeSet::new(),
            },
            state: State(None),
        }
    }

    fn sdp() -> Self {
        Self {
            surface: StoredSurface::Sdp,
            on_change: OnChange::Spark,
            ..Self::new()
        }
    }

    fn view(&mut self) -> &mut Member {
        &mut self.new.members[0]
    }

    fn table(&mut self) -> &mut Member {
        &mut self.new.members[1]
    }

    fn decide(mut self, member: &str, decision: StoredDecision) -> Self {
        self.decisions.insert(name(member), decision);
        self
    }

    fn run(&mut self) -> Result<Diff, KrishivError> {
        diff(
            Some(&self.current),
            &mut self.new,
            &Rules {
                surface: self.surface,
                on_change: self.on_change,
                decisions: &self.decisions,
                progress: &self.progress,
                state: &self.state,
            },
        )
    }

    /// The outcome for one member.
    fn member(&mut self, ident: &str) -> MemberDiff {
        let diff = self.run().unwrap();
        diff.members
            .into_iter()
            .find(|member| member.name == name(ident))
            .unwrap()
    }

    fn refused(&mut self) -> (ErrorClass, String) {
        let error = self.run().unwrap_err();
        (error.error_class(), error.to_string())
    }
}

fn edit(member: &mut Member) {
    member.def_fp.plan_fp = Fp128([0x77; 16]);
    member.source = Some(StoredDefinition::Sql("SELECT 2 AS a".to_owned()));
}

#[test]
fn deploy_unchanged_is_noop() {
    let diff = Case::new().run().unwrap();
    assert!(diff.no_op);
    assert!(
        diff.members
            .iter()
            .all(|m| m.class == MemberClass::Unchanged && m.effect == Effect::None)
    );
}

#[test]
fn another_owner_or_conf_is_no_noop() {
    let mut case = Case::new();
    case.new.owner.name = "bob".to_owned();
    assert!(!case.run().unwrap().no_op);
    let mut case = Case::new();
    case.new.analysis.conf.clear();
    assert!(!case.run().unwrap().no_op);
}

#[test]
fn a_first_deploy_adds_every_member() {
    let mut case = Case::new();
    let rules = Rules {
        surface: case.surface,
        on_change: OnChange::Error,
        decisions: &case.decisions,
        progress: &Progress::default(),
        state: &case.state,
    };
    let diff = diff(None, &mut case.new, &rules).unwrap();
    assert!(!diff.no_op);
    assert!(
        diff.members
            .iter()
            .all(|m| m.class == MemberClass::Added && m.effect == Effect::Initial)
    );
    // Only the view runs client code.
    assert_eq!(case.new.members[0].code_set_by, Some(ann()));
    assert_eq!(case.new.members[1].code_set_by, None);
}

#[test]
fn deploy_options_only_no_decision() {
    let mut case = Case::new();
    case.view().options.comment = None;
    let view = case.member(VIEW);
    assert_eq!(view.class, MemberClass::OptionsChanged);
    assert_eq!((view.decision, view.effect), (None, Effect::None));
    assert_eq!(case.new.members[0].options.comment, None);
}

#[test]
fn unchanged_member_keeps_stored_source() {
    let mut case = Case::new();
    case.view().source = Some(StoredDefinition::Sql("select 'hunter2' as a".to_owned()));
    case.view().artifacts.clear();
    assert_eq!(case.member(VIEW).class, MemberClass::Unchanged);
    assert_eq!(case.new.members[0].source, case.current.members[0].source);
    assert_eq!(
        case.new.members[0].artifacts,
        case.current.members[0].artifacts
    );
}

#[test]
fn every_undecided_member_is_listed() {
    let mut case = Case::new();
    edit(case.view());
    case.table().def_fp.key_fp = Fp128([1; 16]);
    let (class, message) = case.refused();
    assert_eq!(class, ErrorClass::KrishivPipelineDefinitionChanged);
    assert!(
        message.contains("`spark_catalog`.`sales`.`daily` (definition_changed)"),
        "{message}"
    );
    assert!(
        message.contains("`spark_catalog`.`sales`.`raw` (key_changed)"),
        "{message}"
    );
    assert!(!message.contains("hunter2"), "{message}");
}

#[test]
fn deploy_changed_mv_sdp_default_full_refresh() {
    let mut case = Case::sdp();
    edit(case.view());
    let view = case.member(VIEW);
    assert_eq!(view.class, MemberClass::DefinitionChanged);
    assert_eq!(view.cause, Some(Cause::Edited));
    assert_eq!(view.decision, Some(StoredDecision::FullRefresh));
    assert_eq!(view.effect, Effect::Full);
    assert_eq!(
        case.new.members[0].decision,
        Some(StoredDecision::FullRefresh)
    );
}

#[test]
fn create_or_replace_is_a_full_refresh() {
    let mut case = Case::new();
    case.surface = StoredSurface::Sql;
    case.on_change = OnChange::Replace;
    edit(case.view());
    assert_eq!(case.member(VIEW).effect, Effect::Full);
}

#[test]
fn deploy_keep_mv_changed_refused() {
    let mut case = Case::new().decide(VIEW, StoredDecision::Keep);
    edit(case.view());
    let (class, message) = case.refused();
    assert_eq!(class, ErrorClass::KrishivPipelineKeepStateIncompatible);
    assert!(message.contains("full_refresh"), "{message}");
}

#[test]
fn deploy_keep_flow_stateless_change_ok() {
    let mut case = Case::sdp();
    case.table().def_fp.plan_fp = Fp128([0x77; 16]);
    let table = case.member(TABLE);
    assert_eq!(table.decision, Some(StoredDecision::Keep));
    assert_eq!(table.effect, Effect::Keep);
}

#[test]
fn deploy_keep_flow_stateful_change_refused() {
    let mut case = Case::sdp();
    case.state = State(Some("its aggregate has no saved state"));
    case.table().def_fp.plan_fp = Fp128([0x77; 16]);
    let (class, message) = case.refused();
    assert_eq!(class, ErrorClass::KrishivPipelineKeepStateIncompatible);
    assert!(
        message.contains("its aggregate has no saved state"),
        "{message}"
    );
    assert!(
        message.contains("spark-pipelines run --full-refresh spark_catalog.sales.raw"),
        "{message}"
    );
}

#[test]
fn keep_is_refused_for_a_new_key_or_layout_of_a_flow() {
    let mut case = Case::new().decide(TABLE, StoredDecision::Keep);
    case.table().def_fp.key_fp = Fp128([1; 16]);
    assert!(case.refused().1.contains("PRIMARY KEY"));
    let mut case = Case::new().decide(TABLE, StoredDecision::Keep);
    case.table().clustering_columns.clear();
    assert!(case.refused().1.contains("clustering"));
}

#[test]
fn a_pending_full_refresh_is_not_cancelled_by_keep() {
    let mut case = Case::sdp();
    case.state = State(Some("never asked"));
    case.progress.pending_full.insert(name(TABLE));
    case.table().def_fp.plan_fp = Fp128([0x77; 16]);
    let table = case.member(TABLE);
    assert_eq!(table.decision, Some(StoredDecision::Keep));
    assert_eq!(table.effect, Effect::Full);
}

#[test]
fn a_format_change_is_refused_whatever_else_changed() {
    let mut case = Case::sdp().decide(VIEW, StoredDecision::FullRefresh);
    edit(case.view());
    case.view().format = Some(StoredFormat::Iceberg);
    let (class, message) = case.refused();
    assert_eq!(class, ErrorClass::KrishivPipelineFormatChanged);
    assert!(message.contains("from delta to iceberg"), "{message}");
}

#[test]
fn another_sink_format_is_a_changed_definition() {
    let mut case = Case::new();
    case.current.members[1].sink_format = Some("kafka".to_owned());
    case.new.members[1].sink_format = Some("delta".to_owned());
    let (class, _) = case.refused();
    assert_eq!(class, ErrorClass::KrishivPipelineDefinitionChanged);
}

#[test]
fn a_member_never_refreshed_starts_with_its_first_refresh() {
    let mut case = Case::sdp();
    case.progress.refreshed.clear();
    edit(case.view());
    assert_eq!(case.member(VIEW).effect, Effect::Initial);
}

#[test]
fn a_removed_member_is_listed_without_effect() {
    let mut case = Case::new();
    case.new.members.remove(0);
    let view = case.member(VIEW);
    assert_eq!(view.class, MemberClass::Removed);
    assert_eq!(view.effect, Effect::None);
    assert!(!case.run().unwrap().no_op);
}

#[test]
fn a_changed_temporary_view_needs_no_decision() {
    let mut case = Case::new();
    for deployment in [&mut case.current, &mut case.new] {
        deployment.members[0].kind = StoredKind::TemporaryView;
        deployment.members[0].format = None;
    }
    edit(case.view());
    let view = case.member(VIEW);
    assert_eq!(view.class, MemberClass::DefinitionChanged);
    assert_eq!((view.decision, view.effect), (None, Effect::None));
}

#[test]
fn a_change_without_an_edit_names_its_cause() {
    let mut case = Case::sdp();
    case.view().def_fp.plan_fp = Fp128([0x77; 16]);
    assert_eq!(case.member(VIEW).cause, Some(Cause::AnalyzerChanged));
    let mut case = Case::sdp();
    case.view().def_fp.version = 9;
    assert_eq!(case.member(VIEW).cause, Some(Cause::FingerprintUpgrade));
}

#[test]
fn other_client_code_is_a_changed_definition() {
    let mut case = Case::sdp();
    case.view().client_code[0].sha256 = Sha256([1; 32]);
    let view = case.member(VIEW);
    assert_eq!(view.class, MemberClass::DefinitionChanged);
    assert_eq!(view.cause, Some(Cause::Edited));
}

#[test]
fn the_owner_accepts_the_code_of_another() {
    let bob = OwnerIdentity {
        kind: OwnerKind::User,
        tenant: Some("acme".to_owned()),
        name: "bob".to_owned(),
    };
    let mut case = Case::new();
    case.current.members[0].code_set_by = Some(bob.clone());
    let diff = case.run().unwrap();
    assert!(!diff.no_op);
    assert!(diff.members[0].code_accepted);
    assert_eq!(case.new.members[0].code_set_by, Some(ann()));

    // Someone else's deploy accepts nothing.
    let mut case = Case::new();
    case.current.members[0].code_set_by = Some(ann());
    case.new.deployed_by = bob;
    let diff = case.run().unwrap();
    assert!(diff.no_op);
    assert_eq!(case.new.members[0].code_set_by, Some(ann()));
}
