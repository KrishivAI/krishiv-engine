// SPDX-License-Identifier: Apache-2.0
//! The rules of the state, one test for each group.

use std::sync::Arc;

use krishiv_common::{Principal, PrincipalKind};

use crate::metadata::*;

const ID: QueryId = QueryId([1; 16]);
const OTHER: QueryId = QueryId([2; 16]);

fn member() -> MemberId {
    MemberId {
        node_id: 1,
        process_start: 5,
    }
}

fn payload(name: &str) -> PayloadRef {
    PayloadRef {
        location: name.to_owned(),
        digest: [3; 32],
        length: 4,
    }
}

fn table() -> TableIdentity {
    TableIdentity {
        catalog: "main".to_owned(),
        name: vec!["t".to_owned()],
        id: None,
    }
}

fn failure() -> FailureInfo {
    FailureInfo {
        class: "INTERNAL_ERROR".to_owned(),
        sql_state: "XX000".to_owned(),
        message: "no".to_owned(),
    }
}

fn ana() -> Principal {
    Principal::new("ana", PrincipalKind::User)
}

/// A read of the first operation, as the cluster of [`cluster`] takes it.
fn read() -> Submit {
    Submit {
        session: "s".to_owned(),
        operation: "o".to_owned(),
        principal: ana(),
        agent_token: None,
        payloads: Vec::new(),
        planner: "node-1".to_owned(),
        digest: [1; 32],
        plan: PlanPlace::Stored(payload("plan")),
        settings: payload("settings"),
        functions: None,
        traceparent: None,
        protocol: 1,
        catalog_revision: 0,
        tables: Vec::new(),
        fetch_token: Secret::new([0xAB; 16]),
        group: "g".to_owned(),
        admission_seq: 1,
        admitted: true,
        write: None,
        at: 10,
    }
}

fn write() -> Submit {
    Submit {
        write: Some(WriteTarget {
            write_id: [8; 16],
            table: Some(PinnedTable {
                table: table(),
                version: TableVersion::At(4),
            }),
            partitions: Opaque::default(),
        }),
        ..read()
    }
}

fn sink() -> Submit {
    let mut submit = write();
    if let Some(write) = &mut submit.write {
        write.table = None;
    }
    submit
}

fn submitted(id: QueryId, submit: Submit) -> Record {
    Record::Query {
        id,
        query: NewQuery::Submitted(Arc::new(submit)),
    }
}

fn change(change: QueryChange) -> Record {
    Record::QueryChange { id: ID, change }
}

fn ended(end: End) -> Record {
    change(QueryChange::Ended { end, at: 20 })
}

fn cluster() -> ClusterState {
    let mut state = ClusterState::default();
    for record in [
        Record::TermStart {
            term: 3,
            member: member(),
            binary_version: "0.5.0".to_owned(),
            previous: None,
        },
        Record::ClusterVersion { protocol: 1 },
        Record::ClusterOrigin(ClusterOrigin::CreatedNew {
            cluster: [7; 16],
            incarnation: 1,
        }),
    ] {
        state.apply(&record).unwrap();
    }
    state
}

fn with(submit: Submit) -> ClusterState {
    let mut state = cluster();
    state.apply(&submitted(ID, submit)).unwrap();
    state
}

#[track_caller]
#[expect(
    clippy::needless_pass_by_value,
    reason = "every caller builds the record in the call"
)]
fn takes(state: &mut ClusterState, record: Record) {
    if let Err(e) = state.apply(&record) {
        panic!("{record:?} was refused: {e}");
    }
}

#[track_caller]
#[expect(
    clippy::needless_pass_by_value,
    reason = "every caller builds the record in the call"
)]
fn stale(state: &ClusterState, record: Record) {
    let answer = state.check(&record);
    assert!(matches!(answer, Err(Refusal::Stale(_))), "{answer:?}");
}

#[track_caller]
#[expect(
    clippy::needless_pass_by_value,
    reason = "every caller builds the record in the call"
)]
fn invalid(state: &ClusterState, record: Record) {
    let answer = state.check(&record);
    assert!(matches!(answer, Err(Refusal::Invalid(_))), "{answer:?}");
}

fn query(state: &ClusterState) -> &Query {
    state.query(ID).unwrap()
}

fn winner(map: u32, stage_attempt: u32, attempt: u32) -> MapOutput {
    MapOutput {
        stage: 0,
        map,
        stage_attempt,
        attempt,
        rerun: 0,
        holder: Some(Holder::Worker {
            node: "node-1".to_owned(),
            incarnation: 1,
        }),
        object: None,
        fill: None,
        observed: None,
        observed_lost: false,
    }
}

fn winners(winners: Vec<MapOutput>) -> Record {
    change(QueryChange::Outputs(Outputs {
        winners,
        ..Outputs::default()
    }))
}

fn object(name: &str) -> ObjectPlace {
    ObjectPlace {
        name: name.to_owned(),
        extent: Extent {
            offset: 0,
            length: 1,
        },
        bounds_revision: None,
    }
}

fn rerun(number: u32, stage_attempt: u32, maps: &[u32]) -> Rerun {
    Rerun {
        number,
        stages: vec![StageRerun {
            stage: 0,
            maps: maps.to_vec(),
            stage_attempt,
            other_rows: false,
        }],
        discarded_objects: Vec::new(),
        fills: Vec::new(),
        now_blocking: Vec::new(),
        discarded_bounds: Vec::new(),
    }
}

fn intent(base: i64, sent: &[i64]) -> Record {
    change(QueryChange::Intent(Intent {
        write_id: [8; 16],
        target: IntentTarget::Table(Box::new(TableIntent {
            table: table(),
            base: TableVersion::At(base),
            commit: payload("commit"),
            parts: payload("parts"),
            check: Opaque::default(),
            change: Opaque::default(),
            summary: Opaque::default(),
            sent: sent.iter().map(|v| TableVersion::At(*v)).collect(),
        })),
    }))
}

fn sink_intent() -> Record {
    change(QueryChange::Intent(Intent {
        write_id: [8; 16],
        target: IntentTarget::Opaque {
            connector: "kafka".to_owned(),
            target: "topic".to_owned(),
            semantics: "at-least-once".to_owned(),
        },
    }))
}

fn committed() -> Record {
    change(QueryChange::Outcome(WriteOutcome::Committed {
        version: Some(5),
    }))
}

#[test]
fn a_cluster_begins_with_its_origin_and_terms_only_rise() {
    let empty = ClusterState::default();
    invalid(&empty, submitted(ID, read()));
    let restored = |incarnation| {
        Record::ClusterOrigin(ClusterOrigin::Restored {
            cluster: [7; 16],
            incarnation,
            source: "export".to_owned(),
            position: 9,
            at: 30,
        })
    };
    invalid(&empty, restored(2));
    let mut state = cluster();
    stale(&state, restored(1));
    let start = |term| Record::TermStart {
        term,
        member: member(),
        binary_version: "0.5.0".to_owned(),
        previous: None,
    };
    stale(&state, start(3));
    // Release 0.4 does not say how the term before ended.
    for term in 4..40 {
        takes(&mut state, start(term));
    }
    assert_eq!(state.terms().len(), 20);
    assert_eq!(state.terms()[19].term, 39);
    takes(&mut state, Record::ClusterVersion { protocol: 2 });
    stale(&state, Record::ClusterVersion { protocol: 1 });
}

#[test]
fn a_submit_has_to_fit_the_cluster_as_it_is_now() {
    let mut state = cluster();
    let nobody = Submit {
        principal: Principal::unset(),
        ..read()
    };
    invalid(&state, submitted(ID, nobody));
    let not_stored = Submit {
        plan: PlanPlace::NotStored,
        ..write()
    };
    invalid(&state, submitted(ID, not_stored));

    takes(
        &mut state,
        Record::Catalog {
            revision: 1,
            change: CatalogChange::Put {
                kind: CatalogKind::Grant,
                name: "g".to_owned(),
                definition: Opaque::default(),
            },
        },
    );
    let again = Err(Refusal::PlanAgain {
        protocol: 1,
        catalog_revision: 1,
    });
    assert_eq!(state.check(&submitted(ID, read())), again);
    let now = Submit {
        catalog_revision: 1,
        ..read()
    };
    let other_version = Submit {
        protocol: 2,
        ..now.clone()
    };
    assert_eq!(state.check(&submitted(ID, other_version)), again);
    takes(&mut state, submitted(ID, now.clone()));

    assert_eq!(
        state.check(&submitted(ID, now.clone())),
        Err(Refusal::KnownQuery(ID))
    );
    let same_operation = Submit {
        admission_seq: 2,
        ..now
    };
    assert_eq!(
        state.check(&submitted(OTHER, same_operation.clone())),
        Err(Refusal::OperationTaken(ID))
    );
    // Another user has operations of their own.
    let bob = Submit {
        principal: Principal::new("bob", PrincipalKind::User),
        ..same_operation.clone()
    };
    takes(&mut state, submitted(OTHER, bob));

    // Once the query is forgotten, its operation is free.
    takes(&mut state, ended(End::Finished));
    takes(
        &mut state,
        Record::QueryRemoved {
            id: ID,
            dismissed: false,
        },
    );
    stale(&state, submitted(ID, same_operation.clone()));
    let later = Submit {
        admission_seq: 3,
        ..same_operation
    };
    takes(&mut state, submitted(ID, later));
}

#[test]
fn a_cancel_before_the_submit_stops_only_its_own_principal() {
    let mut state = cluster();
    let cancel = Record::Query {
        id: ID,
        query: NewQuery::CancelledBefore {
            principal: ana(),
            at: 1,
        },
    };
    takes(&mut state, cancel.clone());
    assert_eq!(query(&state).phase(), Phase::Ended);
    assert_eq!(state.check(&cancel), Err(Refusal::KnownQuery(ID)));
    let mut in_a_group = read();
    in_a_group.principal.groups = vec!["staff".to_owned()];
    assert_eq!(
        state.check(&submitted(ID, in_a_group)),
        Err(Refusal::KnownQuery(ID))
    );
    let bob = Submit {
        principal: Principal::new("bob", PrincipalKind::User),
        ..read()
    };
    takes(&mut state, submitted(ID, bob));
    assert_eq!(query(&state).phase(), Phase::Running);
}

#[test]
fn a_queued_query_waits_for_its_slot() {
    let mut state = with(Submit {
        admitted: false,
        plan: PlanPlace::NotStored,
        ..read()
    });
    invalid(&state, winners(vec![winner(0, 0, 0)]));
    // A new leader can take over what waits.
    takes(&mut state, change(QueryChange::TakenOver { takeover: 1 }));
    takes(&mut state, change(QueryChange::Admitted));
    stale(&state, change(QueryChange::Admitted));
    takes(&mut state, change(QueryChange::PlanStored(payload("p"))));
    stale(&state, change(QueryChange::PlanStored(payload("p"))));
    stale(&state, change(QueryChange::TakenOver { takeover: 1 }));
    invalid(&state, change(QueryChange::TakenOver { takeover: 3 }));
}

#[test]
fn a_map_has_one_winner_in_its_own_stage_attempt() {
    let mut state = with(read());
    stale(&state, winners(vec![winner(0, 0, 0), winner(0, 0, 1)]));
    takes(&mut state, winners(vec![winner(0, 0, 0), winner(1, 0, 0)]));
    stale(&state, winners(vec![winner(0, 0, 1)]));
    let nowhere = MapOutput {
        holder: None,
        ..winner(2, 0, 0)
    };
    invalid(&state, winners(vec![nowhere]));
    let large = MapOutput {
        observed: Some(Opaque(vec![0; MapOutput::MAX_OBSERVED + 1].into())),
        ..winner(2, 0, 0)
    };
    invalid(&state, winners(vec![large]));

    takes(&mut state, change(QueryChange::Rerun(rerun(1, 1, &[0]))));
    let stage = &query(&state).stages()[&0];
    assert_eq!((stage.map_attempt(0), stage.map_attempt(1)), (1, 0));
    assert!(!stage.winners.contains_key(&0) && stage.winners.contains_key(&1));
    // A late report of the old stage attempt.
    stale(&state, winners(vec![winner(0, 0, 0)]));
    takes(&mut state, winners(vec![winner(0, 1, 0)]));
}

#[test]
fn a_rerun_moves_a_loss_in_one_step() {
    let mut state = with(read());
    let only_there = MapOutput {
        holder: None,
        object: Some(object("lost")),
        ..winner(0, 0, 0)
    };
    let also_there = MapOutput {
        object: Some(object("lost")),
        ..winner(1, 0, 0)
    };
    takes(&mut state, winners(vec![only_there, also_there]));
    let lost = |maps: &[u32]| {
        let mut rerun = rerun(1, 1, maps);
        rerun.discarded_objects = vec![(0, "lost".to_owned())];
        rerun.stages[0].other_rows = true;
        rerun
    };
    invalid(&state, change(QueryChange::Rerun(lost(&[5]))));
    takes(&mut state, change(QueryChange::Rerun(lost(&[0]))));
    let stage = &query(&state).stages()[&0];
    assert_eq!(stage.winners[&1].object, None);
    assert_eq!((stage.attempt, stage.content, stage.reruns), (1, 1, 1));
    assert_eq!(stage.last_rerun.as_deref(), Some(&lost(&[0])));

    stale(&state, change(QueryChange::Rerun(lost(&[0]))));
    invalid(&state, change(QueryChange::Rerun(rerun(3, 2, &[0]))));
    stale(&state, change(QueryChange::Rerun(rerun(2, 1, &[0]))));
    // The rows stay the same, so the content does too.
    takes(&mut state, change(QueryChange::Rerun(rerun(2, 2, &[1]))));
    assert_eq!(query(&state).stages()[&0].content, 1);
}

#[test]
fn a_copy_counts_only_for_the_winner() {
    let mut state = with(read());
    takes(&mut state, winners(vec![winner(0, 0, 7)]));
    let copy = |attempt| {
        change(QueryChange::Outputs(Outputs {
            published: vec![Published {
                stage: 0,
                map: 0,
                stage_attempt: 0,
                attempt,
                object: object("a"),
            }],
            ..Outputs::default()
        }))
    };
    stale(&state, copy(8));
    takes(&mut state, copy(7));
    assert_eq!(
        query(&state).stages()[&0].winners[&0].object,
        Some(object("a"))
    );
}

#[test]
fn usage_is_counted_once_and_a_late_report_is_said() {
    let mut state = with(read());
    let report = |attempt, finished: &[u32]| {
        change(QueryChange::Outputs(Outputs {
            usage: vec![AttemptUsage {
                stage: 0,
                partition: 0,
                stage_attempt: 0,
                attempt,
                usage: Usage {
                    cpu_ms: 10,
                    peak_memory_bytes: 5 + u64::from(attempt),
                    ..Usage::default()
                },
            }],
            finished_stages: finished.to_vec(),
            ..Outputs::default()
        }))
    };
    takes(&mut state, report(0, &[]));
    stale(&state, report(0, &[]));
    takes(&mut state, report(1, &[0]));
    let (usage, incomplete) = query(&state).usage();
    assert_eq!((usage.cpu_ms, usage.peak_memory_bytes), (20, 6));
    assert!(!incomplete);
    takes(&mut state, report(0, &[]));
    assert_eq!(query(&state).usage(), (usage, true));
    takes(&mut state, ended(End::Finished));
    assert_eq!(query(&state).usage(), (usage, true));
}

#[test]
fn an_end_drops_what_only_a_running_query_needs() {
    let mut state = with(read());
    let fill = FillToken {
        cache: CacheId {
            process_start: 1,
            counter: 1,
        },
        fill: FillId {
            query: ID,
            term: 3,
            counter: 1,
        },
        token: Secret::new([4; 16]),
    };
    takes(&mut state, change(QueryChange::FillTokens(vec![fill])));
    stale(&state, change(QueryChange::FillTokens(vec![fill])));
    takes(
        &mut state,
        change(QueryChange::CacheMoves(vec![(fill.cache, fill.fill)])),
    );
    takes(&mut state, winners(vec![winner(0, 0, 0)]));
    assert!(query(&state).fill_token(fill.cache, fill.fill).is_some());
    invalid(&state, ended(End::ClusterRestored));
    invalid(&state, ended(End::OutcomeUnknown(failure())));
    takes(&mut state, ended(End::Cancelled));
    let query = query(&state);
    assert!(query.stages().is_empty() && query.cache_moves().is_empty());
    assert!(query.fill_token(fill.cache, fill.fill).is_none());
    // What still ran was stopped without a report.
    assert!(query.usage().1);
    for late in [
        winners(vec![winner(1, 0, 0)]),
        ended(End::Finished),
        change(QueryChange::TakenOver { takeover: 1 }),
        committed(),
    ] {
        assert_eq!(state.check(&late), Err(Refusal::Ended(ID)));
    }
}

#[test]
fn results_are_released_under_one_ticket() {
    let mut state = with(read());
    let released = |ticket, attempt| {
        change(QueryChange::Released(ReleasedResults {
            ticket: [ticket; 32],
            owner: "ana".to_owned(),
            partitions: vec![ReleasedPartition {
                partition: 0,
                attempt,
                node: "node-1".to_owned(),
                incarnation: 1,
            }],
        }))
    };
    takes(&mut state, released(1, 0));
    takes(&mut state, released(1, 1));
    stale(&state, released(2, 1));
    assert_eq!(query(&state).released().unwrap().partitions[0].attempt, 1);
}

#[test]
fn after_an_intent_only_the_outcome_is_open() {
    let mut state = with(write());
    invalid(&state, committed());
    invalid(&state, sink_intent());
    takes(&mut state, intent(4, &[]));
    for late in [
        winners(vec![winner(0, 0, 0)]),
        change(QueryChange::TakenOver { takeover: 1 }),
        change(QueryChange::Rerun(rerun(1, 1, &[0]))),
        ended(End::Cancelled),
    ] {
        assert_eq!(state.check(&late), Err(Refusal::CommitStarted(ID)));
    }
    invalid(&state, ended(End::Finished));
    // The table moved on: the next commit names the one before.
    invalid(&state, intent(5, &[]));
    takes(&mut state, intent(5, &[4]));
    takes(&mut state, intent(6, &[4, 5]));
    assert_eq!(query(&state).intents(), 3);
    takes(&mut state, committed());
    stale(&state, committed());
    assert_eq!(
        state.check(&intent(7, &[4, 5, 6])),
        Err(Refusal::CommitStarted(ID))
    );
    invalid(&state, ended(End::Failed(failure())));
    invalid(&state, ended(End::OutcomeUnknown(failure())));
    takes(&mut state, ended(End::Finished));

    invalid(&with(read()), intent(4, &[]));
}

#[test]
fn a_sink_that_cannot_be_asked_gets_one_try() {
    let mut state = with(sink());
    takes(&mut state, sink_intent());
    assert_eq!(state.check(&sink_intent()), Err(Refusal::CommitStarted(ID)));
}

#[test]
fn an_unknown_outcome_can_still_be_found() {
    let mut state = with(write());
    takes(&mut state, intent(4, &[]));
    takes(&mut state, ended(End::OutcomeUnknown(failure())));
    takes(&mut state, committed());
    assert_eq!(state.check(&committed()), Err(Refusal::Ended(ID)));
    assert!(query(&state).outcome().is_some());
}

#[test]
fn a_restore_ends_everything_and_keeps_writes_to_look_up() {
    let restore = |incarnation| {
        Record::ClusterOrigin(ClusterOrigin::Restored {
            cluster: [7; 16],
            incarnation,
            source: "export".to_owned(),
            position: 9,
            at: 30,
        })
    };
    let forget = |dismissed| Record::QueryRemoved { id: ID, dismissed };
    let mut state = with(read());
    invalid(&state, forget(true));
    takes(&mut state, restore(2));
    assert_eq!(query(&state).end(), Some(&(End::ClusterRestored, 30)));
    takes(&mut state, forget(false));

    // Without an intent too: it can have been written after the copy.
    for started in [false, true] {
        let mut state = with(write());
        if started {
            takes(&mut state, intent(4, &[]));
        }
        takes(&mut state, restore(2));
        let end = &query(&state).end().unwrap().0;
        assert_eq!(*end, End::OutcomeUnknownAfterRestore);
        assert!(query(&state).lookup_due());
        assert_eq!(state.check(&intent(5, &[4])), Err(Refusal::Ended(ID)));
        invalid(&state, forget(false));
        state.check(&forget(true)).unwrap();
        takes(&mut state, committed());
        takes(&mut state, forget(false));
    }

    let mut state = with(write());
    takes(&mut state, intent(4, &[]));
    takes(&mut state, ended(End::OutcomeUnknown(failure())));
    state.check(&forget(false)).unwrap();
    takes(&mut state, restore(2));
    assert!(query(&state).lookup_due());

    // An outcome in the copy is a fact.
    let mut state = with(write());
    takes(&mut state, intent(4, &[]));
    takes(&mut state, committed());
    takes(&mut state, restore(2));
    assert_eq!(query(&state).end(), Some(&(End::Finished, 30)));
    assert!(!query(&state).lookup_due());
}

#[test]
fn a_revoked_token_cancels_its_queries_and_is_forgotten_when_it_ends() {
    let agent = |seq: u64, token: &str| Submit {
        agent_token: Some(token.to_owned()),
        operation: format!("o{seq}"),
        admission_seq: seq,
        ..write()
    };
    let mut state = with(agent(1, "a"));
    takes(&mut state, submitted(OTHER, agent(2, "b")));
    let revoke = |token: &str, revision, at| Record::TokenRevoked {
        revision,
        token: token.to_owned(),
        expires: 100,
        at,
    };
    let effects = state.apply(&revoke("a", 1, 50)).unwrap();
    assert_eq!(effects, [Effect::Cancel(ID)]);
    stale(&state, revoke("a", 2, 51));
    let new = Submit {
        catalog_revision: 1,
        ..agent(3, "a")
    };
    assert_eq!(
        state.check(&submitted(QueryId([3; 16]), new)),
        Err(Refusal::TokenRevoked)
    );
    // A commit that began goes on.
    takes(
        &mut state,
        Record::QueryChange {
            id: OTHER,
            change: match intent(4, &[]) {
                Record::QueryChange { change, .. } => change,
                _ => unreachable!(),
            },
        },
    );
    let effects = state.apply(&revoke("b", 2, 100)).unwrap();
    assert_eq!(effects, []);
    assert!(!state.is_revoked("a") && state.is_revoked("b"));
}

#[test]
fn a_node_follows_its_wishes_and_never_comes_back() {
    let new = Worker {
        node: "n".to_owned(),
        certificate: Some("cn=n".to_owned()),
        role: NodeRole::Worker,
        wish: Wish::Active,
        wish_revision: 0,
        call: None,
        removed: false,
    };
    let wish = |wish, wish_revision, request: &str| {
        Record::Worker(Worker {
            wish,
            wish_revision,
            call: Some(WishCall {
                request: request.to_owned(),
                answer: Opaque::default(),
            }),
            ..new.clone()
        })
    };
    let mut state = cluster();
    let drain = Wish::Drain { grace_ms: 1 };
    invalid(&state, wish(drain, 1, "a"));
    takes(&mut state, Record::Worker(new.clone()));
    let stranger = Worker {
        certificate: Some("cn=other".to_owned()),
        ..new.clone()
    };
    invalid(&state, Record::Worker(stranger));
    takes(&mut state, wish(drain, 1, "a"));
    invalid(&state, wish(Wish::Active, 1, "a"));
    stale(&state, wish(Wish::Active, 2, "a"));
    takes(&mut state, wish(Wish::Active, 2, "b"));
    takes(&mut state, wish(Wish::Leave { grace_ms: 1 }, 3, "c"));
    invalid(&state, wish(Wish::Active, 4, "d"));
    let mut gone = state.workers()["n"].clone();
    gone.removed = true;
    takes(&mut state, Record::Worker(gone));
    stale(&state, Record::Worker(new));
}

#[test]
fn numbers_of_the_catalog_the_keys_and_the_notices_go_up_by_one() {
    let mut state = cluster();
    let catalog = |revision, change| Record::Catalog { revision, change };
    let name = || "f".to_owned();
    let kind = CatalogKind::Function;
    stale(
        &state,
        catalog(1, CatalogChange::Remove { kind, name: name() }),
    );
    takes(&mut state, catalog(1, CatalogChange::FunctionsImported));
    stale(&state, catalog(2, CatalogChange::FunctionsImported));
    let put = CatalogChange::Put {
        kind,
        name: name(),
        definition: Opaque::default(),
    };
    stale(&state, catalog(1, put.clone()));
    invalid(&state, catalog(3, put.clone()));
    takes(&mut state, catalog(2, put));
    takes(
        &mut state,
        Record::Resources {
            revision: 3,
            config: Opaque::default(),
        },
    );
    assert_eq!(state.catalog_revision(), 3);

    let key = |number, byte| Record::MacKey {
        number,
        key: Secret::new([byte; 32]),
        at: 1,
    };
    for number in 1..4 {
        takes(&mut state, key(number, number.to_le_bytes()[0]));
    }
    let (new, old) = state.mac_keys();
    assert_eq!((new.unwrap().expose()[0], old.unwrap().expose()[0]), (3, 2));
    stale(&state, key(3, 9));

    let raised = |number| {
        Record::Notice(Notice::Raised {
            number,
            text: "look".to_owned(),
            at: 1,
        })
    };
    let seen = Record::Notice(Notice::Acknowledged {
        number: 1,
        by: "ana".to_owned(),
        at: 2,
    });
    stale(&state, raised(0));
    invalid(&state, seen.clone());
    takes(&mut state, raised(1));
    assert_eq!(state.open_notices().collect::<Vec<_>>(), [(1, "look")]);
    takes(&mut state, seen.clone());
    stale(&state, seen);
    assert_eq!(state.open_notices().count(), 0);
}

#[test]
fn records_on_their_way_count() {
    let mut ledger = Ledger::new(with(write()));
    ledger.propose(intent(4, &[])).unwrap();
    // The cancel meets an intent that is not saved yet.
    assert_eq!(
        ledger.propose(ended(End::Cancelled)),
        Err(Refusal::CommitStarted(ID))
    );
    assert_eq!(query(ledger.saved()).phase(), Phase::Running);
    let sent = ledger.next_batch(BatchId([1; 16])).unwrap().clone();
    ledger.propose(committed()).unwrap();
    // One append at a time, and the same one again.
    assert_eq!(ledger.next_batch(BatchId([2; 16])), None);
    assert_eq!(ledger.in_flight(), Some(&sent));
    ledger.acknowledged().unwrap();
    assert_eq!(query(ledger.saved()).phase(), Phase::Committing);
    assert_eq!(query(ledger.saved()).outcome(), None);
    assert!(ledger.next_batch(BatchId([2; 16])).is_some());
}

#[test]
fn no_secret_is_printed() {
    let mut state = with(read());
    takes(
        &mut state,
        Record::MacKey {
            number: 1,
            key: Secret::new([0xAB; 32]),
            at: 1,
        },
    );
    let text = format!("{state:?} {:?}", submitted(ID, read()));
    assert!(text.contains("Secret(..)"));
    assert!(!text.contains("171") && !text.to_lowercase().contains("abab"));
}
