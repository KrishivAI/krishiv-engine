// SPDX-License-Identifier: Apache-2.0
//! [`Events`]: random records, most of which fit the state.

use std::sync::Arc;

use bytes::Bytes;
use krishiv_common::{Principal, PrincipalKind};

use super::Rng;
use crate::metadata::{
    AttemptUsage, CacheId, CatalogChange, CatalogKind, ClusterOrigin, ClusterState, End, Extent,
    FailureInfo, FillId, FillToken, GroupUse, Holder, Intent, IntentTarget, MapOutput, MemberId,
    NewQuery, NodeRole, Notice, ObjectPlace, Opaque, Outputs, PayloadRef, Phase, PinnedTable,
    PlanPlace, PlanRevision, Published, Query, QueryChange, QueryId, Record, ReleasedPartition,
    ReleasedResults, Rerun, Secret, StageRerun, Submit, TableIdentity, TableIntent, TableVersion,
    Term, TermEnd, Usage, Wish, WishCall, Worker, WriteOutcome, WriteTarget,
};

/// Makes records of every kind for a small cluster: few nodes, tokens and
/// queries, so that the records meet each other. About one in ten breaks a
/// rule, as a late report or a repeated message does.
#[derive(Debug, Clone)]
pub struct Events {
    rng: Rng,
    clock: i64,
}

impl Events {
    /// The generator of `seed`.
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self {
            rng: Rng::new(seed),
            clock: 1_000,
        }
    }

    fn now(&mut self) -> i64 {
        self.clock += i64::from(self.rng.below(50));
        self.clock
    }

    /// What a new leader writes first.
    pub fn begin(&mut self, state: &ClusterState, term: Term, member: MemberId) -> Vec<Record> {
        let mut records = vec![Record::TermStart {
            term,
            member,
            binary_version: "0.5.0".to_owned(),
            previous: (!state.terms().is_empty()).then_some(TermEnd::Lost),
        }];
        if state.origin().is_none() {
            records.push(Record::ClusterVersion { protocol: 1 });
            records.push(Record::ClusterOrigin(ClusterOrigin::CreatedNew {
                cluster: [7; 16],
                incarnation: 1,
            }));
        }
        records
    }

    /// A record that may come next.
    pub fn next(&mut self, state: &ClusterState) -> Record {
        let at = self.now();
        let revision = state.catalog_revision() + 1;
        match self.rng.below(100) {
            0..20 => self.submit(state, at),
            20..80 => match self.pick(state) {
                Some((id, query)) => Record::QueryChange {
                    id,
                    change: self.change(id, query, state, at),
                },
                None => self.submit(state, at),
            },
            80..84 => match self.pick(state) {
                Some((id, _)) => Record::QueryRemoved {
                    id,
                    dismissed: self.rng.chance(30),
                },
                None => self.submit(state, at),
            },
            84..88 => self.worker(state),
            88..91 => Record::Catalog {
                revision,
                change: self.catalog(),
            },
            91 => Record::Resources {
                revision,
                config: self.opaque(),
            },
            92..94 => Record::QuotaUse {
                period_start: at / 500,
                groups: vec![GroupUse {
                    group: "etl".to_owned(),
                    cpu_ms: self.rng.number() % 1_000,
                    scanned_bytes: self.rng.number() % 1_000,
                }],
            },
            94..96 => self.notice(state, at),
            96 => Record::TokenRevoked {
                revision,
                token: format!("token-{}", self.rng.below(5)),
                expires: at + i64::from(self.rng.below(2_000)),
                at,
            },
            97 => Record::MacKey {
                number: u64::from(self.rng.below(3)),
                key: Secret::new([9; 32]),
                at,
            },
            98 => Record::ClusterVersion {
                protocol: state.protocol(),
            },
            _ => Record::ClusterOrigin(ClusterOrigin::Restored {
                cluster: [7; 16],
                incarnation: u64::from(self.rng.below(5)),
                source: "export".to_owned(),
                position: 1,
                at,
            }),
        }
    }

    fn pick<'s>(&mut self, state: &'s ClusterState) -> Option<(QueryId, &'s Query)> {
        // Running ones come first, else most changes would meet an ended one.
        let live: Vec<_> = state
            .queries()
            .iter()
            .filter(|(_, q)| q.phase() != Phase::Ended)
            .collect();
        let all: Vec<_> = if live.is_empty() || self.rng.chance(10) {
            state.queries().iter().collect()
        } else {
            live
        };
        let count = u32::try_from(all.len()).ok()?;
        let which = self.rng.below(count) as usize;
        all.get(which).map(|(id, q)| (**id, *q))
    }

    fn opaque(&mut self) -> Opaque {
        Opaque(Bytes::copy_from_slice(&self.rng.bytes16()))
    }

    fn payload(&mut self) -> PayloadRef {
        PayloadRef {
            location: format!("s3://b/{}", self.rng.below(1_000)),
            digest: [self.rng.below(200).to_le_bytes()[0]; 32],
            length: 10,
        }
    }

    fn table() -> TableIdentity {
        TableIdentity {
            catalog: "main".to_owned(),
            name: vec!["db".to_owned(), "t".to_owned()],
            id: Some("uuid".to_owned()),
        }
    }

    fn submit(&mut self, state: &ClusterState, at: i64) -> Record {
        let id = QueryId([self.rng.below(200).to_le_bytes()[0]; 16]);
        let principal = Principal::new(format!("user-{}", self.rng.below(3)), PrincipalKind::User);
        if self.rng.chance(5) {
            let query = NewQuery::CancelledBefore { principal, at };
            return Record::Query { id, query };
        }
        let write = self.rng.chance(50).then(|| WriteTarget {
            write_id: id.0,
            table: self.rng.chance(80).then(|| PinnedTable {
                table: Self::table(),
                version: TableVersion::At(1),
            }),
            partitions: Opaque::default(),
        });
        let stored = write.is_some() || self.rng.chance(50);
        let query = NewQuery::Submitted(Arc::new(Submit {
            session: format!("session-{}", self.rng.below(3)),
            operation: format!("operation-{}", self.rng.below(200)),
            principal,
            agent_token: self
                .rng
                .chance(40)
                .then(|| format!("token-{}", self.rng.below(5))),
            payloads: Vec::new(),
            planner: "node-1".to_owned(),
            digest: [1; 32],
            plan: if stored {
                PlanPlace::Stored(self.payload())
            } else {
                PlanPlace::NotStored
            },
            settings: self.payload(),
            functions: None,
            traceparent: None,
            protocol: state.protocol(),
            catalog_revision: state.catalog_revision(),
            tables: Vec::new(),
            fetch_token: Secret::new(self.rng.bytes16()),
            group: "etl".to_owned(),
            admission_seq: state.last_admission_seq() + 1,
            admitted: self.rng.chance(60),
            write,
            at,
        }));
        Record::Query { id, query }
    }

    fn worker(&mut self, state: &ClusterState) -> Record {
        let node = format!("node-{}", self.rng.below(5));
        let Some(known) = state.workers().get(&node) else {
            return Record::Worker(Worker {
                node,
                certificate: None,
                role: NodeRole::Worker,
                wish: Wish::Active,
                wish_revision: 0,
                call: None,
                removed: false,
            });
        };
        let mut worker = known.clone();
        if self.rng.chance(10) {
            worker.removed = true;
            return Record::Worker(worker);
        }
        worker.wish_revision += 1;
        worker.wish = match self.rng.below(3) {
            0 => Wish::Active,
            1 => Wish::Drain { grace_ms: 10 },
            _ => Wish::Leave { grace_ms: 10 },
        };
        worker.call = Some(WishCall {
            request: format!("request-{}", self.rng.below(100)),
            answer: self.opaque(),
        });
        Record::Worker(worker)
    }

    fn catalog(&mut self) -> CatalogChange {
        let kind = [
            CatalogKind::Function,
            CatalogKind::Grant,
            CatalogKind::RowFilter,
            CatalogKind::ColumnMask,
        ][self.rng.below(4) as usize];
        let name = format!("name-{}", self.rng.below(3));
        match self.rng.below(10) {
            0 => CatalogChange::FunctionsImported,
            1..4 => CatalogChange::Remove { kind, name },
            _ => CatalogChange::Put {
                kind,
                name,
                definition: self.opaque(),
            },
        }
    }

    fn notice(&mut self, state: &ClusterState, at: i64) -> Record {
        let open = state.open_notices().next().map(|(number, _)| number);
        Record::Notice(match open {
            Some(number) if self.rng.chance(50) => Notice::Acknowledged {
                number,
                by: "ana".to_owned(),
                at,
            },
            _ => Notice::Raised {
                number: state.last_notice() + 1,
                text: "a write needs a person".to_owned(),
                at,
            },
        })
    }

    fn failure() -> FailureInfo {
        FailureInfo {
            class: "INTERNAL_ERROR".to_owned(),
            sql_state: "XX000".to_owned(),
            message: "it failed".to_owned(),
        }
    }

    fn change(&mut self, id: QueryId, query: &Query, state: &ClusterState, at: i64) -> QueryChange {
        if query.phase() == Phase::Queued && self.rng.chance(80) {
            return QueryChange::Admitted;
        }
        if query.phase() != Phase::Running && self.rng.chance(80) {
            return self.commit(query, at);
        }
        match self.rng.below(100) {
            0..45 => QueryChange::Outputs(self.outputs(query)),
            45..60 => QueryChange::Rerun(self.rerun(id, query, state)),
            60..65 => QueryChange::TakenOver {
                takeover: query.takeover() + 1,
            },
            65..72 => QueryChange::PlanRevised(PlanRevision {
                revision: query.plan_revision() + 1,
                fragments: vec![(self.rng.below(4), self.payload())],
                assignments: vec![(self.rng.below(4), self.opaque())],
                range_bounds: vec![(self.rng.below(4), self.payload())],
            }),
            72..76 => QueryChange::PlanStored(self.payload()),
            76..80 => {
                let fill = self.fill(id, state);
                QueryChange::CacheMoves(vec![(fill.cache, fill.fill)])
            }
            80..84 => QueryChange::FillTokens(vec![self.fill(id, state)]),
            84..88 => QueryChange::Released(ReleasedResults {
                ticket: [self.rng.below(2).to_le_bytes()[0]; 32],
                owner: "ana".to_owned(),
                partitions: vec![ReleasedPartition {
                    partition: 0,
                    attempt: self.rng.below(5),
                    node: "node-1".to_owned(),
                    incarnation: 1,
                }],
            }),
            _ => self.commit(query, at),
        }
    }

    fn commit(&mut self, query: &Query, at: i64) -> QueryChange {
        let write = query.submit().and_then(|s| s.write.as_ref());
        let end = match (query.outcome(), write) {
            (Some(WriteOutcome::Committed { .. }), _) => End::Finished,
            (Some(WriteOutcome::Failed(_)), _) => End::Failed(Self::failure()),
            (None, Some(write)) if self.rng.chance(80) => {
                if query.intent().is_some() && self.rng.chance(60) {
                    return QueryChange::Outcome(if self.rng.chance(70) {
                        WriteOutcome::Committed { version: Some(2) }
                    } else {
                        WriteOutcome::Failed(Self::failure())
                    });
                }
                if query.intent().is_none() || self.rng.chance(50) {
                    return QueryChange::Intent(self.intent(query, write));
                }
                End::OutcomeUnknown(Self::failure())
            }
            _ => match self.rng.below(3) {
                0 => End::Finished,
                1 => End::Cancelled,
                _ => End::Failed(Self::failure()),
            },
        };
        QueryChange::Ended { end, at }
    }

    fn intent(&mut self, query: &Query, write: &WriteTarget) -> Intent {
        let target = match &write.table {
            None => IntentTarget::Opaque {
                connector: "kafka".to_owned(),
                target: "topic".to_owned(),
                semantics: "at-least-once".to_owned(),
            },
            Some(table) => {
                let mut sent = Vec::new();
                if let Some(IntentTarget::Table(old)) = query.intent().map(|i| &i.target) {
                    sent.clone_from(&old.sent);
                    sent.push(old.base);
                }
                IntentTarget::Table(Box::new(TableIntent {
                    table: table.table.clone(),
                    base: TableVersion::At(i64::from(query.intents()) + 1),
                    commit: self.payload(),
                    parts: self.payload(),
                    check: self.opaque(),
                    change: self.opaque(),
                    summary: self.opaque(),
                    sent,
                }))
            }
        };
        Intent {
            write_id: write.write_id,
            target,
        }
    }

    fn fill(&mut self, query: QueryId, state: &ClusterState) -> FillToken {
        FillToken {
            cache: CacheId {
                process_start: 1,
                counter: u64::from(self.rng.below(2)),
            },
            fill: FillId {
                query,
                term: state.terms().back().map_or(1, |t| t.term),
                counter: self.rng.below(20),
            },
            token: Secret::new(self.rng.bytes16()),
        }
    }

    fn outputs(&mut self, query: &Query) -> Outputs {
        let mut outputs = Outputs::default();
        for _ in 0..=self.rng.below(3) {
            let (stage, map) = (self.rng.below(4), self.rng.below(8));
            let known = query.stages().get(&stage);
            let stage_attempt = known.map_or(0, |s| s.map_attempt(map));
            let attempt = query.takeover() * 1_024 + self.rng.below(3);
            let object = ObjectPlace {
                name: format!("object-{}", self.rng.below(3)),
                extent: Extent {
                    offset: 0,
                    length: 10,
                },
                bounds_revision: None,
            };
            if let Some(winner) = known.and_then(|s| s.winners.get(&map)) {
                outputs.published.push(Published {
                    stage,
                    map,
                    stage_attempt: winner.stage_attempt,
                    attempt: winner.attempt,
                    object,
                });
            } else {
                let holder = self.rng.chance(70).then(|| Holder::Worker {
                    node: format!("node-{}", self.rng.below(5)),
                    incarnation: 1,
                });
                outputs.winners.push(MapOutput {
                    stage,
                    map,
                    stage_attempt,
                    attempt,
                    rerun: query.rerun(),
                    object: holder.is_none().then_some(object),
                    holder,
                    fill: None,
                    observed: self.rng.chance(20).then(|| self.opaque()),
                    observed_lost: false,
                });
            }
            outputs.usage.push(AttemptUsage {
                stage,
                partition: map,
                stage_attempt,
                attempt,
                usage: Usage {
                    cpu_ms: self.rng.number() % 100,
                    peak_memory_bytes: self.rng.number() % 100,
                    ..Usage::default()
                },
            });
        }
        if self.rng.chance(10) {
            outputs.finished_stages.push(self.rng.below(4));
        }
        outputs
    }

    fn rerun(&mut self, id: QueryId, query: &Query, state: &ClusterState) -> Rerun {
        let stage = self.rng.below(4);
        let known = query.stages().get(&stage);
        let name = format!("object-{}", self.rng.below(3));
        let mut maps: Vec<u32> = known
            .into_iter()
            .flat_map(|s| s.winners.values())
            .filter(|w| w.object.as_ref().is_some_and(|o| o.name == name))
            .map(|w| w.map)
            .collect();
        if maps.is_empty() {
            maps.push(self.rng.below(8));
        }
        Rerun {
            number: query.rerun() + 1,
            stages: vec![StageRerun {
                stage,
                maps,
                stage_attempt: known.map_or(0, |s| s.attempt) + 1,
                other_rows: self.rng.chance(30),
            }],
            discarded_objects: vec![(stage, name)],
            fills: if self.rng.chance(20) {
                vec![self.fill(id, state)]
            } else {
                Vec::new()
            },
            now_blocking: vec![stage],
            discarded_bounds: vec![stage],
        }
    }
}
