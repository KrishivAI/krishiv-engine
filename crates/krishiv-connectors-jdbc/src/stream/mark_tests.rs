// SPDX-License-Identifier: Apache-2.0
use super::*;

/// The runs this run took over from, and itself.
struct Runs(&'static [&'static str]);

impl Lineage for Runs {
    fn follows(&self, stored: &str) -> bool {
        self.0.contains(&stored)
    }
}

const RUNS: Runs = Runs(&["run-1", "run-2"]);

fn ours() -> Owner {
    Owner {
        scope: "q".into(),
        sink_id: "sink-0".into(),
        query_id: "query-a".into(),
        target_oid: 7,
        target_name: "public.t".into(),
        writer: "run-2".into(),
        token: None,
    }
}

fn mark(epoch: Option<i64>) -> Mark {
    Mark {
        format: FORMAT,
        query_id: "query-a".into(),
        target_oid: 7,
        epoch,
        writer: Some("run-1".into()),
        token: None,
        made: false,
    }
}

const FRESH: Group = Group {
    epoch: 5,
    committed_through: Some(4),
    recovered: false,
    recovered_has_rows: false,
    staged_for: StagedFor::Here,
};
const RECOVERED: Group = Group {
    recovered: true,
    recovered_has_rows: true,
    ..FRESH
};

fn step(mark: &Mark, group: Group, on_lost: OnLostMark) -> Result<Step, Refusal> {
    decide(mark, &ours(), &RUNS, group, on_lost)
}

#[test]
fn a_group_at_or_below_the_mark_is_done() {
    for epoch in [5, 9] {
        for group in [FRESH, RECOVERED] {
            let step = step(&mark(Some(epoch)), group, OnLostMark::Fail);
            assert_eq!(step, Ok(Step::Done));
        }
    }
}

#[test]
fn only_epochs_above_the_mark_are_applied() {
    for group in [FRESH, RECOVERED] {
        let step = step(&mark(Some(4)), group, OnLostMark::Fail);
        assert_eq!(step, Ok(Step::Apply { above: Some(4) }));
    }
}

#[test]
fn nothing_committed_before_is_not_a_lost_mark() {
    let first = Group {
        committed_through: None,
        ..RECOVERED
    };
    let step = step(&mark(None), first, OnLostMark::Fail);
    assert_eq!(step, Ok(Step::Apply { above: None }));
}

#[test]
fn a_lost_mark_stops_a_recovered_group_unless_the_user_chose() {
    let mut other_table = mark(Some(9));
    other_table.target_oid = 8;
    for (lost, stored) in [
        (mark(None), None),
        (mark(Some(3)), Some(3)),
        (other_table, None),
    ] {
        let fail = step(&lost, RECOVERED, OnLostMark::Fail);
        let expected = 4;
        assert_eq!(fail, Err(Refusal::Lost { stored, expected }));
        let skip = step(&lost, RECOVERED, OnLostMark::Skip);
        assert_eq!(skip, Ok(Step::MarkOnly));
        let commit = step(&lost, RECOVERED, OnLostMark::Commit);
        assert_eq!(commit, Ok(Step::Apply { above: stored }));
    }
}

#[test]
fn rows_of_another_mark_are_never_judged_by_this_one() {
    for through in [None, Some(3), Some(4)] {
        let group = Group {
            staged_for: StagedFor::Elsewhere,
            committed_through: through,
            ..RECOVERED
        };
        for stored in [None, Some(4)] {
            let step = |on_lost| step(&mark(stored), group, on_lost);
            assert_eq!(step(OnLostMark::Skip), Ok(Step::MarkOnly));
            assert_eq!(step(OnLostMark::Fail), Err(Refusal::Unproven));
            let apply = Step::Apply { above: stored };
            assert_eq!(step(OnLostMark::Commit), Ok(apply));
        }
        let done = step(&mark(Some(5)), group, OnLostMark::Skip);
        assert_eq!(done, Ok(Step::Done));
    }
}

/// A group of rows in the older format, up to epoch 3, and newer ones that name this mark.
#[test]
fn a_mark_at_the_older_rows_lets_the_newer_ones_of_the_group_in() {
    let group = Group {
        staged_for: StagedFor::Unsaid(3),
        committed_through: None,
        ..RECOVERED
    };
    for on_lost in [OnLostMark::Fail, OnLostMark::Skip, OnLostMark::Commit] {
        for stored in [3, 4] {
            let above = Some(stored);
            let step = step(&mark(above), group, on_lost);
            assert_eq!(step, Ok(Step::Apply { above }));
        }
    }
    for stored in [None, Some(2)] {
        let step = |on_lost| step(&mark(stored), group, on_lost);
        assert_eq!(step(OnLostMark::Skip), Ok(Step::MarkOnly));
        assert_eq!(step(OnLostMark::Fail), Err(Refusal::Unproven));
    }
    assert!(StagedFor::Here < StagedFor::Unsaid(0));
    assert!(StagedFor::Unsaid(i64::MAX) < StagedFor::Elsewhere);
}

#[test]
fn a_lost_mark_does_not_hold_back_what_was_never_tried() {
    let no_rows = Group {
        recovered_has_rows: false,
        ..RECOVERED
    };
    for group in [FRESH, no_rows] {
        for on_lost in [OnLostMark::Fail, OnLostMark::Skip, OnLostMark::Commit] {
            let step = step(&mark(None), group, on_lost);
            assert_eq!(step, Ok(Step::Apply { above: None }));
        }
    }
}

#[test]
fn a_run_outside_the_lineage_is_refused_before_the_epoch_counts() {
    let mut foreign = mark(Some(9));
    foreign.writer = Some("run-3".into());
    let stored = "run-3".to_owned();
    let step = step(&foreign, FRESH, OnLostMark::Commit);
    assert_eq!(step, Err(Refusal::Writer { stored }));
}

#[test]
fn a_row_of_another_format_is_refused() {
    let mut newer = mark(Some(9));
    newer.format = 2;
    let step = step(&newer, FRESH, OnLostMark::Commit);
    assert_eq!(step, Err(Refusal::Format { found: 2 }));
}

/// Two queries of one scope, in both orders (design §9, test 5).
#[test]
fn a_token_decides_between_two_queries_of_a_scope() {
    let of = |query: &str, writer: &str, token| {
        let mut mark = mark(Some(9));
        mark.query_id = query.into();
        mark.writer = Some(writer.into());
        mark.token = token;
        mark
    };
    let admitted = |mark: &Mark, token| {
        let ours = Owner { token, ..ours() };
        decide(mark, &ours, &RUNS, FRESH, OnLostMark::Fail)
    };
    let refused = |stored| Err(Refusal::Token { stored });
    let theirs = |token| of("query-b", "run-of-b", token);

    let taken_over = Ok(Step::Apply { above: None });
    assert_eq!(admitted(&theirs(Some(1)), Some(2)), taken_over);
    assert_eq!(admitted(&theirs(None), Some(2)), taken_over);
    assert_eq!(admitted(&theirs(Some(2)), Some(2)), refused(2));
    assert_eq!(admitted(&theirs(Some(3)), Some(2)), refused(3));
    assert_eq!(admitted(&theirs(Some(3)), None), refused(3));

    let own = |token| of("query-a", "run-1", token);
    assert_eq!(admitted(&own(Some(2)), Some(2)), Ok(Step::Done));
    assert_eq!(admitted(&own(Some(3)), Some(2)), refused(3));
    // A higher token of the same query does not excuse a run outside its lineage.
    let stored = "run-3".to_owned();
    let foreign = of("query-a", "run-3", Some(1));
    assert_eq!(admitted(&foreign, Some(2)), Err(Refusal::Writer { stored }));
}

#[test]
fn the_ddl_names_every_column() {
    assert_eq!(
        create_text("\"s\".\"m\""),
        "CREATE TABLE IF NOT EXISTS \"s\".\"m\" (scope text NOT NULL, sink_id text NOT NULL, \
         format smallint NOT NULL, query_id uuid NOT NULL, target_oid oid NOT NULL, \
         target_name text NOT NULL, epoch bigint, writer text, token bigint, \
         committed_at timestamp with time zone, PRIMARY KEY (scope, sink_id))"
    );
    assert_eq!(
        grant_text("\"s\".\"m\"", "\"u\""),
        "GRANT SELECT, INSERT, UPDATE ON \"s\".\"m\" TO \"u\""
    );
}

/// The marks that no longer say what this query committed, each with what is there instead.
fn replaced() -> [(Mark, Replaced); 2] {
    let mut theirs = mark(Some(9));
    theirs.query_id = "query-b".into();
    theirs.writer = Some("run-1".into());
    let mut missing = mark(None);
    missing.made = true;
    [
        (theirs, Replaced::By("query-b".into())),
        (missing, Replaced::Missing),
    ]
}

/// The checkpoint may not know that the group was committed, so `committed_through` shows nothing.
#[test]
fn a_replaced_mark_stops_a_recovered_group_unless_the_user_chose() {
    let group = Group {
        committed_through: None,
        ..RECOVERED
    };
    for (mark, found) in replaced() {
        let fail = step(&mark, group, OnLostMark::Fail);
        assert_eq!(fail, Err(Refusal::Replaced { found, epoch: 5 }));
        let skip = step(&mark, group, OnLostMark::Skip);
        assert_eq!(skip, Ok(Step::MarkOnly));
        let apply = Ok(Step::Apply { above: None });
        assert_eq!(step(&mark, group, OnLostMark::Commit), apply);
        let fresh = Group {
            committed_through: None,
            ..FRESH
        };
        assert_eq!(step(&mark, fresh, OnLostMark::Fail), apply);
    }
}

#[test]
fn a_claim_of_a_replaced_mark_answers_for_the_rows_that_wait() {
    let claim = |mark: &Mark, newest, on_lost| {
        let waiting = Waiting {
            newest,
            unsaid: None,
        };
        claim(mark, &ours(), &RUNS, waiting, on_lost)
    };
    let all = [OnLostMark::Fail, OnLostMark::Skip, OnLostMark::Commit];
    for (mark, found) in replaced() {
        let refused = Refusal::Replaced { found, epoch: 5 };
        assert_eq!(claim(&mark, Some(5), OnLostMark::Fail), Err(refused));
        assert_eq!(claim(&mark, Some(5), OnLostMark::Skip), Ok(Some(5)));
        assert_eq!(claim(&mark, Some(5), OnLostMark::Commit), Ok(None));
        for on_lost in all {
            assert_eq!(claim(&mark, None, on_lost), Ok(None));
        }
    }
    for on_lost in all {
        assert_eq!(claim(&mark(None), Some(5), on_lost), Ok(None));
    }
}
