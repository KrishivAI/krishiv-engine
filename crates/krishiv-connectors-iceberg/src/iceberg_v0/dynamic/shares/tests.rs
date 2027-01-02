// SPDX-License-Identifier: Apache-2.0
//! Tests of the messages between the coordinator and a share. The commits through a share are
//! tested with [`super::super::tables`].

use krishiv_common::error::KrishivStreamDynamicTableFailed;

use super::super::intent::{Floor, Landed};
use super::*;

fn intent(n: u64) -> (IntentId, TableIntent) {
    let id = IntentId {
        group: 7,
        generation: 2,
        n,
    };
    let intent = TableIntent {
        uuid: "u".to_owned(),
        branch: "main".to_owned(),
        base: Some(-5),
        landed_through: Landed::Epoch(3),
        first: 4,
    };
    (id, intent)
}

fn section(epoch: u64) -> Files<String> {
    Files {
        epoch,
        schema_id: 1,
        spec_id: 2,
        rows: 3,
        files: vec!["f".to_owned()],
    }
}

#[test]
fn a_table_keeps_its_share() {
    for committers in [0, 1, 3, 8] {
        for n in 0..100 {
            let uuid = format!("table-{n}");
            let share = share_of(&uuid, committers);
            assert!(share < committers.max(1));
            assert_eq!(share, share_of(&uuid, committers));
        }
    }
    let used: std::collections::BTreeSet<_> =
        (0..100).map(|n| share_of(&format!("t{n}"), 4)).collect();
    assert_eq!(used.len(), 4);
}

#[test]
fn a_request_survives_the_way() {
    let request = Request {
        name: "db.t".to_owned(),
        uuid: "u".to_owned(),
        branch: "main".to_owned(),
        floor: Some(Floor::Group(1)),
        fresh: true,
        on_lost: OnLost::Skip,
        deferred: vec![(
            6,
            Deferred {
                table: "db.t".to_owned(),
                branch: "main".to_owned(),
                at_ms: 9,
                denied: true,
                error: "no".to_owned(),
                sections: vec![section(6)],
            },
        )],
        group: Some((7, vec![section(7)])),
        intent: Some(intent(u64::MAX).into()),
    };
    let read: Request<String> = decode(&encode(&request).unwrap()).unwrap();
    assert_eq!(read, request);
}

#[expect(
    clippy::unwrap_in_result,
    reason = "a test helper: the result is the value under test"
)]
fn sent(
    result: Result<Vec<u64>, Failure<KrishivError>>,
) -> Result<Vec<u64>, Failure<KrishivError>> {
    let bytes = encode(&Reply::new(result, Some(intent(4)))).unwrap();
    let (result, newest) = decode::<Reply>(&bytes).unwrap().into_parts();
    assert_eq!(newest, Some(intent(4)));
    result
}

fn failed() -> KrishivError {
    let error = KrishivError::from(KrishivStreamDynamicTableFailed {
        table_name: "db.t".to_owned(),
        reason: "busy".to_owned(),
    });
    error.with_cause(internal("first".to_owned()).with_cause(internal("second".to_owned())))
}

#[test]
fn a_reply_keeps_the_kind_of_failure_and_the_error() {
    assert!(matches!(sent(Ok(vec![1, 2])), Ok(groups) if groups == [1, 2]));
    let Err(Failure::Passing {
        denied: true,
        error,
    }) = sent(Err(Failure::Passing {
        denied: true,
        error: failed(),
    }))
    else {
        panic!("another kind");
    };
    assert_eq!(error.error_class(), failed().error_class());
    assert_eq!(error.to_string(), failed().to_string());
    let causes: Vec<_> = error.causes().map(|c| c.message().to_owned()).collect();
    assert_eq!(causes.len(), 2);
    assert!(causes[0].contains("first") && causes[1].contains("second"));
    assert!(matches!(
        sent(Err(Failure::Lasting(failed()))),
        Err(Failure::Lasting(_))
    ));
    assert!(matches!(
        sent(Err(Failure::Undecided(failed()))),
        Err(Failure::Undecided(_))
    ));
}

#[test]
fn an_unknown_class_keeps_its_text() {
    let mut error = SentError::new(&failed());
    error.class = "KRISHIV_FROM_THE_FUTURE".to_owned();
    let error = error.into_error();
    assert_eq!(error.error_class().name(), "INTERNAL_ERROR");
    assert!(error.message().contains("busy"));
}
