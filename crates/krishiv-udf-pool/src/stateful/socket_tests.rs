// SPDX-License-Identifier: Apache-2.0
//! The framing of the state socket: what is answered, and what ends the connection.

use futures::StreamExt;

use super::*;

fn request(version: i32, message: &[u8]) -> Vec<u8> {
    let mut bytes = version.to_be_bytes().to_vec();
    bytes.extend(i32::try_from(message.len()).unwrap().to_be_bytes());
    bytes.extend(message);
    bytes
}

/// The requests the server passed on: version and message.
type Seen = Vec<(i32, Vec<u8>)>;

/// Sends `bytes`, closes the worker's sending side and echoes every request; returns the end and the answers.
fn run(bytes: &[u8]) -> (Result<(), Stopped>, Seen, Vec<u8>) {
    let (server, worker) = pair().unwrap();
    let mut worker = UnixStream::from(worker);
    let (sender, mut requests) = mpsc::channel(0);
    std::thread::scope(|scope| {
        let served = scope.spawn(move || serve(server, sender));
        let echo = scope.spawn(move || {
            block_on(async move {
                let mut seen = Vec::new();
                while let Some(request) = requests.next().await {
                    let _ = request.answer.send(request.message.clone());
                    seen.push((request.version, request.message));
                }
                seen
            })
        });
        worker.write_all(bytes).unwrap();
        worker.shutdown(std::net::Shutdown::Write).unwrap();
        let mut answers = Vec::new();
        worker.read_to_end(&mut answers).unwrap();
        (served.join().unwrap(), echo.join().unwrap(), answers)
    })
}

#[test]
fn requests_are_answered_in_order_until_the_worker_closes() {
    let bytes = [request(0, b"one"), request(0, b""), request(7, b"two")].concat();
    let (end, seen, answers) = run(&bytes);
    end.unwrap();
    // The version is the protocol's to refuse, with an answer the client can raise.
    assert_eq!(
        seen,
        [(0, b"one".to_vec()), (0, vec![]), (7, b"two".to_vec())]
    );
    assert_eq!(
        answers,
        [
            &[0, 0, 0, 3][..],
            b"one",
            &[0, 0, 0, 0],
            &[0, 0, 0, 3],
            b"two"
        ]
        .concat()
    );
}

#[test]
fn a_skipped_version_has_no_message() {
    let bytes = [SKIPPED.to_be_bytes().to_vec(), request(0, b"x")].concat();
    let (end, seen, _) = run(&bytes);
    end.unwrap();
    assert_eq!(seen, [(0, b"x".to_vec())]);
}

#[test]
fn a_bad_length_or_a_cut_request_ends_the_connection() {
    let too_long = i32::try_from(MAX_REQUEST + 1).unwrap();
    for (length, body) in [(-1, &b""[..]), (too_long, b""), (5, b"abc")] {
        let bytes = [&0_i32.to_be_bytes()[..], &length.to_be_bytes(), body].concat();
        let (end, seen, answers) = run(&bytes);
        assert!(
            matches!(end, Err(Stopped::Malformed(_))),
            "{length}: {end:?}"
        );
        assert!(seen.is_empty() && answers.is_empty(), "{length}");
    }
    let (end, ..) = run(&[0, 0]);
    assert!(matches!(end, Err(Stopped::Malformed(_))));
}

#[test]
fn an_operator_that_is_gone_ends_the_connection() {
    let (server, worker) = pair().unwrap();
    let mut worker = UnixStream::from(worker);
    let (sender, requests) = mpsc::channel(0);
    drop(requests);
    worker.write_all(&request(0, b"x")).unwrap();
    assert!(matches!(serve(server, sender), Err(Stopped::Closed)));
}

#[test]
fn a_worker_that_is_gone_before_its_answer_closed_the_connection() {
    let (server, worker) = pair().unwrap();
    let mut worker = UnixStream::from(worker);
    let (sender, mut requests) = mpsc::channel::<super::Request>(0);
    worker.write_all(&request(0, b"x")).unwrap();
    let operator = std::thread::spawn(move || {
        let request = block_on(requests.next()).unwrap();
        drop(worker);
        request.answer.send(b"answer".to_vec()).unwrap();
    });
    assert!(matches!(serve(server, sender), Err(Stopped::Closed)));
    operator.join().unwrap();
}
