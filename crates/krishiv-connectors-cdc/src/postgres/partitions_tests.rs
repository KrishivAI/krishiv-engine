// SPDX-License-Identifier: Apache-2.0
//! What a comparison makes of the server's answers. That the queries tell an attached partition from one made in
//! place is for `tests/live/partitions.rs`.

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::super::client::tests::{answer, done, refusal, signed_in};
use super::*;

/// A listed partition: its id, links, whether it was made in place, and its blocks. Its name is `public.p<id>`.
type Listed = (&'static str, &'static str, bool, &'static str);

fn listed(partitions: &[Listed]) -> Vec<u8> {
    let names: Vec<_> = partitions.iter().map(|p| format!("p{}", p.0)).collect();
    let rows: Vec<_> = partitions
        .iter()
        .zip(&names)
        .map(|(&(id, links, in_place, blocks), name)| {
            let link = links.rsplit('/').next();
            let in_place = if in_place { "t" } else { "f" };
            [
                Some(id),
                Some("public"),
                Some(name.as_str()),
                Some(links),
                link,
                Some("3"),
                Some(in_place),
                Some(blocks),
            ]
        })
        .collect();
    let rows: Vec<&[Option<&str>]> = rows.iter().map(<[_; 8]>::as_slice).collect();
    answer(&rows)
}

fn known(partitions: &[(u32, &str)]) -> Partitions {
    let partition = |&(id, links): &(u32, &str)| {
        let name = format!("public.p{id}");
        let links = links.to_owned();
        (id, Partition { name, links })
    };
    Partitions(partitions.iter().map(partition).collect())
}

/// Compares `known` with a server that lists `now` and then gives `answers`; also what it was asked.
async fn compared(
    before: &Partitions,
    now: &[Listed],
    answers: &[Vec<u8>],
) -> (Result<Compared, ServerError>, String) {
    let (mut client, mut server) = signed_in();
    let sent = [done(), listed(now), answers.concat()].concat();
    server.write_all(&sent).await.unwrap();
    server.shutdown().await.unwrap();
    let result = compare(&mut client, 1, before).await;
    drop(client);
    let mut asked = Vec::new();
    server.read_to_end(&mut asked).await.unwrap();
    (result, String::from_utf8_lossy(&asked).into_owned())
}

fn attached(name: &str) -> Missed {
    let name = name.to_owned();
    Missed::Attached { name }
}

fn gone(name: &str) -> Missed {
    let name = name.to_owned();
    Missed::Gone { name }
}

#[tokio::test]
async fn the_same_partitions_are_not_looked_into() {
    let before = known(&[(10, "500"), (11, "500/600")]);
    let now = [("10", "500", true, "9"), ("11", "500/600", false, "9000")];
    let (result, asked) = compared(&before, &now, &[]).await;
    let result = result.unwrap();
    assert_eq!(result.missed, []);
    assert_eq!(result.settled, before);
    assert_eq!(result.current, before);
    assert!(!asked.contains("EXISTS"), "{asked}");
}

#[tokio::test]
async fn a_new_partition_without_older_rows_is_settled() {
    // Empty, made in place and grown large since, attached and filled since.
    let now = [
        ("10", "500", false, "0"),
        ("11", "600", true, "9000"),
        ("12", "700", false, "1024"),
    ];
    let no = answer(&[&[Some("f")]]);
    let (result, asked) = compared(&known(&[]), &now, &[no.clone(), no]).await;
    let result = result.unwrap();
    assert_eq!(result.missed, []);
    assert_eq!(
        result.settled,
        known(&[(10, "500"), (11, "600"), (12, "700")])
    );
    assert!(!asked.contains(r#""p10""#), "an empty one is not read");
    assert!(asked.contains("'(1024,0)'") && !asked.contains("'(1,0)'"));
}

#[tokio::test]
async fn a_missed_partition_is_found_until_it_is_accepted() {
    // 10 was attached again, 11 is gone, 12 is new.
    let before = known(&[(10, "500"), (11, "500")]);
    let now = [("10", "900", false, "1"), ("12", "901", true, "1")];
    let yes = answer(&[&[Some("t")]]);
    let missed = [
        attached("public.p10"),
        gone("public.p11"),
        attached("public.p12"),
    ];
    let (result, _) = compared(&before, &now, &[yes.clone(), yes.clone()]).await;
    let result = result.unwrap();
    assert_eq!(result.missed, missed);
    assert_eq!(result.settled, before);

    let (again, _) = compared(&result.settled, &now, &[yes.clone(), yes]).await;
    assert_eq!(again.unwrap().missed, missed);
    let (accepted, _) = compared(&result.current, &now, &[]).await;
    assert_eq!(accepted.unwrap().missed, []);
}

#[tokio::test]
async fn what_cannot_be_told_counts_as_missed() {
    // Too large to search, and not to be read by this user, not even through the root.
    let now = [("10", "500", false, "1025"), ("11", "600", true, "1")];
    let answers = [
        answer(&[&[Some("f")]]),
        refusal("42501"),
        answer(&[&[Some("public"), Some("root")]]),
        refusal("42501"),
    ];
    let (result, _) = compared(&known(&[]), &now, &answers).await;
    let missed = [attached("public.p10"), attached("public.p11")];
    assert_eq!(result.unwrap().missed, missed);
}

#[tokio::test]
async fn a_partition_not_to_be_read_is_asked_through_the_root() {
    let now = [("10", "500", true, "1")];
    let name = answer(&[&[Some("public"), Some("root")]]);
    let answers = [refusal("42501"), name.clone(), answer(&[&[Some("f")]])];
    let (result, asked) = compared(&known(&[]), &now, &answers).await;
    assert_eq!(result.unwrap().missed, []);
    let through = r#"FROM "public"."root" WHERE tableoid = 10::pg_catalog.oid AND ctid"#;
    assert!(asked.contains(through), "{asked}");

    let answers = [refusal("42501"), name, answer(&[&[Some("t")]])];
    let (result, _) = compared(&known(&[]), &now, &answers).await;
    assert_eq!(result.unwrap().missed, [attached("public.p10")]);
}

#[tokio::test]
async fn a_partition_dropped_meanwhile_is_gone_the_next_time() {
    let now = [("10", "500", false, "1")];
    let (result, _) = compared(&known(&[]), &now, &[refusal("42P01")]).await;
    let result = result.unwrap();
    assert_eq!(result.missed, []);
    let (next, _) = compared(&result.settled, &[], &[]).await;
    assert_eq!(next.unwrap().missed, [gone("public.p10")]);
}

#[tokio::test]
async fn a_partition_renamed_meanwhile_is_looked_into_again() {
    let now = [("10", "500", false, "1")];
    let (result, _) = compared(&known(&[]), &now, &[refusal("42P01")]).await;
    let yes = answer(&[&[Some("t")]]);
    let (next, _) = compared(&result.unwrap().settled, &now, &[yes]).await;
    assert_eq!(next.unwrap().missed, [attached("public.p10")]);
}

#[tokio::test]
async fn another_refusal_is_an_error() {
    let now = [("10", "500", false, "1")];
    let (result, _) = compared(&known(&[]), &now, &[refusal("57014")]).await;
    assert!(matches!(
        result,
        Err(ServerError::Client(ClientError::Server { code, .. })) if code == "57014"
    ));
}
