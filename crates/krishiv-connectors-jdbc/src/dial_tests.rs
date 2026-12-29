// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use tokio::net::TcpListener;

use super::{DialError, dial, dial_addresses};

async fn listener() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    (listener, address)
}

#[tokio::test]
async fn a_refused_address_is_never_dialled() {
    let (server, address) = listener().await;
    let refused = dial("127.0.0.1", address.port(), |_| false).await;
    assert!(matches!(refused, Err(DialError::Refused)));
    // Nothing arrived: the next connection is the first one the server sees.
    let (stream, dialled) = dial("127.0.0.1", address.port(), |_| true).await.unwrap();
    let (_, peer) = server.accept().await.unwrap();
    assert_eq!(dialled, address);
    assert_eq!(peer, stream.local_addr().unwrap());
}

#[tokio::test]
async fn the_rule_sees_the_address_and_a_mapped_one_as_ipv4() {
    let (_server, address) = listener().await;
    let seen = RefCell::new(Vec::new());
    let mapped = SocketAddr::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(), address.port());
    let result = dial_addresses([mapped].into_iter(), |ip| {
        seen.borrow_mut().push(ip);
        false
    })
    .await;
    assert!(matches!(result, Err(DialError::Refused)));
    assert_eq!(seen.into_inner(), [IpAddr::from(Ipv4Addr::LOCALHOST)]);
}

#[tokio::test]
async fn the_next_address_is_tried_when_one_does_not_answer() {
    let (server, open) = listener().await;
    let (closed, shut) = listener().await;
    drop(closed);
    let (_stream, dialled) = dial_addresses([shut, open].into_iter(), |_| true)
        .await
        .unwrap();
    assert_eq!(dialled, open);
    drop(server);
    let none = dial_addresses([shut].into_iter(), |_| true).await;
    assert!(matches!(none, Err(DialError::Connect(_))));
}
