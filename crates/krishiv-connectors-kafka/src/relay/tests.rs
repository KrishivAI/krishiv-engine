// SPDX-License-Identifier: Apache-2.0
//! The relay as its own client sees it, and as a stranger does.

use std::sync::Mutex;

use super::*;

/// A server that sends back what it gets.
async fn echo() -> SocketAddr {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let (mut from, mut to) = stream.split();
                let _ = tokio::io::copy(&mut from, &mut to).await;
            });
        }
    });
    address
}

fn everything() -> AddressRule {
    AddressRule::new(|_, ips| ips.to_vec())
}

/// Sends the login `login` and the request `request`; returns the relay's reply code.
async fn ask(relay: &Relay, login: &[u8], request: &[u8]) -> io::Result<(TcpStream, u8)> {
    let mut stream = TcpStream::connect(relay.address).await?;
    stream.write_all(&[VERSION, 1, WITH_PASSWORD]).await?;
    let _: [u8; 2] = read(&mut stream).await?;
    stream.write_all(login).await?;
    let _: [u8; 2] = read(&mut stream).await?;
    stream.write_all(request).await?;
    let reply: [u8; 10] = read(&mut stream).await?;
    Ok((stream, reply[1]))
}

fn own_login(relay: &Relay) -> Vec<u8> {
    login(&relay.user, &relay.password)
}

fn named(host: &str, port: u16) -> Vec<u8> {
    let length = u8::try_from(host.len()).unwrap();
    let mut request = vec![VERSION, CONNECT, 0, NAME, length];
    request.extend_from_slice(host.as_bytes());
    request.extend_from_slice(&port.to_be_bytes());
    request
}

#[tokio::test]
async fn the_client_talks_to_an_allowed_address() {
    let server = echo().await;
    let relay = Relay::start(everything()).await.unwrap();
    let login = own_login(&relay);
    let (mut stream, reply) = ask(&relay, &login, &named("localhost", server.port()))
        .await
        .unwrap();
    assert_eq!(reply, Reply::Connected as u8);
    stream.write_all(b"ping").await.unwrap();
    assert_eq!(&read::<4>(&mut stream).await.unwrap(), b"ping");
    assert!(!relay.refused());
}

#[tokio::test]
async fn a_refused_address_is_never_dialled() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let relay = Relay::start(AddressRule::new(|_, _| Vec::new()))
        .await
        .unwrap();
    let login = own_login(&relay);
    let (_, reply) = ask(&relay, &login, &named("localhost", port))
        .await
        .unwrap();
    assert_eq!(reply, Reply::Refused as u8);
    assert!(relay.refused());
    let dialled = timeout(Duration::from_millis(100), listener.accept()).await;
    assert!(dialled.is_err());
}

#[tokio::test]
async fn the_rule_gets_a_name_as_a_name_and_an_address_as_none() {
    let server = echo().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let rule = {
        let seen = Arc::clone(&seen);
        AddressRule::new(move |host, ips| {
            seen.lock().unwrap().push(host.map(str::to_owned));
            ips.to_vec()
        })
    };
    let relay = Relay::start(rule).await.unwrap();
    let login = own_login(&relay);
    let mut literal = vec![VERSION, CONNECT, 0, IPV4, 127, 0, 0, 1];
    literal.extend_from_slice(&server.port().to_be_bytes());
    for request in [
        named("localhost", server.port()),
        named("127.0.0.1", server.port()),
        literal,
    ] {
        let (_, reply) = ask(&relay, &login, &request).await.unwrap();
        assert_eq!(reply, Reply::Connected as u8);
    }
    assert_eq!(
        *seen.lock().unwrap(),
        [Some("localhost".to_owned()), None, None]
    );
}

#[tokio::test]
async fn a_stranger_is_cut_off() {
    let server = echo().await;
    let relay = Relay::start(everything()).await.unwrap();
    let wrong = login(&relay.user, &"0".repeat(64));
    let request = named("localhost", server.port());
    assert!(ask(&relay, &wrong, &request).await.is_err());
    // A client that offers no password.
    let mut stream = TcpStream::connect(relay.address).await.unwrap();
    stream.write_all(&[VERSION, 1, 0]).await.unwrap();
    assert!(read::<2>(&mut stream).await.is_err());
}

#[tokio::test]
async fn only_a_connection_can_be_asked_for() {
    let relay = Relay::start(everything()).await.unwrap();
    let login = own_login(&relay);
    let (_, reply) = ask(&relay, &login, &[VERSION, 3, 0, IPV4]).await.unwrap();
    assert_eq!(reply, Reply::CommandNotSupported as u8);
    let (_, reply) = ask(&relay, &login, &[VERSION, CONNECT, 0, 9])
        .await
        .unwrap();
    assert_eq!(reply, Reply::AddressNotSupported as u8);
}

#[tokio::test]
async fn a_dropped_relay_ends_its_connections() {
    let server = echo().await;
    let relay = Relay::start(everything()).await.unwrap();
    let login = own_login(&relay);
    let (mut stream, _) = ask(&relay, &login, &named("localhost", server.port()))
        .await
        .unwrap();
    drop(relay);
    let ended = timeout(Duration::from_secs(10), stream.read(&mut [0; 1])).await;
    assert!(matches!(ended, Ok(Ok(0) | Err(_))));
}
