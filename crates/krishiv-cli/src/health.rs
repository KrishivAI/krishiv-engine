// SPDX-License-Identifier: Apache-2.0
//! `krishiv health`: the container health check. Asks the admin listener on loopback for
//! `/healthz`, over plain HTTP and then over HTTPS.
//!
//! The HTTPS request does not check which certificate the server presents (a self-signed one is
//! the normal case inside a container). That is safe only because the address is always
//! `127.0.0.1` and nothing secret is sent: there is deliberately no `--host`.

use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, ClientConnection, DigitallySignedStruct, SignatureScheme, StreamOwned};

/// The start of a good answer, whichever HTTP/1 version the server speaks.
const OK: [&[u8]; 2] = [b"HTTP/1.1 200", b"HTTP/1.0 200"];
const REQUEST: &[u8] = b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";

#[derive(clap::Args, Debug)]
pub(crate) struct HealthArgs {
    /// The server's admin port (`krishiv server --port`).
    #[arg(long, default_value_t = 8080)]
    port: u16,
    /// Seconds each connection, read and write may take.
    #[arg(long = "timeout-seconds", default_value_t = 3, value_parser = clap::value_parser!(u64).range(1..=3600))]
    timeout_seconds: u64,
}

/// Exit status: 0 healthy, 1 not.
#[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
pub(crate) fn run(args: &HealthArgs) -> i32 {
    match check(args.port, Duration::from_secs(args.timeout_seconds)) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("krishiv health: 127.0.0.1:{}: {e}", args.port);
            1
        }
    }
}

/// Plain HTTP first; HTTPS unless that was a 200 (a TLS port may answer a plain request with a 400).
fn check(port: u16, timeout: Duration) -> Result<(), String> {
    let plain = connect(port, timeout)
        .and_then(ask)
        .map_err(|e| e.to_string());
    match plain {
        Ok(answer) if verdict(&answer).is_ok() => Ok(()),
        plain => {
            let tls = connect(port, timeout).and_then(|tcp| ask(tls_stream(tcp)?));
            match tls {
                Ok(answer) => verdict(&answer),
                Err(e) => Err(match plain {
                    Err(p) => format!("no answer over HTTP ({p}) or HTTPS ({e})"),
                    // HTTPS did not answer either: the plain answer is the verdict.
                    Ok(answer) if answer.starts_with(b"HTTP/") => return verdict(&answer),
                    Ok(_) => format!("no answer over HTTPS ({e})"),
                }),
            }
        }
    }
}

fn verdict(answer: &[u8]) -> Result<(), String> {
    if OK.iter().any(|ok| answer.starts_with(ok)) {
        return Ok(());
    }
    let line = answer.split(|b| *b == b'\r').next().unwrap_or_default();
    Err(format!("answered {:?}", String::from_utf8_lossy(line)))
}

fn connect(port: u16, timeout: Duration) -> io::Result<TcpStream> {
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let tcp = TcpStream::connect_timeout(&addr, timeout)?;
    tcp.set_read_timeout(Some(timeout))?;
    tcp.set_write_timeout(Some(timeout))?;
    Ok(tcp)
}

/// Send the request and read the start of the status line (enough for [`verdict`]).
fn ask(mut stream: impl Read + Write) -> io::Result<Vec<u8>> {
    stream.write_all(REQUEST)?;
    stream.flush()?;
    let mut answer = Vec::new();
    stream.take(64).read_to_end(&mut answer).or_else(|e| {
        // A server that resets or drops TLS without `close_notify` after answering has answered.
        if answer.is_empty() { Err(e) } else { Ok(0) }
    })?;
    Ok(answer)
}

fn tls_stream(tcp: TcpStream) -> io::Result<StreamOwned<ClientConnection, TcpStream>> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyLoopbackCert(provider)))
        .with_no_client_auth();
    let name = ServerName::from(std::net::IpAddr::from(Ipv4Addr::LOCALHOST));
    let conn = ClientConnection::new(Arc::new(config), name).map_err(io::Error::other)?;
    Ok(StreamOwned::new(conn, tcp))
}

/// Accepts whichever certificate the loopback server presents; the handshake signature is still
/// checked against it. Used by this health check only.
#[derive(Debug)]
struct AnyLoopbackCert(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyLoopbackCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::thread;

    use super::*;

    const SHORT: Duration = Duration::from_secs(2);

    /// A server answering `connections` requests with `answer`.
    fn serve(answer: &'static str, connections: usize) -> u16 {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            for stream in listener.incoming().take(connections) {
                let mut stream = stream.unwrap();
                let mut request = [0; 512];
                let _ = stream.read(&mut request).unwrap();
                stream.write_all(answer.as_bytes()).unwrap();
            }
        });
        port
    }

    /// The same over TLS with a self-signed certificate; the first (plain HTTP) connection fails
    /// the handshake and is dropped.
    fn serve_tls(answer: &'static str) -> u16 {
        serve_tls_after(None, answer)
    }

    /// Like `serve_tls`, but the first connection is answered in plain text with `plain` (what a TLS
    /// port that sniffs the protocol does with an HTTP request).
    fn serve_tls_after(plain: Option<&'static str>, answer: &'static str) -> u16 {
        let made = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let key =
            rustls::pki_types::PrivateKeyDer::try_from(made.signing_key.serialize_der()).unwrap();
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![made.cert.der().clone()], key)
        .unwrap();
        let config = Arc::new(config);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            for (n, stream) in listener.incoming().take(2).enumerate() {
                let mut stream = stream.unwrap();
                if let (0, Some(plain)) = (n, plain) {
                    let mut request = [0; 512];
                    let _ = stream.read(&mut request).unwrap();
                    stream.write_all(plain.as_bytes()).unwrap();
                    continue;
                }
                let conn = rustls::ServerConnection::new(Arc::clone(&config)).unwrap();
                let mut tls = StreamOwned::new(conn, stream);
                let mut request = [0; 512];
                if tls.read(&mut request).is_ok() {
                    // The check, too, prefers the post-quantum key exchange.
                    assert_eq!(
                        tls.conn
                            .negotiated_key_exchange_group()
                            .map(rustls::crypto::SupportedKxGroup::name),
                        Some(rustls::NamedGroup::X25519MLKEM768)
                    );
                    tls.write_all(answer.as_bytes()).unwrap();
                    tls.conn.send_close_notify();
                    tls.flush().unwrap();
                }
            }
        });
        port
    }

    #[test]
    fn a_200_is_healthy_over_http_and_https() {
        let ok = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
        assert_eq!(check(serve(ok, 1), SHORT), Ok(()));
        assert_eq!(check(serve_tls(ok), SHORT), Ok(()));
    }

    #[test]
    fn a_plain_400_from_a_tls_port_falls_through_to_https() {
        let ok = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
        let bad = "HTTP/1.1 400 Bad Request\r\n\r\n";
        assert_eq!(check(serve_tls_after(Some(bad), ok), SHORT), Ok(()));
    }

    #[test]
    fn another_status_is_unhealthy_and_named() {
        let down = "HTTP/1.1 503 Service Unavailable\r\n\r\n";
        for port in [serve(down, 1), serve_tls(down)] {
            let err = check(port, SHORT).unwrap_err();
            assert_eq!(err, "answered \"HTTP/1.1 503 Service Unavailable\"");
        }
    }

    #[test]
    fn nothing_listening_is_unhealthy() {
        let port = {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            listener.local_addr().unwrap().port()
        };
        let err = check(port, SHORT).unwrap_err();
        assert!(err.starts_with("no answer over HTTP ("), "{err}");
        assert_eq!(
            run(&HealthArgs {
                port,
                timeout_seconds: 1
            }),
            1
        );
    }

    #[test]
    fn a_server_that_speaks_neither_is_unhealthy() {
        let err = check(serve("not http", 2), SHORT).unwrap_err();
        assert!(err.starts_with("no answer over HTTPS ("), "{err}");
    }
}
