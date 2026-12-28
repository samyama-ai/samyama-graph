//! TLS 1.3 negotiates hybrid post-quantum key exchange (#2457, REL-09).
//!
//! The HTTP listener's TLS comes from rustls on aws-lc-rs, which implements the
//! hybrid group `X25519MLKEM768` (X25519 combined with ML-KEM-768, FIPS 203).
//! Nothing checked that it is *negotiated*, and the build showed why that
//! matters: every crate that pulls rustls in does so with default features off,
//! which drops `prefer-post-quantum`, which puts the hybrid group *after*
//! classical X25519. A rustls client offers its first group and a rustls server
//! takes the first group the client offers that it supports, so the handshake
//! settled on X25519 with nothing failing anywhere. A switch to the `ring`
//! provider, which has no ML-KEM, would do the same.
//!
//! So these tests do a real handshake against the server on loopback and read
//! the group off the client's side of the connection:
//!
//! - a client built on the default provider -- what reqwest uses for our own
//!   outbound HTTPS -- gets `X25519MLKEM768` over TLS 1.3;
//! - a client offering only classical X25519, or only P-256, still connects,
//!   and gets the group it asked for: old clients are not locked out;
//! - the default provider lists the hybrid group first, which is the
//!   outbound half of the same guarantee, checked without a socket.
//!
//! Certificates are verified, as in `http_serves_tls.rs` and for the same
//! reason: a test that skipped verification would pass against a server doing
//! no TLS worth the name.

use samyama::graph::GraphStore;
use samyama::http::server::HttpServer;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;

use rustls::crypto::aws_lc_rs::{self, kx_group};
use rustls::crypto::{CryptoProvider, SupportedKxGroup};
use rustls::{NamedGroup, ProtocolVersion};

/// A CA and a leaf certificate for `localhost`, as (ca_pem, leaf_pem, key_pem).
fn certificates() -> (String, String, String) {
    let mut ca_params = rcgen::CertificateParams::new(Vec::new()).expect("ca params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "samyama pqc test root");
    let ca_key = rcgen::KeyPair::generate().expect("ca key");
    let ca = ca_params
        .clone()
        .self_signed(&ca_key)
        .expect("self-signed ca");
    let issuer = rcgen::Issuer::new(ca_params, ca_key);

    let leaf_params =
        rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("leaf params");
    let leaf_key = rcgen::KeyPair::generate().expect("leaf key");
    let leaf = leaf_params
        .signed_by(&leaf_key, &issuer)
        .expect("leaf signed by ca");

    (ca.pem(), leaf.pem(), leaf_key.serialize_pem())
}

/// A client that trusts exactly `roots_pem`, on `provider`.
fn client_config(roots_pem: &str, provider: CryptoProvider) -> rustls::ClientConfig {
    use rustls::pki_types::{pem::PemObject, CertificateDer};
    let mut roots = rustls::RootCertStore::empty();
    for der in CertificateDer::pem_slice_iter(roots_pem.as_bytes()) {
        roots.add(der.expect("pem cert")).expect("add root");
    }
    rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth()
}

/// The default aws-lc-rs provider with its key-exchange groups replaced.
fn offering(groups: &[&'static dyn SupportedKxGroup]) -> CryptoProvider {
    CryptoProvider {
        kx_groups: groups.to_vec(),
        ..aws_lc_rs::default_provider()
    }
}

/// What the handshake settled on, from the client's side.
#[derive(Debug)]
struct Negotiated {
    version: Option<ProtocolVersion>,
    group: Option<NamedGroup>,
    response: String,
}

/// Handshake, then `GET /api/status`, so the connection is shown to carry
/// traffic and not merely to have completed a handshake.
async fn handshake(port: u16, config: rustls::ClientConfig) -> Result<Negotiated, String> {
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .map_err(|e| format!("connect: {e}"))?;
    let domain = rustls::pki_types::ServerName::try_from("localhost").expect("server name");
    let mut tls = connector
        .connect(domain, stream)
        .await
        .map_err(|e| format!("handshake: {e}"))?;

    let (_, conn) = tls.get_ref();
    let version = conn.protocol_version();
    let group = conn.negotiated_key_exchange_group().map(|g| g.name());

    tls.write_all(b"GET /api/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .map_err(|e| format!("write: {e}"))?;
    let mut buf = Vec::new();
    tls.read_to_end(&mut buf)
        .await
        .map_err(|e| format!("read: {e}"))?;
    Ok(Negotiated {
        version,
        group,
        response: String::from_utf8_lossy(&buf).to_string(),
    })
}

/// Start a TLS server on an ephemeral port; ready means a verified handshake
/// completed (see `http_serves_tls.rs` for why a TCP connect is not enough).
async fn serve() -> (u16, String) {
    let (ca, cert, key) = certificates();
    let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("probe bind");
    let port = probe.local_addr().expect("addr").port();
    drop(probe);

    let store = Arc::new(RwLock::new(GraphStore::new()));
    let server = HttpServer::new(store, port).with_tls(cert, key);
    tokio::spawn(async move {
        let _ = server.start().await;
    });

    for _ in 0..200 {
        if handshake(port, client_config(&ca, aws_lc_rs::default_provider()))
            .await
            .is_ok()
        {
            return (port, ca);
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("the TLS server never completed a handshake on port {port}");
}

fn assert_served(n: &Negotiated) {
    assert!(
        n.response.starts_with("HTTP/1.1 200"),
        "expected a 200 over TLS, got:\n{}",
        &n.response[..n.response.len().min(200)]
    );
}

#[tokio::test]
async fn a_default_client_negotiates_hybrid_x25519mlkem768_over_tls13() {
    let (port, ca) = serve().await;

    let n = handshake(port, client_config(&ca, aws_lc_rs::default_provider()))
        .await
        .unwrap_or_else(|e| panic!("the handshake failed: {e}"));

    assert_eq!(n.version, Some(ProtocolVersion::TLSv1_3));
    assert_eq!(
        n.group,
        Some(NamedGroup::X25519MLKEM768),
        "a client on the default aws-lc-rs provider must get the hybrid \
         post-quantum group; a classical group here means `prefer-post-quantum` \
         was lost or rustls is no longer on aws-lc-rs"
    );
    assert_served(&n);
}

#[tokio::test]
async fn a_client_offering_only_the_hybrid_group_is_served() {
    // The server must accept X25519MLKEM768 on its own, not only when a
    // classical share is offered beside it.
    let (port, ca) = serve().await;

    let n = handshake(
        port,
        client_config(&ca, offering(&[kx_group::X25519MLKEM768])),
    )
    .await
    .unwrap_or_else(|e| panic!("the handshake failed: {e}"));

    assert_eq!(n.version, Some(ProtocolVersion::TLSv1_3));
    assert_eq!(n.group, Some(NamedGroup::X25519MLKEM768));
    assert_served(&n);
}

#[tokio::test]
async fn a_classical_x25519_client_still_connects() {
    let (port, ca) = serve().await;

    let n = handshake(port, client_config(&ca, offering(&[kx_group::X25519])))
        .await
        .unwrap_or_else(|e| panic!("a classical X25519 client was refused: {e}"));

    assert_eq!(n.version, Some(ProtocolVersion::TLSv1_3));
    assert_eq!(n.group, Some(NamedGroup::X25519));
    assert_served(&n);
}

#[tokio::test]
async fn a_classical_p256_client_still_connects() {
    let (port, ca) = serve().await;

    let n = handshake(port, client_config(&ca, offering(&[kx_group::SECP256R1])))
        .await
        .unwrap_or_else(|e| panic!("a classical secp256r1 client was refused: {e}"));

    assert_eq!(n.version, Some(ProtocolVersion::TLSv1_3));
    assert_eq!(n.group, Some(NamedGroup::secp256r1));
    assert_served(&n);
}

#[test]
fn the_default_provider_offers_the_hybrid_group_first() {
    // The outbound half: reqwest (NLQ, embeddings, model downloads) builds its
    // client on this provider, and a client's first group is the one it sends
    // a key share for. Checked here without a socket so the failure names the
    // cause directly.
    let groups: Vec<NamedGroup> = aws_lc_rs::default_provider()
        .kx_groups
        .iter()
        .map(|g| g.name())
        .collect();
    assert_eq!(
        groups.first(),
        Some(&NamedGroup::X25519MLKEM768),
        "rustls's default key-exchange order is {groups:?}; X25519MLKEM768 must \
         be first. Is rustls's `prefer-post-quantum` feature still enabled in \
         Cargo.toml?"
    );
}
