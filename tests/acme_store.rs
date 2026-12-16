//! `ACME_DOMAIN` on servers that share a certificate store, as the members of a cluster do: each
//! answers the authority's check of a name another asked a certificate for, a name is checked by
//! one of them at a time, a check ends even when the authority fails it, and a certificate the
//! store cannot keep is served all the same. Over a real exchange with Pebble (see
//! `common::pebble`). Also, with no authority to answer, how a check's connection ends and when a
//! request that failed is made again.
//!
//! The servers run in the test's own process, which trusts each Pebble through `SSL_CERT_DIR`,
//! and a variable is set safely only while no other thread reads the environment: every test asks
//! for that folder first.

mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use common::pebble::{Folder, Pebble, handshake};
use common::{config, free_port};
use iq_stream::Server;
use iq_stream::config::Tls;
use iq_stream::http::{CertificateStore, Handler, Outcome, StreamRequest};
use iq_stream::stream::Registry;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep, timeout};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio_rustls::rustls::{self, ClientConfig, DigitallySignedStruct, SignatureScheme};

/// Each server's own name.
const FIRST: &str = "first.example.test";
const SECOND: &str = "second.example.test";
const THIRD: &str = "third.example.test";
const FOURTH: &str = "fourth.example.test";
/// A name the first server asks a certificate for, and which leads to the second, as the name of
/// a cluster leads to any of its members.
const SHARED: &str = "shared.example.test";
/// A name whose check another server runs when the third asks a certificate for it.
const BUSY: &str = "busy.example.test";
const NINETY_DAYS: u32 = 7_776_000;
/// An authority nobody answers at.
const NOWHERE: &str = "https://localhost:1/dir";

#[tokio::test]
async fn servers_that_share_a_store_answer_each_other_s_checks_and_check_a_name_in_turn() {
    let trusted = trusted();
    if std::net::TcpListener::bind("127.0.0.4:0").is_err() {
        println!("note: skipping the test of a shared store: it needs 127.0.0.2 to 127.0.0.4");
        return;
    }
    let folder = Folder::new("shared-store");
    let port = free_port();
    let Some(pebble) = Pebble::start(&folder, &port, NINETY_DAYS).await else {
        return;
    };
    std::fs::copy(pebble.certificate_file(), trusted.join("shared-store.pem")).unwrap();
    let root = pebble.root().await;
    let cluster = Cluster {
        authority: pebble.directory("localhost"),
        port,
        store: Arc::new(Memory::default()),
    };

    // Pebble checks the shared name on the second server, which did not ask for it. The second
    // has its certificate before the first starts: of two requests that open the same new account
    // at once, Pebble fails one.
    for name in [SECOND, SHARED] {
        pebble.point(name, "127.0.0.2").await;
    }
    let second = cluster.server("127.0.0.2", &[SECOND]).await;
    certified(&second).await;
    let first = cluster.server("127.0.0.1", &[FIRST, SHARED]).await;
    certified(&first).await;
    for (server, names) in [(&second, &[SECOND][..]), (&first, &[FIRST, SHARED])] {
        for name in names {
            let served = handshake(server.addr, name, &root, &[]).await;
            served.unwrap_or_else(|error| panic!("no certificate of {name}: {error}"));
        }
    }

    // While another server checks a name, the third waits before it has the same name checked.
    for name in [THIRD, BUSY] {
        pebble.point(name, "127.0.0.3").await;
    }
    let minute = Duration::from_secs(60);
    let started = cluster.store.start_check(BUSY, b"another's", minute).await;
    assert_eq!(started, Ok(true));
    let third = cluster.server("127.0.0.3", &[THIRD, BUSY]).await;
    let waited = timeout(Duration::from_secs(3), third.certified()).await;
    assert!(
        waited.is_err(),
        "the third server did not wait for its turn"
    );
    cluster.store.end_check(BUSY).await.unwrap();
    certified(&third).await;
    assert_eq!(cluster.store.checks.lock().unwrap().len(), 0);

    // A certificate the store cannot keep is served all the same.
    pebble.point(FOURTH, "127.0.0.4").await;
    cluster.store.full.store(true, Relaxed);
    let fourth = cluster.server("127.0.0.4", &[FOURTH]).await;
    certified(&fourth).await;
    let served = handshake(fourth.addr, FOURTH, &root, &[]).await;
    served.expect("the certificate that was not kept");
    let kept = cluster.store.certificate(&[FOURTH.to_owned()]).await;
    assert_eq!(kept, Ok(None));
}

#[tokio::test]
async fn a_check_is_ended_even_when_the_authority_fails_it() {
    let trusted = trusted();
    let folder = Folder::new("failed-check");
    // Pebble checks names on a port nothing listens on.
    let Some(pebble) = Pebble::start(&folder, &free_port(), NINETY_DAYS).await else {
        return;
    };
    std::fs::copy(pebble.certificate_file(), trusted.join("failed-check.pem")).unwrap();
    let store = Arc::new(Memory::default());
    let _server = lone_server(&pebble.directory("localhost"), &store).await;
    let ended = async {
        while store.ended.lock().unwrap().is_empty() {
            sleep(Duration::from_millis(50)).await;
        }
    };
    let ended = timeout(Duration::from_secs(30), ended).await;
    ended.expect("the check was never ended");
}

#[tokio::test]
async fn a_check_connection_is_closed_once_its_handshake_is_over() {
    trusted();
    let store = Arc::new(Memory::default());
    *store.checks.lock().unwrap() = [(FIRST.to_owned(), vec![7; 32])].into();
    let server = lone_server(NOWHERE, &store).await;
    let mut check = check_connection(server.addr, FIRST).await;
    assert_eq!(check.get_ref().1.alpn_protocol(), Some(&b"acme-tls/1"[..]));
    let request = b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n";
    let _ = check.write_all(request).await;
    let mut answer = Vec::new();
    let read = timeout(Duration::from_secs(5), check.read_to_end(&mut answer)).await;
    assert!(read.is_ok(), "the check connection stays open");
    assert_eq!(String::from_utf8_lossy(&answer), "");
}

#[tokio::test(start_paused = true)]
async fn requests_that_keep_failing_are_tried_again_after_1_then_10_then_100_minutes_then_daily() {
    trusted();
    let store = Arc::new(Memory::default());
    // Every request fails at its start, before it reaches the authority.
    *store.account_key.lock().unwrap() = Some(b"not a key".to_vec());
    let _server = lone_server(NOWHERE, &store).await;
    let three_days = Instant::now() + Duration::from_secs(3 * 86_400);
    while store.requests.lock().unwrap().len() < 6 && Instant::now() < three_days {
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    let requests = store.requests.lock().unwrap();
    let minutes: Vec<_> = requests
        .windows(2)
        .map(|pair| (pair[1] - pair[0]).as_secs() / 60)
        .collect();
    assert_eq!(minutes, [1, 10, 100, 1_440, 1_440]);
}

/// The folder of the certificates the servers of this process trust, where each test that starts
/// a Pebble puts that of its own. Every test asks for it first: the variable that names it is set
/// then.
fn trusted() -> &'static Path {
    static TRUSTED: OnceLock<PathBuf> = OnceLock::new();
    TRUSTED.get_or_init(|| {
        let folder = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("acme-trusted-{}", std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        // SAFETY: the other tests of this process wait on `TRUSTED` before they start anything.
        unsafe { std::env::set_var("SSL_CERT_DIR", &folder) };
        folder
    })
}

/// Waits for the certificate `server` asked for.
async fn certified(server: &Server) {
    let certified = timeout(Duration::from_secs(30), server.certified()).await;
    certified.expect("the server never got its certificate");
}

/// Servers that take their certificates from one authority, are checked on one port, and keep
/// what they get in one store.
struct Cluster {
    authority: String,
    port: String,
    store: Arc<Memory>,
}

impl Cluster {
    /// A server at `address` that gets one certificate for `names`.
    async fn server(&self, address: &str, names: &[&str]) -> Server {
        let mut config = config(&[
            ("HOST", address),
            ("PORT", &self.port),
            ("ACME_DOMAIN", names[0]),
            ("ACME_CA", &self.authority),
        ]);
        let Some(Tls::Acme(acme)) = &mut config.tls else {
            unreachable!("ACME_DOMAIN is set");
        };
        acme.domains = names.iter().map(|name| name.to_string()).collect();
        let handler = Arc::new(Sharing(self.store.clone()));
        Server::start_with(config, handler).await.unwrap()
    }
}

/// A server with `store` to itself, which gets the certificate of `FIRST` from `authority`.
async fn lone_server(authority: &str, store: &Arc<Memory>) -> Server {
    let cluster = Cluster {
        authority: authority.to_owned(),
        port: free_port(),
        store: store.clone(),
    };
    cluster.server("127.0.0.1", &[FIRST]).await
}

/// Serves streams as a server without a handler does, and keeps certificates in the shared store.
struct Sharing(Arc<Memory>);

#[async_trait]
impl Handler for Sharing {
    async fn stream(&self, _engine: &Registry, _request: &mut StreamRequest<'_>) -> Outcome {
        Outcome::Serve
    }

    fn certificate_store(&self) -> Option<Arc<dyn CertificateStore>> {
        Some(self.0.clone())
    }
}

/// A store in the memory of the test.
#[derive(Default)]
struct Memory {
    account_key: Mutex<Option<Vec<u8>>>,
    /// When each request started: it asks for that key first.
    requests: Mutex<Vec<Instant>>,
    certificates: Mutex<HashMap<String, Vec<u8>>>,
    checks: Mutex<HashMap<String, Vec<u8>>>,
    /// The names whose check ended.
    ended: Mutex<Vec<String>>,
    /// Whether it refuses to keep another certificate.
    full: AtomicBool,
}

#[async_trait]
impl CertificateStore for Memory {
    async fn account_key(&self, new: &[u8]) -> Result<Vec<u8>, String> {
        self.requests.lock().unwrap().push(Instant::now());
        let mut kept = self.account_key.lock().unwrap();
        Ok(kept.get_or_insert_with(|| new.to_vec()).clone())
    }

    async fn certificate(&self, names: &[String]) -> Result<Option<Vec<u8>>, String> {
        let certificates = self.certificates.lock().unwrap();
        Ok(certificates.get(&names.join(",")).cloned())
    }

    async fn keep_certificate(&self, names: &[String], pem: &[u8]) -> Result<(), String> {
        if self.full.load(Relaxed) {
            return Err("the store is full".into());
        }
        let mut certificates = self.certificates.lock().unwrap();
        certificates.insert(names.join(","), pem.to_vec());
        Ok(())
    }

    async fn start_check(
        &self,
        name: &str,
        digest: &[u8],
        _lasting: Duration,
    ) -> Result<bool, String> {
        let mut checks = self.checks.lock().unwrap();
        let free = !checks.contains_key(name);
        if free {
            checks.insert(name.to_owned(), digest.to_vec());
        }
        Ok(free)
    }

    async fn check(&self, name: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self.checks.lock().unwrap().get(name).cloned())
    }

    async fn end_check(&self, name: &str) -> Result<(), String> {
        self.checks.lock().unwrap().remove(name);
        self.ended.lock().unwrap().push(name.to_owned());
        Ok(())
    }
}

/// A connection to `addr` as an authority makes one to check `name`: it offers the check's
/// protocol alone, and takes the certificate made for the check.
async fn check_connection(addr: SocketAddr, name: &'static str) -> TlsStream<TcpStream> {
    let mut config = ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyCertificate))
        .with_no_client_auth();
    config.alpn_protocols = vec![b"acme-tls/1".to_vec()];
    let tcp = TcpStream::connect(addr).await.unwrap();
    let name = ServerName::try_from(name).unwrap();
    let connector = TlsConnector::from(Arc::new(config));
    connector.connect(name, tcp).await.unwrap()
}

/// Takes any certificate: rustls refuses to read one with the check's extension.
#[derive(Debug)]
struct AnyCertificate;

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _certificate: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        let algorithms = aws_lc_rs::default_provider().signature_verification_algorithms;
        algorithms.supported_schemes()
    }
}
