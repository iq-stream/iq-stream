//! `ACME_DOMAIN` on servers that share a certificate store, as the members of a cluster do: each
//! answers the authority's check of a name another asked a certificate for, a name is checked by
//! one of them at a time, and a certificate the store cannot keep is served all the same. Over a
//! real exchange with Pebble (see `common::pebble`).
//!
//! This file holds one test, and must: its servers run in the test's own process, which trusts
//! Pebble through `SSL_CERT_FILE`, and a variable is set safely only while no other thread reads
//! the environment.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::pebble::{Folder, Pebble, handshake};
use common::{config, free_port};
use iq_stream::Server;
use iq_stream::config::Tls;
use iq_stream::http::{CertificateStore, Handler, Outcome, StreamRequest};
use iq_stream::stream::Registry;
use tokio::time::timeout;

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

#[tokio::test]
async fn servers_that_share_a_store_answer_each_other_s_checks_and_check_a_name_in_turn() {
    if std::net::TcpListener::bind("127.0.0.4:0").is_err() {
        println!("note: skipping the test of a shared store: it needs 127.0.0.2 to 127.0.0.4");
        return;
    }
    let folder = Folder::new("shared-store");
    let port = free_port();
    let Some(pebble) = Pebble::start(&folder, &port, NINETY_DAYS).await else {
        return;
    };
    // SAFETY: this is the only test of its process, and nothing else runs yet.
    unsafe { std::env::set_var("SSL_CERT_FILE", pebble.certificate_file()) };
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
    certificates: Mutex<HashMap<String, Vec<u8>>>,
    checks: Mutex<HashMap<String, Vec<u8>>>,
    /// Whether it refuses to keep another certificate.
    full: AtomicBool,
}

#[async_trait]
impl CertificateStore for Memory {
    async fn account_key(&self, new: &[u8]) -> Result<Vec<u8>, String> {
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
        Ok(())
    }
}
