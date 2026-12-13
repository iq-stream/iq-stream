//! Pebble, the test authority of Let's Encrypt, for the tests of `ACME_DOMAIN`: they run with
//! `pebble` and `pebble-challtestsrv` on the `PATH`, and pass with a printed note without them.

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::Request;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde_json::json;
use tokio::net::TcpStream;
use tokio::time::sleep;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

use super::{free_port, send};

/// A folder of the test's own, removed when dropped.
pub struct Folder(pub PathBuf);

impl Folder {
    pub fn new(test: &str) -> Folder {
        let folder = std::env::temp_dir().join(format!("iq-acme-{}-{test}", std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        Folder(folder)
    }

    pub fn path(&self, name: &str) -> String {
        self.0.join(name).to_str().unwrap().to_owned()
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A process, stopped when dropped.
pub struct Running(pub Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Pebble, and the DNS server it asks, which answers every name with 127.0.0.1 unless `point`
/// gave it another address.
pub struct Pebble {
    _processes: [Running; 2],
    port: String,
    management: SocketAddr,
    dns_management: SocketAddr,
    /// The certificate of Pebble's own HTTPS ports, and its file.
    certificate: (CertificateDer<'static>, String),
}

impl Pebble {
    /// A Pebble that checks domains on `check_port` and issues certificates that live `life`
    /// seconds. It trusts an earlier check of a domain again, as Let's Encrypt does for a
    /// renewal. `None` with a printed note when its programs are not installed.
    pub async fn start(folder: &Folder, check_port: &str, life: u32) -> Option<Pebble> {
        Self::launch(folder, check_port, life, "100").await
    }

    /// The same, but it checks a domain again for every certificate.
    pub async fn forgetful(folder: &Folder, check_port: &str, life: u32) -> Option<Pebble> {
        Self::launch(folder, check_port, life, "0").await
    }

    /// `reuse` is the share of orders, in percent, for which an earlier check is trusted again.
    async fn launch(folder: &Folder, check_port: &str, life: u32, reuse: &str) -> Option<Pebble> {
        let names = ["localhost".to_owned(), "127.0.0.1".to_owned()];
        let own = rcgen::generate_simple_self_signed(names).unwrap();
        let (certificate, key) = (folder.path("pebble.pem"), folder.path("pebble.key"));
        std::fs::write(&certificate, own.cert.pem()).unwrap();
        std::fs::write(&key, own.signing_key.serialize_pem()).unwrap();
        let [dns, dns_management, port, management] =
            [(); 4].map(|()| format!("127.0.0.1:{}", free_port()));
        let config = json!({"pebble": {
            "listenAddress": port,
            "managementListenAddress": management,
            "certificate": certificate,
            "privateKey": key,
            "tlsPort": check_port.parse::<u16>().unwrap(),
            "keyAlgorithm": "ecdsa",
            "profiles": {"default": {"description": "the tests' own", "validityPeriod": life}},
        }});
        std::fs::write(folder.path("pebble.json"), config.to_string()).unwrap();
        let mut dns_server = Command::new("pebble-challtestsrv");
        dns_server
            .args(["-dnsserver", &dns, "-management", &dns_management])
            .args(["-defaultIPv4", "127.0.0.1", "-defaultIPv6", ""])
            .args(["-http01", "", "-https01", "", "-tlsalpn01", "", "-doh", ""]);
        // It checks at once, and never asks for a request to be repeated.
        let mut pebble = Command::new("pebble");
        pebble
            .args(["-config", &folder.path("pebble.json"), "-dnsserver", &dns])
            .env("PEBBLE_VA_NOSLEEP", "1")
            .env("PEBBLE_WFE_NONCEREJECT", "0")
            .env("PEBBLE_AUTHZREUSE", reuse);
        let (Some(dns_server), Some(pebble)) = (installed(dns_server), installed(pebble)) else {
            println!(
                "note: skipping the tests of a real exchange: put pebble and pebble-challtestsrv on the PATH"
            );
            return None;
        };
        let pebble = Pebble {
            _processes: [dns_server, pebble],
            port: port.split_once(':').unwrap().1.to_owned(),
            management: management.parse().unwrap(),
            dns_management: dns_management.parse().unwrap(),
            certificate: (own.cert.der().clone(), certificate),
        };
        for address in [&dns, &dns_management, &port, &management] {
            until_listening(address).await;
        }
        Some(pebble)
    }

    /// The URL of its ACME directory under one of its two names, `localhost` and `127.0.0.1`.
    pub fn directory(&self, host: &str) -> String {
        format!("https://{host}:{}/dir", self.port)
    }

    /// What makes the server take its certificates from this Pebble, and trust it.
    pub fn settings(&self, host: &str) -> [(&'static str, String); 2] {
        [
            ("ACME_CA", self.directory(host)),
            ("SSL_CERT_FILE", self.certificate.1.clone()),
        ]
    }

    /// The file of the certificate of Pebble's own HTTPS port: what a server that asks it for
    /// certificates must trust, through `SSL_CERT_FILE`.
    pub fn certificate_file(&self) -> &str {
        &self.certificate.1
    }

    /// Makes `name` lead to `address` from now on, for Pebble's checks.
    pub async fn point(&self, name: &str, address: &str) {
        let record = json!({"host": name, "addresses": [address]}).to_string();
        let request = format!(
            "POST /add-a HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{record}",
            record.len()
        );
        let answer = send(self.dns_management, request).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    }

    /// The certificate at the root of those it issues: what its clients must trust.
    pub async fn root(&self) -> CertificateDer<'static> {
        let connection = handshake(self.management, "localhost", &self.certificate.0, &[]).await;
        let pem = get(connection.unwrap(), "/roots/0").await;
        CertificateDer::from_pem_slice(pem.as_bytes()).unwrap()
    }
}

/// The program running, or `None` when it is not installed.
pub fn installed(mut program: Command) -> Option<Running> {
    match program.stdout(Stdio::null()).spawn() {
        Ok(process) => Some(Running(process)),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => panic!("{program:?}: {error}"),
    }
}

pub async fn until_listening(address: &str) {
    for _ in 0..100 {
        if TcpStream::connect(address).await.is_ok() {
            return;
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("nothing listens on {address}");
}

/// A TLS handshake with `addr` as `name`, from a client that trusts `trusted` alone and offers
/// the protocols `alpn`.
pub async fn handshake(
    addr: SocketAddr,
    name: &'static str,
    trusted: &CertificateDer<'static>,
    alpn: &[&str],
) -> std::io::Result<TlsStream<TcpStream>> {
    let mut roots = RootCertStore::empty();
    roots.add(trusted.clone()).unwrap();
    let mut config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn.iter().map(|p| p.as_bytes().to_vec()).collect();
    let tcp = TcpStream::connect(addr).await?;
    let name = ServerName::try_from(name).unwrap();
    TlsConnector::from(Arc::new(config))
        .connect(name, tcp)
        .await
}

/// The body `GET path` is answered with over `connection`.
pub async fn get(connection: TlsStream<TcpStream>, path: &str) -> String {
    let (mut sender, connection) = http1::handshake(TokioIo::new(connection)).await.unwrap();
    tokio::spawn(connection);
    let request = Request::get(path)
        .header("host", "localhost")
        .body(String::new())
        .unwrap();
    let answer = sender.send_request(request).await.unwrap();
    let body = answer.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(body.to_vec()).unwrap()
}
