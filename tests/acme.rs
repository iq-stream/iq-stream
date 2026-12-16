//! `ACME_DOMAIN`: the server gets its certificate from an authority and renews it, over a real
//! exchange with Pebble, the test authority of Let's Encrypt. Those tests run with `pebble` and
//! `pebble-challtestsrv` on the `PATH`; without them they pass with a printed note.

mod common;

use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};
use std::time::Duration;

use common::pebble::{Folder, Pebble, Running, get, handshake};
use common::{SECRET, free_port, send};
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::timeout;
use tokio_rustls::rustls::pki_types::CertificateDer;

const DOMAIN: &str = "stream.example.test";
/// The certificate lifetime of Let's Encrypt, in seconds.
const NINETY_DAYS: u32 = 7_776_000;
/// A server with no settings but the tests' own.
const NO_SETTINGS: [(&str, &str); 0] = [];

#[tokio::test]
async fn the_server_gets_its_certificate_and_answers_https_with_it() {
    let folder = Folder::new("first");
    let port = free_port();
    let Some(pebble) = Pebble::start(&folder, &port, NINETY_DAYS).await else {
        return;
    };
    let mut server = Server::start(&folder, &port, &pebble.settings("localhost")).await;
    let requested = server.logged("certificate_requested").await;
    assert_eq!(requested["domain"], DOMAIN);
    assert_eq!(requested["authority"], pebble.directory("localhost"));
    let issued = server.logged("certificate_issued").await;
    assert_eq!(issued["domain"], DOMAIN);
    assert!(issued["not_after"].is_string(), "{issued}");
    let connection = handshake(server.addr, DOMAIN, &pebble.root().await, &[])
        .await
        .expect("a certificate of the domain that Pebble signed");
    assert!(get(connection, "/healthz").await.contains("ok"));
    for file in ["account.key", &format!("{DOMAIN}.pem")] {
        let file = folder.0.join("acme/localhost").join(file);
        let mode = std::fs::metadata(&file).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "{}", file.display());
    }
}

#[tokio::test]
async fn a_restart_serves_the_stored_certificate_and_asks_the_authority_for_nothing() {
    let folder = Folder::new("restart");
    let port = free_port();
    let Some(pebble) = Pebble::start(&folder, &port, NINETY_DAYS).await else {
        return;
    };
    let settings = pebble.settings("localhost");
    let mut server = Server::start(&folder, &port, &settings).await;
    server.logged("certificate_issued").await;
    let root = pebble.root().await;
    let first = presented(server.addr, &root).await;
    drop(server);
    // The authority is gone: were the server to need it, there would be no certificate.
    drop(pebble);
    let mut server = Server::start(&folder, &port, &settings).await;
    assert_eq!(presented(server.addr, &root).await, first);
    assert_eq!(server.logged_within("certificate_requested", 1).await, None);
}

#[tokio::test]
async fn a_certificate_is_renewed_when_a_third_of_its_life_is_left_without_a_restart() {
    let folder = Folder::new("renewal");
    let port = free_port();
    // Certificates that live 15 seconds are renewed 10 seconds after they are issued.
    let Some(pebble) = Pebble::start(&folder, &port, 15).await else {
        return;
    };
    let mut server = Server::start(&folder, &port, &pebble.settings("localhost")).await;
    server.logged("certificate_issued").await;
    let root = pebble.root().await;
    let first = presented(server.addr, &root).await;
    assert_eq!(server.logged_within("certificate_requested", 5).await, None);
    server.logged("certificate_issued").await;
    assert_ne!(presented(server.addr, &root).await, first);
}

#[tokio::test]
async fn a_check_that_fails_is_logged_in_the_authority_s_words_and_tried_again_later() {
    let folder = Folder::new("failed-check");
    let (port, plain_port) = (free_port(), free_port());
    // Pebble checks the domain on a port nothing listens on, as if port 443 did not reach the
    // server.
    let unreachable = free_port();
    let Some(pebble) = Pebble::start(&folder, &unreachable, NINETY_DAYS).await else {
        return;
    };
    let settings = [
        &pebble.settings("localhost")[..],
        &[("PLAIN_PORT", plain_port.clone())],
    ]
    .concat();
    let mut server = Server::start(&folder, &port, &settings).await;
    let failed = server.logged("certificate_request_failed").await;
    let reason = format!("Failed to connect to 127.0.0.1:{unreachable} for the tls-alpn-01");
    assert!(
        failed["error"].as_str().unwrap().contains(&reason),
        "{failed}"
    );
    assert_eq!(failed["retry_in_s"], 60);
    assert_without_a_certificate_only_the_plain_port_answers(&server, &plain_port).await;
}

#[tokio::test]
async fn another_authority_has_a_folder_and_a_certificate_of_its_own() {
    let folder = Folder::new("authorities");
    let port = free_port();
    let Some(pebble) = Pebble::start(&folder, &port, NINETY_DAYS).await else {
        return;
    };
    let root = pebble.root().await;
    // The one Pebble under two host names stands for two authorities, as staging and production.
    let mut certificates = Vec::new();
    for host in ["localhost", "127.0.0.1"] {
        let mut server = Server::start(&folder, &port, &pebble.settings(host)).await;
        let requested = server.logged("certificate_requested").await;
        assert_eq!(requested["authority"], pebble.directory(host));
        server.logged("certificate_issued").await;
        certificates.push(presented(server.addr, &root).await);
        let stored = folder.0.join("acme").join(host);
        assert!(stored.join(format!("{DOMAIN}.pem")).exists(), "{host}");
    }
    assert_ne!(certificates[0], certificates[1]);
}

#[tokio::test]
async fn before_its_first_certificate_the_server_listens_and_keeps_trying() {
    let folder = Folder::new("unreachable");
    let (port, plain_port) = (free_port(), free_port());
    let mut server = Server::start(&folder, &port, &[("PLAIN_PORT", &plain_port)]).await;
    let failed = server.logged("certificate_request_failed").await;
    assert!(failed["error"].is_string(), "{failed}");
    assert_eq!(failed["retry_in_s"], 60);
    assert_without_a_certificate_only_the_plain_port_answers(&server, &plain_port).await;
}

#[tokio::test]
async fn a_stored_certificate_serves_from_the_start_but_not_as_the_answer_to_a_check() {
    let folder = Folder::new("stored");
    // rcgen's default: valid until the year 4096, so not due for renewal.
    let stored = rcgen::generate_simple_self_signed([DOMAIN.to_owned()]).unwrap();
    let pem = format!(
        "{}{}",
        stored.signing_key.serialize_pem(),
        stored.cert.pem()
    );
    std::fs::create_dir_all(folder.0.join("acme/localhost")).unwrap();
    std::fs::write(folder.path(&format!("acme/localhost/{DOMAIN}.pem")), pem).unwrap();
    let mut server = Server::start(&folder, &free_port(), &NO_SETTINGS).await;
    let trusted = stored.cert.der();
    assert_eq!(presented(server.addr, trusted).await, *trusted);
    assert_eq!(server.logged_within("certificate_requested", 1).await, None);
    // Only an authority asks for the check's protocol alone, and no check is under way.
    let check = handshake(server.addr, DOMAIN, trusted, &["acme-tls/1"]).await;
    assert!(check.is_err());
    let browser = handshake(server.addr, DOMAIN, trusted, &["acme-tls/1", "http/1.1"]).await;
    assert_eq!(
        browser.unwrap().get_ref().1.alpn_protocol(),
        Some(&b"http/1.1"[..])
    );
}

#[tokio::test]
async fn a_stored_certificate_that_cannot_be_used_is_requested_again_at_once() {
    let folder = Folder::new("unusable");
    let certificate = rcgen::generate_simple_self_signed([DOMAIN.to_owned()]).unwrap();
    let another_key = rcgen::KeyPair::generate().unwrap();
    let mismatched = format!("{}{}", another_key.serialize_pem(), certificate.cert.pem());
    std::fs::create_dir_all(folder.0.join("acme/localhost")).unwrap();
    for pem in [mismatched.as_str(), "not a certificate"] {
        std::fs::write(folder.path(&format!("acme/localhost/{DOMAIN}.pem")), pem).unwrap();
        let mut server = Server::start(&folder, &free_port(), &NO_SETTINGS).await;
        server.logged("certificate_requested").await;
    }
}

#[test]
fn a_folder_the_server_cannot_write_in_stops_startup_and_the_message_names_the_fix() {
    let folder = Folder::new("unwritable");
    std::fs::write(folder.path("file"), "").unwrap();
    let dir = folder.path("file/acme");
    let output = Server::command(&folder, &free_port(), &[("ACME_DIR", &dir)])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    // SAFETY: geteuid has no preconditions.
    let user = unsafe { libc::geteuid() };
    let message = format!(
        "ACME_DIR: cannot write in {dir}/localhost: Not a directory (os error 20). \
         The folder must belong to the user the server runs as (uid {user}); ACME_DIR can name another folder\n"
    );
    assert_eq!(String::from_utf8(output.stderr).unwrap(), message);
}

#[test]
fn a_folder_that_belongs_to_another_user_stops_startup() {
    // SAFETY: geteuid has no preconditions.
    let user = unsafe { libc::geteuid() };
    let other = if user == 65534 { 65533 } else { 65534 };
    // `ACME_DIR` itself, then the authority's folder in it.
    for (test, given_away) in [("not-owned-dir", "acme"), ("not-owned", "acme/localhost")] {
        let folder = Folder::new(test);
        let dir = folder.path(given_away);
        std::fs::create_dir_all(&dir).unwrap();
        if std::os::unix::fs::chown(&dir, Some(other), Some(other)).is_err() {
            println!("note: skipping the test of the folder's owner: only root can give it away");
            return;
        }
        let mut command = Server::command(&folder, &free_port(), &[] as &[(&str, &str)]);
        let mut server = Running(command.spawn().unwrap());
        let exited = (0..250).find_map(|_| {
            std::thread::sleep(Duration::from_millis(20));
            server.0.try_wait().unwrap()
        });
        let code = exited.map(|status| status.code());
        assert_eq!(code, Some(Some(1)), "it went on in {dir}, of uid {other}");
        let mut stderr = String::new();
        let output = server.0.stderr.as_mut().unwrap();
        output.read_to_string(&mut stderr).unwrap();
        let message = format!(
            "ACME_DIR: {dir} belongs to uid {other}. \
             The folder must belong to the user the server runs as (uid {user}); ACME_DIR can name another folder\n"
        );
        assert_eq!(stderr, message);
    }
}

async fn assert_without_a_certificate_only_the_plain_port_answers(server: &Server, plain: &str) {
    let anyone = rcgen::generate_simple_self_signed([DOMAIN.to_owned()]).unwrap();
    let https = handshake(server.addr, DOMAIN, anyone.cert.der(), &[]).await;
    assert!(https.is_err());
    let plain = SocketAddr::from(([127, 0, 0, 1], plain.parse().unwrap()));
    let health = "GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    let answer = send(plain, health.to_owned()).await;
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
}

/// The server binary, getting the certificate of `DOMAIN` into the folder's `acme`, from an
/// authority nobody answers at unless its settings name a Pebble: never from Let's Encrypt.
struct Server {
    _process: Running,
    addr: SocketAddr,
    log: UnboundedReceiver<Value>,
}

impl Server {
    /// The binary in `folder`, with the single app `demo-app` and `settings` as its whole
    /// environment.
    fn command(folder: &Folder, port: &str, settings: &[(&str, impl AsRef<OsStr>)]) -> Command {
        let acme_dir = folder.path("acme");
        let defaults = [
            ("APP_KEY", "demo-app"),
            ("APP_SECRET", SECRET),
            ("HOST", "127.0.0.1"),
            ("PORT", port),
            ("ACME_DOMAIN", DOMAIN),
            ("ACME_DIR", acme_dir.as_str()),
            ("ACME_CA", "https://localhost:1/dir"),
        ];
        let mut command = Command::new(env!("CARGO_BIN_EXE_iq-stream"));
        command.current_dir(&folder.0).env_clear();
        command.envs(defaults);
        command.envs(settings.iter().map(|(name, value)| (name, value)));
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        command
    }

    /// Starts it on `port`, and waits until it listens.
    async fn start(folder: &Folder, port: &str, settings: &[(&str, impl AsRef<OsStr>)]) -> Server {
        let mut command = Self::command(folder, port, settings);
        let mut process = command.stderr(Stdio::inherit()).spawn().unwrap();
        let stdout = BufReader::new(process.stdout.take().unwrap());
        let (entries, log) = unbounded_channel();
        std::thread::spawn(move || {
            let mut lines = stdout.lines().map_while(Result::ok);
            lines.try_for_each(|line| entries.send(serde_json::from_str(&line).unwrap()))
        });
        let mut server = Server {
            _process: Running(process),
            addr: SocketAddr::from(([127, 0, 0, 1], port.parse().unwrap())),
            log,
        };
        server.logged("listening").await;
        server
    }

    /// The next log entry named `message`, passing over the others.
    async fn logged(&mut self, message: &str) -> Value {
        let entry = self.logged_within(message, 30).await;
        entry.unwrap_or_else(|| panic!("the server never logged {message}"))
    }

    /// The same, when it comes within `seconds`.
    async fn logged_within(&mut self, message: &str, seconds: u64) -> Option<Value> {
        let named = async {
            loop {
                let entry = self.log.recv().await?;
                if entry["message"] == message {
                    return Some(entry);
                }
            }
        };
        timeout(Duration::from_secs(seconds), named).await.ok()?
    }
}

/// The certificate a new handshake with the server gets, once verified against `trusted`.
async fn presented(addr: SocketAddr, trusted: &CertificateDer<'static>) -> CertificateDer<'static> {
    let connection = handshake(addr, DOMAIN, trusted, &[]).await.unwrap();
    connection.get_ref().1.peer_certificates().unwrap()[0].clone()
}
