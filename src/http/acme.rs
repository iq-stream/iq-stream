//! `ACME_DOMAIN`: the server gets the certificate of its names from a certificate authority,
//! Let's Encrypt unless `ACME_CA` names another, and renews it before it expires. To check that
//! the server holds a name, the authority connects to the HTTPS port of that name asking for the
//! protocol `acme-tls/1`, and must be shown a certificate made for that one check (RFC 8737).
//! What the check must be shown is in the store, so servers that share one answer for each other.
//! Before it asks for a check, the server makes that connection itself: the authority looks once
//! the server can be found.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::error::Error;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::net::IpAddr;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use instant_acme::{
    Account, AuthorizationStatus, ChallengeType, Identifier, Key, NewOrder, Order, OrderStatus,
    RetryPolicy,
};
use parking_lot::Mutex;
use rcgen::{CertificateParams, CustomExtension, DistinguishedName, KeyPair};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::aws_lc_rs::sign::any_ecdsa_type;
use tokio_rustls::rustls::crypto::{CryptoProvider, aws_lc_rs};
use tokio_rustls::rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime,
};
use tokio_rustls::rustls::sign::{CertifiedKey, SingleCertAndKey};
use tokio_rustls::rustls::{
    self, CertificateError, ClientConfig, DigitallySignedStruct, ServerConfig, SignatureScheme,
};

use super::handler::{CertificateStore, Handler};
use super::tls::{ACME_TLS, Certificate};
use crate::clock;
use crate::config::Acme;

/// The authority is asked whether it has checked the domain, then whether it has issued the
/// certificate, again and again but less and less often, for up to a minute each. The crate's
/// own default stops asking after 8 seconds, before an authority that cannot reach the server
/// has said so.
const PATIENCE: RetryPolicy = RetryPolicy::new()
    .backoff(1.5)
    .timeout(Duration::from_secs(120));
/// A request the authority leaves without an answer is given up after this long, and tried again
/// like any other that failed.
const GIVE_UP_AFTER: Duration = Duration::from_secs(300);
/// The longest sleep before the clock is read again: it can be set while the server waits.
const CLOCK_CHECK: Duration = Duration::from_secs(3600);
/// How often a check that waits for another check of its name to end looks again.
const TURN_CHECK: Duration = Duration::from_secs(1);
/// The port an authority looks for a name on (RFC 8737).
const HTTPS_PORT: u16 = 443;
/// How long the server looks for itself where the authority will, before it asks the authority to
/// look all the same: a load balancer takes a while to send a server that just started its first
/// connection, and some networks never let a server reach its own public address.
const FOUND_WITHIN: Duration = Duration::from_secs(120);
/// How long one such look may take.
const LOOK_WITHIN: Duration = Duration::from_secs(5);

type Failure = Box<dyn Error + Send + Sync>;

/// Where the certificates of `acme` are kept: where the handler says, else in its folder.
pub(super) fn certificate_store(
    acme: &Acme,
    handler: Option<&dyn Handler>,
) -> Result<Arc<dyn CertificateStore>, String> {
    match handler.and_then(Handler::certificate_store) {
        Some(store) => Ok(store),
        None => Ok(Arc::new(Folder::open(&acme.folder)?)),
    }
}

/// Serves the certificate the store keeps for the names, when it keeps one: a server that starts
/// again answers HTTPS at once, and asks the authority for nothing until that one is due.
pub(super) async fn serve_kept(
    acme: &Acme,
    store: &dyn CertificateStore,
    certificate: &Certificate,
) -> Result<(), String> {
    let kept = store.certificate(&acme.domains).await;
    let kept = kept.map_err(|error| format!("the certificate of ACME_DOMAIN: {error}"))?;
    if let Some(pem) = kept
        && let Err(error) = certificate.serve(&pem)
    {
        tracing::warn!(message = "certificate_reload_failed", %error);
    }
    Ok(())
}

/// Requests a certificate when there is none, and again whenever a third of its life is left.
/// A request that fails is tried again later, while the current certificate keeps serving.
pub(super) async fn keep_renewed(
    acme: Acme,
    store: Arc<dyn CertificateStore>,
    certificate: Arc<Certificate>,
) {
    let domain = acme.domains.join(",");
    let domain = domain.as_str();
    let mut failures = 0;
    loop {
        until_due(&certificate).await;
        tracing::info!(
            message = "certificate_requested",
            domain,
            authority = acme.ca
        );
        let mut checks = Vec::new();
        let request = request(&acme, &*store, &certificate, &mut checks);
        let outcome = match timeout(GIVE_UP_AFTER, request).await {
            Ok(outcome) => outcome,
            Err(_) => Err("the authority did not answer in time".into()),
        };
        for name in checks {
            // One that cannot be ended is forgotten on its own.
            let _ = store.end_check(&name).await;
        }
        match outcome {
            Ok(()) => {
                failures = 0;
                let not_after = certificate
                    .validity()
                    .map(|(_, not_after)| clock::iso8601(not_after * 1000));
                tracing::info!(message = "certificate_issued", domain, not_after);
            }
            Err(error) => {
                let retry_in = retry_delay(failures);
                failures += 1;
                tracing::warn!(
                    message = "certificate_request_failed",
                    domain,
                    error = reason(&*error),
                    retry_in_s = retry_in.as_secs(),
                );
                sleep(retry_in).await;
            }
        }
    }
}

/// Waits until the certificate is due for renewal; not at all when there is none.
async fn until_due(certificate: &Certificate) {
    while let Some((not_before, not_after)) = certificate.validity() {
        let wait = (renew_at(not_before, not_after) * 1000).saturating_sub(clock::unix_ms());
        if wait == 0 {
            return;
        }
        sleep(Duration::from_millis(wait).min(CLOCK_CHECK)).await;
    }
}

/// The second a certificate is renewed: when a third of its life is left, as Let's Encrypt asks
/// of its clients, whatever that life is.
fn renew_at(not_before: u64, not_after: u64) -> u64 {
    not_after - not_after.saturating_sub(not_before) / 3
}

/// How long after a request that failed the next one is made: a minute, 10, 100, then a day.
/// Let's Encrypt refuses a domain whose check failed 5 times within an hour.
fn retry_delay(failures: u32) -> Duration {
    Duration::from_secs(match failures {
        0 => 60,
        1 => 600,
        2 => 6_000,
        _ => 86_400,
    })
}

/// The error and what caused it: a connection that failed says why only in its causes. A cause
/// the error quotes already is not said twice.
fn reason(error: &(dyn Error + 'static)) -> String {
    let mut reason = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        let quoted = error.to_string();
        if !reason.ends_with(&quoted) {
            reason = format!("{reason}: {quoted}");
        }
        cause = error.source();
    }
    reason
}

/// Orders a certificate of the names, proves to the authority that the server holds them, and
/// takes the certificate it issues, with a new key. `checks` gets the names whose check it
/// started, for the caller to end.
async fn request(
    acme: &Acme,
    store: &dyn CertificateStore,
    certificate: &Certificate,
    checks: &mut Vec<String>,
) -> Result<(), Failure> {
    let account = account(acme, store).await?;
    let names: Vec<_> = acme.domains.iter().cloned().map(Identifier::Dns).collect();
    let mut order = account.new_order(&NewOrder::new(&names)).await?;
    answer_checks(acme, &mut order, store, checks).await?;
    let key = KeyPair::generate()?;
    order
        .finalize_csr(&signing_request(&acme.domains, &key)?)
        .await?;
    let chain = order.poll_certificate(&PATIENCE).await?;
    let pem = format!("{}{chain}", key.serialize_pem());
    certificate.serve(pem.as_bytes())?;
    // The server answers with it whether it is kept or not: asking for another would only bring
    // the authority's limits closer.
    if let Err(error) = store.keep_certificate(&acme.domains, pem.as_bytes()).await {
        tracing::error!(message = "certificate_not_kept", %error);
    }
    Ok(())
}

/// The server's account at the authority, which knows it by its key: the key the store keeps, or
/// a new one, kept before the authority sees it.
async fn account(acme: &Acme, store: &dyn CertificateStore) -> Result<Account, Failure> {
    let (_, new) = Key::generate_pkcs8()?;
    let der = store.account_key(new.secret_pkcs8_der()).await?;
    let key = (account_key(&der)?, PrivateKeyDer::Pkcs8(der.into()));
    let (account, _) = Account::builder()?
        .create_from_key(key, acme.ca.clone())
        .await?;
    Ok(account)
}

fn account_key(der: &[u8]) -> Result<Key, instant_acme::Error> {
    Key::from_pkcs8_der(PrivatePkcs8KeyDer::from(der))
}

/// Has the authority check that the server holds the names. For the connection it makes to the
/// HTTPS port of each, the store holds what the authority expects there, and the server makes that
/// connection first.
async fn answer_checks(
    acme: &Acme,
    order: &mut Order,
    store: &dyn CertificateStore,
    checks: &mut Vec<String>,
) -> Result<(), Failure> {
    let found_by = Instant::now() + FOUND_WITHIN;
    let mut authorizations = order.authorizations();
    while let Some(authorization) = authorizations.next().await {
        let mut authorization = authorization?;
        // The authority still trusts an earlier check of the name.
        if authorization.status == AuthorizationStatus::Valid {
            continue;
        }
        let mut challenge = authorization
            .challenge(ChallengeType::TlsAlpn01)
            .ok_or("the authority does not check domains on the HTTPS port (tls-alpn-01)")?;
        let name = challenge.identifier().to_string();
        let digest = challenge.key_authorization().digest();
        // Servers that share a store check a name they share one at a time.
        while !store
            .start_check(&name, digest.as_ref(), GIVE_UP_AFTER)
            .await?
        {
            sleep(TURN_CHECK).await;
        }
        checks.push(name.clone());
        if !on_this_machine(&acme.ca) {
            until_answered(&name, HTTPS_PORT, digest.as_ref(), found_by).await;
        }
        challenge.set_ready().await?;
    }
    match order.poll_ready(&PATIENCE).await? {
        OrderStatus::Ready => Ok(()),
        _ => Err(refusal(order).await),
    }
}

/// Whether the authority runs on this machine, as the test authority Pebble does. It looks for a
/// name on a port it was told, not on the HTTPS port, so the server cannot look there first.
fn on_this_machine(ca: &str) -> bool {
    let ca = ca.parse::<hyper::Uri>().ok();
    let host = ca.as_ref().and_then(|ca| ca.host()).unwrap_or_default();
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host == "localhost"
        || host
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

/// Waits until a connection to `port` of `name` is answered as the authority's check must be. An
/// authority allows few failed checks, Let's Encrypt 5 an hour, and its check comes within a
/// second or two: before a load balancer sends a server that just started anything, or while a
/// port is still closed. After `deadline` the authority is asked all the same.
async fn until_answered(name: &str, port: u16, digest: &[u8], deadline: Instant) {
    let answered = async {
        let mut reported = false;
        loop {
            let error = match timeout(LOOK_WITHIN, answer(name, port, digest)).await {
                Ok(Ok(())) => return,
                Ok(Err(error)) => error.to_string(),
                Err(_) => "timed out".to_owned(),
            };
            if !reported {
                tracing::warn!(message = "certificate_check_unanswered", domain = name, %error);
                reported = true;
            }
            sleep(TURN_CHECK).await;
        }
    };
    let _ = timeout_at(deadline, answered).await;
}

/// One connection to `port` of `name`, greeted as an authority greets it: `Ok` when the answer is
/// the certificate made for the check that carries `digest`.
async fn answer(name: &str, port: u16, digest: &[u8]) -> io::Result<()> {
    let provider = Arc::new(aws_lc_rs::default_provider());
    let trusted = Arc::new(CheckCertificate {
        digest: digest.to_vec(),
        provider: provider.clone(),
    });
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .dangerous()
        .with_custom_certificate_verifier(trusted)
        .with_no_client_auth();
    config.alpn_protocols = vec![ACME_TLS.to_vec()];
    let host = ServerName::try_from(name.to_owned()).map_err(io::Error::other)?;
    let tcp = TcpStream::connect((name, port)).await?;
    TlsConnector::from(Arc::new(config))
        .connect(host, tcp)
        .await?;
    Ok(())
}

/// Trusts one certificate: the one made for the check that carries `digest`.
#[derive(Debug)]
struct CheckCertificate {
    digest: Vec<u8>,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for CheckCertificate {
    fn verify_server_cert(
        &self,
        certificate: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        // No certificate holds the 32 bytes of a digest by chance: one that does is the check's.
        let mut parts = certificate.windows(self.digest.len());
        if parts.any(|part| part == self.digest) {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(CertificateError::ApplicationVerificationFailure.into())
        }
    }

    // The handshake's signature is left unchecked: rustls refuses to read a certificate with the
    // check's extension, and nothing is trusted on the strength of this connection, which only
    // tells the server when to ask the authority.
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
        let algorithms = &self.provider.signature_verification_algorithms;
        algorithms.supported_schemes()
    }
}

/// What an authority that checks `name` is answered with: the certificate made for the check of
/// that name that runs, whichever of the servers that share the store started it.
pub(super) async fn check_answer(
    store: &dyn CertificateStore,
    name: &str,
) -> io::Result<Arc<ServerConfig>> {
    let digest = store.check(name).await.map_err(io::Error::other)?;
    let digest = digest.ok_or_else(|| io::Error::other(format!("no check of {name} runs")))?;
    let certificate = challenge_certificate(name, &digest).map_err(io::Error::other)?;
    let mut config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(SingleCertAndKey::from(certificate)));
    config.alpn_protocols = vec![ACME_TLS.to_vec()];
    Ok(Arc::new(config))
}

/// What the authority found when its check of the domain failed, in its own words.
async fn refusal(order: &mut Order) -> Failure {
    let mut authorizations = order.authorizations();
    while let Some(Ok(authorization)) = authorizations.next().await {
        let mut problems = authorization.challenges.iter();
        if let Some(problem) = problems.find_map(|challenge| challenge.error.clone()) {
            return problem.into();
        }
    }
    "the authority refused the order without saying why".into()
}

/// The certificate the authority must be shown when it checks the domain: self-signed, for the
/// domain, and carrying the digest of the token it gave the account for this check.
fn challenge_certificate(domain: &str, digest: &[u8]) -> Result<CertifiedKey, Failure> {
    let mut params = CertificateParams::new(vec![domain.to_owned()])?;
    params.custom_extensions = vec![CustomExtension::new_acme_identifier(digest)];
    let key = KeyPair::generate()?;
    let certificate = params.self_signed(&key)?;
    let key = any_ecdsa_type(&PrivateKeyDer::from(key))?;
    Ok(CertifiedKey::new(vec![certificate.der().clone()], key))
}

/// The request for a certificate of the names and nothing else: authorities refuse a subject
/// that is not one of them, and rcgen fills one in.
fn signing_request(names: &[String], key: &KeyPair) -> Result<Vec<u8>, rcgen::Error> {
    let mut params = CertificateParams::new(names.to_vec())?;
    params.distinguished_name = DistinguishedName::new();
    Ok(params.serialize_request(key)?.der().to_vec())
}

/// The store of a server on its own: the account's key and the certificate in files of the folder
/// of `ACME_DIR`, the checks that run in memory.
struct Folder {
    path: PathBuf,
    checks: Mutex<HashMap<String, Vec<u8>>>,
}

impl Folder {
    /// Makes the folder, and checks that the server can write there before the authority is asked
    /// for anything: a certificate that cannot be kept would be requested again at every start,
    /// until the authority refuses.
    fn open(path: &Path) -> Result<Self, String> {
        // SAFETY: geteuid has no preconditions.
        let user = unsafe { libc::geteuid() };
        let refused = |problem: String| {
            format!(
                "ACME_DIR: {problem}. The folder must belong to the user the server runs as (uid {user}); ACME_DIR can name another folder"
            )
        };
        let cannot_write =
            |error: io::Error| refused(format!("cannot write in {}: {error}", path.display()));
        // `ACME_DIR`, then the authority's folder in it, each checked before anything is written
        // there: its owner could plant a link that leads a write elsewhere.
        let acme_dir = path.parent().unwrap_or(path);
        for folder in [acme_dir, path] {
            std::fs::create_dir_all(folder).map_err(cannot_write)?;
            let owner = std::fs::metadata(folder).map_err(cannot_write)?.uid();
            if owner != user {
                return Err(refused(format!(
                    "{} belongs to uid {owner}",
                    folder.display()
                )));
            }
        }
        let probe = path.join("writable");
        std::fs::write(&probe, "")
            .and_then(|()| std::fs::remove_file(&probe))
            .map_err(cannot_write)?;
        Ok(Self {
            path: path.to_owned(),
            checks: Mutex::default(),
        })
    }

    /// The file the certificate of `names` is kept in, with its key.
    fn certificate_file(&self, names: &[String]) -> PathBuf {
        self.path.join(format!("{}.pem", names.join(",")))
    }
}

#[async_trait]
impl CertificateStore for Folder {
    async fn account_key(&self, new: &[u8]) -> Result<Vec<u8>, String> {
        let file = self.path.join("account.key");
        match std::fs::read(&file) {
            Ok(kept) if account_key(&kept).is_ok() => Ok(kept),
            _ => {
                store(&file, new)?;
                Ok(new.to_vec())
            }
        }
    }

    async fn certificate(&self, names: &[String]) -> Result<Option<Vec<u8>>, String> {
        Ok(std::fs::read(self.certificate_file(names)).ok())
    }

    async fn keep_certificate(&self, names: &[String], pem: &[u8]) -> Result<(), String> {
        store(&self.certificate_file(names), pem)
    }

    async fn start_check(
        &self,
        name: &str,
        digest: &[u8],
        _lasting: Duration,
    ) -> Result<bool, String> {
        match self.checks.lock().entry(name.to_owned()) {
            Entry::Occupied(_) => Ok(false),
            Entry::Vacant(free) => {
                free.insert(digest.to_vec());
                Ok(true)
            }
        }
    }

    async fn check(&self, name: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self.checks.lock().get(name).cloned())
    }

    async fn end_check(&self, name: &str) -> Result<(), String> {
        self.checks.lock().remove(name);
        Ok(())
    }
}

/// Writes a file that only the server's user can read, all at once: whoever reads it finds the
/// old contents or the new ones, never a part.
fn store(file: &Path, contents: &[u8]) -> Result<(), String> {
    let partial = file.with_extension("partial");
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true).mode(0o600);
    options
        .open(&partial)
        .and_then(|mut partial| partial.write_all(contents))
        .and_then(|()| std::fs::rename(&partial, file))
        .map_err(|error| format!("{}: {error}", file.display()))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use crate::config::Tls;

    const DAY: u64 = 86_400;

    #[test]
    fn a_certificate_is_renewed_when_a_third_of_its_life_is_left() {
        let issued = 1_800_000_000;
        for (life, renewed_after) in [(90, 60), (45, 30), (6, 4)] {
            let renewed = renew_at(issued, issued + life * DAY);
            assert_eq!(renewed, issued + renewed_after * DAY, "{life} days");
        }
    }

    #[test]
    fn a_failed_request_is_tried_again_after_a_minute_then_10_then_100_then_every_day() {
        let delays: Vec<u64> = (0..5).map(|n| retry_delay(n).as_secs()).collect();
        assert_eq!(delays, [60, 600, 6_000, DAY, DAY]);
    }

    #[test]
    fn the_challenge_certificate_is_for_the_domain_and_carries_the_digest() {
        let digest = [7; 32];
        let challenge = challenge_certificate("stream.example.com", &digest).unwrap();
        let der = challenge.cert[0].as_ref();
        let holds = |part: &[u8]| der.windows(part.len()).any(|window| window == part);
        assert!(holds(b"stream.example.com"));
        // The acmeIdentifier extension of RFC 8737: its OID, critical, then the digest.
        let oid = [0x06, 0x08, 0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x01, 0x1f];
        let extension = [
            &oid[..],
            &[0x01, 0x01, 0xff, 0x04, 0x22, 0x04, 0x20],
            &digest,
        ]
        .concat();
        assert!(holds(&extension));
    }

    #[test]
    fn the_signing_request_names_the_domain_and_no_other_subject() {
        let key = KeyPair::generate().unwrap();
        let request = signing_request(&["stream.example.com".to_owned()], &key).unwrap();
        let holds = |part: &[u8]| request.windows(part.len()).any(|window| window == part);
        assert!(holds(b"stream.example.com"));
        assert!(!holds(b"rcgen"));
    }

    #[test]
    fn a_stored_file_is_private_and_replaced_whole() {
        let acme_dir = std::env::temp_dir().join(format!("iq-acme-store-{}", std::process::id()));
        let folder = acme_dir.join("ca.example");
        Folder::open(&folder).unwrap();
        let file = folder.join("stream.example.com.pem");
        for contents in ["the first certificate", "the next"] {
            store(&file, contents.as_bytes()).unwrap();
            assert_eq!(std::fs::read_to_string(&file).unwrap(), contents);
            let mode = std::fs::metadata(&file).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let left: Vec<_> = std::fs::read_dir(&folder)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(left, ["stream.example.com.pem"]);
        std::fs::remove_dir_all(&acme_dir).unwrap();
    }

    /// A folder of the test's own, in an `ACME_DIR` of its own, which the caller removes.
    fn folder(test: &str) -> (PathBuf, Folder) {
        let acme_dir = std::env::temp_dir().join(format!("iq-acme-{test}-{}", std::process::id()));
        let folder = Folder::open(&acme_dir.join("ca.example")).unwrap();
        (acme_dir, folder)
    }

    #[tokio::test]
    async fn the_folder_keeps_the_first_account_key_and_a_certificate_under_all_its_names() {
        let (path, folder) = folder("kept");
        let (_, first) = Key::generate_pkcs8().unwrap();
        let (_, second) = Key::generate_pkcs8().unwrap();
        for new in [&first, &second] {
            let kept = folder.account_key(new.secret_pkcs8_der()).await.unwrap();
            assert_eq!(kept, first.secret_pkcs8_der());
        }
        let names = ["one.example.com".to_owned(), "two.example.com".to_owned()];
        assert_eq!(folder.certificate(&names).await, Ok(None));
        folder.keep_certificate(&names, b"of both").await.unwrap();
        assert_eq!(
            folder.certificate(&names).await,
            Ok(Some(b"of both".to_vec()))
        );
        assert_eq!(folder.certificate(&names[..1]).await, Ok(None));
        let of_both = folder.path.join("one.example.com,two.example.com.pem");
        assert!(of_both.exists());
        std::fs::remove_dir_all(&path).unwrap();
    }

    #[tokio::test]
    async fn a_name_has_one_check_at_a_time_and_its_digest_until_it_ends() {
        let (path, folder) = folder("checks");
        let (name, minute) = ("stream.example.com", Duration::from_secs(60));
        assert_eq!(folder.start_check(name, b"first", minute).await, Ok(true));
        assert_eq!(folder.start_check(name, b"second", minute).await, Ok(false));
        assert_eq!(folder.check(name).await, Ok(Some(b"first".to_vec())));
        assert_eq!(folder.check("other.example.com").await, Ok(None));
        folder.end_check(name).await.unwrap();
        assert_eq!(folder.check(name).await, Ok(None));
        assert_eq!(folder.start_check(name, b"second", minute).await, Ok(true));
        std::fs::remove_dir_all(&path).unwrap();
    }

    #[test]
    fn only_an_authority_on_another_machine_looks_for_names_on_their_https_port() {
        let here = ["https://localhost:14000/dir", "https://127.0.0.1:14000/dir"];
        for ca in here.into_iter().chain(["https://[::1]:14000/dir"]) {
            assert!(on_this_machine(ca), "{ca}");
        }
        let elsewhere = "https://acme-v02.api.letsencrypt.org/directory";
        for ca in [elsewhere, "https://ca.internal/acme/directory"] {
            assert!(!on_this_machine(ca), "{ca}");
        }
    }

    /// The HTTPS port of a server that answers checks with what `store` holds, on this machine.
    async fn answering(store: Arc<dyn CertificateStore>) -> u16 {
        let acme = Acme {
            domains: vec!["localhost".into()],
            folder: PathBuf::new(),
            ca: String::new(),
        };
        let (acceptor, _) = crate::http::tls::acceptor(&Tls::Acme(acme), false).unwrap();
        let acceptor = acceptor.answering(store);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                tokio::spawn(async move { acceptor.accept(tcp).await });
            }
        });
        port
    }

    #[tokio::test]
    async fn the_server_s_own_look_is_answered_only_by_the_check_that_carries_its_digest() {
        let (path, folder) = folder("answer");
        let store: Arc<dyn CertificateStore> = Arc::new(folder);
        let port = answering(store.clone()).await;
        let (digest, minute) = ([7; 32], Duration::from_secs(60));
        assert!(answer("localhost", port, &digest).await.is_err());
        assert_eq!(
            store.start_check("localhost", &digest, minute).await,
            Ok(true)
        );
        answer("localhost", port, &digest).await.unwrap();
        // Another check's digest: the certificate shown is not the one looked for.
        assert!(answer("localhost", port, &[8; 32]).await.is_err());
        std::fs::remove_dir_all(&path).unwrap();
    }

    #[tokio::test]
    async fn the_server_waits_for_its_check_to_be_answered_but_not_past_the_deadline() {
        let (path, folder) = folder("wait");
        let store: Arc<dyn CertificateStore> = Arc::new(folder);
        let port = answering(store.clone()).await;
        let (digest, minute) = ([7; 32], Duration::from_secs(60));
        let soon = Instant::now() + Duration::from_millis(200);
        until_answered("localhost", port, &digest, soon).await;
        assert!(
            Instant::now() >= soon,
            "nothing answered, yet the wait ended early"
        );
        let later = Instant::now() + minute;
        let wait =
            tokio::spawn(async move { until_answered("localhost", port, &digest, later).await });
        sleep(Duration::from_millis(100)).await;
        assert!(!wait.is_finished(), "nothing answers the check yet");
        assert_eq!(
            store.start_check("localhost", &digest, minute).await,
            Ok(true)
        );
        let answered = timeout(Duration::from_secs(5), wait).await;
        answered.expect("the check is answered").unwrap();
        std::fs::remove_dir_all(&path).unwrap();
    }

    #[test]
    fn a_failure_is_reported_with_what_caused_it() {
        #[derive(Debug)]
        struct NoConnection(std::io::Error);

        impl std::fmt::Display for NoConnection {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("no connection")
            }
        }

        impl Error for NoConnection {
            fn source(&self) -> Option<&(dyn Error + 'static)> {
                Some(&self.0)
            }
        }

        let failure: Failure = Box::new(NoConnection(std::io::Error::other("refused")));
        assert_eq!(reason(&*failure), "no connection: refused");
        // As the ACME client hands it over.
        let failure: Failure = instant_acme::Error::Other(failure).into();
        assert_eq!(reason(&*failure), "no connection: refused");
        // An error that quotes its cause already.
        let not_json = serde_json::from_str::<u8>("<html>").unwrap_err();
        let quoting = instant_acme::Error::Json(not_json);
        assert!(quoting.source().is_some());
        assert_eq!(reason(&quoting), quoting.to_string());
    }
}
