//! HTTPS: the certificate and key of `TLS_CERT_FILE` and `TLS_KEY_FILE`, reloaded when the files
//! change, so a renewal needs no restart. New handshakes take the new certificate; open
//! connections keep theirs. With `ACME_DOMAIN` the certificate is the one `acme` kept or got, and
//! there is none until an authority issues the first.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use tokio::net::TcpStream;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::Notify;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::{CryptoProvider, aws_lc_rs};
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::server::{ClientHello, ResolvesServerCert};
use tokio_rustls::rustls::sign::CertifiedKey;
use tokio_rustls::server::TlsStream;

#[cfg(feature = "acme")]
use super::handler::CertificateStore;
use crate::clock;
use crate::config::Tls;

/// How often the files are compared with what was loaded. `SIGHUP` checks at once.
const CHECK_EVERY: Duration = Duration::from_secs(60);
/// The protocol an authority asks for on the connection that checks whether the server holds its
/// domain (RFC 8737).
pub(super) const ACME_TLS: &[u8] = b"acme-tls/1";

/// The contents of the certificate and key files.
type Files = (Vec<u8>, Vec<u8>);

pub(super) struct Certificate {
    cert_file: PemFile,
    key_file: PemFile,
    provider: Arc<CryptoProvider>,
    /// The certificate handshakes get, none until an authority issues the first, and the files
    /// it was last loaded or tried from.
    current: RwLock<(Option<Arc<CertifiedKey>>, Files)>,
    /// Woken when a certificate an authority issued starts being served.
    served: Notify,
}

/// A file, and the name its problems are reported under: the variable that sets it, or its path.
struct PemFile {
    name: String,
    path: PathBuf,
}

impl PemFile {
    fn read(&self) -> Result<Vec<u8>, String> {
        std::fs::read(&self.path).map_err(|e| self.problem(e))
    }

    fn problem(&self, error: impl fmt::Display) -> String {
        format!("{}: {error}", self.name)
    }
}

impl Certificate {
    /// The certificate of `TLS_CERT_FILE` and `TLS_KEY_FILE`, which must be usable. With
    /// `ACME_DOMAIN`, none yet, and no file: `acme` hands over the one it kept, then each it gets.
    fn load(tls: &Tls, provider: Arc<CryptoProvider>) -> Result<Self, String> {
        let file = |name: &str, path: &Path| PemFile {
            name: name.to_owned(),
            path: path.to_owned(),
        };
        let (cert_file, key_file) = match tls {
            Tls::Files { cert, key } => (file("TLS_CERT_FILE", cert), file("TLS_KEY_FILE", key)),
            #[cfg(feature = "acme")]
            Tls::Acme(_) => {
                let kept = || file("the certificate of ACME_DOMAIN", Path::new(""));
                (kept(), kept())
            }
            #[cfg(not(feature = "acme"))]
            Tls::Acme(_) => {
                return Err("ACME_DOMAIN needs ACME, which this build does not include".into());
            }
        };
        let certificate = Certificate {
            cert_file,
            key_file,
            provider,
            current: RwLock::default(),
            served: Notify::new(),
        };
        if let Tls::Files { .. } = tls {
            let files = certificate.read()?;
            let key = certificate.parse(&files)?;
            *certificate.current.write() = (Some(Arc::new(key)), files);
        }
        Ok(certificate)
    }

    fn read(&self) -> Result<Files, String> {
        Ok((self.cert_file.read()?, self.key_file.read()?))
    }

    /// The certificate chain and key of the files, once checked against each other.
    fn parse(&self, (cert, key): &Files) -> Result<CertifiedKey, String> {
        let certs = CertificateDer::pem_slice_iter(cert)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| self.cert_file.problem(e))?;
        if certs.is_empty() {
            return Err(self.cert_file.problem("no certificate in the file"));
        }
        let key = PrivateKeyDer::from_pem_slice(key).map_err(|e| self.key_file.problem(e))?;
        CertifiedKey::from_der(certs, key, &self.provider).map_err(|e| self.key_file.problem(e))
    }

    /// Takes the files again when they changed. A pair it cannot use leaves the current
    /// certificate in place, and is logged once.
    pub(super) fn reload(&self) {
        let files = self.read();
        let contents = files.clone().unwrap_or_default();
        if contents == self.current.read().1 {
            return;
        }
        let loaded = files.and_then(|files| self.parse(&files));
        let mut current = self.current.write();
        current.1 = contents;
        match loaded {
            Ok(key) => {
                current.0 = Some(Arc::new(key));
                tracing::info!(message = "certificate_reloaded");
            }
            Err(error) => tracing::warn!(message = "certificate_reload_failed", %error),
        }
    }

    /// The first and last second the certificate new handshakes get is valid, since the Unix
    /// epoch. After a reload that failed, still the old one's.
    pub(super) fn validity(&self) -> Option<(u64, u64)> {
        validity(self.current.read().0.as_ref()?.cert.first()?)
    }

    /// Gives new handshakes `pem`, a certificate after its key, from now on.
    #[cfg(feature = "acme")]
    pub(super) fn serve(&self, pem: &[u8]) -> Result<(), String> {
        let key = self.parse(&(pem.to_vec(), pem.to_vec()))?;
        self.current.write().0 = Some(Arc::new(key));
        self.served.notify_waiters();
        tracing::info!(message = "certificate_reloaded");
        Ok(())
    }

    /// Waits until the certificate new handshakes get has not expired.
    pub(super) async fn unexpired(&self) {
        loop {
            let served = self.served.notified();
            let expiry = self.validity().map(|(_, not_after)| not_after * 1000);
            if expiry.is_some_and(|expiry| clock::unix_ms() < expiry) {
                return;
            }
            served.await;
        }
    }
}

/// `notBefore` and `notAfter` of a DER certificate that rustls already parsed: Certificate,
/// tbsCertificate, then past the version, serial number, signature and issuer, its validity.
fn validity(der: &[u8]) -> Option<(u64, u64)> {
    let (_, certificate, _) = element(der)?;
    let (_, mut tbs, _) = element(certificate)?;
    if tbs.first() == Some(&0xa0) {
        tbs = element(tbs)?.2;
    }
    for _ in 0..3 {
        tbs = element(tbs)?.2;
    }
    let (_, validity, _) = element(tbs)?;
    let (not_before, rest) = time(validity)?;
    Some((not_before, time(rest)?.0))
}

/// The DER element at the start of `der`: its tag, its contents, and what follows it.
fn element(der: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = der.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (len, rest) = match first {
        0..=0x7f => (usize::from(first), rest),
        0x81..=0x84 => {
            let (bytes, rest) = rest.split_at_checked(usize::from(first & 0x7f))?;
            (
                bytes.iter().fold(0, |len, b| len << 8 | usize::from(*b)),
                rest,
            )
        }
        _ => return None,
    };
    let (contents, rest) = rest.split_at_checked(len)?;
    Some((tag, contents, rest))
}

/// A UTCTime (`YYMMDDHHMMSSZ`, from 1950) or a GeneralizedTime (`YYYYMMDDHHMMSSZ`), in seconds
/// since the Unix epoch, and what follows it.
fn time(der: &[u8]) -> Option<(u64, &[u8])> {
    let (tag, text, rest) = element(der)?;
    let year_digits = match tag {
        0x17 => 2,
        0x18 => 4,
        _ => return None,
    };
    let digits = text.strip_suffix(b"Z")?;
    if digits.len() != year_digits + 10 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let number = |at: usize, len: usize| {
        let digits = digits[at..at + len].iter();
        digits.fold(0, |n, d| n * 10 + u32::from(d - b'0'))
    };
    let year = i64::from(number(0, year_digits));
    let year = match year_digits {
        2 if year >= 50 => 1900 + year,
        2 => 2000 + year,
        _ => year,
    };
    let field = |n: usize| number(year_digits + 2 * n, 2);
    let seconds = clock::unix_seconds(year, field(0), field(1), field(2), field(3), field(4))?;
    Some((seconds, rest))
}

impl ResolvesServerCert for Certificate {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.current.read().0.clone()
    }
}

impl fmt::Debug for Certificate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Certificate")
    }
}

/// Greets the connections of the HTTPS port.
#[derive(Clone)]
pub(super) struct Acceptor {
    acceptor: TlsAcceptor,
    /// With `ACME_DOMAIN`: where the checks an authority makes of the server's names find what
    /// they must be shown.
    #[cfg(feature = "acme")]
    checks: Option<Arc<dyn CertificateStore>>,
}

impl Acceptor {
    /// Answers an authority's checks with what `checks` holds for them.
    #[cfg(feature = "acme")]
    pub(super) fn answering(mut self, checks: Arc<dyn CertificateStore>) -> Self {
        self.checks = Some(checks);
        self
    }

    /// The TLS handshake with `tcp`. A server that answers an authority's checks reads the first
    /// message before it chooses a certificate: a check gets the one made for it, which the
    /// server may have to ask its store for.
    pub(super) async fn accept(&self, tcp: TcpStream) -> io::Result<TlsStream<TcpStream>> {
        #[cfg(feature = "acme")]
        if let Some(checks) = &self.checks {
            let start = tokio_rustls::LazyConfigAcceptor::new(Default::default(), tcp).await?;
            let config = match checked_name(&start.client_hello()) {
                Some(name) => super::acme::check_answer(&**checks, &name).await?,
                None => self.acceptor.config().clone(),
            };
            return start.into_stream(config).await;
        }
        self.acceptor.accept(tcp).await
    }
}

/// The name an authority checks with this handshake: only a check offers this protocol and no
/// other (RFC 8737).
#[cfg(feature = "acme")]
fn checked_name(hello: &ClientHello<'_>) -> Option<String> {
    let check = hello.alpn().is_some_and(|offered| offered.eq([ACME_TLS]));
    check.then(|| hello.server_name().unwrap_or_default().to_owned())
}

/// Loads the certificate, and starts watching its files.
pub(super) fn acceptor(tls: &Tls, http2: bool) -> Result<(Acceptor, Arc<Certificate>), String> {
    let provider = Arc::new(aws_lc_rs::default_provider());
    let certificate = Arc::new(Certificate::load(tls, provider.clone())?);
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_cert_resolver(certificate.clone());
    config.alpn_protocols = match http2 {
        true => vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        false => vec![b"http/1.1".to_vec()],
    };
    // Session tickets let a browser that reconnects skip the full handshake, and cost no memory.
    config.ticketer = aws_lc_rs::Ticketer::new().map_err(|e| e.to_string())?;
    if let Tls::Files { .. } = tls {
        let reloading = certificate.clone();
        tokio::spawn(async move {
            let mut hangup = signal(SignalKind::hangup()).expect("a SIGHUP handler");
            let mut every = tokio::time::interval(CHECK_EVERY);
            loop {
                tokio::select! {
                    _ = every.tick() => {}
                    _ = hangup.recv() => {}
                }
                reloading.reload();
            }
        });
    }
    let acceptor = Acceptor {
        acceptor: TlsAcceptor::from(Arc::new(config)),
        #[cfg(feature = "acme")]
        checks: None,
    };
    Ok((acceptor, certificate))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::clock::iso8601;

    #[test]
    fn the_validity_of_a_certificate_in_utc_and_generalized_time() {
        // rcgen's defaults: 1975-01-01 as a UTCTime, 4096-01-01 as a GeneralizedTime.
        let pair = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
        let (not_before, not_after) = validity(pair.cert.der()).unwrap();
        assert_eq!(iso8601(not_before * 1000), "1975-01-01T00:00:00.000Z");
        assert_eq!(iso8601(not_after * 1000), "4096-01-01T00:00:00.000Z");
        let mut params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
        params.not_before = rcgen::date_time_ymd(2026, 10, 2) + Duration::from_secs(26_049);
        params.not_after = rcgen::date_time_ymd(2051, 12, 31) + Duration::from_secs(26_048);
        let cert = params
            .self_signed(&rcgen::KeyPair::generate().unwrap())
            .unwrap();
        let (not_before, not_after) = validity(cert.der()).unwrap();
        assert_eq!(iso8601(not_before * 1000), "2026-10-02T07:14:09.000Z");
        assert_eq!(iso8601(not_after * 1000), "2051-12-31T07:14:08.000Z");
        assert_eq!(validity(b"not a certificate"), None);
        assert_eq!(validity(&cert.der()[..200]), None);
    }

    #[cfg(feature = "acme")]
    #[tokio::test]
    async fn the_wait_for_a_certificate_ends_with_one_that_has_not_expired() {
        let acme = crate::config::Acme {
            domains: vec!["localhost".into()],
            folder: PathBuf::new(),
            ca: String::new(),
        };
        let provider = Arc::new(aws_lc_rs::default_provider());
        let certificate = Arc::new(Certificate::load(&Tls::Acme(acme), provider).unwrap());
        let waiting = certificate.clone();
        let mut wait = tokio::spawn(async move { waiting.unexpired().await });
        let valid_until = |year: i32| {
            let mut params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
            params.not_after = rcgen::date_time_ymd(year, 1, 1);
            let key = rcgen::KeyPair::generate().unwrap();
            let cert = params.self_signed(&key).unwrap();
            format!("{}{}", key.serialize_pem(), cert.pem())
        };
        certificate.serve(valid_until(2020).as_bytes()).unwrap();
        let expired = tokio::time::timeout(Duration::from_millis(50), &mut wait).await;
        assert!(expired.is_err(), "an expired certificate ended the wait");
        certificate.serve(valid_until(4096).as_bytes()).unwrap();
        let served = tokio::time::timeout(Duration::from_secs(1), wait).await;
        served.expect("the wait goes on").unwrap();
    }
}
