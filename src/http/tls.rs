//! HTTPS: the certificate and key of `TLS_CERT_FILE` and `TLS_KEY_FILE`, reloaded when the files
//! change, so a renewal needs no restart. New handshakes take the new certificate; open
//! connections keep theirs.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use tokio::signal::unix::{SignalKind, signal};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::{CryptoProvider, aws_lc_rs};
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::server::{ClientHello, ResolvesServerCert};
use tokio_rustls::rustls::sign::CertifiedKey;

use crate::clock;

/// How often the files are compared with what was loaded. `SIGHUP` checks at once.
const CHECK_EVERY: Duration = Duration::from_secs(60);

/// The contents of the certificate and key files.
type Files = (Vec<u8>, Vec<u8>);

pub(super) struct Certificate {
    cert_file: PathBuf,
    key_file: PathBuf,
    provider: Arc<CryptoProvider>,
    /// The certificate handshakes get, and the files it was last loaded or tried from.
    current: RwLock<(Arc<CertifiedKey>, Files)>,
}

fn read(cert_file: &Path, key_file: &Path) -> Result<Files, String> {
    let cert = std::fs::read(cert_file).map_err(|e| format!("TLS_CERT_FILE: {e}"))?;
    let key = std::fs::read(key_file).map_err(|e| format!("TLS_KEY_FILE: {e}"))?;
    Ok((cert, key))
}

/// The certificate chain and key of the files, once checked against each other.
fn parse((cert, key): &Files, provider: &CryptoProvider) -> Result<CertifiedKey, String> {
    let certs = CertificateDer::pem_slice_iter(cert)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("TLS_CERT_FILE: {e}"))?;
    if certs.is_empty() {
        return Err("TLS_CERT_FILE: no certificate in the file".into());
    }
    let key = PrivateKeyDer::from_pem_slice(key).map_err(|e| format!("TLS_KEY_FILE: {e}"))?;
    CertifiedKey::from_der(certs, key, provider).map_err(|e| format!("TLS_KEY_FILE: {e}"))
}

impl Certificate {
    /// Takes the files again when they changed. A pair it cannot use leaves the current
    /// certificate in place, and is logged once.
    fn reload(&self) {
        let files = read(&self.cert_file, &self.key_file);
        let contents = files.clone().unwrap_or_default();
        if contents == self.current.read().1 {
            return;
        }
        let loaded = files.and_then(|files| parse(&files, &self.provider));
        let mut current = self.current.write();
        current.1 = contents;
        match loaded {
            Ok(key) => {
                current.0 = Arc::new(key);
                tracing::info!(message = "certificate_reloaded");
            }
            Err(error) => tracing::warn!(message = "certificate_reload_failed", %error),
        }
    }

    /// The first and last second the certificate new handshakes get is valid, since the Unix
    /// epoch. After a reload that failed, still the old one's.
    pub(super) fn validity(&self) -> Option<(u64, u64)> {
        validity(self.current.read().0.cert.first()?)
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
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.current.read().0.clone())
    }
}

impl fmt::Debug for Certificate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Certificate")
    }
}

/// Loads the certificate, and starts watching its files.
pub(super) fn acceptor(
    cert_file: PathBuf,
    key_file: PathBuf,
    http2: bool,
) -> Result<(TlsAcceptor, Arc<Certificate>), String> {
    let provider = Arc::new(aws_lc_rs::default_provider());
    let files = read(&cert_file, &key_file)?;
    let current = RwLock::new((Arc::new(parse(&files, &provider)?), files));
    let certificate = Arc::new(Certificate {
        cert_file,
        key_file,
        provider: provider.clone(),
        current,
    });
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
    Ok((TlsAcceptor::from(Arc::new(config)), certificate))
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
}
