//! Stream tokens: `B + "." + base64url(HMAC-SHA256(secret, scope + "." + B))`, where `B` is the
//! base64url of the claims JSON (`app_key`, `stream`, `exp`) and the scope is `pub` or `sub`; and
//! the health key that reads an app's stats on `/healthz`.

use base64::Engine;
use base64::alphabet::URL_SAFE;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

/// The shortest secret the server trusts.
pub const MIN_SECRET_BYTES: usize = 32;

/// base64url, without padding when encoding, padding optional when decoding.
const B64: GeneralPurpose = GeneralPurpose::new(
    &URL_SAFE,
    GeneralPurposeConfig::new()
        .with_encode_padding(false)
        .with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// What a token allows. The scope is part of what the signature covers, so a `sub` token can
/// never authorize a publish.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    Publish,
    Subscribe,
}

impl Scope {
    fn as_str(self) -> &'static str {
        match self {
            Scope::Publish => "pub",
            Scope::Subscribe => "sub",
        }
    }
}

/// 1 to 256 printable ASCII characters, spaces excluded.
pub fn is_valid_app_key(app_key: &str) -> bool {
    (1..=256).contains(&app_key.len()) && app_key.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

pub fn signature(scope: Scope, secret: &[u8], body: &str) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC takes keys of any length");
    mac.update(scope.as_str().as_bytes());
    mac.update(b".");
    mac.update(body.as_bytes());
    mac.finalize().into_bytes().into()
}

/// `base64url(HMAC-SHA256(secret, "healthz"))`. It cannot sign a token, whose HMAC covers
/// `scope + "." + B`, nor give the secret back, so monitoring can hold it without the power to
/// publish or subscribe; it changes with the secret.
pub(crate) fn health_key(secret: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC takes keys of any length");
    mac.update(b"healthz");
    B64.encode(mac.finalize().into_bytes())
}

pub fn decode(text: &str) -> Option<Vec<u8>> {
    B64.decode(text).ok()
}

/// Builds a token as application backends do.
pub fn mint(scope: Scope, app_key: &str, secret: &[u8], stream: &str, exp: u64) -> String {
    let claims = serde_json::json!({ "app_key": app_key, "stream": stream, "exp": exp });
    let body = B64.encode(claims.to_string());
    let signature = B64.encode(signature(scope, secret, &body));
    format!("{body}.{signature}")
}
