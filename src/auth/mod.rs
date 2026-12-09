//! App authentication: every token names an app, and the app's secret proves it genuine.
//! Secrets, and the limits an app may have of its own, come from [`Apps`].

mod apps;
#[cfg(feature = "database")]
mod database;
#[cfg(feature = "redis")]
mod redis;
pub mod token;

use std::borrow::Cow;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::Deserialize;
use subtle::ConstantTimeEq;

pub use apps::{Apps, AppsConfig, LookupError, RepositoryConfig};
pub use token::Scope;

use crate::stream::OwnLimits;

/// A request the app's secret vouches for: the app, and the limits it has of its own.
#[derive(Debug)]
pub struct Grant {
    pub app_key: String,
    pub limits: OwnLimits,
}

/// Why a token was refused: `WrongStream` is a genuine token for another stream (`403`),
/// anything else is `401`.
#[derive(Debug, PartialEq, Eq)]
pub enum Denied {
    Invalid,
    WrongStream,
}

#[derive(Deserialize)]
struct Claims<'a> {
    #[serde(borrow)]
    app_key: Cow<'a, str>,
    #[serde(borrow)]
    stream: Cow<'a, str>,
    exp: i64,
}

impl Apps {
    /// Checks a token for `scope` and `stream`: its shape and claims first, so garbage never costs
    /// a lookup, then the app, the signature, the stream and the expiry. `Err` when the app could
    /// not be looked up.
    pub async fn verify(
        &self,
        token: Option<&str>,
        scope: Scope,
        stream: &str,
    ) -> Result<Result<Grant, Denied>, LookupError> {
        let Some((body, signature)) = token
            .filter(|t| t.len() <= 1024)
            .and_then(|t| t.split_once('.'))
        else {
            return Ok(Err(Denied::Invalid));
        };
        let Some(json) = token::decode(body) else {
            return Ok(Err(Denied::Invalid));
        };
        let claims = serde_json::from_slice::<Claims>(&json).ok();
        let Some(claims) = claims.filter(|c| token::is_valid_app_key(&c.app_key)) else {
            return Ok(Err(Denied::Invalid));
        };
        let record = self.find(&claims.app_key).await?;
        let Some(record) = record.filter(|r| r.secret.len() >= token::MIN_SECRET_BYTES) else {
            return Ok(Err(Denied::Invalid));
        };
        let expected = token::signature(scope, &record.secret, body);
        let genuine =
            token::decode(signature).is_some_and(|given| bool::from(given.ct_eq(&expected[..])));
        if !genuine {
            return Ok(Err(Denied::Invalid));
        }
        if claims.stream != stream {
            return Ok(Err(Denied::WrongStream));
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()) as i64;
        let max_ttl = i64::try_from(self.max_token_ttl_s).unwrap_or(i64::MAX);
        if claims.exp <= now || claims.exp > now.saturating_add(max_ttl) {
            return Ok(Err(Denied::Invalid));
        }
        let app_key = claims.app_key.into_owned();
        let limits = record
            .limits
            .map_err(|error| LookupError(format!("app {app_key}: {error}")))?;
        Ok(Ok(Grant { app_key, limits }))
    }

    /// Checks an app key and its health key, sent as `Authorization: Basic`: the app they vouch
    /// for, or why not. `Err` when the app could not be looked up. The app's limits play no part
    /// in reading its stats.
    pub(crate) async fn verify_health_key(
        &self,
        authorization: &str,
    ) -> Result<Result<String, &'static str>, LookupError> {
        let Some((app_key, health_key)) = basic_credentials(authorization) else {
            return Ok(Err("malformed"));
        };
        let record = self.find(&app_key).await?;
        let Some(record) = record.filter(|r| r.secret.len() >= token::MIN_SECRET_BYTES) else {
            return Ok(Err("unknown_app"));
        };
        // Every health key has the same length, so comparing the bytes reveals nothing.
        let expected = token::health_key(&record.secret);
        match bool::from(health_key.as_bytes().ct_eq(expected.as_bytes())) {
            true => Ok(Ok(app_key)),
            false => Ok(Err("bad_key")),
        }
    }
}

/// The app key and health key of `Basic base64(app_key:health_key)`. A health key is base64url,
/// so the last colon ends the app key, which may hold one. A password not shaped like a health
/// key, such as a secret sent by mistake, or credentials the wrong way round, is refused before
/// any lookup, so it never reaches the store or its logs as an app key.
fn basic_credentials(authorization: &str) -> Option<(String, String)> {
    let (scheme, encoded) = authorization.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("basic") {
        return None;
    }
    let credentials = String::from_utf8(STANDARD.decode(encoded).ok()?).ok()?;
    let (app_key, health_key) = credentials.rsplit_once(':')?;
    let shaped = token::decode(health_key).is_some_and(|key| key.len() == 32);
    let valid = shaped && token::is_valid_app_key(app_key);
    valid.then(|| (app_key.to_owned(), health_key.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "test-app-secret-0123456789abcdef0123";
    const STREAM: &str = "Q2hhdC1zdHJlYW0tMDAwMQ";

    async fn single_app(app_key: &str) -> Apps {
        let config = AppsConfig {
            single: Some((app_key.into(), SECRET.into())),
            max_token_ttl_s: 3600,
            ..AppsConfig::default()
        };
        Apps::connect(&config).await.unwrap()
    }

    async fn verify(token: &str, scope: Scope, stream: &str) -> Result<Grant, Denied> {
        let apps = single_app("demo-app").await;
        apps.verify(Some(token), scope, stream).await.unwrap()
    }

    #[tokio::test]
    async fn checks_health_keys() {
        // What the README's openssl command gives for this secret.
        let health_key = "66OWo0whuI-I51yQMqAVLEX0XuMFcf6lb7Omr9VkOM4";
        assert_eq!(token::health_key(SECRET.as_bytes()), health_key);
        let apps = single_app("demo-app").await;
        let basic = |credentials: &str| format!("Basic {}", STANDARD.encode(credentials));
        let granted = basic(&format!("demo-app:{health_key}"));
        for authorization in [granted.clone(), granted.replace("Basic", "basic")] {
            let verdict = apps.verify_health_key(&authorization).await.unwrap();
            assert_eq!(verdict, Ok("demo-app".to_owned()));
        }
        let with_colon = single_app("tenant:prod").await;
        let authorization = basic(&format!("tenant:prod:{health_key}"));
        let verdict = with_colon.verify_health_key(&authorization).await.unwrap();
        assert_eq!(verdict, Ok("tenant:prod".to_owned()));
        let another_key = token::health_key(b"another-app-secret-0123456789abcdef");
        let refused = [
            (basic(&format!("demo-app:{another_key}")), "bad_key"),
            (basic(&format!("other-app:{health_key}")), "unknown_app"),
            (basic(&format!("demo-app:{SECRET}")), "malformed"),
            (basic(&format!("{health_key}:demo-app")), "malformed"),
            (basic(&format!("demo-app:{health_key}:")), "malformed"),
            (basic(&format!("demo-app:{health_key}x")), "malformed"),
            (basic("demo-app:"), "malformed"),
            (basic(&format!(":{health_key}")), "malformed"),
            (basic(&format!("demo app:{health_key}")), "malformed"),
            (basic(health_key), "malformed"),
            (format!("Bearer {}", &granted[6..]), "malformed"),
            ("Basic not-base64".to_owned(), "malformed"),
            ("Basic".to_owned(), "malformed"),
            (String::new(), "malformed"),
        ];
        for (authorization, reason) in refused {
            let verdict = apps.verify_health_key(&authorization).await.unwrap();
            assert_eq!(verdict, Err(reason), "{authorization}");
        }
    }

    fn exp(offset: i64) -> u64 {
        (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            + offset) as u64
    }

    #[tokio::test]
    async fn checks_tokens() {
        let sub = token::mint(
            Scope::Subscribe,
            "demo-app",
            SECRET.as_bytes(),
            STREAM,
            exp(600),
        );
        assert_eq!(
            verify(&sub, Scope::Subscribe, STREAM)
                .await
                .unwrap()
                .app_key,
            "demo-app"
        );
        assert_eq!(
            verify(&sub, Scope::Publish, STREAM).await.unwrap_err(),
            Denied::Invalid
        );
        assert_eq!(
            verify(&sub, Scope::Subscribe, "AnotherStream-0001")
                .await
                .unwrap_err(),
            Denied::WrongStream
        );
        assert_eq!(
            verify("garbage", Scope::Subscribe, STREAM)
                .await
                .unwrap_err(),
            Denied::Invalid
        );
        let expired = token::mint(
            Scope::Subscribe,
            "demo-app",
            SECRET.as_bytes(),
            STREAM,
            exp(-1),
        );
        assert_eq!(
            verify(&expired, Scope::Subscribe, STREAM)
                .await
                .unwrap_err(),
            Denied::Invalid
        );
        let unknown = token::mint(
            Scope::Subscribe,
            "other-app",
            SECRET.as_bytes(),
            STREAM,
            exp(600),
        );
        assert_eq!(
            verify(&unknown, Scope::Subscribe, STREAM)
                .await
                .unwrap_err(),
            Denied::Invalid
        );
    }
}
