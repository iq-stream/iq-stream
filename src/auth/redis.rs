//! Apps in Redis: `GET <prefix><app key>`, or `HGET <hash> <app key>` when `APPS_REDIS_HASH` is
//! set; with `APPS_REDIS_LIMITS_PREFIX`, the app's own limits are the fields of the hash
//! `<limits prefix><app key>`.

use std::collections::HashMap;

use async_trait::async_trait;
use redis::AsyncCommands;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};

use super::apps::{AppRecord, AppRepository, LookupError, own_limits};

pub struct RedisApps {
    connection: ConnectionManager,
    prefix: String,
    hash: Option<String>,
    limits_prefix: Option<String>,
}

impl RedisApps {
    pub async fn connect(
        url: &str,
        prefix: &str,
        hash: &Option<String>,
        limits_prefix: &Option<String>,
    ) -> Result<Self, String> {
        let client = redis::Client::open(url).map_err(|e| format!("APPS_REDIS_URL: {e}"))?;
        // Fails within seconds when Redis is unreachable at startup, rather than retrying for long.
        // A command has no time limit of its own: the lookup's is the one that counts.
        let config = ConnectionManagerConfig::new()
            .set_number_of_retries(1)
            .set_connection_timeout(Some(std::time::Duration::from_secs(2)))
            .set_response_timeout(None);
        let connection = ConnectionManager::new_with_config(client, config)
            .await
            .map_err(|e| format!("APPS_REDIS_URL: {e}"))?;
        Ok(Self {
            connection,
            prefix: prefix.to_owned(),
            hash: hash.clone(),
            limits_prefix: limits_prefix.clone(),
        })
    }
}

#[async_trait]
impl AppRepository for RedisApps {
    async fn find(&self, app_key: &str) -> Result<Option<AppRecord>, LookupError> {
        let failed = |e: redis::RedisError| LookupError(format!("redis: {e}"));
        let mut connection = self.connection.clone();
        let secret: Option<Vec<u8>> = match &self.hash {
            Some(hash) => connection.hget(hash, app_key).await.map_err(failed)?,
            None => connection
                .get(format!("{}{app_key}", self.prefix))
                .await
                .map_err(failed)?,
        };
        let Some(secret) = secret else {
            return Ok(None);
        };
        let limits = match &self.limits_prefix {
            Some(prefix) => {
                let fields: HashMap<String, String> = connection
                    .hgetall(format!("{prefix}{app_key}"))
                    .await
                    .map_err(failed)?;
                own_limits(
                    fields
                        .iter()
                        .map(|(name, value)| (name.as_str(), value.as_str())),
                )
            }
            None => Ok(Default::default()),
        };
        Ok(Some(AppRecord {
            secret: secret.into(),
            limits,
        }))
    }
}
