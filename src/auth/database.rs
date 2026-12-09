//! Apps in PostgreSQL or MySQL, by the URL's scheme: the query takes the app key and returns the
//! secret first, then any limit by its name (`NULL` keeps the setting). TLS is asked for in the
//! URL: `sslmode=verify-full` for PostgreSQL, `ssl-mode=VERIFY_IDENTITY` for MySQL.

use std::time::Duration;

use async_trait::async_trait;
use sqlx::any::{AnyPoolOptions, AnyRow};
use sqlx::{AnyPool, Column, Row};

use super::apps::{AppRecord, AppRepository, LookupError, own_limits};

pub struct DatabaseApps {
    pool: AnyPool,
    query: String,
}

impl DatabaseApps {
    pub async fn connect(url: &str, query: Option<&str>) -> Result<Self, String> {
        sqlx::any::install_default_drivers();
        let placeholder = if url.starts_with("mysql:") { "?" } else { "$1" };
        let query = query.map_or_else(
            || format!("SELECT app_secret FROM iq_apps WHERE app_key = {placeholder}"),
            str::to_owned,
        );
        let pool = AnyPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(2))
            .connect(url)
            .await
            .map_err(|e| format!("APPS_DATABASE_URL: {e}"))?;
        let apps = Self { pool, query };
        // Runs the query once, so a wrong table or column stops startup.
        apps.find("")
            .await
            .map_err(|e| format!("APPS_DATABASE_QUERY: {e}"))?;
        Ok(apps)
    }
}

#[async_trait]
impl AppRepository for DatabaseApps {
    async fn find(&self, app_key: &str) -> Result<Option<AppRecord>, LookupError> {
        // The query comes from the operator's configuration, never from a request.
        let row = sqlx::query(sqlx::AssertSqlSafe(self.query.as_str()))
            .bind(app_key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| LookupError(format!("database: {e}")))?;
        let Some(row) = row else { return Ok(None) };
        let secret = row
            .try_get::<String, _>(0)
            .map(String::into_bytes)
            .or_else(|_| row.try_get::<Vec<u8>, _>(0))
            .map_err(|e| LookupError(format!("database: the secret column: {e}")))?;
        let columns = limit_columns(&row);
        let limits = own_limits(columns.iter().map(|(name, value)| (*name, value.as_str())));
        Ok(Some(AppRecord {
            secret: secret.into(),
            limits,
        }))
    }
}

/// The values of every column after the first, as text; `NULL` gives a blank value.
fn limit_columns(row: &AnyRow) -> Vec<(&str, String)> {
    row.columns()
        .iter()
        .skip(1)
        .map(|column| {
            let i = column.ordinal();
            let value = match row.try_get::<Option<i64>, _>(i) {
                Ok(number) => number.map(|n| n.to_string()),
                Err(_) => row.try_get::<Option<String>, _>(i).ok().flatten(),
            };
            (column.name(), value.unwrap_or_default())
        })
        .collect()
}
