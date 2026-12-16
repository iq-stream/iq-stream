//! Apps in PostgreSQL or MySQL, by the URL's scheme: the query takes the app key and returns the
//! secret first, then any limit by its name (`NULL` keeps the setting) and, as `app_key`, the key
//! it matched. TLS is asked for in the URL: `sslmode=verify-full` for PostgreSQL,
//! `ssl-mode=VERIFY_IDENTITY` for MySQL.

use std::time::Duration;

use async_trait::async_trait;
use sqlx::any::{Any, AnyPoolOptions, AnyRow};
use sqlx::postgres::{PgConnection, PgTypeInfo};
use sqlx::{AnyPool, Column, Connection, Database, Executor, Row, SqlSafeStr, SqlStr, Statement};

use super::apps::{AppRecord, AppRepository, LookupError, own_limits};
use crate::stream::OwnLimits;

pub struct DatabaseApps {
    pool: AnyPool,
    query: String,
}

impl DatabaseApps {
    pub async fn connect(url: &str, query: Option<&str>) -> Result<Self, String> {
        sqlx::any::install_default_drivers();
        let mysql = url.starts_with("mysql:");
        let placeholder = if mysql { "?" } else { "$1" };
        let query = query.map_or_else(
            || format!("SELECT app_secret, app_key FROM iq_apps WHERE app_key = {placeholder}"),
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
        if let Some(error) = apps.unreadable_column(url, mysql).await {
            return Err(format!("APPS_DATABASE_QUERY: database: {error}"));
        }
        Ok(apps)
    }

    /// Why no row of the query can be read, when one of its columns has a type the driver does
    /// not read. No app has a blank key, so the query's first run read no row: preparing it has
    /// the driver go through its columns as it does for every row.
    async fn unreadable_column(&self, url: &str, mysql: bool) -> Option<sqlx::Error> {
        let query = sqlx::AssertSqlSafe(self.query.as_str()).into_sql_str();
        if !mysql {
            return unreadable_postgres_column(url, query).await;
        }
        match self.pool.prepare(query).await {
            Err(error @ (sqlx::Error::ColumnDecode { .. } | sqlx::Error::AnyDriverError(_))) => {
                Some(error)
            }
            _ => None,
        }
    }
}

/// PostgreSQL's side of [`DatabaseApps::unreadable_column`], on a connection of its own: the
/// pool's driver would let PostgreSQL type the key after what it is compared to, and stop at a key
/// compared with a `char(n)` column before reaching the columns. Every lookup gives the key as
/// text, and so does this.
async fn unreadable_postgres_column(url: &str, query: SqlStr) -> Option<sqlx::Error> {
    type AnyColumn = <Any as Database>::Column;
    let mut connection = PgConnection::connect(url).await.ok()?;
    let text = [PgTypeInfo::with_name("text")];
    let statement = connection.prepare_with(query, &text).await.ok()?;
    statement
        .columns()
        .iter()
        .find_map(|column| AnyColumn::try_from(column).err())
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
        let asked_for = is_asked_for(&row, app_key)
            .map_err(|e| LookupError(format!("database: the app_key column: {e}")))?;
        if !asked_for {
            return Ok(None);
        }
        let secret = row
            .try_get::<String, _>(0)
            .map(String::into_bytes)
            .or_else(|_| row.try_get::<Vec<u8>, _>(0))
            .map_err(|e| LookupError(format!("database: the secret column: {e}")))?;
        let limits = limit_columns(&row).and_then(|columns| {
            own_limits(columns.iter().map(|(name, value)| (*name, value.as_str())))
        });
        Ok(Some(AppRecord {
            secret: secret.into(),
            limits,
        }))
    }
}

/// Whether the row is the app's whose key was asked for. A database may match keys more loosely
/// than the server tells apps apart, as a collation that ignores case does: an app would then run
/// under every spelling of its key, each with limits of its own. So where the query returns the
/// key it matched, as `app_key`, a row found under any other key is not that app's.
fn is_asked_for(row: &AnyRow, app_key: &str) -> sqlx::Result<bool> {
    let mut columns = row.columns().iter().skip(1);
    let Some(column) = columns.find(|column| column.name().eq_ignore_ascii_case("app_key")) else {
        return Ok(true);
    };
    let i = column.ordinal();
    let matched = match text(row, i) {
        Ok(key) => key.map(String::into_bytes),
        Err(_) => row.try_get(i)?,
    };
    Ok(matched.as_deref() == Some(app_key.as_bytes()))
}

/// The values of the columns named after a limit, as text; `NULL` gives a blank value. A value
/// that is neither an integer nor text is an error: taken for no value, it would leave the app
/// without the limit meant for it.
fn limit_columns(row: &AnyRow) -> Result<Vec<(&str, String)>, String> {
    let limits = row.columns().iter().skip(1);
    limits
        .filter(|column| names_a_limit(column.name()))
        .map(|column| match text(row, column.ordinal()) {
            Ok(value) => Ok((column.name(), value.unwrap_or_default())),
            Err(_) => Err(format!(
                "the limit {} must be an integer or text column",
                column.name()
            )),
        })
        .collect()
}

fn names_a_limit(column: &str) -> bool {
    OwnLimits::default().set(column, "") == Ok(true)
}

/// The value of an integer or text column, as text.
fn text(row: &AnyRow, i: usize) -> sqlx::Result<Option<String>> {
    match row.try_get::<Option<i64>, _>(i) {
        Ok(number) => Ok(number.map(|n| n.to_string())),
        Err(_) => row.try_get(i),
    }
}
