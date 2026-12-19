//! PostgreSQL backend for [`crate::Db`].
//!
//! PostgreSQL is the *backup*: it receives every write mirrored from the SQLite
//! primary (best-effort) and serves as the migration source ( [`crate::Db::
//! migrate_from_postgres`] reads it with the `dump_*` methods). It is never read
//! from by the application, so it exposes only the write-mirror and dump
//! operations below. The connection pump is spawned on connect so the client can
//! be used from any task.

use anyhow::{Context, Result};
use tokio_postgres::{Client, NoTls, Row};

use crate::{
    BrokerAccountRow, DbError, SCHEMA_PG, SQL_DELETE_BROKER, SQL_DELETE_USER, SQL_EDIT_BROKER,
    SQL_INSERT_API_KEY, SQL_INSERT_BROKER, SQL_INSERT_USER, SQL_UPDATE_USER, SQL_UPSERT_API_KEY,
    UniqueViolation, UserAccountRow, classify_unique,
};

/// SQLSTATE for a unique-violation (e.g. an account registered twice).
const UNIQUE_VIOLATION: &str = "23505";

/// A PostgreSQL-backed store (the backup).
pub(crate) struct Postgres {
    client: Client,
}

impl Postgres {
    /// Connect to `db_url`, spawn the connection pump, and ensure the schema.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection fails or the schema cannot be
    /// created.
    pub(crate) async fn connect(db_url: &str) -> Result<Self> {
        let (client, connection) = tokio_postgres::connect(db_url, NoTls)
            .await
            .context("connecting to PostgreSQL")?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::error!(error = %e, "postgres connection task ended");
            }
        });
        let pg = Self { client };
        pg.ensure_schema().await?;
        Ok(pg)
    }

    /// Create the tables and indexes if they do not exist yet.
    async fn ensure_schema(&self) -> Result<()> {
        self.client
            .simple_query(SCHEMA_PG)
            .await
            .context("ensuring database schema")?;
        Ok(())
    }

    // -- write mirrors (called after the SQLite write succeeds) --------------

    pub(crate) async fn insert_user(
        &self,
        user_id: i64,
        username: &str,
        email: &str,
        password_enc: &str,
        broker_account_amount: i32,
    ) -> Result<UserAccountRow, DbError> {
        match self
            .client
            .query_one(
                SQL_INSERT_USER,
                &[
                    &user_id,
                    &username,
                    &email,
                    &password_enc,
                    &broker_account_amount,
                ],
            )
            .await
        {
            Ok(row) => Ok(user_row_from(&row)),
            Err(e) if is_unique_violation_pg(&e) => {
                Err(DbError::Unique(classify_unique(&unique_signature_pg(&e))))
            }
            Err(e) => Err(DbError::Other(e.into())),
        }
    }

    pub(crate) async fn update_user(
        &self,
        user_id: i64,
        username: Option<&str>,
        email: Option<&str>,
        password_enc: Option<&str>,
        broker_account_amount: Option<i32>,
    ) -> Result<Option<UserAccountRow>> {
        let rows = self
            .client
            .query(
                SQL_UPDATE_USER,
                &[
                    &user_id,
                    &username,
                    &email,
                    &password_enc,
                    &broker_account_amount,
                ],
            )
            .await?;
        Ok(rows.first().map(user_row_from))
    }

    pub(crate) async fn delete_user(&self, user_id: i64) -> Result<u64> {
        Ok(self.client.execute(SQL_DELETE_USER, &[&user_id]).await?)
    }

    pub(crate) async fn insert_broker_row(
        &self,
        user_id: i64,
        slot: i32,
        server: &str,
        account: i64,
        password_enc: &str,
    ) -> Result<i32, DbError> {
        match self
            .client
            .query_one(
                SQL_INSERT_BROKER,
                &[&user_id, &slot, &server, &account, &password_enc],
            )
            .await
        {
            Ok(row) => Ok(row.get("slot")),
            Err(e) if is_unique_violation_pg(&e) => Err(DbError::Unique(UniqueViolation::Other)),
            Err(e) => Err(DbError::Other(e.into())),
        }
    }

    pub(crate) async fn update_broker_row(
        &self,
        user_id: i64,
        slot: i32,
        server: Option<&str>,
        account: Option<i64>,
        password_enc: Option<&str>,
    ) -> Result<Option<BrokerAccountRow>, DbError> {
        match self
            .client
            .query(
                SQL_EDIT_BROKER,
                &[&user_id, &slot, &server, &account, &password_enc],
            )
            .await
        {
            Ok(rows) => Ok(rows.first().map(broker_row_from)),
            Err(e) if is_unique_violation_pg(&e) => Err(DbError::Unique(UniqueViolation::Other)),
            Err(e) => Err(DbError::Other(e.into())),
        }
    }

    pub(crate) async fn delete_broker_account(&self, user_id: i64, slot: i32) -> Result<bool> {
        Ok(self
            .client
            .execute(SQL_DELETE_BROKER, &[&user_id, &slot])
            .await?
            > 0)
    }

    pub(crate) async fn insert_api_key(&self, user_id: i64, api_key_hash: &str) -> Result<i64> {
        let row = self
            .client
            .query_one(SQL_INSERT_API_KEY, &[&user_id, &api_key_hash])
            .await?;
        Ok(row.get("id"))
    }

    pub(crate) async fn upsert_api_key(&self, user_id: i64, api_key_hash: &str) -> Result<()> {
        self.client
            .execute(SQL_UPSERT_API_KEY, &[&user_id, &api_key_hash])
            .await?;
        Ok(())
    }

    // -- migration dumps (read by `migrate_from_postgres`) -------------------

    /// Every user row as `(user_id, username, email, password, quota)`, ordered
    /// by id. Used to seed SQLite from PostgreSQL.
    pub(crate) async fn dump_users(&self) -> Result<Vec<(i64, String, String, String, i32)>> {
        let rows = self
            .client
            .query(
                "SELECT user_id, username, email, password, broker_account_amount \
                 FROM user_account ORDER BY id",
                &[],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| {
                (
                    r.get("user_id"),
                    r.get("username"),
                    r.get("email"),
                    r.get("password"),
                    r.get("broker_account_amount"),
                )
            })
            .collect())
    }

    /// Every broker row as `(user_id, slot, server, account, password)`, ordered
    /// by user then slot. Used to seed SQLite from PostgreSQL.
    pub(crate) async fn dump_brokers(&self) -> Result<Vec<(i64, i32, String, i64, String)>> {
        let rows = self
            .client
            .query(
                "SELECT user_id, slot, server, account, password \
                 FROM broker_account ORDER BY user_id, slot",
                &[],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| {
                (
                    r.get("user_id"),
                    r.get("slot"),
                    r.get("server"),
                    r.get("account"),
                    r.get("password"),
                )
            })
            .collect())
    }

    /// Every API key as `(user_id, api_key_hash)`, ordered by id. Used to seed
    /// SQLite from PostgreSQL.
    pub(crate) async fn dump_api_keys(&self) -> Result<Vec<(i64, String)>> {
        let rows = self
            .client
            .query("SELECT user_id, api_key FROM user_api_key ORDER BY id", &[])
            .await?;
        Ok(rows
            .iter()
            .map(|r| (r.get("user_id"), r.get("api_key")))
            .collect())
    }
}

fn user_row_from(row: &Row) -> UserAccountRow {
    UserAccountRow {
        id: row.get("id"),
        user_id: row.get("user_id"),
        username: row.get("username"),
        email: row.get("email"),
        broker_account_amount: row.get("broker_account_amount"),
    }
}

fn broker_row_from(row: &Row) -> BrokerAccountRow {
    BrokerAccountRow {
        id: row.get("id"),
        user_id: row.get("user_id"),
        slot: row.get("slot"),
        account: row.get("account"),
        password_enc: row.get("password"),
        server: row.get("server"),
    }
}

fn is_unique_violation_pg(e: &tokio_postgres::Error) -> bool {
    e.as_db_error()
        .is_some_and(|de| de.code().code() == UNIQUE_VIOLATION)
}

/// Postgres constraint name for a unique violation (empty when unknown).
fn unique_signature_pg(e: &tokio_postgres::Error) -> String {
    e.as_db_error()
        .and_then(|de| de.constraint())
        .unwrap_or("")
        .to_string()
}
