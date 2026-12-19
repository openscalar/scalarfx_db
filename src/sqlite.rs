//! SQLite backend for [`crate::Db`].
//!
//! Wraps a [`rusqlite::Connection`] shared behind a mutex and run on blocking
//! worker threads (rusqlite is synchronous). The schema mirrors the PostgreSQL
//! one exactly; Postgres `$N` placeholders are rewritten to SQLite `?N` by
//! [`sqlite_sql`] so the SQL constants in [`crate`] stay the single source of
//! truth.

use std::borrow::Cow;
use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex};

use anyhow::{Context, Result};
use rusqlite::{Connection, Row, params};

use crate::{
    BrokerAccountListRow, BrokerAccountRow, DbError, SQL_ACCOUNT_BY_API_KEY,
    SQL_ACCOUNT_BY_API_KEY_SLOT, SQL_ALL_BROKER_ACCOUNTS, SQL_AMOUNT_BY_USER, SQL_API_KEY_EXISTS,
    SQL_BROKER_ACCOUNTS, SQL_COUNT_BROKERS, SQL_DELETE_BROKER, SQL_DELETE_USER, SQL_EDIT_BROKER,
    SQL_INSERT_API_KEY, SQL_INSERT_BROKER, SQL_INSERT_USER, SQL_PAIR_EXISTS, SQL_TAKEN_SLOTS,
    SQL_UPDATE_USER, SQL_UPSERT_API_KEY, SQL_USER_BY_ID, SQL_USER_ID_BY_API_KEY, SQL_USERS,
    UniqueViolation, UserAccountRow, UserListRow, classify_unique,
};

/// SQLite DDL — identical structure to the PostgreSQL schema; only the
/// serial/timestamp type syntax differs. Foreign keys are enabled per
/// connection (`PRAGMA foreign_keys = ON`) so `ON DELETE CASCADE` behaves like
/// PostgreSQL's.
const SCHEMA_SQLITE: &str = "
    CREATE TABLE IF NOT EXISTS user_account (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER NOT NULL UNIQUE,
        username VARCHAR(100) NOT NULL UNIQUE,
        email VARCHAR(200) NOT NULL UNIQUE,
        password TEXT NOT NULL,
        broker_account_amount INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS broker_account (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER NOT NULL REFERENCES user_account(user_id) ON DELETE CASCADE,
        slot INTEGER NOT NULL CHECK (slot >= 1),
        server VARCHAR(200) NOT NULL,
        account BIGINT NOT NULL,
        password TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        CONSTRAINT broker_account_user_slot_key UNIQUE (user_id, slot),
        CONSTRAINT broker_account_account_server_key UNIQUE (account, server)
    );
    CREATE TABLE IF NOT EXISTS user_api_key (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER NOT NULL REFERENCES user_account(user_id) ON DELETE CASCADE,
        api_key VARCHAR(128) NOT NULL UNIQUE,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        UNIQUE (user_id)
    );
";

/// A SQLite-backed store. The connection is shared behind a mutex; every
/// operation runs on a blocking worker thread via [`Self::run_sqlite`].
pub(crate) struct Sqlite {
    conn: Arc<StdMutex<Connection>>,
}

impl Sqlite {
    /// Open (creating if needed) the database file at `path`, create the parent
    /// directories, enable foreign-key enforcement, and ensure the schema.
    ///
    /// # Errors
    ///
    /// Returns an error if the parent directory cannot be created, the file
    /// cannot be opened, or the schema cannot be created.
    pub(crate) fn connect(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating database directory {}", parent.display()))?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("opening SQLite database {}", path.display()))?;
        conn.execute_batch("PRAGMA foreign_keys = ON;")
            .context("enabling foreign key enforcement")?;
        conn.execute_batch(SCHEMA_SQLITE)
            .context("ensuring SQLite schema")?;
        Ok(Self {
            conn: Arc::new(StdMutex::new(conn)),
        })
    }

    /// Run a synchronous SQLite operation on a blocking worker thread.
    async fn run_sqlite<T>(
        &self,
        op: impl FnOnce(&Connection) -> std::result::Result<T, DbError> + Send + 'static,
    ) -> std::result::Result<T, DbError>
    where
        T: Send + 'static,
    {
        let conn = self.conn.clone();
        // spawn_blocking yields Result<Result<T, DbError>, JoinError>; the `?`
        // unwraps the outer (worker) result, leaving the inner Result<T, DbError>
        // as this function's value.
        tokio::task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|_| DbError::Other(anyhow::anyhow!("SQLite connection lock poisoned")))?;
            op(&guard)
        })
        .await
        .map_err(|e| DbError::Other(anyhow::anyhow!("SQLite worker task ended: {e}")))?
    }

    // -- users -------------------------------------------------------------

    pub(crate) async fn user_by_id(&self, user_id: i64) -> Result<Option<UserAccountRow>> {
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_USER_BY_ID);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let mut rows = stmt
                .query_map(params![user_id], user_row_from_sqlite)
                .map_err(|e| DbError::Other(e.into()))?;
            rows.next()
                .transpose()
                .map_err(|e| DbError::Other(e.into()))
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn users(&self) -> Result<Vec<UserListRow>> {
        self.run_sqlite(|c| {
            let sql = sqlite_sql(SQL_USERS);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let rows = stmt
                .query_map([], user_list_row_from_sqlite)
                .map_err(|e| DbError::Other(e.into()))?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| DbError::Other(e.into()))?;
            Ok(rows)
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn insert_user(
        &self,
        user_id: i64,
        username: &str,
        email: &str,
        password_enc: &str,
        broker_account_amount: i32,
    ) -> Result<UserAccountRow, DbError> {
        let username = username.to_string();
        let email = email.to_string();
        let password_enc = password_enc.to_string();
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_INSERT_USER);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            stmt.query_row(
                params![
                    user_id,
                    username,
                    email,
                    password_enc,
                    broker_account_amount
                ],
                user_row_from_sqlite,
            )
            .map_err(|e| {
                if is_unique_violation_lite(&e) {
                    DbError::Unique(classify_unique(&e.to_string()))
                } else {
                    DbError::Other(e.into())
                }
            })
        })
        .await
    }

    pub(crate) async fn update_user(
        &self,
        user_id: i64,
        username: Option<&str>,
        email: Option<&str>,
        password_enc: Option<&str>,
        broker_account_amount: Option<i32>,
    ) -> Result<Option<UserAccountRow>> {
        let username = username.map(str::to_string);
        let email = email.map(str::to_string);
        let password_enc = password_enc.map(str::to_string);
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_UPDATE_USER);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let mut rows = stmt
                .query_map(
                    params![
                        user_id,
                        username,
                        email,
                        password_enc,
                        broker_account_amount
                    ],
                    user_row_from_sqlite,
                )
                .map_err(|e| DbError::Other(e.into()))?;
            rows.next()
                .transpose()
                .map_err(|e| DbError::Other(e.into()))
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn delete_user(&self, user_id: i64) -> Result<u64> {
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_DELETE_USER);
            // rusqlite reports rows affected as usize; widen to u64 (lossless).
            c.execute(&sql, params![user_id])
                .map(|n| n as u64)
                .map_err(|e| DbError::Other(e.into()))
        })
        .await
        .map_err(Into::into)
    }

    // -- broker accounts ----------------------------------------------------

    pub(crate) async fn broker_accounts(&self, user_id: i64) -> Result<Vec<BrokerAccountRow>> {
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_BROKER_ACCOUNTS);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let rows = stmt
                .query_map(params![user_id], broker_row_from_sqlite)
                .map_err(|e| DbError::Other(e.into()))?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| DbError::Other(e.into()))?;
            Ok(rows)
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn all_broker_accounts(&self) -> Result<Vec<BrokerAccountListRow>> {
        self.run_sqlite(|c| {
            let sql = sqlite_sql(SQL_ALL_BROKER_ACCOUNTS);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let rows = stmt
                .query_map([], broker_list_row_from_sqlite)
                .map_err(|e| DbError::Other(e.into()))?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| DbError::Other(e.into()))?;
            Ok(rows)
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn broker_count(&self, user_id: i64) -> Result<i64> {
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_COUNT_BROKERS);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            stmt.query_row(params![user_id], |r| r.get::<_, i64>(0))
                .map_err(|e| DbError::Other(e.into()))
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn user_amount(&self, user_id: i64) -> Result<Option<i32>> {
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_AMOUNT_BY_USER);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let mut rows = stmt
                .query_map(params![user_id], |r| r.get::<_, i32>(0))
                .map_err(|e| DbError::Other(e.into()))?;
            rows.next()
                .transpose()
                .map_err(|e| DbError::Other(e.into()))
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn taken_slots(&self, user_id: i64) -> Result<Vec<i32>> {
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_TAKEN_SLOTS);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let rows = stmt
                .query_map(params![user_id], |r| r.get::<_, i32>(0))
                .map_err(|e| DbError::Other(e.into()))?
                .collect::<rusqlite::Result<Vec<i32>>>()
                .map_err(|e| DbError::Other(e.into()))?;
            Ok(rows)
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn pair_exists(&self, account: i64, server: &str) -> Result<bool> {
        let server = server.to_string();
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_PAIR_EXISTS);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let mut rows = stmt
                .query_map(params![account, server], |r| r.get::<_, i64>(0))
                .map_err(|e| DbError::Other(e.into()))?;
            Ok(rows.next().is_some())
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn insert_broker_row(
        &self,
        user_id: i64,
        slot: i32,
        server: &str,
        account: i64,
        password_enc: &str,
    ) -> Result<i32, DbError> {
        let server = server.to_string();
        let password_enc = password_enc.to_string();
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_INSERT_BROKER);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            stmt.query_row(params![user_id, slot, server, account, password_enc], |r| {
                r.get::<_, i32>(0)
            })
            .map_err(|e| {
                if is_unique_violation_lite(&e) {
                    DbError::Unique(UniqueViolation::Other)
                } else {
                    DbError::Other(e.into())
                }
            })
        })
        .await
    }

    pub(crate) async fn update_broker_row(
        &self,
        user_id: i64,
        slot: i32,
        server: Option<&str>,
        account: Option<i64>,
        password_enc: Option<&str>,
    ) -> Result<Option<BrokerAccountRow>, DbError> {
        let server = server.map(str::to_string);
        let password_enc = password_enc.map(str::to_string);
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_EDIT_BROKER);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let mut rows = stmt
                .query_map(
                    params![user_id, slot, server, account, password_enc],
                    broker_row_from_sqlite,
                )
                .map_err(|e| DbError::Other(e.into()))?;
            rows.next()
                .transpose()
                .map_err(|e| DbError::Other(e.into()))
        })
        .await
    }

    pub(crate) async fn delete_broker_account(&self, user_id: i64, slot: i32) -> Result<bool> {
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_DELETE_BROKER);
            Ok(c.execute(&sql, params![user_id, slot])
                .map_err(|e| DbError::Other(e.into()))?
                > 0)
        })
        .await
        .map_err(Into::into)
    }

    // -- api keys -----------------------------------------------------------

    pub(crate) async fn insert_api_key(&self, user_id: i64, api_key_hash: &str) -> Result<i64> {
        let api_key_hash = api_key_hash.to_string();
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_INSERT_API_KEY);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            stmt.query_row(params![user_id, api_key_hash], |r| r.get::<_, i64>(0))
                .map_err(|e| DbError::Other(e.into()))
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn upsert_api_key(&self, user_id: i64, api_key_hash: &str) -> Result<()> {
        let api_key_hash = api_key_hash.to_string();
        self.run_sqlite(move |c| {
            // SQLite has no NOW(); CURRENT_TIMESTAMP is the equivalent.
            let sql = sqlite_sql(SQL_UPSERT_API_KEY).replace("NOW()", "CURRENT_TIMESTAMP");
            c.execute(&sql, params![user_id, api_key_hash])
                .map_err(|e| DbError::Other(e.into()))?;
            Ok(())
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn api_key_exists(&self, user_id: i64) -> Result<bool> {
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_API_KEY_EXISTS);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            // SQLite returns EXISTS as a 0/1 integer.
            stmt.query_row(params![user_id], |r| r.get::<_, i64>(0).map(|v| v != 0))
                .map_err(|e| DbError::Other(e.into()))
        })
        .await
        .map_err(Into::into)
    }

    pub(crate) async fn account_by_api_key(
        &self,
        api_key_hash: &str,
    ) -> Result<Option<BrokerAccountRow>> {
        let api_key_hash = api_key_hash.to_string();
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_ACCOUNT_BY_API_KEY);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let mut rows = stmt
                .query_map(params![api_key_hash], broker_row_from_sqlite)
                .map_err(|e| DbError::Other(e.into()))?;
            rows.next()
                .transpose()
                .map_err(|e| DbError::Other(e.into()))
        })
        .await
        .map_err(Into::into)
    }

    /// The API key owner's broker account at exactly `slot`, or `None` when
    /// the key is unknown or the user holds no account at that slot.
    pub(crate) async fn account_by_api_key_and_slot(
        &self,
        api_key_hash: &str,
        slot: i32,
    ) -> Result<Option<BrokerAccountRow>> {
        let api_key_hash = api_key_hash.to_string();
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_ACCOUNT_BY_API_KEY_SLOT);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let mut rows = stmt
                .query_map(params![api_key_hash, slot], broker_row_from_sqlite)
                .map_err(|e| DbError::Other(e.into()))?;
            rows.next()
                .transpose()
                .map_err(|e| DbError::Other(e.into()))
        })
        .await
        .map_err(Into::into)
    }

    /// Resolve the owning user of an API key hash, or `None` when unknown.
    /// Unlike [`Self::account_by_api_key`] this does not join `broker_account`,
    /// so it works for a user who holds a key but no broker account yet.
    pub(crate) async fn user_id_by_api_key(&self, api_key_hash: &str) -> Result<Option<i64>> {
        let api_key_hash = api_key_hash.to_string();
        self.run_sqlite(move |c| {
            let sql = sqlite_sql(SQL_USER_ID_BY_API_KEY);
            let mut stmt = c.prepare(&sql).map_err(|e| DbError::Other(e.into()))?;
            let mut rows = stmt
                .query_map(params![api_key_hash], |r| r.get::<_, i64>(0))
                .map_err(|e| DbError::Other(e.into()))?;
            rows.next()
                .transpose()
                .map_err(|e| DbError::Other(e.into()))
        })
        .await
        .map_err(Into::into)
    }

    // -- migration (upsert targets for PostgreSQL → SQLite) ------------------

    /// Upsert a user row by `user_id` (used to seed SQLite from PostgreSQL).
    /// Re-running with the same `user_id` refreshes the row instead of
    /// duplicating it.
    pub(crate) async fn migrate_user(
        &self,
        user_id: i64,
        username: &str,
        email: &str,
        password: &str,
        broker_account_amount: i32,
    ) -> Result<()> {
        let username = username.to_string();
        let email = email.to_string();
        let password = password.to_string();
        self.run_sqlite(move |c| {
            c.execute(
                "INSERT INTO user_account (user_id, username, email, password, broker_account_amount) \
                 VALUES (?1, ?2, ?3, ?4, ?5) \
                 ON CONFLICT(user_id) DO UPDATE SET \
                   username = excluded.username, \
                   email = excluded.email, \
                   password = excluded.password, \
                   broker_account_amount = excluded.broker_account_amount",
                params![user_id, username, email, password, broker_account_amount],
            )
            .map_err(|e| DbError::Other(e.into()))?;
            Ok(())
        })
        .await
        .map_err(Into::into)
    }

    /// Upsert a broker row by `(user_id, slot)` (used to seed SQLite from
    /// PostgreSQL). Re-running with the same pair refreshes the row.
    pub(crate) async fn migrate_broker(
        &self,
        user_id: i64,
        slot: i32,
        server: &str,
        account: i64,
        password: &str,
    ) -> Result<()> {
        let server = server.to_string();
        let password = password.to_string();
        self.run_sqlite(move |c| {
            c.execute(
                "INSERT INTO broker_account (user_id, slot, server, account, password) \
                 VALUES (?1, ?2, ?3, ?4, ?5) \
                 ON CONFLICT(user_id, slot) DO UPDATE SET \
                   server = excluded.server, \
                   account = excluded.account, \
                   password = excluded.password",
                params![user_id, slot, server, account, password],
            )
            .map_err(|e| DbError::Other(e.into()))?;
            Ok(())
        })
        .await
        .map_err(Into::into)
    }

    /// Upsert an API key by `user_id` (used to seed SQLite from PostgreSQL).
    /// Each user holds one key, so re-running refreshes it.
    pub(crate) async fn migrate_api_key(&self, user_id: i64, api_key: &str) -> Result<()> {
        let api_key = api_key.to_string();
        self.run_sqlite(move |c| {
            c.execute(
                "INSERT INTO user_api_key (user_id, api_key) VALUES (?1, ?2) \
                 ON CONFLICT(user_id) DO UPDATE SET api_key = excluded.api_key",
                params![user_id, api_key],
            )
            .map_err(|e| DbError::Other(e.into()))?;
            Ok(())
        })
        .await
        .map_err(Into::into)
    }

    // -- export -------------------------------------------------------------

    /// Run `sql` and collect every cell of every row as text (the query must
    /// cast all columns to text). Used by the SQL export.
    pub(crate) async fn fetch_text(
        &self,
        sql: &'static str,
        ncols: usize,
    ) -> Result<Vec<Vec<String>>> {
        self.run_sqlite(move |c| {
            let mut stmt = c.prepare(sql).map_err(|e| DbError::Other(e.into()))?;
            let rows = stmt
                .query_map([], move |r| {
                    (0..ncols)
                        .map(|i| r.get::<_, String>(i))
                        .collect::<rusqlite::Result<Vec<String>>>()
                })
                .map_err(|e| DbError::Other(e.into()))?
                .collect::<rusqlite::Result<Vec<Vec<String>>>>()
                .map_err(|e| DbError::Other(e.into()))?;
            Ok(rows)
        })
        .await
        .map_err(Into::into)
    }
}

/// Rewrite Postgres positional placeholders (`$1`, `$2`, …) into SQLite's
/// numbered placeholders (`?1`, `?2`, …) so a single SQL string can feed both
/// backends. Only `$` followed by digits is rewritten; the SQL constants in
/// [`crate`] contain no other `$`.
fn sqlite_sql(sql: &str) -> Cow<'_, str> {
    if !sql.contains('$') {
        return Cow::Borrowed(sql);
    }
    let mut out = String::with_capacity(sql.len() + 8);
    let mut rest = sql;
    while let Some(pos) = rest.find('$') {
        out.push_str(&rest[..pos]);
        rest = &rest[pos + 1..];
        let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        if digits.is_empty() {
            out.push('$');
        } else {
            out.push('?');
            out.push_str(&digits);
            rest = &rest[digits.len()..];
        }
    }
    out.push_str(rest);
    Cow::Owned(out)
}

fn is_unique_violation_lite(e: &rusqlite::Error) -> bool {
    e.to_string().contains("UNIQUE constraint failed")
}

fn user_row_from_sqlite(row: &Row<'_>) -> rusqlite::Result<UserAccountRow> {
    Ok(UserAccountRow {
        id: row.get("id")?,
        user_id: row.get("user_id")?,
        username: row.get("username")?,
        email: row.get("email")?,
        broker_account_amount: row.get("broker_account_amount")?,
    })
}

fn broker_row_from_sqlite(row: &Row<'_>) -> rusqlite::Result<BrokerAccountRow> {
    Ok(BrokerAccountRow {
        id: row.get("id")?,
        user_id: row.get("user_id")?,
        slot: row.get("slot")?,
        account: row.get("account")?,
        password_enc: row.get("password")?,
        server: row.get("server")?,
    })
}

fn user_list_row_from_sqlite(row: &Row<'_>) -> rusqlite::Result<UserListRow> {
    Ok(UserListRow {
        user: user_row_from_sqlite(row)?,
        broker_count: row.get("broker_count")?,
        // SQLite returns EXISTS as a 0/1 integer.
        has_api_key: row.get::<_, i64>("has_api_key").map(|v| v != 0)?,
    })
}

fn broker_list_row_from_sqlite(row: &Row<'_>) -> rusqlite::Result<BrokerAccountListRow> {
    Ok(BrokerAccountListRow {
        id: row.get("id")?,
        user_id: row.get("user_id")?,
        username: row.get("username")?,
        slot: row.get("slot")?,
        account: row.get("account")?,
        server: row.get("server")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_sql_rewrites_placeholders() {
        assert_eq!(
            sqlite_sql("SELECT 1 WHERE a = $1 AND b = $2"),
            "SELECT 1 WHERE a = ?1 AND b = ?2"
        );
        assert_eq!(sqlite_sql("no placeholders"), "no placeholders");
        assert_eq!(sqlite_sql("$10 mixed $2"), "?10 mixed ?2");
    }
}
