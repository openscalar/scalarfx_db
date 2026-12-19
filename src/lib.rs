//! Persistence layer: **SQLite is the primary store; PostgreSQL is an optional
//! backup.**
//!
//! - **SQLite** (`sqlite` module) — always the primary database: a local file at
//!   `~/.scalarfx/data/scalarfx.db`, created (together with its parent
//!   directories and schema) on first use. Every read and write goes through
//!   it.
//! - **PostgreSQL** (`postgres` module) — an optional *backup*. When
//!   `POSTGRES_DB_URL` is set and reachable, every write is mirrored to
//!   PostgreSQL in real time. Mirroring is best-effort: a failure is logged as
//!   a warning and never blocks or fails the SQLite write.
//!
//! [`Db::migrate_from_postgres`] seeds SQLite from an existing PostgreSQL
//! database (a one-time migration, idempotent). [`Db::export_postgres_sql`]
//! dumps the whole SQLite database as PostgreSQL-compatible SQL (schema +
//! `INSERT`s) that can be loaded with `psql`.
//!
//! Tables:
//!
//! - `user_account` — website / service users. Carries the
//!   `broker_account_amount` quota an admin may grant a user (see
//!   [`max_broker_accounts`]).
//! - `broker_account` — a registered MT5 broker login owned by a user
//!   (`user_id`), addressed by its per-user `slot`; one row per
//!   `(account, server)` pair.
//! - `user_api_key` — API keys (stored hashed), one per user, cascade-deleted
//!   with the user.
//!
//! The schema is created on connect (`CREATE TABLE IF NOT EXISTS …`). The SQL
//! statements are defined once here (Postgres `$N` placeholders) and the SQLite
//! backend rewrites them to `?N` via the `sqlite_sql` helper.

mod postgres;
mod sqlite;

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};

use postgres::Postgres;
use sqlite::Sqlite;

/// PostgreSQL DDL. Mirrors the SQLite schema in [`sqlite`] column-for-column.
pub(crate) const SCHEMA_PG: &str = "
    CREATE TABLE IF NOT EXISTS user_account (
        id BIGSERIAL PRIMARY KEY,
        user_id BIGINT NOT NULL UNIQUE,
        username VARCHAR(100) NOT NULL UNIQUE,
        email VARCHAR(200) NOT NULL UNIQUE,
        password TEXT NOT NULL,
        broker_account_amount INTEGER NOT NULL DEFAULT 0,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE TABLE IF NOT EXISTS broker_account (
        id BIGSERIAL PRIMARY KEY,
        user_id BIGINT NOT NULL REFERENCES user_account(user_id) ON DELETE CASCADE,
        slot INTEGER NOT NULL CHECK (slot >= 1),
        server VARCHAR(200) NOT NULL,
        account BIGINT NOT NULL,
        password TEXT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT broker_account_user_slot_key UNIQUE (user_id, slot),
        CONSTRAINT broker_account_account_server_key UNIQUE (account, server)
    );
    CREATE TABLE IF NOT EXISTS user_api_key (
        id BIGSERIAL PRIMARY KEY,
        user_id BIGINT NOT NULL REFERENCES user_account(user_id) ON DELETE CASCADE,
        api_key VARCHAR(128) NOT NULL UNIQUE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (user_id)
    );
";

// -- SQL statements (single source of truth, `$N` placeholders) ----------------

pub(crate) const SQL_USER_BY_ID: &str = "SELECT id, user_id, username, email, broker_account_amount FROM user_account WHERE user_id = $1";
pub(crate) const SQL_USERS: &str = "SELECT u.id, u.user_id, u.username, u.email, u.broker_account_amount, \
     (SELECT count(*) FROM broker_account ba WHERE ba.user_id = u.user_id) AS broker_count, \
     EXISTS (SELECT 1 FROM user_api_key k WHERE k.user_id = u.user_id) AS has_api_key \
     FROM user_account u ORDER BY u.id";
pub(crate) const SQL_INSERT_USER: &str = "INSERT INTO user_account (user_id, username, email, password, broker_account_amount) \
     VALUES ($1, $2, $3, $4, $5) \
     RETURNING id, user_id, username, email, broker_account_amount";
pub(crate) const SQL_COUNT_BROKERS: &str = "SELECT count(*) FROM broker_account WHERE user_id = $1";
pub(crate) const SQL_UPDATE_USER: &str = "UPDATE user_account SET \
         username = COALESCE($2, username), \
         email = COALESCE($3, email), \
         password = COALESCE($4, password), \
         broker_account_amount = COALESCE($5, broker_account_amount) \
     WHERE user_id = $1 \
     RETURNING id, user_id, username, email, broker_account_amount";
pub(crate) const SQL_DELETE_USER: &str = "DELETE FROM user_account WHERE user_id = $1";
pub(crate) const SQL_BROKER_ACCOUNTS: &str = "SELECT id, user_id, slot, server, account, password FROM broker_account WHERE user_id = $1 ORDER BY slot";
pub(crate) const SQL_ALL_BROKER_ACCOUNTS: &str = "SELECT ba.id, ba.user_id, u.username, ba.slot, ba.account, ba.server \
     FROM broker_account ba JOIN user_account u ON u.user_id = ba.user_id \
     ORDER BY ba.user_id, ba.slot";
pub(crate) const SQL_AMOUNT_BY_USER: &str =
    "SELECT broker_account_amount FROM user_account WHERE user_id = $1";
pub(crate) const SQL_TAKEN_SLOTS: &str = "SELECT slot FROM broker_account WHERE user_id = $1";
pub(crate) const SQL_PAIR_EXISTS: &str =
    "SELECT 1 FROM broker_account WHERE account = $1 AND server = $2";
pub(crate) const SQL_INSERT_BROKER: &str = "INSERT INTO broker_account (user_id, slot, server, account, password) \
     VALUES ($1, $2, $3, $4, $5) RETURNING slot";
pub(crate) const SQL_EDIT_BROKER: &str = "UPDATE broker_account SET \
         server = COALESCE($3, server), \
         account = COALESCE($4, account), \
         password = COALESCE($5, password) \
     WHERE user_id = $1 AND slot = $2 \
     RETURNING id, user_id, slot, server, account, password";
pub(crate) const SQL_DELETE_BROKER: &str =
    "DELETE FROM broker_account WHERE user_id = $1 AND slot = $2";
pub(crate) const SQL_INSERT_API_KEY: &str =
    "INSERT INTO user_api_key (user_id, api_key) VALUES ($1, $2) RETURNING id";
pub(crate) const SQL_UPSERT_API_KEY: &str = "INSERT INTO user_api_key (user_id, api_key) VALUES ($1, $2) \
     ON CONFLICT (user_id) DO UPDATE \
         SET api_key = EXCLUDED.api_key, created_at = NOW()";
pub(crate) const SQL_API_KEY_EXISTS: &str =
    "SELECT EXISTS (SELECT 1 FROM user_api_key WHERE user_id = $1)";
pub(crate) const SQL_ACCOUNT_BY_API_KEY: &str = "SELECT ba.id, ba.user_id, ba.slot, ba.account, ba.password, ba.server \
     FROM user_api_key k JOIN broker_account ba ON ba.user_id = k.user_id \
     WHERE k.api_key = $1 ORDER BY ba.slot";
pub(crate) const SQL_ACCOUNT_BY_API_KEY_SLOT: &str = "SELECT ba.id, ba.user_id, ba.slot, ba.account, ba.password, ba.server \
     FROM user_api_key k JOIN broker_account ba ON ba.user_id = k.user_id \
     WHERE k.api_key = $1 AND ba.slot = $2";
/// Resolve the owning user of an API key *without* requiring a broker account
/// (the [`SQL_ACCOUNT_BY_API_KEY`] join does). Self-service management uses
/// this so a user can register their first broker account.
pub(crate) const SQL_USER_ID_BY_API_KEY: &str =
    "SELECT user_id FROM user_api_key WHERE api_key = $1";

/// A registered broker account, as stored in `broker_account`.
#[derive(Clone, Debug)]
pub struct BrokerAccountRow {
    pub id: i64,
    /// Owning website user (`user_account.user_id`).
    pub user_id: i64,
    /// Per-user slot number (1-based, unique within the user).
    pub slot: i32,
    /// Broker login number.
    pub account: i64,
    /// AES-256-GCM encrypted broker password, hex-encoded.
    /// Stored in the `password` column of `broker_account` (ciphertext, not plaintext).
    pub password_enc: String,
    /// Exact trade server name.
    pub server: String,
}

/// A website / service user, as stored in `user_account`. The password is
/// deliberately not carried here — no code path needs it (login is a future
/// feature) and keeping ciphertext out of this struct limits exposure.
#[derive(Clone, Debug)]
pub struct UserAccountRow {
    pub id: i64,
    /// 10-digit business id (generated by the caller).
    pub user_id: i64,
    pub username: String,
    pub email: String,
    /// Quota granted by an admin; see [`max_broker_accounts`].
    pub broker_account_amount: i32,
}

/// A user enriched for admin listings: how many broker accounts they hold and
/// whether they already have an API key.
#[derive(Clone, Debug)]
pub struct UserListRow {
    pub user: UserAccountRow,
    pub broker_count: i64,
    pub has_api_key: bool,
}

/// A broker account with its owner's username, for admin listings.
#[derive(Clone, Debug)]
pub struct BrokerAccountListRow {
    pub id: i64,
    pub user_id: i64,
    pub username: String,
    pub slot: i32,
    pub account: i64,
    pub server: String,
}

/// Maximum number of broker accounts a user may hold for a granted quota:
/// the free tier (`broker_account_amount = 0`) allows one demo account, and
/// every paid unit adds one demo plus one live account.
///
/// `0 → 1`, `1 → 2` (demo + live), `2 → 4` (2 demo + 2 live), …
pub fn max_broker_accounts(amount: i32) -> i32 {
    amount + amount.max(1)
}

/// Which UNIQUE constraint a [`DbError::Unique`] refers to. Postgres reports a
/// constraint name (`user_account_username_key`); SQLite reports
/// `table.column` — both are normalized here so callers are backend-agnostic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UniqueViolation {
    Username,
    Email,
    UserId,
    Other,
}

/// The failure mode of a database write that can hit a UNIQUE constraint.
#[derive(Debug)]
pub enum DbError {
    /// A UNIQUE constraint was violated; carries which one (normalized).
    Unique(UniqueViolation),
    /// Any other failure (driver error, etc.).
    Other(anyhow::Error),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DbError::Unique(v) => write!(f, "unique constraint violated: {v:?}"),
            DbError::Other(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for DbError {}

/// Map a backend-specific unique-violation signature (Postgres constraint name
/// or SQLite `table.column` message) onto a normalized [`UniqueViolation`].
pub(crate) fn classify_unique(sig: &str) -> UniqueViolation {
    if sig.contains("username") {
        UniqueViolation::Username
    } else if sig.contains("email") {
        UniqueViolation::Email
    } else if sig.contains("user_id") {
        UniqueViolation::UserId
    } else {
        UniqueViolation::Other
    }
}

/// Escape a string as a single-quoted SQL literal (doubling embedded quotes).
fn pg_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Row counts copied by [`Db::migrate_from_postgres`].
#[derive(Clone, Copy, Debug, Default)]
pub struct MigrateReport {
    pub users: usize,
    pub brokers: usize,
    pub api_keys: usize,
}

/// Log (and otherwise ignore) a failed best-effort mirror write to the
/// PostgreSQL backup. Mirroring never changes the outcome of the SQLite write.
fn note_mirror<T, E: std::fmt::Debug>(result: std::result::Result<T, E>) {
    if let Err(e) = result {
        tracing::warn!(
            error = ?e,
            "failed to mirror a write to the PostgreSQL backup; the backup may be behind"
        );
    }
}

/// A handle to the database. SQLite is the primary store (every read and
/// write); PostgreSQL, when configured and reachable, is a backup that receives
/// every write in real time. Cheap to clone/share via [`Arc`].
pub struct Db {
    /// The primary store.
    sqlite: Sqlite,
    /// The optional PostgreSQL backup; `None` when `POSTGRES_DB_URL` is unset
    /// or unreachable.
    pg_backup: Option<Postgres>,
}

impl Db {
    /// Open the database.
    ///
    /// The SQLite file at [`Db::default_sqlite_path`] is always the primary
    /// store (created, including parent directories and schema, if absent).
    /// When `db_url` is `Some` and PostgreSQL is reachable it is attached as a
    /// backup that mirrors every write; when it is `None` or unreachable the
    /// caller still gets a working SQLite-only [`Db`] (a warning is logged for
    /// the unreachable case).
    ///
    /// # Errors
    ///
    /// Returns an error only when the primary SQLite database cannot be opened.
    pub async fn open(db_url: Option<&str>) -> Result<Arc<Self>> {
        let path = Self::default_sqlite_path()?;
        let sqlite = Sqlite::connect(&path).context("opening the SQLite database")?;
        tracing::info!(path = %path.display(), "local SQLite database is the primary store");
        let pg_backup = match db_url {
            Some(url) => match Postgres::connect(url).await {
                Ok(pg) => {
                    tracing::info!(
                        "POSTGRES_DB_URL reachable; PostgreSQL attached as a backup (writes are mirrored)"
                    );
                    Some(pg)
                }
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "POSTGRES_DB_URL is set but PostgreSQL is unreachable — running on SQLite without a backup"
                    );
                    None
                }
            },
            None => None,
        };
        Ok(Arc::new(Self { sqlite, pg_backup }))
    }

    /// Open a SQLite-only database at `path` (no PostgreSQL backup).
    ///
    /// # Errors
    ///
    /// Returns an error if the parent directory cannot be created, the file
    /// cannot be opened, or the schema cannot be created.
    pub fn connect_sqlite(path: &Path) -> Result<Arc<Self>> {
        let sqlite = Sqlite::connect(path)?;
        Ok(Arc::new(Self {
            sqlite,
            pg_backup: None,
        }))
    }

    /// The default SQLite database path: `$HOME/.scalarfx/data/scalarfx.db`.
    ///
    /// # Errors
    ///
    /// Returns an error when `HOME` is not set.
    pub fn default_sqlite_path() -> Result<PathBuf> {
        let home = std::env::var("HOME")
            .context("HOME is not set; cannot locate the default SQLite database")?;
        Ok(PathBuf::from(home)
            .join(".scalarfx")
            .join("data")
            .join("scalarfx.db"))
    }

    // -- users -------------------------------------------------------------

    /// Fetch a user by `user_id`, or `None` when no such user exists.
    ///
    /// # Errors
    ///
    /// Propagates the driver error.
    pub async fn user_by_id(&self, user_id: i64) -> Result<Option<UserAccountRow>> {
        self.sqlite.user_by_id(user_id).await
    }

    /// All users ordered by id, each with its broker-account count and
    /// API-key status (for the admin `user_list` command).
    ///
    /// # Errors
    ///
    /// Propagates the driver error.
    pub async fn users(&self) -> Result<Vec<UserListRow>> {
        self.sqlite.users().await
    }

    /// Insert a website user and return the stored row.
    ///
    /// `password_enc` is the AES-256-GCM ciphertext; `user_id` is generated by
    /// the caller and retried by the caller on a [`UniqueViolation::UserId`].
    /// The row is written to SQLite (primary) and, when a backup is attached,
    /// mirrored to PostgreSQL on a best-effort basis.
    ///
    /// # Errors
    ///
    /// [`DbError::Unique`] when a username / email / `user_id` is already
    /// taken (see [`UniqueViolation`]); [`DbError::Other`] otherwise.
    pub async fn insert_user(
        &self,
        user_id: i64,
        username: &str,
        email: &str,
        password_enc: &str,
        broker_account_amount: i32,
    ) -> Result<UserAccountRow, DbError> {
        let row = self
            .sqlite
            .insert_user(
                user_id,
                username,
                email,
                password_enc,
                broker_account_amount,
            )
            .await?;
        if let Some(pg) = &self.pg_backup {
            note_mirror(
                pg.insert_user(
                    user_id,
                    username,
                    email,
                    password_enc,
                    broker_account_amount,
                )
                .await,
            );
        }
        Ok(row)
    }

    /// Update the given fields of a user; `None` leaves a field unchanged.
    ///
    /// Lowering `broker_account_amount` below what the user's existing broker
    /// accounts occupy is rejected (delete accounts first). The change is made
    /// in SQLite (primary) and mirrored to the PostgreSQL backup when present.
    ///
    /// # Errors
    ///
    /// Returns `Ok(None)` when `user_id` does not exist; an anyhow error when
    /// the quota would be violated or the driver fails.
    pub async fn update_user(
        &self,
        user_id: i64,
        username: Option<&str>,
        email: Option<&str>,
        password_enc: Option<&str>,
        broker_account_amount: Option<i32>,
    ) -> Result<Option<UserAccountRow>> {
        if let Some(amount) = broker_account_amount {
            let used: i64 = self.broker_count(user_id).await?;
            let max = max_broker_accounts(amount);
            anyhow::ensure!(
                used <= i64::from(max),
                "user holds {used} broker account(s); broker_account_amount {amount} \
                 allows at most {max} — delete broker accounts first"
            );
        }
        let row = self
            .sqlite
            .update_user(
                user_id,
                username,
                email,
                password_enc,
                broker_account_amount,
            )
            .await?;
        if let Some(pg) = &self.pg_backup {
            note_mirror(
                pg.update_user(
                    user_id,
                    username,
                    email,
                    password_enc,
                    broker_account_amount,
                )
                .await,
            );
        }
        Ok(row)
    }

    /// Delete a user; cascades to their broker accounts and API key.
    /// Returns the number of user rows deleted (0 or 1). The delete happens in
    /// SQLite (primary) and is mirrored to the PostgreSQL backup (which cascades
    /// too) when present.
    ///
    /// # Errors
    ///
    /// Propagates the driver error.
    pub async fn delete_user(&self, user_id: i64) -> Result<u64> {
        let n = self.sqlite.delete_user(user_id).await?;
        if let Some(pg) = &self.pg_backup {
            note_mirror(pg.delete_user(user_id).await);
        }
        Ok(n)
    }

    // -- broker accounts ----------------------------------------------------

    /// All broker accounts of a user, ordered by slot.
    ///
    /// # Errors
    ///
    /// Propagates the driver error.
    pub async fn broker_accounts(&self, user_id: i64) -> Result<Vec<BrokerAccountRow>> {
        self.sqlite.broker_accounts(user_id).await
    }

    /// Every broker account across all users, ordered by user then slot (for
    /// the admin `broker_account_list` command).
    ///
    /// # Errors
    ///
    /// Propagates the driver error.
    pub async fn all_broker_accounts(&self) -> Result<Vec<BrokerAccountListRow>> {
        self.sqlite.all_broker_accounts().await
    }

    /// Add a broker account to a user, assigning the lowest free slot within
    /// the user's quota (see [`max_broker_accounts`]).
    ///
    /// Slot assignment is optimistic: `UNIQUE (user_id, slot)` turns a
    /// concurrent race into a retryable violation, and the quota bound is
    /// re-checked on every attempt, so two adds can never oversubscribe a
    /// user. The `(account, server)` pair is pre-checked so a duplicate is
    /// reported clearly. The successful insert lands in SQLite (primary) and is
    /// mirrored to the PostgreSQL backup when present.
    ///
    /// # Errors
    ///
    /// anyhow errors when the user is unknown, the quota is exhausted, or the
    /// `(account, server)` pair is already registered.
    pub async fn add_broker_account(
        &self,
        user_id: i64,
        server: &str,
        account: i64,
        password_enc: &str,
    ) -> Result<i32> {
        for _ in 0..3 {
            let amount = self.user_amount(user_id).await?;
            let Some(amount) = amount else {
                anyhow::bail!("unknown user_id {user_id}");
            };
            let max = max_broker_accounts(amount);
            let taken = self.taken_slots(user_id).await?;
            let Some(slot) = (1..=max).find(|s| !taken.contains(s)) else {
                anyhow::bail!(
                    "quota reached: user holds {} broker account(s); broker_account_amount {} \
                     allows at most {max} — raise it with user_edit",
                    taken.len(),
                    amount
                );
            };
            if self.pair_exists(account, server).await? {
                anyhow::bail!("account {account} is already registered on server {server}");
            }
            match self
                .insert_broker_row(user_id, slot, server, account, password_enc)
                .await
            {
                Ok(slot) => return Ok(slot),
                // (user_id, slot) race — recompute the slot and retry.
                Err(DbError::Unique(_)) => {}
                Err(DbError::Other(e)) => return Err(e),
            }
        }
        anyhow::bail!("could not assign a slot after 3 attempts (concurrent edits?)");
    }

    /// Edit a broker account addressed by `(user_id, slot)`; `None` leaves a
    /// field unchanged. Returns the updated row, or `Ok(None)` when the slot
    /// does not exist for the user. The change is made in SQLite (primary) and
    /// mirrored to the PostgreSQL backup when present.
    ///
    /// # Errors
    ///
    /// anyhow error when the new `(account, server)` pair collides with an
    /// existing registration or the driver fails.
    pub async fn edit_broker_account(
        &self,
        user_id: i64,
        slot: i32,
        server: Option<&str>,
        account: Option<i64>,
        password_enc: Option<&str>,
    ) -> Result<Option<BrokerAccountRow>> {
        match self
            .update_broker_row(user_id, slot, server, account, password_enc)
            .await
        {
            Ok(row) => Ok(row),
            Err(DbError::Unique(_)) => {
                anyhow::bail!("that account/server pair is already registered")
            }
            Err(DbError::Other(e)) => Err(e),
        }
    }

    /// Delete the broker account at `(user_id, slot)`. Returns whether a row
    /// was deleted. The delete happens in SQLite (primary) and is mirrored to
    /// the PostgreSQL backup when present.
    ///
    /// # Errors
    ///
    /// Propagates the driver error.
    pub async fn delete_broker_account(&self, user_id: i64, slot: i32) -> Result<bool> {
        let deleted = self.sqlite.delete_broker_account(user_id, slot).await?;
        if let Some(pg) = &self.pg_backup {
            note_mirror(pg.delete_broker_account(user_id, slot).await);
        }
        Ok(deleted)
    }

    // -- api keys -----------------------------------------------------------

    /// Insert an API key (stored hashed) for `user_id` and return its id.
    ///
    /// Each user holds at most one key (UNIQUE on `user_id`). The key is stored
    /// in SQLite (primary) and mirrored to the PostgreSQL backup when present.
    ///
    /// # Errors
    ///
    /// Propagates the driver error.
    pub async fn insert_api_key(&self, user_id: i64, api_key_hash: &str) -> Result<i64> {
        let id = self.sqlite.insert_api_key(user_id, api_key_hash).await?;
        if let Some(pg) = &self.pg_backup {
            note_mirror(pg.insert_api_key(user_id, api_key_hash).await);
        }
        Ok(id)
    }

    /// Issue an API key for `user_id`, replacing any key they already hold.
    /// The old key stops working immediately (lookups are per-request). Stored
    /// in SQLite (primary) and mirrored to the PostgreSQL backup when present.
    ///
    /// # Errors
    ///
    /// Propagates the driver error (a foreign-key violation when the user does
    /// not exist).
    pub async fn upsert_api_key(&self, user_id: i64, api_key_hash: &str) -> Result<()> {
        self.sqlite.upsert_api_key(user_id, api_key_hash).await?;
        if let Some(pg) = &self.pg_backup {
            note_mirror(pg.upsert_api_key(user_id, api_key_hash).await);
        }
        Ok(())
    }

    /// Whether `user_id` already holds an API key (so issuance can report a
    /// rotation instead of a fresh key).
    ///
    /// # Errors
    ///
    /// Propagates the driver error.
    pub async fn api_key_exists(&self, user_id: i64) -> Result<bool> {
        self.sqlite.api_key_exists(user_id).await
    }

    /// Resolve the broker account behind an API-key hash, or `None` if unknown.
    ///
    /// The key identifies a user; the account resolved is that user's broker
    /// account (lowest slot). A user with no broker account yields `None`.
    ///
    /// # Errors
    ///
    /// Propagates the driver error.
    pub async fn account_by_api_key(&self, api_key_hash: &str) -> Result<Option<BrokerAccountRow>> {
        self.sqlite.account_by_api_key(api_key_hash).await
    }

    /// Resolve the API key owner's broker account at exactly `slot`, or `None`
    /// when the key is unknown or the user holds no account at that slot. Used
    /// by the `X-Broker-Slot` selection on broker-scoped requests.
    pub async fn account_by_api_key_and_slot(
        &self,
        api_key_hash: &str,
        slot: i32,
    ) -> Result<Option<BrokerAccountRow>> {
        self.sqlite
            .account_by_api_key_and_slot(api_key_hash, slot)
            .await
    }

    /// Resolve the owning user of an API-key hash, or `None` when unknown.
    ///
    /// Unlike [`Db::account_by_api_key`] this does not require the user to hold
    /// a broker account, so self-service management can authenticate a user
    /// before they have registered any.
    pub async fn user_id_by_api_key(&self, api_key_hash: &str) -> Result<Option<i64>> {
        self.sqlite.user_id_by_api_key(api_key_hash).await
    }

    // -- migration (PostgreSQL → SQLite) ------------------------------------

    /// Seed the SQLite primary from the connected PostgreSQL backup.
    ///
    /// This is a one-time migration for moving an existing PostgreSQL dataset
    /// into SQLite. It is idempotent: rows are upserted by their natural key
    /// (`user_id`, `(user_id, slot)`, `user_id`), so re-running never duplicates
    /// and simply refreshes SQLite with PostgreSQL's current contents. It does
    /// **not** mirror in the other direction and does not delete SQLite rows
    /// that PostgreSQL lacks.
    ///
    /// # Errors
    ///
    /// Returns an error when no PostgreSQL backup is configured/connected, or
    /// when reading from PostgreSQL or writing to SQLite fails.
    pub async fn migrate_from_postgres(&self) -> Result<MigrateReport> {
        let Some(pg) = &self.pg_backup else {
            anyhow::bail!(
                "no PostgreSQL backup is configured or connected; set POSTGRES_DB_URL to migrate from it"
            );
        };
        let users = pg.dump_users().await?;
        let brokers = pg.dump_brokers().await?;
        let keys = pg.dump_api_keys().await?;

        let mut report = MigrateReport::default();
        for (user_id, username, email, password, amount) in &users {
            self.sqlite
                .migrate_user(*user_id, username, email, password, *amount)
                .await?;
            report.users += 1;
        }
        for (user_id, slot, server, account, password) in &brokers {
            self.sqlite
                .migrate_broker(*user_id, *slot, server, *account, password)
                .await?;
            report.brokers += 1;
        }
        for (user_id, api_key) in &keys {
            self.sqlite.migrate_api_key(*user_id, api_key).await?;
            report.api_keys += 1;
        }
        Ok(report)
    }

    // -- export -------------------------------------------------------------

    /// Dump the entire SQLite database as PostgreSQL-compatible SQL (schema +
    /// `INSERT` statements), suitable for importing into PostgreSQL with
    /// `psql`.
    ///
    /// # Errors
    ///
    /// Propagates the driver error.
    pub async fn export_postgres_sql(&self) -> Result<String> {
        let mut out = String::new();
        out.push_str("-- scalarfx database export — PostgreSQL-compatible SQL.\n");
        out.push_str("-- Source: the local SQLite database (the primary store).\n");
        out.push_str("-- Import with:  psql \"<postgres-url>\" -f scalarfx.sql\n\n");
        out.push_str(SCHEMA_PG);
        out.push_str("\nBEGIN;\n");
        for (table, cols, select) in [
            (
                "user_account",
                "id, user_id, username, email, password, broker_account_amount, created_at",
                "SELECT CAST(id AS TEXT), CAST(user_id AS TEXT), CAST(username AS TEXT), \
                     CAST(email AS TEXT), CAST(password AS TEXT), \
                     CAST(broker_account_amount AS TEXT), CAST(created_at AS TEXT) \
                 FROM user_account ORDER BY id",
            ),
            (
                "broker_account",
                "id, user_id, slot, server, account, password, created_at",
                "SELECT CAST(id AS TEXT), CAST(user_id AS TEXT), CAST(slot AS TEXT), \
                     CAST(server AS TEXT), CAST(account AS TEXT), CAST(password AS TEXT), \
                     CAST(created_at AS TEXT) \
                 FROM broker_account ORDER BY user_id, slot",
            ),
            (
                "user_api_key",
                "id, user_id, api_key, created_at",
                "SELECT CAST(id AS TEXT), CAST(user_id AS TEXT), CAST(api_key AS TEXT), \
                     CAST(created_at AS TEXT) \
                 FROM user_api_key ORDER BY id",
            ),
        ] {
            for stmt in self.export_table(table, cols, select).await? {
                out.push_str(&stmt);
                out.push('\n');
            }
        }
        out.push_str("COMMIT;\n");
        Ok(out)
    }

    // -- private helpers ----------------------------------------------------

    /// How many broker accounts `user_id` holds.
    async fn broker_count(&self, user_id: i64) -> Result<i64> {
        self.sqlite.broker_count(user_id).await
    }

    /// The granted quota for `user_id`, or `None` when the user is unknown.
    async fn user_amount(&self, user_id: i64) -> Result<Option<i32>> {
        self.sqlite.user_amount(user_id).await
    }

    /// The slots currently taken by `user_id`.
    async fn taken_slots(&self, user_id: i64) -> Result<Vec<i32>> {
        self.sqlite.taken_slots(user_id).await
    }

    /// Whether the `(account, server)` pair is already registered.
    async fn pair_exists(&self, account: i64, server: &str) -> Result<bool> {
        self.sqlite.pair_exists(account, server).await
    }

    /// Insert a broker account row into SQLite (primary), returning its assigned
    /// slot, and mirror it to the PostgreSQL backup when present. A UNIQUE
    /// violation surfaces as [`DbError::Unique`] (the caller retries the slot).
    async fn insert_broker_row(
        &self,
        user_id: i64,
        slot: i32,
        server: &str,
        account: i64,
        password_enc: &str,
    ) -> Result<i32, DbError> {
        let slot = self
            .sqlite
            .insert_broker_row(user_id, slot, server, account, password_enc)
            .await?;
        if let Some(pg) = &self.pg_backup {
            note_mirror(
                pg.insert_broker_row(user_id, slot, server, account, password_enc)
                    .await,
            );
        }
        Ok(slot)
    }

    /// Update a broker account row in SQLite (primary), returning it (or `None`
    /// when the slot does not exist), and mirror it to the PostgreSQL backup
    /// when present. A UNIQUE violation surfaces as [`DbError::Unique`].
    async fn update_broker_row(
        &self,
        user_id: i64,
        slot: i32,
        server: Option<&str>,
        account: Option<i64>,
        password_enc: Option<&str>,
    ) -> Result<Option<BrokerAccountRow>, DbError> {
        let row = self
            .sqlite
            .update_broker_row(user_id, slot, server, account, password_enc)
            .await?;
        if let Some(pg) = &self.pg_backup {
            note_mirror(
                pg.update_broker_row(user_id, slot, server, account, password_enc)
                    .await,
            );
        }
        Ok(row)
    }

    /// Run `select` against the SQLite primary, collecting every cell as text,
    /// and emit one quoted `INSERT INTO table (cols) VALUES (…);` per row.
    async fn export_table(
        &self,
        table: &str,
        cols: &str,
        select: &'static str,
    ) -> Result<Vec<String>> {
        let ncols = cols.split(',').count();
        let rows = self.sqlite.fetch_text(select, ncols).await?;
        Ok(rows
            .iter()
            .map(|vals| {
                let quoted: Vec<String> = vals.iter().map(|v| pg_literal(v)).collect();
                format!(
                    "INSERT INTO {table} ({cols}) VALUES ({});",
                    quoted.join(", ")
                )
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_tiers() {
        // Free tier: one demo account. Each paid unit adds a demo and a live.
        assert_eq!(max_broker_accounts(0), 1);
        assert_eq!(max_broker_accounts(1), 2);
        assert_eq!(max_broker_accounts(2), 4);
        assert_eq!(max_broker_accounts(3), 6);
        // Degenerate negatives allow nothing.
        assert!(max_broker_accounts(-1) <= 0);
    }

    #[test]
    fn classify_unique_maps_signatures() {
        assert_eq!(
            classify_unique("user_account_username_key"),
            UniqueViolation::Username
        );
        assert_eq!(
            classify_unique("UNIQUE constraint failed: user_account.email"),
            UniqueViolation::Email
        );
        assert_eq!(
            classify_unique("user_account_user_id_key"),
            UniqueViolation::UserId
        );
        assert_eq!(
            classify_unique("broker_account_account_server_key"),
            UniqueViolation::Other
        );
    }

    #[test]
    fn pg_literal_escapes_quotes() {
        assert_eq!(pg_literal("a'b"), "'a''b'");
    }

    /// End-to-end SQLite round-trip on a temporary file (SQLite-only `Db`, so
    /// writes have no backup to mirror to).
    #[tokio::test]
    async fn sqlite_roundtrip() {
        let dir = std::env::temp_dir().join(format!("scalarfx_db_test_{}", std::process::id()));
        let path = dir.join("test.db");
        let _ = std::fs::remove_file(&path);
        let db = Db::connect_sqlite(&path).expect("open sqlite");

        // Insert a user.
        let row = db
            .insert_user(1234567890, "alice", "alice@example.com", "hexcipher", 1)
            .await
            .expect("insert user");
        assert_eq!(row.user_id, 1234567890);
        assert_eq!(row.broker_account_amount, 1);

        // Duplicate username → Unique(Username).
        let dup = db
            .insert_user(9999999999, "alice", "other@example.com", "x", 0)
            .await
            .expect_err("duplicate username");
        assert!(matches!(dup, DbError::Unique(UniqueViolation::Username)));

        // Duplicate email → Unique(Email).
        let dup_email = db
            .insert_user(8888888888, "bob", "alice@example.com", "x", 0)
            .await
            .expect_err("duplicate email");
        assert!(matches!(dup_email, DbError::Unique(UniqueViolation::Email)));

        // users() listing.
        let users = db.users().await.expect("users");
        assert_eq!(users.len(), 1);
        assert_eq!(users[0].user.username, "alice");
        assert!(!users[0].has_api_key);

        // API key upsert + rotation.
        db.upsert_api_key(row.user_id, "hash1")
            .await
            .expect("upsert key");
        assert!(db.api_key_exists(row.user_id).await.expect("key exists"));
        db.upsert_api_key(row.user_id, "hash2")
            .await
            .expect("rotate key");

        // Broker account add (quota 1 → max 2).
        let slot = db
            .add_broker_account(row.user_id, "Demo-Server", 111, "cipher")
            .await
            .expect("add broker");
        assert_eq!(slot, 1);

        // Duplicate (account, server) → error.
        assert!(
            db.add_broker_account(row.user_id, "Demo-Server", 111, "cipher2")
                .await
                .is_err()
        );

        // Resolve account by API key.
        let acct = db
            .account_by_api_key("hash2")
            .await
            .expect("lookup")
            .expect("account present");
        assert_eq!(acct.account, 111);
        assert_eq!(acct.server, "Demo-Server");

        // Second broker account (quota 1 → slot 2 allowed) + slot-targeted
        // resolution: the lowest slot stays the default, an explicit slot
        // picks that account, and an unknown slot resolves to None.
        let slot2 = db
            .add_broker_account(row.user_id, "Real-Server", 222, "cipher3")
            .await
            .expect("add second broker");
        assert_eq!(slot2, 2);
        let lowest = db
            .account_by_api_key("hash2")
            .await
            .expect("lowest lookup")
            .expect("lowest account present");
        assert_eq!(lowest.slot, 1);
        let by_slot1 = db
            .account_by_api_key_and_slot("hash2", 1)
            .await
            .expect("slot 1 lookup")
            .expect("slot 1 account present");
        assert_eq!(by_slot1.account, 111);
        let by_slot2 = db
            .account_by_api_key_and_slot("hash2", 2)
            .await
            .expect("slot 2 lookup")
            .expect("slot 2 account present");
        assert_eq!(by_slot2.account, 222);
        assert_eq!(by_slot2.server, "Real-Server");
        assert!(
            db.account_by_api_key_and_slot("hash2", 3)
                .await
                .expect("slot 3 lookup")
                .is_none()
        );
        assert!(
            db.account_by_api_key_and_slot("unknown-key", 1)
                .await
                .expect("unknown key lookup")
                .is_none()
        );

        // Export produces PostgreSQL-compatible SQL.
        let sql = db.export_postgres_sql().await.expect("export");
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS user_account"));
        assert!(sql.contains("'alice'"));
        assert!(sql.contains("BEGIN;"));
        assert!(sql.contains("COMMIT;"));

        // Delete cascades to broker accounts and API key.
        assert_eq!(db.delete_user(row.user_id).await.expect("delete"), 1);
        assert!(
            db.broker_accounts(row.user_id)
                .await
                .expect("broker accounts")
                .is_empty()
        );
        assert!(!db.api_key_exists(row.user_id).await.expect("key gone"));

        let _ = std::fs::remove_file(&path);
    }

    /// The migration upserts are idempotent: re-running with the same natural
    /// key refreshes the row instead of duplicating it.
    #[tokio::test]
    async fn sqlite_migrate_upserts_are_idempotent() {
        let dir = std::env::temp_dir().join(format!("scalarfx_db_migrate_{}", std::process::id()));
        let path = dir.join("migrate.db");
        let _ = std::fs::remove_file(&path);
        let s = Sqlite::connect(&path).expect("open sqlite");

        // User: same user_id twice, changed quota → one row, updated value.
        s.migrate_user(111, "carol", "carol@example.com", "cipher1", 1)
            .await
            .expect("migrate user");
        s.migrate_user(111, "carol", "carol@example.com", "cipher2", 3)
            .await
            .expect("re-migrate user");
        let users = s.users().await.expect("users");
        assert_eq!(users.len(), 1);
        assert_eq!(users[0].user.broker_account_amount, 3);

        // Broker: same (user_id, slot) twice → one row, updated server.
        s.migrate_broker(111, 1, "Demo", 222, "bcipher1")
            .await
            .expect("migrate broker");
        s.migrate_broker(111, 1, "Demo2", 222, "bcipher2")
            .await
            .expect("re-migrate broker");
        let brokers = s.broker_accounts(111).await.expect("brokers");
        assert_eq!(brokers.len(), 1);
        assert_eq!(brokers[0].server, "Demo2");

        // API key: same user_id twice → one row, latest hash wins.
        s.migrate_api_key(111, "keyhash1")
            .await
            .expect("migrate key");
        s.migrate_api_key(111, "keyhash2")
            .await
            .expect("re-migrate key");
        assert!(
            s.account_by_api_key("keyhash2")
                .await
                .expect("lookup")
                .is_some()
        );
        assert!(
            s.account_by_api_key("keyhash1")
                .await
                .expect("lookup")
                .is_none()
        );

        let _ = std::fs::remove_file(&path);
    }
}
