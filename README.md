# scalarfx_db

Persistence for **scalarfx**: users, broker accounts, and API keys.
**SQLite is the primary store; PostgreSQL is an optional real-time mirror.**

- **SQLite** — always the primary database: a local file at
  `~/.scalarfx/data/scalarfx.db`, created (with its parent directories and
  schema) on first use. Every read and write goes through it.
- **PostgreSQL** — optional backup. When `POSTGRES_DB_URL` is set and
  reachable, every write is mirrored in real time. Mirroring is best-effort:
  a failure is logged as a warning and never blocks or fails the SQLite write.

The schema is created on connect (`CREATE TABLE IF NOT EXISTS …`). SQL
statements are defined once (PostgreSQL `$N` placeholders) and the SQLite
backend rewrites them to `?N` — one source of truth, column-for-column
identical schemas.

## Tables

| Table | Purpose |
|---|---|
| `user_account` | website/service users; carries the `broker_account_amount` quota an admin may grant (`max_broker_accounts`) |
| `broker_account` | a registered MT5 broker login owned by a user, addressed by its per-user `slot`; one row per `(account, server)` pair; cascade-deleted with the user |
| `user_api_key` | API keys (stored **hashed**), one per user, cascade-deleted with the user |

## Usage

```rust
use scalarfx_db::Db;

// Primary SQLite at the default path; PostgreSQL mirror only if
// POSTGRES_DB_URL is set and reachable.
let db = Db::open(None).await?;

// Explicit SQLite path (tests, embedded use):
let db = Db::connect_sqlite(std::path::Path::new("/tmp/x.db"))?;
```

### Users

`user_by_id`, `users`, `insert_user`, `update_user` (COALESCE semantics —
omitted fields stay unchanged), `delete_user`.

### Broker accounts

`broker_accounts(user_id)`, `all_broker_accounts`, `add_broker_account`
(assigning the lowest free slot within the quota), `edit_broker_account`,
`delete_broker_account`, `account_by_api_key_and_slot` (slot resolution for
the `X-Broker-Slot` header).

### API keys

`insert_api_key`, `upsert_api_key`, `api_key_exists`,
`account_by_api_key`, `user_id_by_api_key`. Keys are stored **hashed** —
hashing lives in `scalarfx_api::apikey::hash_api_key`; this crate only sees
the hash. Broker passwords are stored as the ciphertext produced by the
gateway layer; the database never holds plaintext credentials, and no query
returns a stored password to clients.

### Migration & export

- `migrate_from_postgres()` — one-time, idempotent seed of SQLite from an
  existing PostgreSQL database (returns a `MigrateReport`).
- `export_postgres_sql()` — dumps the whole SQLite database as
  PostgreSQL-compatible SQL (schema + `INSERT`s) loadable with `psql`.

## Errors

`DbError` (IO, SQL, backend) and `UniqueViolation` (surfaced for duplicate
username/email/account pairs, mapped to friendly API errors upstream).

## Development

```sh
cargo fmt
cargo clippy --all-targets -- -D warnings
cargo test          # 6 tests (SQLite; schema creation, CRUD, slot assignment, quotas)
```

Requires Rust 1.88+ (edition 2024).

## License

[MIT](LICENSE)
