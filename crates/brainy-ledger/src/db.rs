// AI Context & Invariants
// Role: SQLite WAL connection setup, numbered migration runner, BLAKE3 ledger hash-chain math, integrity verifier, and online backup.
// Pre: Database path points to a writable local filesystem supporting SQLite WAL mode.
// Post: Applies 0001_init.sql idempotently; computes/verifies 32-byte BLAKE3 hash chains and account balance conservation.
// Invariants: INV-L1 (SUM(ledger_entries)==balance_nano), INV-L2 (continuous BLAKE3 entry_hash chain), DEC-027 (safe VACUUM INTO backup).

#![deny(clippy::float_arithmetic)]

use std::collections::BTreeMap;
use std::path::Path;

use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, params};
use thiserror::Error;

const MIGRATION_0001: &str = include_str!("../../../migrations/ledger/0001_init.sql");
const MIGRATION_0002: &str =
    include_str!("../../../migrations/ledger/0002_skus_and_reseller_catalog.sql");

#[derive(Debug, Error)]
pub enum DbError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("ledger integrity violation: {0}")]
    Integrity(String),
}

pub fn open_writer(path: &Path) -> Result<Connection, DbError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let _ = std::fs::create_dir_all(parent);
    }
    let conn = Connection::open(path)?;
    configure_pragmas(&conn)?;
    run_migrations(&conn)?;
    Ok(conn)
}

pub fn open_reader(path: &Path) -> Result<Connection, DbError> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(std::time::Duration::from_millis(5000))?;
    Ok(conn)
}

fn configure_pragmas(conn: &Connection) -> Result<(), DbError> {
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;",
    )?;
    Ok(())
}

pub fn run_migrations(conn: &Connection) -> Result<(), DbError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
             version INTEGER PRIMARY KEY,
             applied_at INTEGER NOT NULL
         );",
    )?;
    let migrations: &[(i64, &str)] = &[(1, MIGRATION_0001), (2, MIGRATION_0002)];
    for &(version, sql) in migrations {
        let applied: Option<i64> = conn
            .query_row(
                "SELECT version FROM schema_migrations WHERE version = ?1",
                params![version],
                |row| row.get(0),
            )
            .optional()?;
        if applied.is_none() {
            let tx = conn.unchecked_transaction()?;
            tx.execute_batch(sql)?;
            tx.execute(
                "INSERT OR IGNORE INTO schema_migrations (version, applied_at) VALUES (?1, strftime('%s','now') * 1000)",
                params![version],
            )?;
            tx.commit()?;
        }
    }
    Ok(())
}

/// Computes the deterministic 32-byte `BLAKE3` chain hash for a `ledger_entries` row (`DEC-033`).
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn compute_entry_hash(
    prev_hash: &[u8; 32],
    seq: i64,
    request_id: &str,
    account_id: &str,
    entry_type: &str,
    amount_nano: i64,
    balance_after_nano: i64,
    created_at: i64,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(prev_hash);
    hasher.update(&seq.to_be_bytes());
    hasher.update(request_id.as_bytes());
    hasher.update(&[0]);
    hasher.update(account_id.as_bytes());
    hasher.update(&[0]);
    hasher.update(entry_type.as_bytes());
    hasher.update(&[0]);
    hasher.update(&amount_nano.to_be_bytes());
    hasher.update(&balance_after_nano.to_be_bytes());
    hasher.update(&created_at.to_be_bytes());
    *hasher.finalize().as_bytes()
}

pub fn latest_entry_seq_and_hash(tx: &Transaction<'_>) -> Result<(i64, [u8; 32]), DbError> {
    let row: Option<(i64, Vec<u8>)> = tx
        .query_row(
            "SELECT seq, entry_hash FROM ledger_entries ORDER BY seq DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match row {
        Some((seq, bytes)) if bytes.len() == 32 => {
            let mut arr = [0_u8; 32];
            arr.copy_from_slice(&bytes);
            Ok((seq, arr))
        }
        Some((seq, _)) => Err(DbError::Integrity(format!(
            "invalid entry_hash byte length at seq {seq}"
        ))),
        None => Ok((0, [0_u8; 32])),
    }
}

/// Appends one immutable hash-chained entry and returns `(seq, entry_hash)`.
#[allow(clippy::too_many_arguments)]
pub fn append_ledger_entry(
    tx: &Transaction<'_>,
    request_id: &str,
    account_id: &str,
    entry_type: &str,
    amount_nano: i64,
    balance_after_nano: i64,
    counterparty_id: Option<&str>,
    meta_json: Option<&str>,
    created_at: i64,
) -> Result<(i64, [u8; 32]), DbError> {
    let (prev_seq, prev_hash) = latest_entry_seq_and_hash(tx)?;
    let next_seq = prev_seq + 1;
    let hash = compute_entry_hash(
        &prev_hash,
        next_seq,
        request_id,
        account_id,
        entry_type,
        amount_nano,
        balance_after_nano,
        created_at,
    );
    tx.execute(
        "INSERT INTO ledger_entries
         (seq, request_id, account_id, entry_type, amount_nano, balance_after_nano, counterparty_id, meta_json, entry_hash, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            next_seq,
            request_id,
            account_id,
            entry_type,
            amount_nano,
            balance_after_nano,
            counterparty_id,
            meta_json,
            hash.as_slice(),
            created_at
        ],
    )?;
    Ok((next_seq, hash))
}

/// Verifies BOTH `INV-L1` (`SUM(ledger_entries) == accounts.balance_nano`) AND `INV-L2` (full `BLAKE3` chain).
pub fn verify_ledger_integrity(conn: &Connection) -> Result<usize, DbError> {
    let mut stmt = conn.prepare(
        "SELECT seq, request_id, account_id, entry_type, amount_nano, balance_after_nano, entry_hash, created_at
         FROM ledger_entries ORDER BY seq ASC",
    )?;
    let mut rows = stmt.query([])?;
    let mut prev_hash = [0_u8; 32];
    let mut expected_seq: i64 = 0;
    let mut sums: BTreeMap<String, i64> = BTreeMap::new();
    let mut count = 0_usize;

    while let Some(row) = rows.next()? {
        let seq: i64 = row.get(0)?;
        let request_id: String = row.get(1)?;
        let account_id: String = row.get(2)?;
        let entry_type: String = row.get(3)?;
        let amount_nano: i64 = row.get(4)?;
        let balance_after: i64 = row.get(5)?;
        let stored_hash: Vec<u8> = row.get(6)?;
        let created_at: i64 = row.get(7)?;

        expected_seq += 1;
        if seq != expected_seq {
            return Err(DbError::Integrity(format!(
                "non-contiguous seq: expected {expected_seq}, got {seq}"
            )));
        }
        let expected_hash = compute_entry_hash(
            &prev_hash,
            seq,
            &request_id,
            &account_id,
            &entry_type,
            amount_nano,
            balance_after,
            created_at,
        );
        if stored_hash.as_slice() != expected_hash.as_slice() {
            return Err(DbError::Integrity(format!(
                "hash-chain mismatch at seq {seq}"
            )));
        }
        prev_hash = expected_hash;
        let running = sums.entry(account_id).or_insert(0);
        *running = running
            .checked_add(amount_nano)
            .ok_or_else(|| DbError::Integrity("balance sum overflow".into()))?;
        if *running != balance_after {
            return Err(DbError::Integrity(format!(
                "running balance mismatch at seq {seq}: sum={running}, balance_after={balance_after}"
            )));
        }
        count += 1;
    }

    let mut acc_stmt = conn.prepare("SELECT id, balance_nano FROM accounts")?;
    let mut acc_rows = acc_stmt.query([])?;
    while let Some(row) = acc_rows.next()? {
        let id: String = row.get(0)?;
        let cached: i64 = row.get(1)?;
        let summed = sums.get(&id).copied().unwrap_or(0);
        if cached != summed {
            return Err(DbError::Integrity(format!(
                "account {id} conservation failure: cached={cached} != ledger_sum={summed}"
            )));
        }
    }
    Ok(count)
}

/// Performs a live-safe online SQLite backup (`DEC-027`).
pub fn online_backup_vacuum_into(conn: &Connection, dest_path: &Path) -> Result<(), DbError> {
    if dest_path.exists() {
        let _ = std::fs::remove_file(dest_path);
    }
    let escaped = dest_path.to_string_lossy().replace('\'', "''");
    conn.execute_batch(&format!("VACUUM INTO '{escaped}';"))?;
    Ok(())
}

/// Encodes bytes as lowercase hex without extra dependencies.
#[must_use]
pub fn to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Decodes a lowercase/uppercase hex string into bytes.
pub fn from_hex(hex: &str) -> Result<Vec<u8>, DbError> {
    if !hex.len().is_multiple_of(2) {
        return Err(DbError::Integrity("odd hex length".into()));
    }
    let bytes = hex.as_bytes();
    let (chunks, _) = bytes.as_chunks::<2>();
    let mut out = Vec::with_capacity(chunks.len());
    for pair in chunks {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, DbError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(DbError::Integrity("invalid hex byte".into())),
    }
}
