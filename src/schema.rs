// Copyright 2026 PRAGMA
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::path::Path;

use anyhow::{Context, bail};
use rusqlite::{Connection, OptionalExtension, params};

use crate::types::{AddressIndexInfo, IndexMeta, IndexedOutput, SCHEMA_VERSION};

pub const MIGRATION_0001: &str = include_str!("../migrations/0001_init.sql");

/// Reasonable time to wait for the database lock before failing, in milliseconds.
const BUSY_TIMEOUT_MS: u32 = 5000;

/// Open (or create) the indexer database at `path`, apply per-connection pragmas and run migrations.
///
/// Migration is part of opening so callers can never operate on an unmigrated database; it is
/// idempotent and cheap on an already-migrated database. `foreign_keys` in particular is a
/// per-connection pragma, so it must be set here rather than inside the migration script.
pub fn open_database(path: &Path) -> anyhow::Result<Connection> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create database directory {}", parent.display()))?;
    }

    let conn = Connection::open(path).with_context(|| format!("failed to open database at {}", path.display()))?;

    conn.pragma_update(None, "journal_mode", "WAL").context("failed to set journal_mode=WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL").context("failed to set synchronous=NORMAL")?;
    conn.pragma_update(None, "foreign_keys", "ON").context("failed to enable foreign_keys")?;
    conn.pragma_update(None, "temp_store", "MEMORY").context("failed to set temp_store=MEMORY")?;
    conn.pragma_update(None, "cache_size", -65_536_i32).context("failed to set cache_size")?;
    conn.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS).context("failed to set busy_timeout")?;

    migrate(&conn)?;

    Ok(conn)
}

/// Bring the database schema up to date.
///
/// Idempotent: a database already at [`SCHEMA_VERSION`] is a no-op. A database carrying a newer
/// schema version is refused loudly rather than silently run against a schema we do not understand.
pub fn migrate(conn: &Connection) -> anyhow::Result<()> {
    let stored = stored_schema_version(conn)?;

    if let Some(version) = stored {
        if version > SCHEMA_VERSION {
            bail!(
                "database schema version {version} is newer than the supported version {SCHEMA_VERSION}; upgrade the indexer"
            );
        }
        if version == SCHEMA_VERSION {
            return Ok(());
        }
    }

    conn.execute_batch(MIGRATION_0001).context("failed to execute migration 0001_init.sql")?;

    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value) VALUES ('schema_version', ?1)",
        params![SCHEMA_VERSION.to_string()],
    )
    .context("failed to record schema_version in meta")?;

    Ok(())
}

/// Read the schema version recorded in meta, or `None` when the database has no meta table or no
/// version key yet (i.e. a fresh database).
fn stored_schema_version(conn: &Connection) -> anyhow::Result<Option<u32>> {
    let has_meta_table: bool = conn
        .query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'meta')", [], |row| {
            row.get(0)
        })
        .context("failed to check for meta table")?;

    if !has_meta_table {
        return Ok(None);
    }

    let raw: Option<String> = conn
        .query_row("SELECT value FROM meta WHERE key = 'schema_version'", [], |row| row.get(0))
        .optional()
        .context("failed to read schema_version from meta")?;

    raw.map(|value| value.parse::<u32>().with_context(|| format!("invalid schema_version in meta: {value:?}")))
        .transpose()
}

pub(crate) fn has_meta_key(conn: &Connection, key: &str) -> anyhow::Result<bool> {
    Ok(read_meta_value(conn, key)?.is_some())
}

fn read_meta_value(conn: &Connection, key: &str) -> anyhow::Result<Option<String>> {
    conn.query_row("SELECT value FROM meta WHERE key = ?1", params![key], |row| row.get(0))
        .optional()
        .with_context(|| format!("failed to read meta key {key:?}"))
}

fn meta_u64(conn: &Connection, key: &str) -> anyhow::Result<u64> {
    match read_meta_value(conn, key)? {
        None => Ok(0),
        Some(value) => value.parse::<u64>().with_context(|| format!("invalid u64 in meta key {key:?}: {value:?}")),
    }
}

fn meta_u32(conn: &Connection, key: &str) -> anyhow::Result<u32> {
    match read_meta_value(conn, key)? {
        None => Ok(0),
        Some(value) => value.parse::<u32>().with_context(|| format!("invalid u32 in meta key {key:?}: {value:?}")),
    }
}

fn meta_string(conn: &Connection, key: &str) -> anyhow::Result<String> {
    Ok(read_meta_value(conn, key)?.unwrap_or_default())
}

fn meta_hash(conn: &Connection, key: &str) -> anyhow::Result<Vec<u8>> {
    match read_meta_value(conn, key)? {
        None => Ok(Vec::new()),
        Some(value) => hex::decode(&value).with_context(|| format!("invalid hex in meta key {key:?}: {value:?}")),
    }
}

/// Read the indexer metadata, defaulting missing keys (fresh database) to zero/empty values.
///
/// Keys that exist but fail to parse are treated as corruption and reported, not silently defaulted.
pub fn read_meta(conn: &Connection) -> anyhow::Result<IndexMeta> {
    Ok(IndexMeta {
        schema_version: meta_u32(conn, "schema_version")?,
        indexer_version: meta_string(conn, "indexer_version")?,
        network: meta_string(conn, "network")?,
        mode: meta_string(conn, "mode")?,
        live_utxo_count: meta_u64(conn, "live_utxo_count")?,
        indexed_tip_slot: meta_u64(conn, "indexed_tip_slot")?,
        indexed_tip_height: meta_u64(conn, "indexed_tip_height")?,
        indexed_tip_hash: meta_hash(conn, "indexed_tip_hash")?,
        ledger_stable_tip_slot: meta_u64(conn, "ledger_stable_tip_slot")?,
        ledger_stable_tip_hash: meta_hash(conn, "ledger_stable_tip_hash")?,
    })
}

fn write_meta_value(conn: &Connection, key: &str, value: impl rusqlite::ToSql) -> anyhow::Result<()> {
    conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)", params![key, value])
        .with_context(|| format!("failed to write meta key {key:?}"))?;
    Ok(())
}

/// Persist the indexer metadata. Takes `&Connection` so it can also run inside a
/// `rusqlite::Transaction`, which derefs to `Connection`.
pub fn write_meta(conn: &Connection, meta: &IndexMeta) -> anyhow::Result<()> {
    write_meta_value(conn, "schema_version", meta.schema_version.to_string())?;
    write_meta_value(conn, "indexer_version", &meta.indexer_version)?;
    write_meta_value(conn, "network", &meta.network)?;
    write_meta_value(conn, "mode", &meta.mode)?;
    write_meta_value(conn, "live_utxo_count", meta.live_utxo_count.to_string())?;
    write_meta_value(conn, "indexed_tip_slot", meta.indexed_tip_slot.to_string())?;
    write_meta_value(conn, "indexed_tip_height", meta.indexed_tip_height.to_string())?;
    write_meta_value(conn, "indexed_tip_hash", hex::encode(&meta.indexed_tip_hash))?;
    write_meta_value(conn, "ledger_stable_tip_slot", meta.ledger_stable_tip_slot.to_string())?;
    write_meta_value(conn, "ledger_stable_tip_hash", hex::encode(&meta.ledger_stable_tip_hash))?;
    Ok(())
}

/// Return the id of the row matching `address.raw_address`, inserting the full row first if needed.
pub fn upsert_address(conn: &Connection, address: &AddressIndexInfo) -> anyhow::Result<i64> {
    let mut lookup = conn
        .prepare_cached("SELECT id FROM addresses WHERE raw_address = ?1")
        .context("failed to prepare address lookup")?;
    if let Some(id) = lookup
        .query_row(params![address.raw_address], |row| row.get(0))
        .optional()
        .context("failed to look up address by raw_address")?
    {
        return Ok(id);
    }
    drop(lookup);

    let mut insert = conn
        .prepare_cached(
            "INSERT INTO addresses (
                raw_address, address_text, address_type,
                payment_credential, payment_credential_type,
                stake_ref_type, stake_credential, stake_credential_type, stake_address
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        )
        .context("failed to prepare address insert")?;
    insert
        .execute(params![
            address.raw_address,
            address.address_text,
            address.address_type,
            address.payment_credential,
            address.payment_credential_type,
            address.stake_ref_type,
            address.stake_credential,
            address.stake_credential_type,
            address.stake_address,
        ])
        .context("failed to insert address")?;

    Ok(conn.last_insert_rowid())
}

pub fn insert_block(
    conn: &Connection,
    slot: u64,
    hash: &[u8; 32],
    height: u64,
    epoch: u64,
    tx_count: u32,
) -> anyhow::Result<()> {
    conn.execute(
        "INSERT INTO blocks (slot, hash, height, epoch, tx_count) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![slot as i64, hash.as_slice(), height as i64, epoch as i64, tx_count],
    )
    .with_context(|| format!("failed to insert block at slot {slot}"))?;
    Ok(())
}

pub fn insert_utxo(
    conn: &Connection,
    output: &IndexedOutput,
    created_slot: u64,
    created_height: u64,
    created_block_hash: &[u8; 32],
) -> anyhow::Result<()> {
    let address_id = upsert_address(conn, &output.address)?;
    insert_utxo_with_address_id(conn, output, address_id, created_slot, created_height, created_block_hash)
}

pub fn insert_utxo_with_address_id(
    conn: &Connection,
    output: &IndexedOutput,
    address_id: i64,
    created_slot: u64,
    created_height: u64,
    created_block_hash: &[u8; 32],
) -> anyhow::Result<()> {
    let tx_hash: &[u8] = output.input.transaction_id.as_ref();

    let mut insert = conn
        .prepare_cached(
            "INSERT INTO utxos (
                tx_hash, output_index, address_id,
                lovelace, assets_cbor, datum_hash, script_ref_present,
                created_slot, created_height, created_block_hash
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        )
        .context("failed to prepare utxo insert")?;
    insert
        .execute(params![
            tx_hash,
            output.input.index,
            address_id,
            output.lovelace as i64,
            output.assets_cbor,
            output.datum_hash,
            output.script_ref_present,
            created_slot as i64,
            created_height as i64,
            created_block_hash.as_slice(),
        ])
        .with_context(|| format!("failed to insert utxo {}", output.input))?;

    Ok(())
}

pub fn mark_utxo_spent(
    conn: &Connection,
    tx_hash: &[u8; 32],
    output_index: u16,
    spent_slot: u64,
    spent_height: u64,
    spent_block_hash: &[u8; 32],
) -> anyhow::Result<usize> {
    conn.execute(
        "UPDATE utxos SET spent_slot = ?3, spent_height = ?4, spent_block_hash = ?5
         WHERE tx_hash = ?1 AND output_index = ?2 AND spent_slot IS NULL",
        params![tx_hash.as_slice(), output_index, spent_slot as i64, spent_height as i64, spent_block_hash.as_slice()],
    )
    .context("failed to mark utxo as spent")
}

pub fn unmark_utxo_spent(conn: &Connection, tx_hash: &[u8; 32], output_index: u16) -> anyhow::Result<usize> {
    conn.execute(
        "UPDATE utxos SET spent_slot = NULL, spent_height = NULL, spent_block_hash = NULL
         WHERE tx_hash = ?1 AND output_index = ?2 AND spent_slot IS NOT NULL",
        params![tx_hash.as_slice(), output_index],
    )
    .context("failed to unmark utxo as spent")
}

pub fn delete_utxo(conn: &Connection, tx_hash: &[u8; 32], output_index: u16) -> anyhow::Result<usize> {
    conn.execute(
        "DELETE FROM utxos WHERE tx_hash = ?1 AND output_index = ?2 AND spent_slot IS NULL",
        params![tx_hash.as_slice(), output_index],
    )
    .context("failed to delete utxo")
}

/// Record an input that was produced and consumed within the same block.
///
/// Such outputs never exist in the live-set index, but remembering them is necessary to undo the
/// block without mistaking the absent row for index corruption.
pub fn insert_ephemeral_input(
    conn: &Connection,
    slot: u64,
    block_hash: &[u8; 32],
    tx_hash: &[u8; 32],
    output_index: u16,
) -> anyhow::Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO ephemeral_inputs (slot, block_hash, tx_hash, output_index) VALUES (?1, ?2, ?3, ?4)",
        params![slot as i64, block_hash.as_slice(), tx_hash.as_slice(), output_index],
    )
    .context("failed to insert ephemeral consumed input")?;
    Ok(())
}

pub fn is_ephemeral_input(conn: &Connection, slot: u64, tx_hash: &[u8; 32], output_index: u16) -> anyhow::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM ephemeral_inputs WHERE slot = ?1 AND tx_hash = ?2 AND output_index = ?3)",
        params![slot as i64, tx_hash.as_slice(), output_index],
        |row| row.get(0),
    )
    .context("failed to look up ephemeral consumed input")
}

pub fn delete_ephemeral_inputs_for_block(conn: &Connection, slot: u64, block_hash: &[u8; 32]) -> anyhow::Result<usize> {
    conn.execute(
        "DELETE FROM ephemeral_inputs WHERE slot = ?1 AND block_hash = ?2",
        params![slot as i64, block_hash.as_slice()],
    )
    .context("failed to delete ephemeral consumed inputs for block")
}
