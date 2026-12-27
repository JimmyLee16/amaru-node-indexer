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

use amaru_kernel::NetworkName;
use anyhow::{Context, bail};
use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    schema,
    types::{IndexerMode, ReconcileAction, SCHEMA_VERSION},
};

/// Decides how the SQLite index should be brought back in agreement with the ledger stable tip.
///
/// Missing or genuinely empty databases are fresh seeds. Existing databases with incompatible
/// network/schema metadata, inconsistent block provenance, or an indexed tip behind the stable tip
/// require a rebuild. SQLite rows do not store parent hashes, so same-chain evidence is necessarily
/// incomplete; the MVP uses exact stable/indexed block hashes plus strictly consecutive active-chain
/// heights as its compatibility check.
pub fn decide_reconcile(
    sqlite_path: &Path,
    stable_tip_slot: u64,
    stable_tip_hash: &[u8; 32],
    network: NetworkName,
) -> ReconcileAction {
    if !sqlite_path.exists() {
        return ReconcileAction::FreshSeed;
    }

    let conn = match schema::open_database(sqlite_path) {
        Ok(conn) => conn,
        Err(error) => {
            return ReconcileAction::RebuildRequired { reason: format!("cannot open SQLite index: {error:#}") };
        }
    };

    match decide_reconcile_with_connection(&conn, stable_tip_slot, stable_tip_hash, network) {
        Ok(action) => action,
        Err(error) => ReconcileAction::RebuildRequired { reason: format!("cannot inspect SQLite index: {error:#}") },
    }
}

fn decide_reconcile_with_connection(
    conn: &Connection,
    stable_tip_slot: u64,
    stable_tip_hash: &[u8; 32],
    network: NetworkName,
) -> anyhow::Result<ReconcileAction> {
    let seed_in_progress: Option<String> = conn
        .query_row("SELECT value FROM meta WHERE key = 'seed_in_progress'", [], |row| row.get(0))
        .optional()
        .context("read seed_in_progress metadata")?;
    if seed_in_progress.as_deref() == Some("1") {
        return Ok(ReconcileAction::FreshSeed);
    }

    let has_indexed_rows = has_indexed_rows(conn)?;
    let meta = match schema::read_meta(conn) {
        Ok(meta) => meta,
        Err(error) => {
            return Ok(if has_indexed_rows {
                ReconcileAction::RebuildRequired { reason: format!("index metadata is unreadable: {error:#}") }
            } else {
                ReconcileAction::FreshSeed
            });
        }
    };

    if meta.indexed_tip_slot == 0 && meta.indexed_tip_hash.is_empty() && !has_indexed_rows {
        return Ok(ReconcileAction::FreshSeed);
    }

    if meta.schema_version != SCHEMA_VERSION {
        return Ok(ReconcileAction::RebuildRequired {
            reason: format!("schema version {} does not match supported version {SCHEMA_VERSION}", meta.schema_version),
        });
    }

    let expected_network = network.to_string();
    if meta.network != expected_network {
        return Ok(ReconcileAction::RebuildRequired {
            reason: format!("index network {:?} does not match configured network {expected_network:?}", meta.network),
        });
    }

    let expected_mode = IndexerMode::CurrentOnly.as_str();
    if meta.mode != expected_mode {
        return Ok(ReconcileAction::RebuildRequired {
            reason: format!("index mode {:?} does not match required mode {expected_mode:?}", meta.mode),
        });
    }

    if meta.indexed_tip_hash.len() != 32 {
        return Ok(ReconcileAction::RebuildRequired {
            reason: format!("indexed tip hash has {} bytes instead of 32", meta.indexed_tip_hash.len()),
        });
    }

    if meta.indexed_tip_slot == stable_tip_slot {
        if meta.indexed_tip_hash.as_slice() != stable_tip_hash.as_slice() {
            return Ok(ReconcileAction::RebuildRequired {
                reason: "indexed tip and stable tip share a slot but have different hashes".to_string(),
            });
        }

        let indexed_block = match stored_block_at(conn, meta.indexed_tip_slot)? {
            Some(block) => block,
            None => {
                return Ok(ReconcileAction::RebuildRequired {
                    reason: format!(
                        "indexed tip block slot {} is absent from the SQLite block index",
                        meta.indexed_tip_slot
                    ),
                });
            }
        };
        if indexed_block.orphaned
            || indexed_block.hash != meta.indexed_tip_hash
            || indexed_block.height != meta.indexed_tip_height
        {
            return Ok(ReconcileAction::RebuildRequired {
                reason: format!("indexed tip block slot {} does not match checkpoint metadata", meta.indexed_tip_slot),
            });
        }

        return Ok(ReconcileAction::Continue);
    }

    if meta.indexed_tip_slot < stable_tip_slot {
        // The missing blocks are already stable, so no volatile replay will ever emit them
        // again. They still exist in the chain store, so a consistent index can be backfilled
        // instead of rebuilt; only inconsistent checkpoints require a rebuild.
        let indexed_block = match stored_block_at(conn, meta.indexed_tip_slot)? {
            Some(block) => block,
            None => {
                return Ok(ReconcileAction::RebuildRequired {
                    reason: format!(
                        "indexed tip block slot {} is absent from the SQLite block index",
                        meta.indexed_tip_slot
                    ),
                });
            }
        };
        if indexed_block.orphaned
            || indexed_block.hash != meta.indexed_tip_hash
            || indexed_block.height != meta.indexed_tip_height
        {
            return Ok(ReconcileAction::RebuildRequired {
                reason: format!("indexed tip block slot {} does not match checkpoint metadata", meta.indexed_tip_slot),
            });
        }
        return Ok(ReconcileAction::BackfillToStable { target_slot: stable_tip_slot });
    }

    let stable_block = match stored_block_at(conn, stable_tip_slot)? {
        Some(block) => block,
        None => {
            return Ok(ReconcileAction::RebuildRequired {
                reason: format!("stable block slot {stable_tip_slot} is absent from the SQLite block index"),
            });
        }
    };

    if stable_block.orphaned {
        return Ok(ReconcileAction::RebuildRequired {
            reason: format!("stable block slot {stable_tip_slot} is marked orphaned"),
        });
    }

    if stable_block.hash.as_slice() != stable_tip_hash.as_slice() {
        return Ok(ReconcileAction::RebuildRequired {
            reason: format!("stable block hash at slot {stable_tip_slot} does not match the ledger stable tip"),
        });
    }

    let indexed_block = match stored_block_at(conn, meta.indexed_tip_slot)? {
        Some(block) => block,
        None => {
            return Ok(ReconcileAction::RebuildRequired {
                reason: format!(
                    "indexed tip block slot {} is absent from the SQLite block index",
                    meta.indexed_tip_slot
                ),
            });
        }
    };

    if indexed_block.orphaned || indexed_block.hash != meta.indexed_tip_hash {
        return Ok(ReconcileAction::RebuildRequired {
            reason: format!("indexed tip block slot {} does not match checkpoint metadata", meta.indexed_tip_slot),
        });
    }

    if indexed_block.height != meta.indexed_tip_height {
        return Ok(ReconcileAction::RebuildRequired {
            reason: format!(
                "indexed tip height {} does not match checkpoint height {}",
                indexed_block.height, meta.indexed_tip_height
            ),
        });
    }

    if let Err(error) = validate_rollbackable_range(conn, stable_tip_slot) {
        return Ok(ReconcileAction::RebuildRequired { reason: error.to_string() });
    }

    Ok(ReconcileAction::RollbackToStable { target_slot: stable_tip_slot })
}

/// Rolls the current-only SQLite index back to `target_slot` atomically.
///
/// UTxOs created after the target are deleted, spent markers after the target are cleared, block
/// rows after the target are removed, and the indexed-tip checkpoint is set to the target block row.
/// The rollback refuses to mutate anything when the remaining SQLite data cannot demonstrate a
/// consistent active-chain range. In particular, any audit rows for missing consumed inputs make
/// exact SQLite-only rollback impossible; rebuilding is required in that case because the original
/// creation metadata is not present in the schema.
pub fn rollback_sqlite_to_slot(conn: &mut Connection, target_slot: u64) -> anyhow::Result<()> {
    let tx = conn.transaction().context("begin SQLite rollback transaction")?;

    let target = stored_block_at(&tx, target_slot)?
        .ok_or_else(|| anyhow::anyhow!("cannot rollback to slot {target_slot}: target block row is missing"))?;
    if target.orphaned {
        bail!("cannot rollback to slot {target_slot}: target block row is orphaned");
    }

    let range = validate_rollbackable_range(&tx, target_slot)?;

    let mut meta = schema::read_meta(&tx).context("read checkpoint metadata before rollback")?;
    if meta.indexed_tip_slot < target_slot {
        bail!("cannot rollback to slot {target_slot}: indexed tip slot {} is behind it", meta.indexed_tip_slot);
    }
    if meta.indexed_tip_slot != range.tip_slot || meta.indexed_tip_hash != range.tip_hash {
        bail!(
            "cannot rollback to slot {target_slot}: checkpoint tip slot {} does not match indexed chain tip slot {}",
            meta.indexed_tip_slot,
            range.tip_slot,
        );
    }

    let target_slot_i64 = u64_to_i64(target_slot)?;
    let maintain_live_count = schema::has_meta_key(&tx, "live_utxo_count")?;
    let restored_preexisting = if maintain_live_count {
        count_rows(
            &tx,
            "SELECT COUNT(*) FROM utxos
             WHERE created_slot <= ?1 AND spent_slot IS NOT NULL AND spent_slot > ?1",
            target_slot_i64,
        )?
    } else {
        0
    };
    let deleted_live = if maintain_live_count {
        count_rows(&tx, "SELECT COUNT(*) FROM utxos WHERE created_slot > ?1 AND spent_slot IS NULL", target_slot_i64)?
    } else {
        0
    };

    tx.execute(
        "UPDATE utxos
         SET spent_slot = NULL, spent_height = NULL, spent_block_hash = NULL
         WHERE spent_slot IS NOT NULL AND spent_slot > ?1",
        [target_slot_i64],
    )
    .context("clear spent markers in rollback range")?;

    tx.execute("DELETE FROM utxos WHERE created_slot > ?1", [target_slot_i64])
        .context("delete UTxOs created in rollback range")?;

    tx.execute("DELETE FROM ephemeral_inputs WHERE slot > ?1", [target_slot_i64])
        .context("delete ephemeral input records in rollback range")?;

    tx.execute("DELETE FROM blocks WHERE slot > ?1", [target_slot_i64]).context("delete blocks in rollback range")?;

    if maintain_live_count {
        let restored_preexisting = i64_to_u64(restored_preexisting, "restored live UTxO count")?;
        let deleted_live = i64_to_u64(deleted_live, "deleted live UTxO count")?;
        meta.live_utxo_count = meta
            .live_utxo_count
            .checked_add(restored_preexisting)
            .and_then(|count| count.checked_sub(deleted_live))
            .context("live UTxO count overflow or underflow during rollback")?;
    } else {
        meta.live_utxo_count = tx
            .query_row("SELECT COUNT(*) FROM utxos WHERE spent_slot IS NULL", [], |row| row.get::<_, i64>(0))
            .context("count live UTxOs after rollback")
            .and_then(|count| i64_to_u64(count, "live UTxO count"))?;
    }

    meta.indexed_tip_slot = target.slot;
    meta.indexed_tip_height = target.height;
    meta.indexed_tip_hash = target.hash;
    schema::write_meta(&tx, &meta).context("write rollback checkpoint metadata")?;

    tx.commit().context("commit SQLite rollback transaction")
}

#[derive(Debug)]
struct StoredBlock {
    slot: u64,
    height: u64,
    hash: Vec<u8>,
    orphaned: bool,
}

#[derive(Debug)]
struct RollbackRange {
    tip_slot: u64,
    tip_hash: Vec<u8>,
}

fn stored_block_at(conn: &Connection, slot: u64) -> anyhow::Result<Option<StoredBlock>> {
    let row = conn
        .query_row("SELECT slot, height, hash, orphaned FROM blocks WHERE slot = ?1", [u64_to_i64(slot)?], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, Vec<u8>>(2)?, row.get::<_, i64>(3)?))
        })
        .optional()
        .with_context(|| format!("read block at slot {slot}"))?;

    row.map(|(slot, height, hash, orphaned)| {
        let slot = i64_to_u64(slot, "block slot")?;
        let height = i64_to_u64(height, "block height")?;
        if hash.len() != 32 {
            bail!("block at slot {slot} has a {} byte hash instead of 32", hash.len());
        }
        Ok(StoredBlock { slot, height, hash, orphaned: orphaned != 0 })
    })
    .transpose()
}

fn validate_rollbackable_range(conn: &Connection, target_slot: u64) -> anyhow::Result<RollbackRange> {
    let target = stored_block_at(conn, target_slot)?
        .ok_or_else(|| anyhow::anyhow!("rollback target slot {target_slot} is missing from the block index"))?;
    if target.orphaned {
        bail!("rollback target slot {target_slot} is marked orphaned");
    }

    let target_slot_i64 = u64_to_i64(target_slot)?;

    let orphaned_rows =
        count_rows(conn, "SELECT COUNT(*) FROM blocks WHERE slot > ?1 AND orphaned != 0", target_slot_i64)?;
    if orphaned_rows > 0 {
        bail!("rollback range after slot {target_slot} contains {orphaned_rows} orphaned block rows");
    }

    let missing_inputs = count_rows(
        conn,
        "SELECT COUNT(*) FROM indexer_events
         WHERE event_type = 'missing_consumed_input' AND slot IS NOT NULL AND slot > ?1",
        target_slot_i64,
    )?;
    if missing_inputs > 0 {
        bail!(
            "rollback range after slot {target_slot} contains {missing_inputs} spends whose inputs were missing; exact rollback requires rebuild"
        );
    }

    let invalid_created = count_rows(
        conn,
        "SELECT COUNT(*) FROM utxos u
         WHERE u.created_slot > ?1
           AND NOT EXISTS (
             SELECT 1 FROM blocks b
             WHERE b.slot = u.created_slot AND b.hash = u.created_block_hash AND b.orphaned = 0
           )",
        target_slot_i64,
    )?;
    if invalid_created > 0 {
        bail!(
            "rollback range after slot {target_slot} contains {invalid_created} UTxOs with invalid creation provenance"
        );
    }

    let invalid_spent = count_rows(
        conn,
        "SELECT COUNT(*) FROM utxos u
         WHERE u.spent_slot IS NOT NULL AND u.spent_slot > ?1
           AND NOT EXISTS (
             SELECT 1 FROM blocks b
             WHERE b.slot = u.spent_slot AND b.hash = u.spent_block_hash AND b.orphaned = 0
           )",
        target_slot_i64,
    )?;
    if invalid_spent > 0 {
        bail!("rollback range after slot {target_slot} contains {invalid_spent} UTxOs with invalid spend provenance");
    }

    let mut statement = conn
        .prepare("SELECT slot, height, hash FROM blocks WHERE slot > ?1 ORDER BY slot ASC")
        .context("prepare rollback chain scan")?;
    let rows = statement
        .query_map([target_slot_i64], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, Vec<u8>>(2)?))
        })
        .context("scan rollback chain rows")?;

    let mut expected_height = target.height;
    let mut tip_slot = target.slot;
    let mut tip_hash = target.hash;

    for row in rows {
        let (slot, height, hash) = row.context("read rollback chain row")?;
        let slot = i64_to_u64(slot, "rollback block slot")?;
        let height = i64_to_u64(height, "rollback block height")?;
        if hash.len() != 32 {
            bail!("block at slot {slot} has a {} byte hash instead of 32", hash.len());
        }

        expected_height = expected_height.checked_add(1).context("block height overflow while validating rollback")?;
        if height != expected_height {
            bail!(
                "active block rows after slot {target_slot} are not consecutive chain blocks: slot {slot} has height {height}, expected {expected_height}"
            );
        }

        tip_slot = slot;
        tip_hash = hash;
    }

    Ok(RollbackRange { tip_slot, tip_hash })
}

fn has_indexed_rows(conn: &Connection) -> anyhow::Result<bool> {
    let blocks: i64 =
        conn.query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0)).context("count indexed blocks")?;
    let utxos: i64 =
        conn.query_row("SELECT COUNT(*) FROM utxos", [], |row| row.get(0)).context("count indexed utxos")?;
    Ok(blocks > 0 || utxos > 0)
}

fn count_rows(conn: &Connection, sql: &str, slot: i64) -> anyhow::Result<i64> {
    conn.query_row(sql, params![slot], |row| row.get(0)).context("count SQLite rows")
}

fn u64_to_i64(value: u64) -> anyhow::Result<i64> {
    i64::try_from(value).context("integer does not fit SQLite INTEGER")
}

fn i64_to_u64(value: i64, name: &str) -> anyhow::Result<u64> {
    u64::try_from(value).with_context(|| format!("{name} is negative in SQLite"))
}
