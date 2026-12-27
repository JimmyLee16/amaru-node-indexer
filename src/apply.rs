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

use std::collections::BTreeSet;

use anyhow::{Context, bail};
use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    address::indexed_output,
    schema,
    types::{IndexMeta, OwnedAdoptedBlock, OwnedUndoneBlock},
};

/// Applies one adopted block atomically.
///
/// The block row, produced UTxOs, spent markers, and indexed-tip checkpoint are either all
/// committed or all rolled back. Inputs produced and consumed again within the same block have no
/// net live-set effect; they are recorded in `ephemeral_inputs` so a later undo can distinguish them
/// from corruption. Any other missing consumed input means the continuous post-seed chain of events
/// was broken, so application fails loudly and a rebuild is required.
pub fn apply_adopted(conn: &mut Connection, block: &OwnedAdoptedBlock) -> anyhow::Result<()> {
    let tx = conn.transaction().context("begin adopted-block transaction")?;

    schema::insert_block(&tx, block.slot, &block.block_hash, block.block_height, block.epoch, block.tx_count)
        .with_context(|| format!("insert block at slot {}", block.slot))?;

    let ephemeral_inputs = block.ephemeral_consumed.iter().map(|consumed| consumed.input).collect::<BTreeSet<_>>();

    let mut inserted_live = 0_u64;

    for produced in &block.produced {
        if ephemeral_inputs.contains(&produced.input) {
            continue;
        }

        let output = indexed_output(produced.input, produced.output.as_ref());
        schema::insert_utxo(&tx, &output, block.slot, block.block_height, &block.block_hash).with_context(|| {
            format!(
                "insert produced utxo {}#{} at slot {}",
                produced.input.transaction_id, produced.input.index, block.slot
            )
        })?;
        inserted_live += 1;
    }

    for ephemeral in &block.ephemeral_consumed {
        schema::insert_ephemeral_input(
            &tx,
            block.slot,
            &block.block_hash,
            &ephemeral.input.transaction_id,
            ephemeral.input.index,
        )
        .with_context(|| {
            format!(
                "record ephemeral consumed utxo {}#{} at slot {}",
                ephemeral.input.transaction_id, ephemeral.input.index, block.slot
            )
        })?;
    }

    let mut newly_spent = 0_u64;

    for consumed in &block.consumed {
        let affected = schema::mark_utxo_spent(
            &tx,
            &consumed.input.transaction_id,
            consumed.input.index,
            block.slot,
            block.block_height,
            &block.block_hash,
        )
        .with_context(|| {
            format!(
                "mark consumed utxo {}#{} spent at slot {}",
                consumed.input.transaction_id, consumed.input.index, block.slot
            )
        })?;

        if affected == 0 {
            bail!(
                "cannot apply slot {}: consumed utxo {}#{} is missing or already spent in the index; rebuild is required",
                block.slot,
                consumed.input.transaction_id,
                consumed.input.index,
            );
        }
        newly_spent += u64::try_from(affected).context("spent row count does not fit u64")?;
    }

    let live_delta = u64_to_i64(inserted_live)? - u64_to_i64(newly_spent)?;
    update_indexed_tip(&tx, block.slot, block.block_height, block.block_hash.to_vec(), live_delta)?;

    tx.commit().context("commit adopted-block transaction")
}

/// Reverts one undone block atomically.
///
/// Rows for outputs produced by the undone block are deleted rather than retained as orphans: the
/// current-only index models the active chain, and reconcile/rollback treats retained rows as live
/// chain data. Consumed inputs are unmarked so they become live again. Block rows are physically
/// deleted for the same reason.
///
/// Undo requires the consumed input row to exist and be marked spent. If it does not, the SQLite
/// index lacks enough provenance to reconstruct that output exactly (notably its original creating
/// slot/block hash), so the transaction is aborted instead of silently writing an approximate state.
pub fn apply_undone(conn: &mut Connection, block: &OwnedUndoneBlock) -> anyhow::Result<()> {
    let tx = conn.transaction().context("begin undone-block transaction")?;

    let meta = schema::read_meta(&tx).context("read checkpoint before undo")?;
    if meta.indexed_tip_slot != block.slot
        || meta.indexed_tip_height != block.block_height
        || meta.indexed_tip_hash.as_slice() != block.block_hash.as_slice()
    {
        bail!(
            "cannot undo block slot {} height {} hash {}: indexed tip is slot {} height {} hash {}",
            block.slot,
            block.block_height,
            hex::encode(block.block_hash),
            meta.indexed_tip_slot,
            meta.indexed_tip_height,
            hex::encode(&meta.indexed_tip_hash),
        );
    }

    let consumed_in_block = block.consumed.iter().map(|consumed| consumed.input).collect::<BTreeSet<_>>();

    let mut deleted_live = 0_u64;

    for produced in &block.produced {
        let is_ephemeral = consumed_in_block.contains(&produced.input)
            || schema::is_ephemeral_input(&tx, block.slot, &produced.input.transaction_id, produced.input.index)?;
        let affected =
            schema::delete_utxo(&tx, &produced.input.transaction_id, produced.input.index).with_context(|| {
                format!(
                    "delete produced utxo {}#{} while undoing slot {}",
                    produced.input.transaction_id, produced.input.index, block.slot
                )
            })?;

        if is_ephemeral {
            if affected != 0 {
                bail!(
                    "cannot undo slot {}: ephemeral produced utxo {}#{} was present in the live-set table",
                    block.slot,
                    produced.input.transaction_id,
                    produced.input.index,
                );
            }
            continue;
        }

        if affected == 0 {
            bail!(
                "cannot undo slot {}: produced utxo {}#{} is missing",
                block.slot,
                produced.input.transaction_id,
                produced.input.index,
            );
        }
        deleted_live += u64::try_from(affected).context("deleted row count does not fit u64")?;
    }

    let produced_in_block = block.produced.iter().map(|produced| produced.input).collect::<BTreeSet<_>>();

    let mut restored_live = 0_u64;

    for consumed in &block.consumed {
        // An output produced and consumed within the undone block never existed before the block.
        // Apply never inserted it into the UTxO table, so there is no pre-existing live row to restore.
        if produced_in_block.contains(&consumed.input)
            || schema::is_ephemeral_input(&tx, block.slot, &consumed.input.transaction_id, consumed.input.index)?
        {
            continue;
        }

        let affected = schema::unmark_utxo_spent(&tx, &consumed.input.transaction_id, consumed.input.index)
            .with_context(|| {
                format!(
                    "unmark consumed utxo {}#{} while undoing slot {}",
                    consumed.input.transaction_id, consumed.input.index, block.slot
                )
            })?;

        if affected == 0 {
            bail!(
                "cannot undo slot {}: consumed utxo {}#{} is not indexed as spent; rebuild is required",
                block.slot,
                consumed.input.transaction_id,
                consumed.input.index,
            );
        }
        restored_live += u64::try_from(affected).context("restored row count does not fit u64")?;
    }

    let previous_tip = previous_tip_after_undo(&tx, block, &meta)?;

    schema::delete_ephemeral_inputs_for_block(&tx, block.slot, &block.block_hash)
        .context("delete ephemeral input records while undoing block")?;

    let deleted = tx
        .execute(
            "DELETE FROM blocks WHERE slot = ?1 AND hash = ?2",
            params![u64_to_i64(block.slot)?, block.block_hash.as_slice()],
        )
        .context("delete undone block row")?;
    if deleted != 1 {
        bail!("cannot undo slot {}: matching block row is missing", block.slot);
    }

    let live_delta = u64_to_i64(restored_live)? - u64_to_i64(deleted_live)?;
    update_indexed_tip(&tx, previous_tip.0, previous_tip.1, previous_tip.2, live_delta)?;

    tx.commit().context("commit undone-block transaction")
}

fn update_indexed_tip(conn: &Connection, slot: u64, height: u64, hash: Vec<u8>, live_delta: i64) -> anyhow::Result<()> {
    let mut meta = schema::read_meta(conn).context("read checkpoint metadata")?;

    if schema::has_meta_key(conn, "live_utxo_count")? {
        if live_delta >= 0 {
            meta.live_utxo_count = meta
                .live_utxo_count
                .checked_add(live_delta as u64)
                .context("live UTxO count overflow while updating checkpoint")?;
        } else {
            meta.live_utxo_count = meta
                .live_utxo_count
                .checked_sub(live_delta.unsigned_abs())
                .context("live UTxO count underflow while updating checkpoint")?;
        }
    } else {
        // Databases written before the counter existed can be adopted without reseeding. The
        // first post-seed block pays one exact scan after mutations have been applied; later
        // blocks use the incremental counter.
        meta.live_utxo_count = conn
            .query_row("SELECT COUNT(*) FROM utxos WHERE spent_slot IS NULL", [], |row| row.get::<_, i64>(0))
            .context("count live UTxOs for checkpoint migration")
            .and_then(|count| u64::try_from(count).context("live UTxO count is negative in SQLite"))?;
    }

    meta.indexed_tip_slot = slot;
    meta.indexed_tip_height = height;
    meta.indexed_tip_hash = hash;
    schema::write_meta(conn, &meta).context("write checkpoint metadata")
}

fn previous_tip_after_undo(
    conn: &Connection,
    block: &OwnedUndoneBlock,
    meta: &IndexMeta,
) -> anyhow::Result<(u64, u64, Vec<u8>)> {
    let previous = conn
        .query_row(
            "SELECT slot, height, hash FROM blocks
             WHERE slot < ?1 AND orphaned = 0
             ORDER BY slot DESC
             LIMIT 1",
            [u64_to_i64(block.slot)?],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, Vec<u8>>(2)?)),
        )
        .optional()
        .context("query previous indexed block")?;

    if let Some((slot, height, hash)) = previous {
        let slot = i64_to_u64(slot, "previous block slot")?;
        let height = i64_to_u64(height, "previous block height")?;
        let expected_height = block.block_height.saturating_sub(1);
        if height != expected_height {
            bail!(
                "cannot undo slot {}: previous indexed block at slot {slot} has height {height}, expected {expected_height}",
                block.slot,
            );
        }
        return Ok((slot, height, hash));
    }

    if meta.ledger_stable_tip_hash.is_empty() {
        bail!("cannot determine checkpoint before slot {}: no previous block row and no stable tip hash", block.slot);
    }

    // The stable-tip height is not part of IndexMeta. For the normal undo sequence, this branch is
    // reached exactly when the first post-seed block is undone, so the preceding chain height is
    // the undone block height minus one. Reconcile rollback does not rely on this approximation:
    // it requires an explicit stable block row.
    let previous_height = block.block_height.saturating_sub(1);
    Ok((meta.ledger_stable_tip_slot, previous_height, meta.ledger_stable_tip_hash.clone()))
}

fn u64_to_i64(value: u64) -> anyhow::Result<i64> {
    i64::try_from(value).context("integer does not fit SQLite INTEGER")
}

fn i64_to_u64(value: i64, name: &str) -> anyhow::Result<u64> {
    u64::try_from(value).with_context(|| format!("{name} is negative in SQLite"))
}
