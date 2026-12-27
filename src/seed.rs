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

use std::{collections::BTreeMap, sync::mpsc::sync_channel, thread};

use amaru_kernel::IsHeader;
use amaru_ledger::store::ReadStore;
use amaru_ouroboros_traits::BaseReadChainStore;
use amaru_stores::rocksdb::{ReadOnlyRocksDB, RocksDbConfig, consensus::RocksDBStore};
use anyhow::Context;
use rusqlite::Connection;

use crate::{
    address::indexed_output,
    config::validate_config,
    schema,
    types::{INDEXER_VERSION, IndexMeta, IndexerConfig, SCHEMA_VERSION, SeedProgress, SeedReport},
};

/// Seed the SQLite index from the ledger stable UTxO snapshot.
///
/// The scan uses a read-only ledger handle and writes SQLite in batches. Because the ledger rows do
/// not record the point at which each UTxO was originally created, seeded rows use the stable tip as
/// their creation point. The stable-tip height is recovered from the read-only chain store and is
/// inserted as an anchor block row so restart reconciliation can roll the volatile suffix back to a
/// concrete indexed chain point.
pub fn seed_from_ledger(config: &IndexerConfig, mut progress: impl FnMut(SeedProgress)) -> anyhow::Result<SeedReport> {
    validate_config(config).context("invalid indexer configuration")?;

    let rocks_config = RocksDbConfig::new(config.ledger_dir.clone());
    let ledger = ReadOnlyRocksDB::new(&rocks_config)
        .with_context(|| format!("failed to open ledger database at {}", config.ledger_dir.display()))?;

    let tip = ledger.tip().context("failed to read ledger stable tip")?;
    let stable_tip_slot = tip.slot_or_default().as_u64();
    let stable_tip_height = load_stable_tip_height(&config.chain_dir, &tip)?;
    let mut stable_tip_hash = [0u8; 32];
    stable_tip_hash.copy_from_slice(tip.hash().as_ref());

    let mut conn = schema::open_database(&config.sqlite_path)
        .with_context(|| format!("failed to open indexer database at {}", config.sqlite_path.display()))?;

    set_seed_in_progress(&conn, true).context("failed to mark seed as in progress")?;
    reset_current_index(&mut conn, stable_tip_slot, stable_tip_height, &stable_tip_hash)
        .context("failed to reset previous current-only index")?;
    drop_bulk_load_indexes(&conn).context("failed to drop secondary indexes before seed bulk load")?;

    let (batch_sender, batch_receiver) = sync_channel::<Vec<crate::types::IndexedOutput>>(2);
    let scan_batch_size = config.seed_batch_size;
    let scanner = thread::Builder::new()
        .name("amaru-indexer-ledger-scan".to_string())
        .spawn(move || -> anyhow::Result<u64> {
            let mut batch = Vec::with_capacity(scan_batch_size);
            let mut scanned = 0u64;

            {
                let utxos = ledger.iter_utxos().context("failed to iterate ledger UTxOs")?;
                for (input, output) in utxos {
                    batch.push(indexed_output(input, &output));
                    scanned += 1;

                    if batch.len() >= scan_batch_size {
                        let ready = std::mem::replace(&mut batch, Vec::with_capacity(scan_batch_size));
                        if batch_sender.send(ready).is_err() {
                            anyhow::bail!("SQLite writer stopped while the ledger scan was in progress");
                        }
                    }
                }
            }

            if !batch.is_empty() && batch_sender.send(batch).is_err() {
                anyhow::bail!("SQLite writer stopped while the final ledger scan batch was pending");
            }

            drop(ledger);
            Ok(scanned)
        })
        .context("spawn ledger scan thread")?;

    let mut address_ids = BTreeMap::new();
    let mut utxos_processed = 0u64;
    let mut write_error = None;

    while let Ok(batch) = batch_receiver.recv() {
        let batch_len = batch.len() as u64;
        let batch_end = utxos_processed + batch_len;
        if let Err(error) =
            write_batch(&mut conn, &batch, stable_tip_slot, stable_tip_height, &stable_tip_hash, &mut address_ids)
                .with_context(|| format!("failed to write seed batch ending at UTxO {batch_end}"))
        {
            write_error = Some(error);
            break;
        }
        utxos_processed = batch_end;
        progress(SeedProgress { utxos_processed, addresses_seen: address_ids.len() as u64 });
    }
    drop(batch_receiver);

    let scan_join = scanner.join();
    if let Some(error) = write_error {
        return Err(error);
    }
    let scanned =
        scan_join.map_err(|_| anyhow::anyhow!("ledger scan thread panicked"))?.context("ledger scan failed")?;
    if scanned != utxos_processed {
        anyhow::bail!("ledger scan produced {scanned} UTxOs but SQLite wrote {utxos_processed}");
    }

    recreate_bulk_load_indexes(&conn).context("failed to recreate secondary indexes after seed bulk load")?;

    let report = SeedReport {
        utxos_written: utxos_processed,
        addresses_written: address_ids.len() as u64,
        stable_tip_slot,
        stable_tip_height,
        stable_tip_hash,
    };

    let meta = IndexMeta {
        schema_version: SCHEMA_VERSION,
        indexer_version: INDEXER_VERSION.to_string(),
        network: config.network.to_string(),
        mode: config.mode.as_str().to_string(),
        live_utxo_count: utxos_processed,
        indexed_tip_slot: stable_tip_slot,
        indexed_tip_height: stable_tip_height,
        indexed_tip_hash: stable_tip_hash.to_vec(),
        ledger_stable_tip_slot: stable_tip_slot,
        ledger_stable_tip_hash: stable_tip_hash.to_vec(),
    };
    schema::write_meta(&conn, &meta).context("failed to write indexer checkpoint metadata")?;
    set_seed_in_progress(&conn, false).context("failed to mark seed as complete")?;

    Ok(report)
}

fn set_seed_in_progress(conn: &Connection, in_progress: bool) -> anyhow::Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value) VALUES ('seed_in_progress', ?1)",
        [if in_progress { "1" } else { "0" }],
    )
    .context("failed to write seed_in_progress metadata")?;
    Ok(())
}

fn drop_bulk_load_indexes(conn: &Connection) -> anyhow::Result<()> {
    conn.execute_batch(
        "DROP INDEX IF EXISTS idx_addresses_payment;
         DROP INDEX IF EXISTS idx_addresses_stake;
         DROP INDEX IF EXISTS idx_addresses_stake_address;
         DROP INDEX IF EXISTS idx_addresses_address_text;
         DROP INDEX IF EXISTS idx_utxos_address;
         DROP INDEX IF EXISTS idx_utxos_created_slot;
         DROP INDEX IF EXISTS idx_utxos_spent_slot;",
    )
    .context("failed to drop secondary indexes")?;
    Ok(())
}

fn recreate_bulk_load_indexes(conn: &Connection) -> anyhow::Result<()> {
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_addresses_payment ON addresses(payment_credential);
         CREATE INDEX IF NOT EXISTS idx_addresses_stake ON addresses(stake_credential);
         CREATE INDEX IF NOT EXISTS idx_addresses_stake_address ON addresses(stake_address);
         CREATE INDEX IF NOT EXISTS idx_addresses_address_text ON addresses(address_text);
         CREATE INDEX IF NOT EXISTS idx_utxos_address ON utxos(address_id);
         CREATE INDEX IF NOT EXISTS idx_utxos_created_slot ON utxos(created_slot);
         CREATE INDEX IF NOT EXISTS idx_utxos_spent_slot ON utxos(spent_slot);",
    )
    .context("failed to recreate secondary indexes")?;
    Ok(())
}

fn reset_current_index(
    conn: &mut Connection,
    stable_tip_slot: u64,
    stable_tip_height: u64,
    stable_tip_hash: &[u8; 32],
) -> anyhow::Result<()> {
    let tx = conn.transaction().context("failed to start index reset transaction")?;
    tx.execute_batch("DELETE FROM utxos; DELETE FROM blocks; DELETE FROM addresses; DELETE FROM indexer_events; DELETE FROM ephemeral_inputs;")
        .context("failed to delete existing current-only rows")?;
    schema::insert_block(&tx, stable_tip_slot, stable_tip_hash, stable_tip_height, 0, 0)
        .context("failed to insert stable-tip anchor block")?;
    tx.commit().context("failed to commit index reset transaction")?;
    Ok(())
}

fn load_stable_tip_height(chain_dir: &std::path::Path, tip: &amaru_kernel::Point) -> anyhow::Result<u64> {
    if matches!(tip, amaru_kernel::Point::Origin) {
        return Ok(0);
    }

    let chain = RocksDBStore::open_for_readonly(&RocksDbConfig::new(chain_dir.to_path_buf()))
        .with_context(|| format!("failed to open chain database read-only at {}", chain_dir.display()))?;
    let header = chain
        .load_header(&tip.hash())
        .ok_or_else(|| anyhow::anyhow!("ledger stable tip header {} is missing from the chain database", tip.hash()))?;
    Ok(header.block_height().as_u64())
}

fn write_batch(
    conn: &mut Connection,
    outputs: &[crate::types::IndexedOutput],
    created_slot: u64,
    created_height: u64,
    created_block_hash: &[u8; 32],
    address_ids: &mut BTreeMap<Vec<u8>, i64>,
) -> anyhow::Result<()> {
    let tx = conn.transaction().context("failed to start SQLite seed batch transaction")?;
    for output in outputs {
        let address_id = match address_ids.get(&output.address.raw_address) {
            Some(address_id) => *address_id,
            None => {
                let address_id = schema::upsert_address(&tx, &output.address)?;
                address_ids.insert(output.address.raw_address.clone(), address_id);
                address_id
            }
        };
        schema::insert_utxo_with_address_id(&tx, output, address_id, created_slot, created_height, created_block_hash)
            .with_context(|| format!("failed to seed UTxO {}", output.input))?;
    }
    tx.commit().context("failed to commit SQLite seed batch transaction")?;
    Ok(())
}
