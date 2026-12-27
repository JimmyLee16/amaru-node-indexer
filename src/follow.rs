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

//! Independent chain follower: indexes blocks without embedding a node.
//!
//! The follower polls the chain database read-only, walking the best chain forward
//! from the indexed tip and undoing blocks when a fork switch orphans them. Because
//! a RocksDB read-only instance does not observe data written after it was opened,
//! the store is re-opened every poll cycle. Each block application is a single
//! SQLite transaction, so killing the process mid-cycle never corrupts the index.

use std::{thread::sleep, time::Duration};

use amaru_kernel::{HeaderHash, IsHeader, NetworkName};
use amaru_ouroboros_traits::BaseReadChainStore;
use amaru_stores::rocksdb::{RocksDbConfig, consensus::RocksDBStore};
use anyhow::{Context, bail};
use rusqlite::Connection;

use crate::{
    apply::{apply_adopted, apply_undone},
    backfill::owned_adopted_from_block,
    schema,
    types::{ConsumedUtxo, IndexerConfig, OwnedUndoneBlock},
};

/// Counters for one poll cycle, used for progress reporting.
#[derive(Debug, Default, Clone, Copy)]
pub struct FollowStats {
    pub applied: u64,
    pub undone: u64,
    pub tip_slot: u64,
    pub tip_height: u64,
}

/// Follow the best chain forever, applying new blocks and undoing orphaned ones.
///
/// The index must already be seeded and reconciled (`prepare_index` in the CLI).
/// Fork handling relies on the store reporting when the indexed tip leaves the
/// best chain; undo data is reconstructed from the orphaned block body, mirroring
/// exactly what the observer-driven path receives from the ledger.
pub fn follow_chain(
    config: &IndexerConfig,
    poll_interval: Duration,
    mut progress: impl FnMut(FollowStats),
) -> anyhow::Result<()> {
    let mut conn = schema::open_database(&config.sqlite_path)
        .with_context(|| format!("open SQLite index {}", config.sqlite_path.display()))?;

    loop {
        let chain = RocksDBStore::open_for_readonly(&RocksDbConfig::new(config.chain_dir.clone()))
            .map_err(|error| anyhow::anyhow!("open chain database read-only: {error}"))?;
        let stats = catch_up(&mut conn, &chain, config.network).context("catch up with best chain")?;

        if stats.applied > 0 || stats.undone > 0 {
            progress(stats);
        }
        sleep(poll_interval);
    }
}

/// Walk from the indexed tip to the current best-chain tip, undoing orphaned blocks first.
fn catch_up(
    conn: &mut Connection,
    chain: &dyn BaseReadChainStore,
    network: NetworkName,
) -> anyhow::Result<FollowStats> {
    let era_history = network.as_era_history().with_context(|| format!("no era history for network {network}"))?;
    let mut stats = FollowStats::default();

    loop {
        let meta = schema::read_meta(conn).context("read checkpoint metadata")?;
        if meta.indexed_tip_hash.len() != 32 {
            bail!("indexed tip hash has {} bytes instead of 32", meta.indexed_tip_hash.len());
        }
        let tip_hash = HeaderHash::try_from(meta.indexed_tip_hash.as_slice()).context("indexed tip hash invalid")?;
        let point = chain
            .load_point(&tip_hash)
            .ok_or_else(|| anyhow::anyhow!("indexed tip block is absent from the chain store; rebuild is required"))?;

        if !chain.is_on_best_chain(point.into()) {
            undo_indexed_tip(conn, chain, &tip_hash, &era_history)?;
            stats.undone += 1;
            continue;
        }

        let Some(next_point) = chain.next_best_chain(&point) else {
            break;
        };
        let next_hash = next_point.hash();
        let header = chain.load_header(&next_hash).ok_or_else(|| {
            anyhow::anyhow!("header {} is missing from the chain store", hex::encode(next_hash.as_ref() as &[u8]))
        })?;
        let raw_block =
            chain.load_block(&next_hash).context("read followed block from chain store")?.ok_or_else(|| {
                anyhow::anyhow!(
                    "block body {} is missing from the chain store",
                    hex::encode(next_hash.as_ref() as &[u8])
                )
            })?;
        let block = raw_block.decode().context("decode followed block")?;

        let slot = header.slot().as_u64();
        let mut block_hash = [0_u8; 32];
        block_hash.copy_from_slice(next_hash.as_ref());
        let epoch = u64::from(era_history.unsafe_slot_to_epoch(header.slot()));
        let adopted = owned_adopted_from_block(&block, slot, header.block_height().as_u64(), epoch, block_hash)?;
        apply_adopted(conn, &adopted).with_context(|| format!("apply followed block at slot {slot}"))?;

        stats.applied += 1;
        stats.tip_slot = slot;
        stats.tip_height = header.block_height().as_u64();
    }

    Ok(stats)
}

/// Undo the current indexed tip after a fork switch orphaned it.
///
/// The undo payload is reconstructed from the orphaned block body: produced inputs
/// become rows to delete and consumed inputs become rows to re-admit. Ephemeral
/// same-block pairs are excluded from both lists, matching what the ledger observer
/// reports through `UtxoDiff`.
fn undo_indexed_tip(
    conn: &mut Connection,
    chain: &dyn BaseReadChainStore,
    tip_hash: &HeaderHash,
    era_history: &amaru_kernel::EraHistory,
) -> anyhow::Result<()> {
    let header = chain.load_header(tip_hash).ok_or_else(|| {
        anyhow::anyhow!(
            "orphaned tip header {} is missing from the chain store",
            hex::encode(tip_hash.as_ref() as &[u8])
        )
    })?;
    let raw_block = chain.load_block(tip_hash).context("read orphaned block from chain store")?.ok_or_else(|| {
        anyhow::anyhow!(
            "orphaned block body {} is missing from the chain store",
            hex::encode(tip_hash.as_ref() as &[u8])
        )
    })?;
    let block = raw_block.decode().context("decode orphaned block")?;

    let slot = header.slot().as_u64();
    let mut block_hash = [0_u8; 32];
    block_hash.copy_from_slice(tip_hash.as_ref());
    let epoch = u64::from(era_history.unsafe_slot_to_epoch(header.slot()));
    let adopted = owned_adopted_from_block(&block, slot, header.block_height().as_u64(), epoch, block_hash)?;

    let undone = OwnedUndoneBlock {
        slot,
        block_height: header.block_height().as_u64(),
        epoch,
        block_hash,
        produced: adopted.produced.iter().map(|p| ConsumedUtxo { input: p.input }).collect(),
        consumed: adopted.consumed.clone(),
    };
    apply_undone(conn, &undone).with_context(|| format!("undo orphaned block at slot {slot}"))
}
