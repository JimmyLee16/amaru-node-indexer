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

use std::{collections::BTreeSet, sync::Arc};

use amaru_kernel::{Block, HeaderHash, IsHeader, NetworkName, TransactionInput};
use amaru_ouroboros_traits::BaseReadChainStore;
use anyhow::{Context, bail};
use rusqlite::Connection;

use crate::{
    apply::apply_adopted,
    schema,
    types::{ConsumedUtxo, OwnedAdoptedBlock, ProducedUtxo},
};

/// Derive the produced/consumed UTxO sets of a block purely from its transaction bodies.
///
/// This is the backfill counterpart of the observer-driven conversion: invalid transactions
/// consume their collateral inputs instead of their regular inputs and may produce a
/// collateral-return output at the first index past the regular outputs. Inputs satisfied by
/// outputs of the same block never exist outside it and are tracked separately as ephemeral.
pub fn owned_adopted_from_block(
    block: &Block,
    slot: u64,
    block_height: u64,
    epoch: u64,
    block_hash: [u8; 32],
) -> anyhow::Result<OwnedAdoptedBlock> {
    let transaction_ids = block.transaction_bodies.iter().map(|body| body.id()).collect::<BTreeSet<_>>();
    let mut produced = Vec::new();
    let mut consumed = Vec::new();
    let mut ephemeral_consumed = Vec::new();

    for (tx_index, body) in block.transaction_bodies.iter().enumerate() {
        let transaction_id = body.id();
        let tx_index = u16::try_from(tx_index).context("transaction index does not fit u16")?;
        let is_invalid = block.invalid_transactions.contains(&tx_index);

        let mut tx_consumed = Vec::new();
        if is_invalid {
            if let Some(collateral) = &body.collateral {
                tx_consumed.extend(collateral.iter().copied());
            }
            if let Some(collateral_return) = &body.collateral_return {
                produced.push(ProducedUtxo {
                    input: TransactionInput { transaction_id, index: body.outputs.len() as u16 },
                    output: Arc::new((**collateral_return).clone()),
                });
            }
        } else {
            tx_consumed.extend(body.inputs.iter().copied());
            for (output_index, output) in body.outputs.iter().enumerate() {
                produced.push(ProducedUtxo {
                    input: TransactionInput { transaction_id, index: output_index as u16 },
                    output: Arc::new(output.clone()),
                });
            }
        }

        for input in tx_consumed {
            let item = ConsumedUtxo { input };
            if transaction_ids.contains(&input.transaction_id) {
                ephemeral_consumed.push(item);
            } else {
                consumed.push(item);
            }
        }
    }

    let tx_count = u32::try_from(block.transaction_bodies.len()).context("transaction count does not fit u32")?;
    Ok(OwnedAdoptedBlock { slot, block_height, epoch, block_hash, tx_count, produced, consumed, ephemeral_consumed })
}

/// Apply best-chain blocks from the chain store onto the SQLite index until `target_slot`.
///
/// The index checkpoint must sit on the best chain at the start; every step uses
/// [`BaseReadChainStore::next_best_chain`], so a forked or missing chain segment fails loudly
/// rather than writing approximate data. Returns the number of blocks applied.
pub fn backfill_to_stable(
    conn: &mut Connection,
    chain: &dyn BaseReadChainStore,
    network: NetworkName,
    target_slot: u64,
    target_hash: &[u8; 32],
    mut progress: impl FnMut(u64, u64),
) -> anyhow::Result<u64> {
    let meta = schema::read_meta(conn).context("read checkpoint metadata before backfill")?;
    if meta.indexed_tip_slot >= target_slot {
        bail!("backfill target slot {target_slot} is not ahead of indexed tip slot {}", meta.indexed_tip_slot);
    }
    if meta.indexed_tip_hash.len() != 32 {
        bail!("indexed tip hash has {} bytes instead of 32", meta.indexed_tip_hash.len());
    }

    let era_history = network.as_era_history().with_context(|| format!("no era history for network {network}"))?;

    let start_hash = HeaderHash::try_from(meta.indexed_tip_hash.as_slice())
        .context("indexed tip hash is not a valid header hash")?;
    let mut point = chain
        .load_point(&start_hash)
        .ok_or_else(|| anyhow::anyhow!("indexed tip block is absent from the chain store; rebuild is required"))?;

    let mut applied = 0_u64;
    loop {
        let current_slot = point.slot_or_default().as_u64();
        if current_slot >= target_slot {
            break;
        }

        let next_point = chain.next_best_chain(&point).ok_or_else(|| {
            anyhow::anyhow!("chain store has no best-chain successor of slot {current_slot}; rebuild is required")
        })?;
        let next_hash = next_point.hash();
        let header = chain.load_header(&next_hash).ok_or_else(|| {
            anyhow::anyhow!("header {} is missing from the chain store", hex::encode(next_hash.as_ref() as &[u8]))
        })?;
        let raw_block =
            chain.load_block(&next_hash).context("read backfill block from chain store")?.ok_or_else(|| {
                anyhow::anyhow!(
                    "block body {} is missing from the chain store",
                    hex::encode(next_hash.as_ref() as &[u8])
                )
            })?;
        let block = raw_block.decode().context("decode backfill block")?;

        let slot = header.slot().as_u64();
        if slot > target_slot {
            bail!(
                "best-chain successor of slot {current_slot} overshoots target slot {target_slot}; rebuild is required"
            );
        }

        let mut block_hash = [0_u8; 32];
        block_hash.copy_from_slice(next_hash.as_ref());
        let epoch = u64::from(era_history.unsafe_slot_to_epoch(header.slot()));
        let adopted = owned_adopted_from_block(&block, slot, header.block_height().as_u64(), epoch, block_hash)?;
        apply_adopted(conn, &adopted).with_context(|| format!("apply backfill block at slot {slot}"))?;

        applied += 1;
        if applied.is_multiple_of(100) {
            progress(applied, slot);
        }
        point = next_point;
    }

    if point.slot_or_default().as_u64() != target_slot || point.hash().as_ref() != target_hash.as_slice() {
        bail!(
            "backfill stopped at slot {} hash {} instead of stable tip slot {target_slot} hash {}; rebuild is required",
            point.slot_or_default().as_u64(),
            hex::encode(point.hash().as_ref() as &[u8]),
            hex::encode(target_hash),
        );
    }

    progress(applied, target_slot);
    Ok(applied)
}
