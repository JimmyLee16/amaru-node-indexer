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

use std::{collections::BTreeSet, env, path::PathBuf, sync::Arc};

use amaru_indexer::{
    ConsumedUtxo, OwnedAdoptedBlock, OwnedUndoneBlock, ProducedUtxo,
    apply::{apply_adopted, apply_undone},
    schema,
};
use amaru_kernel::{HeaderHash, IsHeader, NetworkName, TransactionInput};
use amaru_ouroboros_traits::BaseReadChainStore;
use amaru_stores::rocksdb::{RocksDbConfig, consensus::RocksDBStore};
use rusqlite::Connection;

/// Apply and undo the first volatile mainnet block after a seeded stable tip.
///
/// This test is intentionally ignored by default: it needs a local mainnet chain RocksDB and a
/// seeded SQLite copy that may be mutated. Set both environment variables, then run with `--ignored`:
///
/// `AMARU_INDEXER_SMOKE_CHAIN_DIR=... AMARU_INDEXER_SMOKE_SQLITE=... cargo test -p amaru-indexer --test apply_mainnet -- --ignored`
#[test]
#[ignore = "requires a local mainnet chain database and a mutable seeded SQLite copy"]
fn applies_and_undoes_first_volatile_mainnet_block() {
    let chain_dir = env::var_os("AMARU_INDEXER_SMOKE_CHAIN_DIR").expect("AMARU_INDEXER_SMOKE_CHAIN_DIR is required");
    let sqlite_path = env::var_os("AMARU_INDEXER_SMOKE_SQLITE").expect("AMARU_INDEXER_SMOKE_SQLITE is required");

    let chain = RocksDBStore::open_for_readonly(&RocksDbConfig::new(PathBuf::from(chain_dir))).expect("open chain db");
    let mut conn = schema::open_database(&PathBuf::from(sqlite_path)).expect("open seeded sqlite");
    let before_meta = schema::read_meta(&conn).expect("read seed metadata");
    assert_eq!(before_meta.network, "mainnet");
    assert_eq!(before_meta.indexed_tip_slot, before_meta.ledger_stable_tip_slot);
    assert_eq!(before_meta.indexed_tip_hash, before_meta.ledger_stable_tip_hash);

    let stable_hash = HeaderHash::try_from(before_meta.ledger_stable_tip_hash.as_slice()).expect("stable hash");
    let stable_point = chain.load_point(&stable_hash).expect("stable tip point in chain db");
    assert_eq!(stable_point.slot_or_default().as_u64(), before_meta.ledger_stable_tip_slot);

    let next_point = chain.next_best_chain(&stable_point).expect("first volatile block after stable tip");
    let next_hash = next_point.hash();
    let header = chain.load_header(&next_hash).expect("first volatile header");
    let raw_block =
        chain.load_block(&next_hash).expect("read first volatile block").expect("first volatile block body");
    let block = raw_block.decode().expect("decode first volatile block");
    assert!(!block.transaction_bodies.is_empty(), "smoke block should carry at least one transaction");

    let transaction_ids = block.transaction_bodies.iter().map(|body| body.id()).collect::<BTreeSet<_>>();
    let mut produced = Vec::new();
    let mut consumed = Vec::new();
    let mut ephemeral_consumed = Vec::new();

    for (tx_index, body) in block.transaction_bodies.iter().enumerate() {
        let transaction_id = body.id();
        let is_invalid = block.invalid_transactions.contains(&(tx_index as u16));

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

    let slot = header.slot().as_u64();
    let block_height = header.block_height().as_u64();
    let epoch = u64::from(
        NetworkName::Mainnet.as_era_history().expect("mainnet era history").unsafe_slot_to_epoch(header.slot()),
    );
    let mut block_hash = [0_u8; 32];
    block_hash.copy_from_slice(next_hash.as_ref());
    let tx_count = u32::try_from(block.transaction_bodies.len()).expect("transaction count fits u32");

    let adopted =
        OwnedAdoptedBlock { slot, block_height, epoch, block_hash, tx_count, produced, consumed, ephemeral_consumed };

    let live_before = live_utxo_count(&conn);
    let utxos_before = utxo_count(&conn);
    let blocks_before = block_count(&conn);
    let ephemeral_inputs = adopted.ephemeral_consumed.iter().map(|consumed| consumed.input).collect::<BTreeSet<_>>();
    let non_ephemeral_produced =
        adopted.produced.iter().filter(|produced| !ephemeral_inputs.contains(&produced.input)).count() as i64;
    let normally_consumed = adopted.consumed.len() as i64;

    apply_adopted(&mut conn, &adopted).expect("apply real mainnet block");

    let after_meta = schema::read_meta(&conn).expect("read metadata after adopt");
    assert_eq!(after_meta.indexed_tip_slot, slot);
    assert_eq!(after_meta.indexed_tip_height, block_height);
    assert_eq!(after_meta.indexed_tip_hash, block_hash.to_vec());
    assert_eq!(live_utxo_count(&conn), live_before + non_ephemeral_produced - normally_consumed);
    assert_eq!(
        after_meta.live_utxo_count,
        u64::try_from(live_before + non_ephemeral_produced - normally_consumed).expect("live count is non-negative"),
        "meta counter must track the exact live-set delta",
    );
    assert_eq!(utxo_count(&conn), utxos_before + non_ephemeral_produced);
    assert_eq!(block_count(&conn), blocks_before + 1);

    let undo_consumed = adopted.consumed.iter().copied().chain(adopted.ephemeral_consumed.iter().copied()).collect();
    let undone = OwnedUndoneBlock {
        slot,
        block_height,
        epoch,
        block_hash,
        produced: adopted.produced.iter().map(|produced| ConsumedUtxo { input: produced.input }).collect(),
        consumed: undo_consumed,
    };

    apply_undone(&mut conn, &undone).expect("undo real mainnet block");

    let restored_meta = schema::read_meta(&conn).expect("read metadata after undo");
    assert_eq!(restored_meta.indexed_tip_slot, before_meta.indexed_tip_slot);
    assert_eq!(restored_meta.indexed_tip_height, before_meta.indexed_tip_height);
    assert_eq!(restored_meta.indexed_tip_hash, before_meta.indexed_tip_hash);
    assert_eq!(live_utxo_count(&conn), live_before);
    assert_eq!(
        restored_meta.live_utxo_count,
        u64::try_from(live_before).expect("live count is non-negative"),
        "undo must restore the meta counter exactly",
    );
    assert_eq!(utxo_count(&conn), utxos_before);
    assert_eq!(block_count(&conn), blocks_before);
}

#[expect(clippy::expect_used)]
fn live_utxo_count(conn: &Connection) -> i64 {
    conn.query_row("SELECT COUNT(*) FROM utxos WHERE spent_slot IS NULL", [], |row| row.get(0))
        .expect("count live utxos")
}

#[expect(clippy::expect_used)]
fn utxo_count(conn: &Connection) -> i64 {
    conn.query_row("SELECT COUNT(*) FROM utxos", [], |row| row.get(0)).expect("count utxos")
}

#[expect(clippy::expect_used)]
fn block_count(conn: &Connection) -> i64 {
    conn.query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0)).expect("count blocks")
}
