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

use std::sync::Arc;

use amaru_indexer::{
    ConsumedUtxo, OwnedAdoptedBlock, OwnedUndoneBlock, ProducedUtxo,
    apply::{apply_adopted, apply_undone},
    schema::{insert_block, open_database, read_meta, write_meta},
};
use amaru_kernel::{
    Address, Credential, Hash, MemoizedDatum, MemoizedTransactionOutput, Network, ShelleyAddress, StakeReference,
    TransactionInput, Value,
};

fn produced(tx_byte: u8, index: u16, lovelace: u64) -> ProducedUtxo {
    let input = TransactionInput { transaction_id: Hash::new([tx_byte; 32]), index };
    let payment = Credential::KeyHash(Hash::new([tx_byte; 28]));
    let stake = Credential::KeyHash(Hash::new([tx_byte.wrapping_add(1); 28]));
    let address =
        Address::Shelley(ShelleyAddress::new(Network::Testnet, payment, Some(StakeReference::Credential(stake))));
    let output = MemoizedTransactionOutput::new(address, Value::Coin(lovelace), MemoizedDatum::None, None);

    ProducedUtxo { input, output: Arc::new(output) }
}

fn adopted(
    slot: u64,
    height: u64,
    hash_byte: u8,
    produced: Vec<ProducedUtxo>,
    consumed: Vec<ConsumedUtxo>,
) -> OwnedAdoptedBlock {
    OwnedAdoptedBlock {
        slot,
        block_height: height,
        epoch: 1,
        block_hash: [hash_byte; 32],
        tx_count: 1,
        produced,
        consumed,
        ephemeral_consumed: Vec::new(),
    }
}

fn undone(
    slot: u64,
    height: u64,
    hash_byte: u8,
    produced: Vec<ConsumedUtxo>,
    consumed: Vec<ConsumedUtxo>,
) -> OwnedUndoneBlock {
    OwnedUndoneBlock { slot, block_height: height, epoch: 1, block_hash: [hash_byte; 32], produced, consumed }
}

#[expect(clippy::expect_used)]
fn open_test_db(dir: &tempfile::TempDir) -> rusqlite::Connection {
    open_database(&dir.path().join("indexer.sqlite3")).expect("open test database")
}

#[expect(clippy::expect_used)]
fn initialize_meta(conn: &rusqlite::Connection) {
    let stable_hash = [0x99; 32];
    let mut meta = read_meta(conn).expect("read fresh meta");
    meta.indexer_version = "0.1.0".to_string();
    meta.network = "preprod".to_string();
    meta.mode = "current-only".to_string();
    meta.indexed_tip_slot = 100;
    meta.indexed_tip_height = 10;
    meta.indexed_tip_hash = stable_hash.to_vec();
    meta.ledger_stable_tip_slot = 100;
    meta.ledger_stable_tip_hash = stable_hash.to_vec();
    insert_block(conn, 100, &stable_hash, 10, 0, 0).expect("insert stable anchor block");
    write_meta(conn, &meta).expect("write initial meta");
}

#[expect(clippy::unwrap_used)]
fn live_count(conn: &rusqlite::Connection) -> i64 {
    conn.query_row("SELECT COUNT(*) FROM v_live_utxos", [], |row| row.get(0)).unwrap()
}

#[expect(clippy::unwrap_used)]
fn utxo_row_count(conn: &rusqlite::Connection, tx_hash: &[u8; 32], output_index: u16) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM utxos WHERE tx_hash = ?1 AND output_index = ?2",
        rusqlite::params![tx_hash.as_slice(), output_index],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn adopted_produced_output_is_live_and_checkpointed() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = open_test_db(&dir);
    initialize_meta(&conn);

    let output = produced(0x11, 0, 2_000_000);
    let block = adopted(101, 11, 0x01, vec![output.clone()], vec![]);
    apply_adopted(&mut conn, &block).expect("apply producing block");

    assert_eq!(live_count(&conn), 1);
    assert_eq!(utxo_row_count(&conn, &[0x11; 32], 0), 1);

    let meta = read_meta(&conn).expect("read checkpoint");
    assert_eq!(meta.indexed_tip_slot, 101);
    assert_eq!(meta.indexed_tip_height, 11);
    assert_eq!(meta.indexed_tip_hash, vec![0x01; 32]);
}

#[test]
fn adopted_consumed_output_is_marked_spent() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = open_test_db(&dir);
    initialize_meta(&conn);

    let output = produced(0x12, 0, 2_000_000);
    apply_adopted(&mut conn, &adopted(101, 11, 0x01, vec![output.clone()], vec![])).expect("apply producing block");
    apply_adopted(&mut conn, &adopted(102, 12, 0x02, vec![], vec![ConsumedUtxo { input: output.input }]))
        .expect("apply consuming block");

    assert_eq!(live_count(&conn), 0);
    let spent_slot: i64 = conn
        .query_row(
            "SELECT spent_slot FROM utxos WHERE tx_hash = ?1 AND output_index = 0",
            [[0x12; 32].as_slice()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(spent_slot, 102);
}

#[test]
fn undo_consuming_block_makes_output_live_and_restores_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = open_test_db(&dir);
    initialize_meta(&conn);

    let output = produced(0x13, 0, 2_000_000);
    let producing = adopted(101, 11, 0x01, vec![output.clone()], vec![]);
    let consuming = adopted(102, 12, 0x02, vec![], vec![ConsumedUtxo { input: output.input }]);
    apply_adopted(&mut conn, &producing).expect("apply producing block");
    apply_adopted(&mut conn, &consuming).expect("apply consuming block");
    assert_eq!(live_count(&conn), 0);

    let undo = undone(102, 12, 0x02, vec![], vec![ConsumedUtxo { input: output.input }]);
    apply_undone(&mut conn, &undo).expect("undo consuming block");

    assert_eq!(live_count(&conn), 1);
    let spent_slot: Option<i64> = conn
        .query_row(
            "SELECT spent_slot FROM utxos WHERE tx_hash = ?1 AND output_index = 0",
            [[0x13; 32].as_slice()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(spent_slot, None);

    let meta = read_meta(&conn).expect("read checkpoint");
    assert_eq!(meta.indexed_tip_slot, 101);
    assert_eq!(meta.indexed_tip_height, 11);
    assert_eq!(meta.indexed_tip_hash, vec![0x01; 32]);
}

#[test]
fn undo_producing_block_deletes_output_and_restores_stable_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = open_test_db(&dir);
    initialize_meta(&conn);

    let output = produced(0x14, 0, 2_000_000);
    apply_adopted(&mut conn, &adopted(101, 11, 0x01, vec![output.clone()], vec![])).expect("apply producing block");
    assert_eq!(live_count(&conn), 1);

    let undo = undone(101, 11, 0x01, vec![ConsumedUtxo { input: output.input }], vec![]);
    apply_undone(&mut conn, &undo).expect("undo producing block");

    assert_eq!(live_count(&conn), 0);
    assert_eq!(utxo_row_count(&conn, &[0x14; 32], 0), 0);
    let block_rows: i64 = conn.query_row("SELECT COUNT(*) FROM blocks WHERE slot = 101", [], |row| row.get(0)).unwrap();
    assert_eq!(block_rows, 0);

    let meta = read_meta(&conn).expect("read checkpoint");
    assert_eq!(meta.indexed_tip_slot, 100);
    assert_eq!(meta.indexed_tip_height, 10);
    assert_eq!(meta.indexed_tip_hash, vec![0x99; 32]);
}

#[test]
fn output_produced_and_consumed_in_one_block_is_deleted_on_undo() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = open_test_db(&dir);
    initialize_meta(&conn);

    let output = produced(0x15, 0, 2_000_000);
    let mut block = adopted(101, 11, 0x01, vec![output.clone()], vec![]);
    block.ephemeral_consumed = vec![ConsumedUtxo { input: output.input }];
    apply_adopted(&mut conn, &block).expect("apply same-block produce/consume");
    assert_eq!(live_count(&conn), 0);
    assert_eq!(utxo_row_count(&conn, &[0x15; 32], 0), 0, "ephemeral output must not enter the UTxO table");

    let undo =
        undone(101, 11, 0x01, vec![ConsumedUtxo { input: output.input }], vec![ConsumedUtxo { input: output.input }]);
    apply_undone(&mut conn, &undo).expect("undo same-block produce/consume");

    assert_eq!(utxo_row_count(&conn, &[0x15; 32], 0), 0);
    assert_eq!(live_count(&conn), 0);
}

#[test]
fn missing_consumed_input_fails_without_checkpointing_block() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = open_test_db(&dir);
    initialize_meta(&conn);

    let missing = TransactionInput { transaction_id: Hash::new([0x77; 32]), index: 0 };
    let block = adopted(101, 11, 0x01, vec![], vec![ConsumedUtxo { input: missing }]);
    let error = apply_adopted(&mut conn, &block).expect_err("missing consumed input must fail");
    assert!(error.to_string().contains("rebuild is required"), "unexpected error: {error:#}");

    let block_rows: i64 = conn.query_row("SELECT COUNT(*) FROM blocks WHERE slot = 101", [], |row| row.get(0)).unwrap();
    assert_eq!(block_rows, 0);
    let meta = read_meta(&conn).expect("read checkpoint");
    assert_eq!(meta.indexed_tip_slot, 100);
}

#[test]
fn undo_wrong_tip_fails_without_mutating_index() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = open_test_db(&dir);
    initialize_meta(&conn);

    let output = produced(0x17, 0, 2_000_000);
    apply_adopted(&mut conn, &adopted(101, 11, 0x01, vec![output.clone()], vec![])).expect("apply producing block");

    let wrong = undone(102, 12, 0x02, vec![ConsumedUtxo { input: output.input }], vec![]);
    apply_undone(&mut conn, &wrong).expect_err("undoing a non-tip block must fail");

    assert_eq!(live_count(&conn), 1);
    assert_eq!(utxo_row_count(&conn, &[0x17; 32], 0), 1);
    let meta = read_meta(&conn).expect("read checkpoint");
    assert_eq!(meta.indexed_tip_slot, 101);
    assert_eq!(meta.indexed_tip_hash, vec![0x01; 32]);
}

#[test]
fn net_diff_ephemeral_input_absent_from_produced_is_undoable() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = open_test_db(&dir);
    initialize_meta(&conn);

    let ephemeral = TransactionInput { transaction_id: Hash::new([0x78; 32]), index: 0 };
    let mut block = adopted(101, 11, 0x01, vec![], vec![]);
    block.ephemeral_consumed = vec![ConsumedUtxo { input: ephemeral }];
    apply_adopted(&mut conn, &block).expect("net diff ephemeral input must apply");

    assert_eq!(live_count(&conn), 0);
    let undo = undone(101, 11, 0x01, vec![], vec![ConsumedUtxo { input: ephemeral }]);
    apply_undone(&mut conn, &undo).expect("net diff ephemeral input must undo");

    let ephemeral_rows: i64 = conn.query_row("SELECT COUNT(*) FROM ephemeral_inputs", [], |row| row.get(0)).unwrap();
    assert_eq!(ephemeral_rows, 0);
    let meta = read_meta(&conn).expect("read checkpoint");
    assert_eq!(meta.indexed_tip_slot, 100);
}

#[test]
fn failed_block_apply_rolls_back_block_row_and_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = open_test_db(&dir);
    initialize_meta(&conn);

    let output = produced(0x16, 0, 2_000_000);
    apply_adopted(&mut conn, &adopted(101, 11, 0x01, vec![output.clone()], vec![])).expect("apply first block");

    // Re-inserting the same outpoint is impossible on a valid chain and must fail the whole block.
    let duplicate = adopted(102, 12, 0x02, vec![output], vec![]);
    let error = apply_adopted(&mut conn, &duplicate).expect_err("duplicate outpoint must fail");
    assert!(!error.to_string().is_empty());

    let block_rows: i64 = conn.query_row("SELECT COUNT(*) FROM blocks WHERE slot = 102", [], |row| row.get(0)).unwrap();
    assert_eq!(block_rows, 0, "failed block row leaked out of the transaction");

    let meta = read_meta(&conn).expect("read checkpoint");
    assert_eq!(meta.indexed_tip_slot, 101);
    assert_eq!(meta.indexed_tip_height, 11);
    assert_eq!(meta.indexed_tip_hash, vec![0x01; 32]);
}
