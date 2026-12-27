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

use amaru_indexer::{
    AddressIndexInfo, IndexMeta, IndexedOutput, ReconcileAction,
    reconcile::{decide_reconcile, rollback_sqlite_to_slot},
    schema::{insert_block, insert_utxo, mark_utxo_spent, open_database, read_meta, write_meta},
    types::SCHEMA_VERSION,
};
use amaru_kernel::{Hash, NetworkName, TransactionInput};

fn test_address(raw_address: Vec<u8>) -> AddressIndexInfo {
    AddressIndexInfo {
        raw_address,
        address_text: "addr_test1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq".to_string(),
        address_type: "base".to_string(),
        payment_credential: Some(vec![0xaa; 28]),
        payment_credential_type: Some("key"),
        stake_ref_type: "credential",
        stake_credential: Some(vec![0xbb; 28]),
        stake_credential_type: Some("key"),
        stake_address: Some("stake_test1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq".to_string()),
    }
}

fn indexed_output(tx_byte: u8, index: u16, address_byte: u8) -> IndexedOutput {
    IndexedOutput {
        input: TransactionInput { transaction_id: Hash::new([tx_byte; 32]), index },
        address: test_address(vec![address_byte; 29]),
        lovelace: 2_000_000,
        assets_cbor: None,
        datum_hash: None,
        script_ref_present: false,
    }
}

fn meta(slot: u64, height: u64, hash: &[u8; 32]) -> IndexMeta {
    IndexMeta {
        schema_version: SCHEMA_VERSION,
        indexer_version: "0.1.0".to_string(),
        network: "preprod".to_string(),
        mode: "current-only".to_string(),
        live_utxo_count: 0,
        indexed_tip_slot: slot,
        indexed_tip_height: height,
        indexed_tip_hash: hash.to_vec(),
        ledger_stable_tip_slot: slot,
        ledger_stable_tip_hash: hash.to_vec(),
    }
}

#[expect(clippy::unwrap_used)]
fn utxo_count(conn: &rusqlite::Connection, tx_hash: &[u8; 32], output_index: u16) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM utxos WHERE tx_hash = ?1 AND output_index = ?2",
        rusqlite::params![tx_hash.as_slice(), output_index],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn missing_database_is_fresh_seed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing.sqlite3");

    let action = decide_reconcile(&path, 100, &[0x01; 32], NetworkName::Preprod);

    assert_eq!(action, ReconcileAction::FreshSeed);
}

#[test]
fn existing_empty_database_is_fresh_seed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexer.sqlite3");
    let conn = open_database(&path).expect("open empty database");
    drop(conn);

    let action = decide_reconcile(&path, 100, &[0x01; 32], NetworkName::Preprod);

    assert_eq!(action, ReconcileAction::FreshSeed);
}

#[test]
fn matching_indexed_tip_continues() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexer.sqlite3");
    let stable_hash = [0x01; 32];
    let conn = open_database(&path).expect("open database");
    insert_block(&conn, 100, &stable_hash, 10, 1, 0).expect("insert stable block");
    write_meta(&conn, &meta(100, 10, &stable_hash)).expect("write meta");
    drop(conn);

    let action = decide_reconcile(&path, 100, &stable_hash, NetworkName::Preprod);

    assert_eq!(action, ReconcileAction::Continue);
}

#[test]
fn matching_checkpoint_without_block_row_requires_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexer.sqlite3");
    let stable_hash = [0x01; 32];
    let conn = open_database(&path).expect("open database");
    write_meta(&conn, &meta(100, 10, &stable_hash)).expect("write meta");
    drop(conn);

    let action = decide_reconcile(&path, 100, &stable_hash, NetworkName::Preprod);

    match action {
        ReconcileAction::RebuildRequired { reason } => {
            assert!(reason.contains("absent"), "unexpected reason: {reason}")
        }
        other @ (ReconcileAction::FreshSeed
        | ReconcileAction::Continue
        | ReconcileAction::RollbackToStable { .. }
        | ReconcileAction::BackfillToStable { .. }) => panic!("expected rebuild, got {other:?}"),
    }
}

#[test]
fn network_mismatch_requires_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexer.sqlite3");
    let stable_hash = [0x01; 32];
    let conn = open_database(&path).expect("open database");
    insert_block(&conn, 100, &stable_hash, 10, 1, 0).expect("insert stable block");
    let mut wrong_network = meta(100, 10, &stable_hash);
    wrong_network.network = "mainnet".to_string();
    write_meta(&conn, &wrong_network).expect("write meta");
    drop(conn);

    let action = decide_reconcile(&path, 100, &stable_hash, NetworkName::Preprod);

    match action {
        ReconcileAction::RebuildRequired { reason } => {
            assert!(reason.contains("network"), "unexpected reason: {reason}")
        }
        other @ (ReconcileAction::FreshSeed
        | ReconcileAction::Continue
        | ReconcileAction::RollbackToStable { .. }
        | ReconcileAction::BackfillToStable { .. }) => panic!("expected rebuild, got {other:?}"),
    }
}

#[test]
fn indexed_tip_behind_stable_without_block_row_requires_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexer.sqlite3");
    let conn = open_database(&path).expect("open database");
    write_meta(&conn, &meta(90, 9, &[0x00; 32])).expect("write meta");
    drop(conn);

    let action = decide_reconcile(&path, 100, &[0x01; 32], NetworkName::Preprod);

    match action {
        ReconcileAction::RebuildRequired { reason } => {
            assert!(reason.contains("absent"), "unexpected reason: {reason}")
        }
        other @ (ReconcileAction::FreshSeed
        | ReconcileAction::Continue
        | ReconcileAction::RollbackToStable { .. }
        | ReconcileAction::BackfillToStable { .. }) => panic!("expected rebuild, got {other:?}"),
    }
}

#[test]
fn indexed_tip_behind_stable_with_consistent_checkpoint_backfills() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexer.sqlite3");
    let conn = open_database(&path).expect("open database");
    insert_block(&conn, 90, &[0x00; 32], 9, 1, 0).expect("insert indexed tip block");
    write_meta(&conn, &meta(90, 9, &[0x00; 32])).expect("write meta");
    drop(conn);

    let action = decide_reconcile(&path, 100, &[0x01; 32], NetworkName::Preprod);

    assert_eq!(action, ReconcileAction::BackfillToStable { target_slot: 100 });
}

#[test]
fn rollback_to_stable_restores_utxo_state_and_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexer.sqlite3");
    let stable_hash = [0x01; 32];
    let mut conn = open_database(&path).expect("open database");

    insert_block(&conn, 100, &stable_hash, 10, 1, 0).expect("insert stable block");
    insert_block(&conn, 101, &[0x02; 32], 11, 1, 1).expect("insert block 101");
    insert_block(&conn, 102, &[0x03; 32], 12, 1, 1).expect("insert block 102");

    let pre_stable = indexed_output(0xaa, 0, 0x01);
    insert_utxo(&conn, &pre_stable, 90, 9, &[0x90; 32]).expect("insert pre-stable utxo");
    let post_stable = indexed_output(0xbb, 0, 0x02);
    insert_utxo(&conn, &post_stable, 101, 11, &[0x02; 32]).expect("insert post-stable utxo");
    mark_utxo_spent(&conn, &[0xaa; 32], 0, 102, 12, &[0x03; 32]).expect("mark pre-stable output spent");

    let mut tip_meta = meta(102, 12, &[0x03; 32]);
    tip_meta.live_utxo_count = 1;
    write_meta(&conn, &tip_meta).expect("write meta");

    let action = decide_reconcile(&path, 100, &stable_hash, NetworkName::Preprod);
    assert_eq!(action, ReconcileAction::RollbackToStable { target_slot: 100 });

    rollback_sqlite_to_slot(&mut conn, 100).expect("rollback to stable");

    let remaining_blocks: i64 =
        conn.query_row("SELECT COUNT(*) FROM blocks WHERE slot > 100", [], |row| row.get(0)).unwrap();
    assert_eq!(remaining_blocks, 0);
    assert_eq!(utxo_count(&conn, &[0xbb; 32], 0), 0, "post-stable output must be deleted");
    assert_eq!(utxo_count(&conn, &[0xaa; 32], 0), 1, "pre-stable output must remain");

    let spent_slot: Option<i64> = conn
        .query_row(
            "SELECT spent_slot FROM utxos WHERE tx_hash = ?1 AND output_index = 0",
            [[0xaa; 32].as_slice()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(spent_slot, None, "rolled-back spend marker must be cleared");

    let checkpoint = read_meta(&conn).expect("read checkpoint");
    assert_eq!(checkpoint.indexed_tip_slot, 100);
    assert_eq!(checkpoint.indexed_tip_height, 10);
    assert_eq!(checkpoint.indexed_tip_hash, stable_hash.to_vec());
    assert_eq!(
        checkpoint.live_utxo_count, 1,
        "rollback must restore the pre-stable output and delete the post-stable one"
    );
}

#[test]
fn missing_input_in_rollback_range_requires_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexer.sqlite3");
    let stable_hash = [0x01; 32];
    let conn = open_database(&path).expect("open database");

    insert_block(&conn, 100, &stable_hash, 10, 1, 0).expect("insert stable block");
    insert_block(&conn, 101, &[0x02; 32], 11, 1, 1).expect("insert block 101");
    conn.execute(
        "INSERT INTO indexer_events (slot, block_hash, event_type, message) VALUES (101, ?1, 'missing_consumed_input', 'test')",
        [[0x02; 32].as_slice()],
    )
    .expect("insert missing-input audit event");
    write_meta(&conn, &meta(101, 11, &[0x02; 32])).expect("write meta");
    drop(conn);

    let action = decide_reconcile(&path, 100, &stable_hash, NetworkName::Preprod);

    match action {
        ReconcileAction::RebuildRequired { reason } => {
            assert!(reason.contains("missing"), "unexpected reason: {reason}")
        }
        other @ (ReconcileAction::FreshSeed
        | ReconcileAction::Continue
        | ReconcileAction::RollbackToStable { .. }
        | ReconcileAction::BackfillToStable { .. }) => panic!("expected rebuild, got {other:?}"),
    }
}
