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
    IndexMeta,
    schema::{
        delete_utxo, insert_block, insert_utxo, mark_utxo_spent, migrate, open_database, read_meta, unmark_utxo_spent,
        upsert_address, write_meta,
    },
    types::{AddressIndexInfo, IndexedOutput, SCHEMA_VERSION},
};
use amaru_kernel::{Hash, TransactionInput};

fn test_address(raw_address: Vec<u8>) -> AddressIndexInfo {
    AddressIndexInfo {
        raw_address,
        address_text: "addr_test1qz2fxv2umyhttkxyxp8x0dlpdt3k6cwng5pxj3jhsydzer3jcu5d8ps7zex2k2xt3uqxgjqnnj83vs8"
            .to_string(),
        address_type: "base".to_string(),
        payment_credential: Some(vec![0xaa; 28]),
        payment_credential_type: Some("key"),
        stake_ref_type: "credential",
        stake_credential: Some(vec![0xbb; 28]),
        stake_credential_type: Some("key"),
        stake_address: Some("stake_test1uz2fxv2umyhttkxyxp8x0dlpdt3k6cwng5pxj3jhsydzer".to_string()),
    }
}

fn test_output(raw_address: Vec<u8>, tx_byte: u8, index: u16) -> IndexedOutput {
    IndexedOutput {
        input: TransactionInput { transaction_id: Hash::new([tx_byte; 32]), index },
        address: test_address(raw_address),
        lovelace: 2_000_000,
        assets_cbor: Some(vec![0xa1, 0x02]),
        datum_hash: Some(vec![0xcc; 32]),
        script_ref_present: false,
    }
}

#[expect(clippy::expect_used)]
fn open_test_db(dir: &tempfile::TempDir) -> rusqlite::Connection {
    open_database(&dir.path().join("indexer.sqlite3")).expect("failed to open test database")
}

#[test]
fn migrate_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open_test_db(&dir);

    migrate(&conn).expect("second migrate must be a no-op");
    migrate(&conn).expect("third migrate must be a no-op");

    let version: String =
        conn.query_row("SELECT value FROM meta WHERE key = 'schema_version'", [], |row| row.get(0)).unwrap();
    assert_eq!(version, SCHEMA_VERSION.to_string());
}

#[test]
fn migrate_refuses_newer_schema() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open_test_db(&dir);

    conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES ('schema_version', '999')", []).unwrap();

    let err = migrate(&conn).expect_err("a newer schema version must be refused");
    assert!(err.to_string().contains("newer"), "unexpected error: {err}");
}

#[test]
fn meta_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open_test_db(&dir);

    // A freshly migrated database yields defaults, not errors.
    let fresh = read_meta(&conn).expect("read_meta on fresh database");
    assert_eq!(fresh.schema_version, SCHEMA_VERSION);
    assert_eq!(fresh.indexed_tip_slot, 0);
    assert!(fresh.indexed_tip_hash.is_empty());

    let meta = IndexMeta {
        schema_version: SCHEMA_VERSION,
        indexer_version: "0.1.0".to_string(),
        network: "preprod".to_string(),
        mode: "current-only".to_string(),
        live_utxo_count: 777,
        indexed_tip_slot: 42_000,
        indexed_tip_height: 1_234,
        indexed_tip_hash: vec![0xab; 32],
        ledger_stable_tip_slot: 41_000,
        ledger_stable_tip_hash: vec![0xcd; 32],
    };

    write_meta(&conn, &meta).expect("write_meta");
    let read_back = read_meta(&conn).expect("read_meta after write");
    // IndexMeta does not derive PartialEq; compare field by field.
    assert_eq!(meta.schema_version, read_back.schema_version);
    assert_eq!(meta.indexer_version, read_back.indexer_version);
    assert_eq!(meta.network, read_back.network);
    assert_eq!(meta.mode, read_back.mode);
    assert_eq!(meta.live_utxo_count, read_back.live_utxo_count);
    assert_eq!(meta.indexed_tip_slot, read_back.indexed_tip_slot);
    assert_eq!(meta.indexed_tip_height, read_back.indexed_tip_height);
    assert_eq!(meta.indexed_tip_hash, read_back.indexed_tip_hash);
    assert_eq!(meta.ledger_stable_tip_slot, read_back.ledger_stable_tip_slot);
    assert_eq!(meta.ledger_stable_tip_hash, read_back.ledger_stable_tip_hash);
}

#[test]
fn upsert_same_address_returns_same_id() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open_test_db(&dir);

    let address = test_address(vec![0x01, 0x02, 0x03]);
    let first = upsert_address(&conn, &address).expect("first upsert");
    let second = upsert_address(&conn, &address).expect("second upsert");
    assert_eq!(first, second);

    let count: i64 = conn.query_row("SELECT COUNT(*) FROM addresses", [], |row| row.get(0)).unwrap();
    assert_eq!(count, 1);

    // A different raw address is a different row.
    let other = upsert_address(&conn, &test_address(vec![0x04, 0x05])).expect("other upsert");
    assert_ne!(first, other);
}

#[test]
fn insert_mark_unmark_delete_utxo() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open_test_db(&dir);

    let tx_hash = [0x11; 32];
    let output = test_output(vec![0x01], 0x11, 0);

    insert_utxo(&conn, &output, 100, 10, &[0x22; 32]).expect("insert_utxo");

    // The insert created the address row implicitly.
    let address_count: i64 = conn.query_row("SELECT COUNT(*) FROM addresses", [], |row| row.get(0)).unwrap();
    assert_eq!(address_count, 1);

    let lovelace: i64 = conn
        .query_row("SELECT lovelace FROM utxos WHERE tx_hash = ?1 AND output_index = 0", [tx_hash.as_slice()], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(lovelace, 2_000_000);

    // The new utxo is live.
    let live: i64 = conn.query_row("SELECT COUNT(*) FROM v_live_utxos", [], |row| row.get(0)).unwrap();
    assert_eq!(live, 1);

    // Mark spent: one row affected, no longer live.
    assert_eq!(mark_utxo_spent(&conn, &tx_hash, 0, 200, 20, &[0x33; 32]).expect("mark"), 1);
    let live: i64 = conn.query_row("SELECT COUNT(*) FROM v_live_utxos", [], |row| row.get(0)).unwrap();
    assert_eq!(live, 0);
    let spent_slot: i64 = conn
        .query_row(
            "SELECT spent_slot FROM utxos WHERE tx_hash = ?1 AND output_index = 0",
            [tx_hash.as_slice()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(spent_slot, 200);

    // Marking an unknown utxo affects no rows.
    assert_eq!(mark_utxo_spent(&conn, &[0x99; 32], 0, 200, 20, &[0x33; 32]).expect("mark unknown"), 0);

    // Unmark: live again, spent columns cleared.
    assert_eq!(unmark_utxo_spent(&conn, &tx_hash, 0).expect("unmark"), 1);
    let live: i64 = conn.query_row("SELECT COUNT(*) FROM v_live_utxos", [], |row| row.get(0)).unwrap();
    assert_eq!(live, 1);

    // Delete removes the row entirely.
    assert_eq!(delete_utxo(&conn, &tx_hash, 0).expect("delete"), 1);
    assert_eq!(delete_utxo(&conn, &tx_hash, 0).expect("delete again"), 0);
}

#[test]
fn insert_block_stores_fields() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open_test_db(&dir);

    insert_block(&conn, 1000, &[0x44; 32], 50, 3, 7).expect("insert_block");

    let (slot, height, epoch, tx_count, orphaned): (i64, i64, i64, i64, i64) = conn
        .query_row("SELECT slot, height, epoch, tx_count, orphaned FROM blocks WHERE slot = 1000", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?))
        })
        .unwrap();
    assert_eq!((slot, height, epoch, tx_count, orphaned), (1000, 50, 3, 7, 0));
}

#[test]
fn open_database_creates_parent_dirs() {
    let dir = tempfile::tempdir().unwrap();
    let nested = dir.path().join("a").join("b").join("indexer.sqlite3");
    let conn = open_database(&nested).expect("open_database must create parent dirs");
    drop(conn);
    assert!(nested.exists());
}
